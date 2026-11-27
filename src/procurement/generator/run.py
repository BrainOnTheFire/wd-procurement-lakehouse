"""Build one run (day0 or delta N) and write its files and manifest."""

import json
from datetime import date, datetime, time, timedelta
from pathlib import Path

from procurement.generator import dimensions, facts
from procurement.generator.common import rng_for
from procurement.generator.config import BAD_ROW_SHARE, BASE_DATE, MAX_DAY, SCALES, SOURCES, Scale
from procurement.generator.defects import Context, bad_supplier_file, inject_bad_rows
from procurement.generator.reference import currency_rows, exchange_rate_rows, payment_terms_rows
from procurement.generator.state import Batch, World
from procurement.generator.writers import to_json_value, write_source_file

MANIFEST_DIR = "_manifest"
MANIFEST_NAME = "expected_rejections.json"
FILE_DROP_TIME = time(23, 0, 0)


def run_id(day: int) -> str:
    return "day0" if day == 0 else f"delta_{day:04d}"


def business_date(day: int) -> date:
    return BASE_DATE + timedelta(days=day)


def build_initial_state(seed: int, scale: Scale, world: World) -> Batch:
    batch = Batch()
    for row in currency_rows():
        batch.add("currency", row)
    for row in payment_terms_rows():
        batch.add("payment_terms", row)
    for offset in range(facts.HISTORY_DAYS - 1, -1, -1):
        for row in exchange_rate_rows(seed, BASE_DATE - timedelta(days=offset)):
            batch.add("exchange_rate", row)
    dimensions.build_day0(seed, scale, world, batch)
    facts.build_day0(seed, scale, world, batch)
    return batch


def advance_one_day(seed: int, day: int, scale: Scale, world: World) -> Batch:
    today = business_date(day)
    batch = Batch()
    # Snapshot of what exists before today.
    existing = {
        "suppliers": list(world.suppliers),
        "cost_centers": list(world.cost_centers),
        "purchase_orders": list(world.purchase_orders),
    }
    # dict.fromkeys, not set: iteration order must be the same in every process.
    invoiced = list(dict.fromkeys(row["supplier_id"] for row in world.invoices.values()))

    for row in exchange_rate_rows(seed, today):
        batch.add("exchange_rate", row)
    dimensions.apply_supplier_delta(
        rng_for(seed, "supplier", day), scale, world, batch, today, invoiced
    )
    dimensions.apply_small_dimension_deltas(seed, day, scale, world, batch, today)
    facts.apply_delta(seed, day, scale, world, batch, today, existing)
    return batch


def build(seed: int, scale_name: str, day: int) -> tuple[World, Batch]:
    """State of the source system after `day`, and the valid rows that day emits.

    Earlier days are replayed in memory, so a delta does not depend on earlier files.
    """
    if not 0 <= day <= MAX_DAY:
        raise ValueError(f"day must be between 0 and {MAX_DAY}, got {day}")
    scale = SCALES[scale_name]
    world = World()
    batch = build_initial_state(seed, scale, world)
    for current in range(1, day + 1):
        batch = advance_one_day(seed, current, scale, world)
    return world, batch


def generate(
    output: Path,
    scale_name: str,
    seed: int,
    day: int,
    bad_file: str | None = None,
    manifest_output: Path | None = None,
) -> dict:
    """Write the files of one run under `output` and return the manifest.

    Day0 is clean; every delta contains bad rows. The manifest is written last, under
    `manifest_output` (default: `<output>/_manifest`). File names in it are relative to `output`.
    """
    world, batch = build(seed, scale_name, day)
    today = business_date(day)
    drop = datetime.combine(today, FILE_DROP_TIME)
    ctx = Context(
        seed=seed,
        day=day,
        today=today,
        history_first=facts.HISTORY_FIRST,
        world=world,
    )
    manifest = {
        "run": run_id(day),
        "day": day,
        "business_date": today.isoformat(),
        "scale": scale_name,
        "seed": seed,
        "files": [],
        "rejections": [],
        "bad_files": [],
        "expected_changes": [],
    }

    def write(source: str, rows: list[dict], at: datetime, columns=None) -> str:
        name = f"{source}/{source}_{at:%Y%m%d_%H%M%S}.{SOURCES[source].extension}"
        write_source_file(output / name, source, rows, columns)
        manifest["files"].append({"source": source, "file": name, "records": len(rows)})
        return name

    for source in SOURCES:
        rows = batch.rows.get(source)
        if not rows:  # no changes today: no file (an empty file would count as a bad one)
            continue
        changes = [c for c in batch.changes if c.source == source]
        entries: list[dict] = []
        if day > 0:
            rows, entries = inject_bad_rows(
                ctx, source, rows, [c.row for c in changes], BAD_ROW_SHARE
            )
        name = write(source, rows, drop)
        manifest["rejections"] += [{"file": name, **entry} for entry in entries]
        for change in changes:
            manifest["expected_changes"].append(
                {
                    "source": source,
                    "file": name,
                    "record_number": next(
                        i for i, row in enumerate(rows, start=1) if row is change.row
                    ),
                    "key": {k: to_json_value(change.row[k]) for k in SOURCES[source].key},
                    "change_type": change.change_type,
                    "expected_effect": change.expected_effect,
                    "record": to_json_value(change.row),
                    "previous_record": to_json_value(change.previous),
                }
            )

    if bad_file:
        rows, columns, entry = bad_supplier_file(ctx, bad_file)
        # one second later, so the name differs from the valid supplier file
        name = write("supplier", rows, drop + timedelta(seconds=1), columns)
        manifest["bad_files"].append({"file": name, **entry})

    manifest_root = manifest_output or output / MANIFEST_DIR
    path = manifest_root / manifest["run"] / MANIFEST_NAME
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes((json.dumps(manifest, indent=2, ensure_ascii=False) + "\n").encode("utf-8"))
    return manifest
