"""Bad-row and bad-file injection, with the matching manifest entries.

Every bad row is an extra row carrying exactly one defect. Rows built from scratch use IDs from
reserved ranges that valid data never reaches, so valid rows never reference them. A duplicate is
an exact copy of a valid row that appears earlier in the same file.
"""

import copy
import random
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, timedelta
from decimal import Decimal

from procurement.generator import dimensions, facts
from procurement.generator.common import random_money, rng_for, time_on
from procurement.generator.config import SOURCES
from procurement.generator.reference import exchange_rate_rows
from procurement.generator.state import World
from procurement.generator.writers import to_json_value

QUARANTINED = "QUARANTINED"
DEDUPED = "DEDUPED"
FILE_REJECTED = "FILE_REJECTED"  # a whole file with no row to quarantine

BAD_DATE = "2026-13-45"
UNKNOWN_SUPPLIER_ID = "SUP-99999"
BAD_FILE_KINDS = ("empty", "missing_column")
BAD_FILE_ROWS = 5

# A mutator breaks one thing in a row and returns a description of it.
Mutator = Callable[[dict], str]


def _set(column: str, value: object) -> Mutator:
    def mutate(row: dict) -> str:
        row[column] = value
        return f"{column} = {value!r}"

    return mutate


def _negate(column: str) -> Mutator:
    def mutate(row: dict) -> str:
        row[column] = -row[column]
        return f"{column} is negative"

    return mutate


def _negative_po_line(row: dict) -> str:
    line = row["lines"][0]
    # line_amount stays consistent with the price, so only the range check fails.
    line["unit_price"] = -line["unit_price"]
    line["line_amount"] = -line["line_amount"]
    return "lines[0].unit_price and line_amount are negative"


def _po_line_mismatch(row: dict) -> str:
    row["lines"][0]["line_amount"] += Decimal(100)
    return "lines[0].line_amount != quantity * unit_price"


def _due_before_invoice(row: dict) -> str:
    row["due_date"] = row["invoice_date"] - timedelta(days=10)
    return "due_date < invoice_date"


# Which defects apply to which source. DUPLICATE_KEY has no mutator: the row is copied as is.
# invoice_payment has no BAD_TYPE: Parquet columns are typed, so a bad value cannot be stored.
DEFECTS: dict[str, dict[str, Mutator | None]] = {
    "exchange_rate": {
        "NULL_KEY": _set("currency_code", None),
        "DUPLICATE_KEY": None,
        "BAD_TYPE": _set("rate_date", BAD_DATE),
        "OUT_OF_RANGE": _negate("rate_to_usd"),
    },
    "supplier": {
        "NULL_KEY": _set("supplier_id", None),
        "DUPLICATE_KEY": None,
        "BAD_TYPE": _set("updated_at", f"{BAD_DATE}T00:00:00Z"),
        "BAD_ENUM": _set("status", "ACTIV"),
    },
    "purchase_order": {
        "NULL_KEY": _set("po_id", None),
        "DUPLICATE_KEY": None,
        "BAD_TYPE": _set("order_date", BAD_DATE),
        "BAD_ENUM": _set("status", "APPROVD"),
        "OUT_OF_RANGE": _negative_po_line,
        "RULE_VIOLATION": _po_line_mismatch,
        "UNKNOWN_FK": _set("supplier_id", UNKNOWN_SUPPLIER_ID),
    },
    "supplier_invoice": {
        "NULL_KEY": _set("invoice_id", None),
        "DUPLICATE_KEY": None,
        "BAD_TYPE": _set("invoice_date", BAD_DATE),
        "BAD_ENUM": _set("status", "APPROVD"),
        "OUT_OF_RANGE": _negate("amount"),
        "RULE_VIOLATION": _due_before_invoice,
        "UNKNOWN_FK": _set("supplier_id", UNKNOWN_SUPPLIER_ID),
    },
    "invoice_payment": {
        "NULL_KEY": _set("payment_id", None),
        "DUPLICATE_KEY": None,
        "BAD_ENUM": _set("payment_method", "CASHH"),
        "OUT_OF_RANGE": _negate("amount"),
    },
}


@dataclass(frozen=True)
class Context:
    """What is needed to build a plausible new row for a given day."""

    seed: int
    day: int
    today: date
    history_first: date
    world: World


def _template(ctx: Context, source: str, rng: random.Random, n: int) -> dict:
    """A valid new row with a reserved key. It is never added to the world."""
    world, today = ctx.world, ctx.today
    if source == "exchange_rate":
        # A date before the rate history, different for every bad row: no key collisions.
        rate_date = ctx.history_first - timedelta(days=ctx.day * 100 + n)
        # USD must stay 1, so it is not used as a template.
        rows = exchange_rate_rows(ctx.seed, rate_date)
        return rng.choice([r for r in rows if r["currency_code"] != "USD"])
    if source == "supplier":
        return dimensions.new_supplier(
            rng, world, f"SUP-{90_000 + ctx.day * 20 + n:05d}", time_on(rng, today)
        )
    if source == "purchase_order":
        return facts.new_purchase_order(
            rng,
            world,
            f"PO-{9_000_000 + ctx.day * 1_000 + n:07d}",
            today,
            time_on(rng, today),
            "APPROVED",
            list(world.suppliers),
            list(world.cost_centers),
            world.leaf_categories(),
        )
    if source == "supplier_invoice":
        po = world.purchase_orders[rng.choice(list(world.purchase_orders))]
        return facts.new_invoice(
            rng,
            world,
            f"INV-{9_000_000 + ctx.day * 1_000 + n:07d}",
            po,
            today,
            time_on(rng, today),
            "RECEIVED",
            list(world.suppliers),
        )
    if source == "invoice_payment":
        invoice = world.invoices[rng.choice(list(world.invoices))]
        return facts.new_payment(
            rng,
            f"PAY-{9_000_000 + ctx.day * 1_000 + n:07d}",
            invoice,
            today,
            random_money(rng, 1, 1_000),
        )
    raise ValueError(f"no bad-row template for source {source!r}")


def defect_count(source: str, valid_rows: int, share: float) -> int:
    """Bad rows needed to make up `share` of the file, but at least one of each applicable type."""
    return max(len(DEFECTS[source]), round(valid_rows * share / (1 - share)))


def inject_bad_rows(
    ctx: Context, source: str, valid_rows: list[dict], protected: list[dict], share: float
) -> tuple[list[dict], list[dict]]:
    """Return the file content with bad rows mixed in, and one manifest entry per bad row.

    `protected` rows (planted changes) are never duplicated. Manifest entries have no file name
    yet; record_number is the 1-based position of the record in the file.
    """
    if source not in DEFECTS:
        return valid_rows, []

    rng = rng_for(ctx.seed, "defects", source, ctx.day)
    kinds = list(DEFECTS[source])
    planned = [kinds[i % len(kinds)] for i in range(defect_count(source, len(valid_rows), share))]

    rows = list(valid_rows)
    injected: list[tuple[str, str, dict, dict | None]] = []

    for n, reason in enumerate(planned):
        mutate = DEFECTS[source][reason]
        if mutate is None:
            continue
        row = copy.deepcopy(_template(ctx, source, rng, n))
        detail = mutate(row)
        rows.insert(rng.randint(0, len(rows)), row)
        injected.append((reason, detail, row, None))

    protected_ids = {id(row) for row in protected}
    candidates = [row for row in valid_rows if id(row) not in protected_ids]
    duplicates = min(planned.count("DUPLICATE_KEY"), len(candidates))
    for original in rng.sample(candidates, duplicates):
        duplicate = copy.deepcopy(original)
        after_original = next(i for i, row in enumerate(rows) if row is original) + 1
        rows.insert(rng.randint(after_original, len(rows)), duplicate)
        injected.append(("DUPLICATE_KEY", "exact copy of a valid row", duplicate, original))

    position = {id(row): number for number, row in enumerate(rows, start=1)}
    entries = []
    for reason, detail, row, original in injected:
        entry = {
            "source": source,
            "record_number": position[id(row)],
            "key": {k: to_json_value(row[k]) for k in SOURCES[source].key},
            "reason_code": reason,
            "expected_outcome": DEDUPED if reason == "DUPLICATE_KEY" else QUARANTINED,
            "detail": detail,
            "record": to_json_value(row),
        }
        if original is not None:
            entry["duplicate_of_record_number"] = position[id(original)]
        entries.append(entry)
    entries.sort(key=lambda e: e["record_number"])
    return rows, entries


def bad_supplier_file(ctx: Context, kind: str) -> tuple[list[dict], tuple[str, ...], dict]:
    """Rows, columns and manifest entry (without file name) for a whole bad supplier file."""
    columns = SOURCES["supplier"].columns
    if kind == "empty":
        entry = {"reason_code": "EMPTY_FILE", "detail": "header only, no data rows"}
        outcome = FILE_REJECTED
        rows: list[dict] = []
    elif kind == "missing_column":
        entry = {"reason_code": "MISSING_COLUMN", "detail": "column supplier_id is absent"}
        outcome = QUARANTINED  # every row lacks its key
        columns = tuple(c for c in columns if c != "supplier_id")
        rng = rng_for(ctx.seed, "bad_file", ctx.day)
        rows = [
            dimensions.new_supplier(
                rng, ctx.world, f"SUP-{80_000 + ctx.day * 10 + n:05d}", time_on(rng, ctx.today)
            )
            for n in range(BAD_FILE_ROWS)
        ]
    else:
        raise ValueError(f"unknown bad file kind {kind!r}")
    entry = {
        "source": "supplier",
        **entry,
        "expected_outcome": outcome,
        "row_count": len(rows),
    }
    return rows, columns, entry
