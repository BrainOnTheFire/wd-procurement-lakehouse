"""Dimensions: location, spend_category, supplier, cost_center, and their daily changes."""

import random
from datetime import date, timedelta

from procurement.generator.common import (
    draw,
    other_than,
    random_date,
    rng_for,
    time_on,
    weighted,
    word,
)
from procurement.generator.config import Scale
from procurement.generator.reference import CURRENCIES, PAYMENT_TERMS
from procurement.generator.state import Batch, Change, World

# Day0 versions are all dated in 2024, before the first fact (2025-01-01). Point-in-time joins
# therefore always find a version of a dimension row.
DIMENSION_FIRST = date(2024, 1, 1)
DIMENSION_LAST = date(2024, 12, 31)

COUNTRIES = {"US": "NA", "CA": "NA", "DE": "EMEA", "PL": "EMEA", "PT": "EMEA", "SE": "EMEA",
             "JP": "APAC", "IN": "APAC", "AU": "APAC", "BR": "LATAM", "MX": "LATAM"}  # fmt: skip
SUPPLIER_STATUSES = ("ACTIVE", "ON_HOLD", "INACTIVE")
SUPPLIER_SUFFIXES = ("Components", "Industrial", "Logistics", "Supplies", "Systems", "Works")


def _initial_time(rng: random.Random):
    return time_on(rng, random_date(rng, DIMENSION_FIRST, DIMENSION_LAST))


def new_location(rng: random.Random, location_id: str) -> dict:
    country = rng.choice(list(COUNTRIES))
    city = f"{word(rng)} City"
    return {
        "location_id": location_id,
        "location_name": f"{city} {rng.choice(('Hub', 'Office', 'Plant'))}",
        "country_code": country,
        "city": city,
        "region": COUNTRIES[country],
        "address": {
            "line1": f"{word(rng)} Street {rng.randint(1, 200)}",
            "postal_code": f"{rng.randint(10_000, 99_999)}",
        },
        "is_active": True,
        "updated_at": _initial_time(rng),
    }


def _category_level_sizes(total: int) -> tuple[int, int, int]:
    top = max(2, total // 8)
    middle = max(3, total * 3 // 10)
    return top, middle, total - top - middle


def build_categories(rng: random.Random, total: int) -> dict[str, dict]:
    categories: dict[str, dict] = {}
    parents: list[str] = []
    number = 0
    for level, size in enumerate(_category_level_sizes(total), start=1):
        current = []
        for i in range(size):
            number += 1
            category_id = f"CAT-{number:03d}"
            categories[category_id] = {
                "category_id": category_id,
                "category_name": f"{word(rng)} Category",
                # round-robin, so every parent gets children
                "parent_category_id": parents[i % len(parents)] if parents else None,
                "level": level,
                "is_active": True,
                "updated_at": _initial_time(rng),
            }
            current.append(category_id)
        parents = current
    return categories


def new_supplier(rng: random.Random, world: World, supplier_id: str, updated_at) -> dict:
    name = f"{word(rng)} {rng.choice(SUPPLIER_SUFFIXES)}"
    domain = name.split()[0].lower()
    return {
        "supplier_id": supplier_id,
        "supplier_name": name,
        "tax_id": f"{chr(rng.randint(65, 90))}{chr(rng.randint(65, 90))}-"
        f"{rng.randint(0, 9_999_999):07d}",
        "country_code": rng.choice(list(COUNTRIES)),
        "city": f"{word(rng)} City",
        "address_line1": f"{word(rng)} Street {rng.randint(1, 200)}",
        "spend_category_id": rng.choice(world.leaf_categories()),
        "payment_terms_code": rng.choice(list(PAYMENT_TERMS)),
        "default_currency_code": rng.choice(list(CURRENCIES)),
        "status": weighted(rng, {"ACTIVE": 0.9, "ON_HOLD": 0.05, "INACTIVE": 0.05}),
        # .example is a reserved domain: these addresses can never be real.
        "contact_email": f"ap@{domain}.example",
        "updated_at": updated_at,
    }


def new_cost_center(
    rng: random.Random, world: World, cost_center_id: str, parent_id: str | None
) -> dict:
    owner = word(rng)
    return {
        "cost_center_id": cost_center_id,
        "cost_center_name": f"{word(rng)} Department",
        "parent_cost_center_id": parent_id,
        "owner": {"name": f"{owner} {word(rng)}", "email": f"{owner.lower()}@corp.example"},
        "location_id": rng.choice(list(world.locations)),
        "is_active": True,
        "updated_at": _initial_time(rng),
    }


def build_day0(seed: int, scale: Scale, world: World, batch: Batch) -> None:
    rng = rng_for(seed, "location", 0)
    for n in range(1, scale.locations + 1):
        row = new_location(rng, f"LOC-{n:04d}")
        world.locations[row["location_id"]] = row

    world.categories.update(
        build_categories(rng_for(seed, "spend_category", 0), scale.spend_categories)
    )

    rng = rng_for(seed, "supplier", 0)
    for n in range(1, scale.suppliers + 1):
        row = new_supplier(rng, world, f"SUP-{n:05d}", _initial_time(rng))
        world.suppliers[row["supplier_id"]] = row

    rng = rng_for(seed, "cost_center", 0)
    ids: list[str] = []
    roots = max(1, scale.cost_centers // 10)
    for n in range(scale.cost_centers):
        cost_center_id = f"CC-{100 + n}"
        parent = rng.choice(ids) if n >= roots else None
        world.cost_centers[cost_center_id] = new_cost_center(rng, world, cost_center_id, parent)
        ids.append(cost_center_id)

    for source, table in (
        ("location", world.locations),
        ("spend_category", world.categories),
        ("supplier", world.suppliers),
        ("cost_center", world.cost_centers),
    ):
        for row in table.values():
            batch.add(source, row)


def _apply(table: dict[str, dict], batch: Batch, source: str, key: str, updates: dict) -> dict:
    row = {**table[key], **updates}
    table[key] = row
    batch.add(source, row)
    return row


def _tracked_supplier_change(rng: random.Random, world: World, current: dict) -> dict:
    kind = rng.choice(("name", "address", "status", "category"))
    if kind == "name":
        return {"supplier_name": f"{word(rng)} {rng.choice(SUPPLIER_SUFFIXES)}"}
    if kind == "address":
        return {"address_line1": f"{word(rng)} Avenue {rng.randint(1, 200)}"}
    if kind == "status":
        return {"status": other_than(rng, SUPPLIER_STATUSES, current["status"])}
    return {
        "spend_category_id": other_than(rng, world.leaf_categories(), current["spend_category_id"])
    }


def apply_supplier_delta(
    rng: random.Random,
    scale: Scale,
    world: World,
    batch: Batch,
    today: date,
    invoiced_supplier_ids: list[str],
) -> None:
    changed = draw(rng, scale.changed_suppliers)

    # The point-in-time showcase needs a supplier that already has invoices.
    showcase = rng.choice(invoiced_supplier_ids)
    others = rng.sample([k for k in world.suppliers if k != showcase], changed)
    # `changed - 1` more suppliers are updated, and one extra receives a stale record.
    updated, stale = others[: changed - 1], others[changed - 1]

    previous = world.suppliers[showcase]
    new_terms = other_than(rng, list(PAYMENT_TERMS), previous["payment_terms_code"])
    row = _apply(
        world.suppliers,
        batch,
        "supplier",
        showcase,
        {"payment_terms_code": new_terms, "updated_at": time_on(rng, today)},
    )
    batch.changes.append(
        Change("supplier", "PAYMENT_TERMS_CHANGE", "NEW_VERSION", row=row, previous=previous)
    )

    for index, supplier_id in enumerate(updated):
        previous = world.suppliers[supplier_id]
        if index == 0:
            local, domain = previous["contact_email"].split("@")
            updates = {"contact_email": f"{local}.{today:%m%d}@{domain}"}
        else:
            updates = _tracked_supplier_change(rng, world, previous)
        updates["updated_at"] = time_on(rng, today)
        row = _apply(world.suppliers, batch, "supplier", supplier_id, updates)
        if index == 0:
            batch.changes.append(
                Change(
                    "supplier",
                    "UNTRACKED_ONLY_CHANGE",
                    "NO_NEW_VERSION",
                    row=row,
                    previous=previous,
                )
            )

    # Older than the current version. The world keeps the current one.
    # SCD-2 files it into history; it must not become the current version.
    previous = world.suppliers[stale]
    row = {
        **previous,
        "status": other_than(rng, SUPPLIER_STATUSES, previous["status"]),
        "updated_at": previous["updated_at"] - timedelta(hours=1),
    }
    batch.add("supplier", row)
    batch.changes.append(
        Change("supplier", "OUT_OF_ORDER", "CURRENT_VERSION_UNCHANGED", row=row, previous=previous)
    )

    first_new = len(world.suppliers) + 1
    for n in range(first_new, first_new + draw(rng, scale.new_suppliers)):
        row = new_supplier(rng, world, f"SUP-{n:05d}", time_on(rng, today))
        world.suppliers[row["supplier_id"]] = row
        batch.add("supplier", row)


def apply_small_dimension_deltas(
    seed: int, day: int, scale: Scale, world: World, batch: Batch, today: date
) -> None:
    """Location, spend_category and cost_center changes (every one touches a tracked column)."""
    rng = rng_for(seed, "location", day)
    for key in rng.sample(list(world.locations), draw(rng, scale.location_changes)):
        updates = {
            "address": {
                "line1": f"{word(rng)} Avenue {rng.randint(1, 200)}",
                "postal_code": f"{rng.randint(10_000, 99_999)}",
            },
            "updated_at": time_on(rng, today),
        }
        _apply(world.locations, batch, "location", key, updates)

    rng = rng_for(seed, "spend_category", day)
    for key in rng.sample(list(world.categories), draw(rng, scale.category_changes)):
        updates = {"category_name": f"{word(rng)} Category", "updated_at": time_on(rng, today)}
        _apply(world.categories, batch, "spend_category", key, updates)

    rng = rng_for(seed, "cost_center", day)
    for key in rng.sample(list(world.cost_centers), draw(rng, scale.changed_cost_centers)):
        owner = word(rng)
        updates = {
            "owner": {"name": f"{owner} {word(rng)}", "email": f"{owner.lower()}@corp.example"},
            "updated_at": time_on(rng, today),
        }
        _apply(world.cost_centers, batch, "cost_center", key, updates)
