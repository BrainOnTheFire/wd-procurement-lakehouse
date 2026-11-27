from collections import Counter

import pytest

from procurement.generator.config import MAX_DAY, SCALES, SOURCES
from procurement.generator.run import advance_one_day, build, build_initial_state, generate
from procurement.generator.state import World

SMALL_DAY0 = {
    "currency": 12,
    "payment_terms": 6,
    "exchange_rate": 12 * 365,
    "location": 5,
    "spend_category": 12,
    "supplier": 30,
    "cost_center": 10,
    "purchase_order": 500,
    "supplier_invoice": 400,
    "invoice_payment": 350,
}
FULL_DAY0 = {
    **SMALL_DAY0,
    "location": 50,
    "spend_category": 40,
    "supplier": 3_000,
    "cost_center": 300,
    "purchase_order": 50_000,
    "supplier_invoice": 40_000,
    "invoice_payment": 35_000,
}


def test_small_day0_file_counts(manifests):
    counts = {f["source"]: f["records"] for f in manifests[0]["files"]}

    assert counts == SMALL_DAY0
    assert manifests[0]["rejections"] == []


@pytest.mark.parametrize(("scale", "expected"), [("small", SMALL_DAY0), ("full", FULL_DAY0)])
def test_day0_row_counts(scale, expected):
    _, batch = build(42, scale, 0)

    assert {source: len(rows) for source, rows in batch.rows.items()} == expected


def test_full_day0_has_about_150k_po_lines():
    _, batch = build(42, "full", 0)

    lines = sum(len(po["lines"]) for po in batch.rows["purchase_order"])
    assert 140_000 <= lines <= 160_000


@pytest.mark.parametrize("scale_name", ["small", "full"])
def test_delta_valid_row_counts(scale_name):
    scale = SCALES[scale_name]
    _, batch = build(42, scale_name, 1)
    counts = {source: len(rows) for source, rows in batch.rows.items()}

    assert counts["exchange_rate"] == 12
    # "+ 1" is the extra out-of-order record
    assert counts["supplier"] == scale.new_suppliers.low + scale.changed_suppliers.low + 1
    assert counts["cost_center"] == scale.changed_cost_centers.low
    assert counts["purchase_order"] == (
        scale.new_purchase_orders.low + scale.updated_purchase_orders.low + 1
    )
    assert counts["supplier_invoice"] == scale.new_invoices.low + scale.updated_invoices.low + 1
    assert counts["invoice_payment"] == scale.new_payments.low
    assert counts.get("location", 0) <= scale.location_changes.high
    assert counts.get("spend_category", 0) <= scale.category_changes.high
    assert "currency" not in counts
    assert "payment_terms" not in counts


def test_full_delta_bad_row_share_is_between_2_and_5_percent(tmp_path):
    manifest = generate(tmp_path, "full", 42, 1)
    records = {f["source"]: f["records"] for f in manifest["files"]}
    bad = Counter(r["source"] for r in manifest["rejections"])

    for source in ("supplier", "purchase_order", "supplier_invoice", "invoice_payment"):
        assert 0.02 <= bad[source] / records[source] <= 0.05, source


def test_source_without_changes_gets_no_file(tmp_path):
    # Location changes are 0 or 1 per day at small scale: find a day with none.
    day = next(d for d in range(1, 30) if "location" not in build(42, "small", d)[1].rows)

    manifest = generate(tmp_path, "small", 42, day)

    assert "location" not in {f["source"] for f in manifest["files"]}
    assert not (tmp_path / "location").exists()
    assert all(f["records"] > 0 for f in manifest["files"])


@pytest.mark.parametrize("seed", [1, 42])
def test_small_delta_volumes_hold_for_every_supported_day(seed):
    """Status updates and payments need open records; the pool must not dry up over a year."""
    scale = SCALES["small"]
    world = World()
    build_initial_state(seed, scale, world)
    for day in range(1, MAX_DAY + 1):
        batch = advance_one_day(seed, day, scale, world)
        assert len(batch.rows["purchase_order"]) == 5 + 15 + 1, day
        assert len(batch.rows["supplier_invoice"]) == 4 + 8 + 1, day
        assert len(batch.rows["invoice_payment"]) == 4, day

    for key, invoice in world.invoices.items():
        total = invoice["amount"] + invoice["tax_amount"]
        assert (invoice["status"] == "PAID") == (world.paid.get(key, 0) >= total), key
    assert len(world.suppliers) == 30 + MAX_DAY
    assert set(batch.rows) <= set(SOURCES)


@pytest.mark.parametrize("day", [-1, 366])
def test_day_outside_range_is_rejected(day):
    with pytest.raises(ValueError, match="day must be between"):
        build(42, "small", day)
