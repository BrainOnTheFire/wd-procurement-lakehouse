"""Planted changes that later stages assert on (SCD-2, SCD-1, point-in-time join)."""

import pytest

from procurement.generator.facts import INVOICE_NEXT, PO_NEXT
from procurement.generator.run import build

from .conftest import DAYS
from .file_checks import read_records


def changes(manifest, source, change_type):
    return [
        c
        for c in manifest["expected_changes"]
        if c["source"] == source and c["change_type"] == change_type
    ]


def differing(change) -> set[str]:
    return {k for k, v in change["record"].items() if change["previous_record"][k] != v}


@pytest.mark.parametrize("day", DAYS[1:])
def test_supplier_payment_terms_change(manifests, day):
    (change,) = changes(manifests[day], "supplier", "PAYMENT_TERMS_CHANGE")

    assert differing(change) == {"payment_terms_code", "updated_at"}
    assert change["record"]["updated_at"] > change["previous_record"]["updated_at"]
    assert change["expected_effect"] == "NEW_VERSION"
    # The supplier already has invoices, so the point-in-time join has something to show.
    world_before, _ = build(42, "small", day - 1)
    supplier_id = change["record"]["supplier_id"]
    assert any(i["supplier_id"] == supplier_id for i in world_before.invoices.values())


@pytest.mark.parametrize("day", DAYS[1:])
def test_supplier_untracked_only_change(manifests, day):
    (change,) = changes(manifests[day], "supplier", "UNTRACKED_ONLY_CHANGE")

    assert differing(change) == {"contact_email", "updated_at"}
    assert change["record"]["updated_at"] > change["previous_record"]["updated_at"]


@pytest.mark.parametrize("day", DAYS[1:])
@pytest.mark.parametrize(
    ("source", "effect"),
    [
        ("supplier", "CURRENT_VERSION_UNCHANGED"),
        ("purchase_order", "IGNORED"),
        ("supplier_invoice", "IGNORED"),
    ],
)
def test_out_of_order_record_is_older_than_current(manifests, day, source, effect):
    (change,) = changes(manifests[day], source, "OUT_OF_ORDER")

    assert change["expected_effect"] == effect
    assert differing(change) == {"status", "updated_at"}
    assert change["record"]["updated_at"] < change["previous_record"]["updated_at"]


def test_expected_changes_point_at_the_right_records(landing, manifests):
    for day in DAYS[1:]:
        assert manifests[day]["expected_changes"], day
        for change in manifests[day]["expected_changes"]:
            records = read_records(landing / change["file"], change["source"])
            record = records[change["record_number"] - 1]
            for column in ("status", "updated_at", *change["key"]):
                assert record[column] == change["record"][column]


def updated_rows(source, attribute):
    """(previous, new) pairs of the day 1 updates, without the out-of-order record."""
    before, _ = build(42, "small", 0)
    _, batch = build(42, "small", 1)
    previous = getattr(before, attribute)
    stale = {id(c.row) for c in batch.changes}
    key_column = next(iter(next(iter(previous.values()))))
    return [
        (previous[r[key_column]], r)
        for r in batch.rows[source]
        if r[key_column] in previous and id(r) not in stale
    ]


def test_po_status_updates_move_forward_with_newer_timestamp():
    updates = updated_rows("purchase_order", "purchase_orders")

    assert updates
    for old, new in updates:
        assert new["status"] in PO_NEXT[old["status"]]
        assert new["updated_at"] > old["updated_at"]


def test_invoice_updates_are_payments_status_steps_or_later_due_dates():
    updates = updated_rows("supplier_invoice", "invoices")

    assert updates
    for old, new in updates:
        assert new["updated_at"] > old["updated_at"]
        changed = {k for k in new if new[k] != old[k]} - {"updated_at"}
        if changed == {"due_date"}:
            assert old["status"] == "APPROVED"
            assert new["due_date"] > old["due_date"]
        else:
            assert changed == {"status"}
            if new["status"] == "PAID":
                assert old["status"] == "APPROVED"
            else:
                assert new["status"] in INVOICE_NEXT[old["status"]]
