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
        for change in manifests[day]["expected_changes"]:
            records = read_records(landing / change["file"], change["source"])
            record = records[change["record_number"] - 1]
            for column in ("status", "updated_at", *change["key"]):
                assert record[column] == change["record"][column]


@pytest.mark.parametrize(
    ("attribute", "source", "transitions"),
    [
        ("purchase_orders", "purchase_order", PO_NEXT),
        ("invoices", "supplier_invoice", INVOICE_NEXT),
    ],
)
def test_status_updates_move_forward_with_newer_timestamp(attribute, source, transitions):
    before, _ = build(42, "small", 0)
    _, batch = build(42, "small", 1)
    previous = getattr(before, attribute)
    stale = {id(c.row) for c in batch.changes}
    key = next(iter(previous.values()))
    key_column = next(iter(key))

    updates = [r for r in batch.rows[source] if r[key_column] in previous and id(r) not in stale]

    assert updates
    for row in updates:
        old = previous[row[key_column]]
        assert row["status"] in transitions[old["status"]]
        assert row["updated_at"] > old["updated_at"]
