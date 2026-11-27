"""Clean data and injected defects, both judged from the written files."""

from collections import defaultdict
from datetime import date, timedelta
from decimal import Decimal

import pytest

from procurement.generator.config import SOURCES
from procurement.generator.defects import DEFECTS

from .conftest import DAYS
from .file_checks import key_of, number, read_records, violations


@pytest.fixture(scope="module")
def files(landing, manifests) -> dict[tuple[int, str], tuple[str, list[dict]]]:
    """(day, source) -> (file name, records)."""
    return {
        (day, f["source"]): (f["file"], read_records(landing / f["file"], f["source"]))
        for day in DAYS
        for f in manifests[day]["files"]
    }


@pytest.fixture(scope="module")
def valid(files, manifests) -> dict[int, dict[str, list[dict]]]:
    """Records not listed as rejections, per day and source."""
    result: dict[int, dict[str, list[dict]]] = defaultdict(dict)
    for (day, source), (name, records) in files.items():
        bad = {r["record_number"] for r in manifests[day]["rejections"] if r["file"] == name}
        result[day][source] = [r for i, r in enumerate(records, 1) if i not in bad]
    return result


def known_ids(valid, up_to_day: int) -> dict[str, set[str]]:
    """IDs that valid rows have introduced up to a day: the targets of foreign keys."""
    known = {source: set() for source in SOURCES}
    for day in range(up_to_day + 1):
        for source, records in valid[day].items():
            # the last key column is the ID (exchange_rate has two and is never referenced)
            known[source].update(r[SOURCES[source].key[-1]] for r in records)
    return known


@pytest.mark.parametrize("day", DAYS)
def test_rows_not_in_the_manifest_are_clean(valid, day):
    known = known_ids(valid, day)
    for source, records in valid[day].items():
        for record in records:
            assert violations(record, source, known) == set(), (source, record)
        keys = [key_of(r, source) for r in records]
        assert len(keys) == len(set(keys)), source


@pytest.mark.parametrize("day", DAYS[1:])
def test_each_manifest_entry_matches_exactly_its_defect(files, valid, manifests, day):
    known = known_ids(valid, day)
    for entry in manifests[day]["rejections"]:
        source = entry["source"]
        name, records = files[day, source]
        assert entry["file"] == name
        record = records[entry["record_number"] - 1]
        expected_key = tuple(None if v is None else str(v) for v in entry["key"].values())
        assert key_of(record, source) == expected_key

        if entry["reason_code"] == "DUPLICATE_KEY":
            assert entry["expected_outcome"] == "DEDUPED"
            original_number = entry["duplicate_of_record_number"]
            assert original_number < entry["record_number"]
            assert records[original_number - 1] == record
            assert violations(record, source, known) == set()
        else:
            assert entry["expected_outcome"] == "QUARANTINED"
            assert violations(record, source, known) == {entry["reason_code"]}, entry


@pytest.mark.parametrize("day", DAYS[1:])
def test_every_delta_has_every_applicable_defect(manifests, day):
    found = defaultdict(set)
    for entry in manifests[day]["rejections"]:
        found[entry["source"]].add(entry["reason_code"])

    assert found == {source: set(kinds) for source, kinds in DEFECTS.items()}


def test_bad_text_values_survive_in_text_formats(manifests):
    bad_types = {e["source"] for e in manifests[1]["rejections"] if e["reason_code"] == "BAD_TYPE"}

    assert bad_types == {"exchange_rate", "supplier", "purchase_order", "supplier_invoice"}


def test_keys_of_bad_rows_are_never_used_by_valid_rows(valid, manifests):
    known = known_ids(valid, DAYS[-1])
    for manifest in manifests.values():
        for entry in manifest["rejections"]:
            source = entry["source"]
            if entry["expected_outcome"] == "DEDUPED" or source == "exchange_rate":
                continue
            (value,) = entry["key"].values()
            assert value not in known[source]


def test_exchange_rates_cover_every_business_date(valid):
    rates = {
        (r["rate_date"], r["currency_code"]) for day in DAYS for r in valid[day]["exchange_rate"]
    }
    used = [
        (r[column], r["currency_code"])
        for day in DAYS
        for source, column in (
            ("purchase_order", "order_date"),
            ("supplier_invoice", "invoice_date"),
            ("invoice_payment", "payment_date"),
        )
        for r in valid[day].get(source, [])
    ]

    assert not {(str(d), c) for d, c in used} - rates
    assert all(
        number(r["rate_to_usd"]) == 1
        for r in valid[0]["exchange_rate"]
        if r["currency_code"] == "USD"
    )


def test_dates_are_not_in_the_future(valid):
    for day in DAYS:
        today = date(2025, 12, 31) + timedelta(days=day)
        for record in valid[day]["purchase_order"]:
            assert date.fromisoformat(record["order_date"]) <= today
        for record in valid[day]["invoice_payment"]:
            assert record["payment_date"] <= today


def test_day0_dimensions_predate_all_facts(valid):
    first_fact = min(
        min(r["order_date"] for r in valid[0]["purchase_order"]),
        min(r["invoice_date"] for r in valid[0]["supplier_invoice"]),
    )
    for source in ("location", "spend_category", "supplier", "cost_center"):
        assert max(r["updated_at"] for r in valid[0][source]) < first_fact


def test_category_hierarchy_has_three_consistent_levels(valid):
    categories = {r["category_id"]: r for r in valid[0]["spend_category"]}

    assert {r["level"] for r in categories.values()} == {"1", "2", "3"}
    for record in categories.values():
        parent = record["parent_category_id"]
        if record["level"] == "1":
            assert parent is None
        else:
            assert int(categories[parent]["level"]) == int(record["level"]) - 1


def test_invoice_is_paid_exactly_when_payments_cover_its_total(valid, manifests):
    """Checked after every run, as a reader of the files would see the data."""
    current: dict[str, dict] = {}
    paid: dict[str, Decimal] = defaultdict(Decimal)
    for day in DAYS:
        stale = {
            (c["record"]["invoice_id"], c["record"]["updated_at"])
            for c in manifests[day]["expected_changes"]
            if c["source"] == "supplier_invoice"
        }
        for r in valid[day]["supplier_invoice"]:
            if (r["invoice_id"], r["updated_at"]) not in stale:
                current[r["invoice_id"]] = r
        for r in valid[day]["invoice_payment"]:
            paid[r["invoice_id"]] += r["amount"]

        assert "PAID" in {r["status"] for r in current.values()}
        for invoice_id, r in current.items():
            total = number(r["amount"]) + number(r["tax_amount"])
            covered = paid.get(invoice_id, Decimal(0))
            assert covered <= total, invoice_id
            assert (r["status"] == "PAID") == (covered >= total), (day, invoice_id)
