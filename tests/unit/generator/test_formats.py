import json
import re
import xml.etree.ElementTree as ET

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from procurement.generator.config import SOURCES

from .file_checks import read_records


def day0_file(landing, source):
    return landing / source / f"{source}_20251231_230000.{SOURCES[source].extension}"


@pytest.mark.parametrize("source", [s for s in SOURCES if SOURCES[s].extension == "csv"])
def test_csv_header_matches_data_model(landing, source):
    header = day0_file(landing, source).read_text(encoding="utf-8").splitlines()[0]

    assert header.split(",") == list(SOURCES[source].columns)


def test_csv_text_conventions(landing):
    terms = read_records(day0_file(landing, "payment_terms"), "payment_terms")
    by_code = {row["payment_terms_code"]: row for row in terms}

    assert by_code["NET15"]["discount_pct"] is None
    assert by_code["NET30"]["discount_pct"] == "2.00"
    assert read_records(day0_file(landing, "currency"), "currency")[0]["is_active"] == "true"


@pytest.mark.parametrize(
    ("source", "nested", "fields"),
    [
        ("location", "address", {"line1", "postal_code"}),
        ("cost_center", "owner", {"name", "email"}),
    ],
)
def test_json_is_an_array_with_nested_objects(landing, source, nested, fields):
    records = json.loads(day0_file(landing, source).read_text(encoding="utf-8"))

    assert isinstance(records, list)
    for record in records:
        assert tuple(record) == SOURCES[source].columns
        assert set(record[nested]) == fields


def test_purchase_orders_are_json_lines_with_nested_lines(landing):
    records = read_records(day0_file(landing, "purchase_order"), "purchase_order")

    assert tuple(records[0]) == SOURCES["purchase_order"].columns
    for record in records:
        assert [line["line_no"] for line in record["lines"]] == list(
            range(1, len(record["lines"]) + 1)
        )


def test_xml_uses_pascal_case_and_omits_null_po_id(landing):
    root = ET.parse(day0_file(landing, "supplier_invoice")).getroot()

    assert root.tag == "Invoices"
    assert {item.tag for item in root} == {"Invoice"}
    full = [
        "InvoiceId", "PoId", "SupplierId", "InvoiceDate", "DueDate", "Currency", "Amount",
        "TaxAmount", "Status", "UpdatedAt",
    ]  # fmt: skip
    shapes = {tuple(child.tag for child in item) for item in root}
    assert shapes == {tuple(full), tuple(t for t in full if t != "PoId")}
    without_po = sum(item.find("PoId") is None for item in root)
    assert 0.01 < without_po / len(root) < 0.10


def test_parquet_schema(landing):
    schema = pq.read_schema(day0_file(landing, "invoice_payment"))

    assert schema.names == list(SOURCES["invoice_payment"].columns)
    assert schema.field("payment_date").type == pa.date32()
    assert schema.field("amount").type == pa.decimal128(18, 2)


def test_file_names_follow_the_landing_convention(manifests):
    for manifest in manifests.values():
        assert manifest["files"], manifest["run"]
        for file in manifest["files"]:
            source = file["source"]
            pattern = rf"{source}/{source}_\d{{8}}_\d{{6}}\.{SOURCES[source].extension}"
            assert re.fullmatch(pattern, file["file"])


def test_manifest_record_counts_match_files(landing, manifests):
    for manifest in manifests.values():
        assert manifest["files"], manifest["run"]
        for file in manifest["files"]:
            records = read_records(landing / file["file"], file["source"])
            assert len(records) == file["records"]
