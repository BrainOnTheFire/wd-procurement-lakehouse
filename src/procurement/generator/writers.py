"""Serialize rows into the five landing formats, without Spark.

Rows are dicts holding Python values (date, datetime, Decimal). A bad row may hold a string
where a date is expected; the text formats pass it through unchanged.

Each file is built in memory and written with one call: this keeps line endings identical on
every OS and avoids seeks, which Unity Catalog Volumes handle poorly.
"""

import csv
import io
import json
import xml.etree.ElementTree as ET
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from procurement.generator.config import SOURCES, Source

XML_ROOT_TAG = "Invoices"
XML_ROW_TAG = "Invoice"
XML_ELEMENTS = {
    "invoice_id": "InvoiceId",
    "po_id": "PoId",
    "supplier_id": "SupplierId",
    "invoice_date": "InvoiceDate",
    "due_date": "DueDate",
    "currency_code": "Currency",
    "amount": "Amount",
    "tax_amount": "TaxAmount",
    "status": "Status",
    "updated_at": "UpdatedAt",
}

PAYMENT_SCHEMA = pa.schema(
    [
        ("payment_id", pa.string()),
        ("invoice_id", pa.string()),
        ("payment_date", pa.date32()),
        ("amount", pa.decimal128(18, 2)),
        ("currency_code", pa.string()),
        ("payment_method", pa.string()),
    ]
)


def to_text(value: object) -> str:
    """Text form of a scalar, as used in CSV and XML."""
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    # datetime is a subclass of date, so it must be tested first.
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%dT%H:%M:%SZ")
    if isinstance(value, date):
        return value.isoformat()
    return str(value)


def to_json_value(value: object) -> object:
    """Convert a row, or any value inside it, into JSON-serializable types."""
    if isinstance(value, dict):
        return {k: to_json_value(v) for k, v in value.items()}
    if isinstance(value, list):
        return [to_json_value(v) for v in value]
    if isinstance(value, date):
        return to_text(value)
    if isinstance(value, Decimal):
        # json has no Decimal support. Two-decimal values of this size survive a float unchanged.
        return float(value)
    return value


def _csv_bytes(source: Source, rows: list[dict], columns: tuple[str, ...]) -> bytes:
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(columns)
    writer.writerows([to_text(row[c]) for c in columns] for row in rows)
    return buffer.getvalue().encode("utf-8")


def _json_line(row: dict) -> str:
    return json.dumps(to_json_value(row), separators=(",", ":"), ensure_ascii=False)


def _json_bytes(source: Source, rows: list[dict], columns: tuple[str, ...]) -> bytes:
    body = ",\n".join(_json_line(row) for row in rows)
    return f"[\n{body}\n]\n".encode()


def _jsonl_bytes(source: Source, rows: list[dict], columns: tuple[str, ...]) -> bytes:
    return "".join(_json_line(row) + "\n" for row in rows).encode("utf-8")


def _xml_bytes(source: Source, rows: list[dict], columns: tuple[str, ...]) -> bytes:
    root = ET.Element(XML_ROOT_TAG)
    for row in rows:
        element = ET.SubElement(root, XML_ROW_TAG)
        for column in columns:
            # A null is expressed by leaving the element out.
            if row[column] is not None:
                ET.SubElement(element, XML_ELEMENTS[column]).text = to_text(row[column])
    ET.indent(root)
    return ET.tostring(root, encoding="utf-8", xml_declaration=True) + b"\n"


def _parquet_bytes(source: Source, rows: list[dict], columns: tuple[str, ...]) -> bytes:
    schema = pa.schema([PAYMENT_SCHEMA.field(c) for c in columns])
    table = pa.Table.from_pylist([{c: row[c] for c in columns} for row in rows], schema=schema)
    sink = pa.BufferOutputStream()
    pq.write_table(table, sink)
    return sink.getvalue().to_pybytes()


_SERIALIZERS = {
    "csv": _csv_bytes,
    "json": _json_bytes,
    "jsonl": _jsonl_bytes,
    "xml": _xml_bytes,
    "parquet": _parquet_bytes,
}


def write_source_file(
    path: Path, source_name: str, rows: list[dict], columns: tuple[str, ...] | None = None
) -> None:
    """Write rows in the format of the source.

    `columns` overrides the column list of CSV, XML and Parquet files (used to build a file with
    a missing column). JSON formats write each row as it is.
    """
    source = SOURCES[source_name]
    data = _SERIALIZERS[source.extension](source, rows, columns or source.columns)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
