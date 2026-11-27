"""Test oracle: read generated files back and decide what is wrong with each record.

It works on the files only and shares no validation logic with the generator, so the manifest is
checked against an independent opinion.
"""

import csv
import json
import xml.etree.ElementTree as ET
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path

import pyarrow.parquet as pq

from procurement.generator.config import SOURCES
from procurement.generator.writers import XML_ELEMENTS

ENUMS = {
    "supplier": {"status": {"ACTIVE", "ON_HOLD", "INACTIVE"}},
    "location": {"region": {"NA", "EMEA", "APAC", "LATAM"}},
    "purchase_order": {"status": {"DRAFT", "APPROVED", "SENT", "RECEIVED", "CLOSED", "CANCELLED"}},
    "supplier_invoice": {"status": {"RECEIVED", "APPROVED", "PAID", "DISPUTED", "VOID"}},
    "invoice_payment": {"payment_method": {"ACH", "WIRE", "CARD", "CHECK"}},
}
DATES = {
    "exchange_rate": ("rate_date",),
    "purchase_order": ("order_date",),
    "supplier_invoice": ("invoice_date", "due_date"),
    "invoice_payment": ("payment_date",),
}
TIMESTAMPS = (
    "location",
    "spend_category",
    "supplier",
    "cost_center",
    "purchase_order",
    "supplier_invoice",
)
# source -> {column: referenced source}
FOREIGN_KEYS = {
    "exchange_rate": {"currency_code": "currency"},
    "spend_category": {"parent_category_id": "spend_category"},
    "supplier": {
        "spend_category_id": "spend_category",
        "payment_terms_code": "payment_terms",
        "default_currency_code": "currency",
    },
    "cost_center": {"parent_cost_center_id": "cost_center", "location_id": "location"},
    "purchase_order": {
        "supplier_id": "supplier",
        "cost_center_id": "cost_center",
        "currency_code": "currency",
    },
    "supplier_invoice": {
        "supplier_id": "supplier",
        "po_id": "purchase_order",
        "currency_code": "currency",
    },
    "invoice_payment": {"invoice_id": "supplier_invoice", "currency_code": "currency"},
}


def read_records(path: Path, source: str) -> list[dict]:
    """Parse a landing file. Scalars stay strings (or JSON types), empty values become None."""
    extension = SOURCES[source].extension
    if extension == "csv":
        with path.open(encoding="utf-8", newline="") as handle:
            return [{k: v or None for k, v in row.items()} for row in csv.DictReader(handle)]
    if extension == "json":
        return json.loads(path.read_text(encoding="utf-8"), parse_float=Decimal)
    if extension == "jsonl":
        lines = path.read_text(encoding="utf-8").splitlines()
        return [json.loads(line, parse_float=Decimal) for line in lines]
    if extension == "xml":
        names = {element: column for column, element in XML_ELEMENTS.items()}
        return [
            {**dict.fromkeys(XML_ELEMENTS), **{names[child.tag]: child.text for child in item}}
            for item in ET.parse(path).getroot()
        ]
    return pq.read_table(path).to_pylist()


def _parses(value: object, parser) -> bool:
    try:
        parser(str(value))
    except ValueError:
        return False
    return True


def parse_timestamp(value: str) -> datetime:
    return datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ")


def number(value: object) -> Decimal | None:
    try:
        return None if value is None else Decimal(str(value))
    except InvalidOperation:
        return None


def key_of(record: dict, source: str) -> tuple:
    return tuple(None if record.get(k) is None else str(record[k]) for k in SOURCES[source].key)


def violations(record: dict, source: str, known: dict[str, set[str]]) -> set[str]:
    """Reason codes that apply to one record, ignoring duplicates (a property of the file)."""
    found = set()
    if None in key_of(record, source):
        found.add("NULL_KEY")

    for column in DATES.get(source, ()):
        if not _parses(record[column], date.fromisoformat):
            found.add("BAD_TYPE")
    if source in TIMESTAMPS and not _parses(record["updated_at"], parse_timestamp):
        found.add("BAD_TYPE")

    for column, allowed in ENUMS.get(source, {}).items():
        if record[column] not in allowed:
            found.add("BAD_ENUM")

    if source == "exchange_rate" and number(record["rate_to_usd"]) <= 0:
        found.add("OUT_OF_RANGE")
    if source == "invoice_payment" and number(record["amount"]) <= 0:
        found.add("OUT_OF_RANGE")
    if source == "supplier_invoice":
        if number(record["amount"]) <= 0 or number(record["tax_amount"]) < 0:
            found.add("OUT_OF_RANGE")
        dates = (record["invoice_date"], record["due_date"])
        if all(_parses(d, date.fromisoformat) for d in dates) and dates[1] < dates[0]:
            found.add("RULE_VIOLATION")
    if source == "purchase_order":
        for line in record["lines"]:
            quantity, price, amount = (
                number(line[c]) for c in ("quantity", "unit_price", "line_amount")
            )
            if quantity <= 0 or price <= 0:
                found.add("OUT_OF_RANGE")
            if abs(quantity * price - amount) > Decimal("0.01"):
                found.add("RULE_VIOLATION")
            if line["spend_category_id"] not in known["spend_category"]:
                found.add("UNKNOWN_FK")

    for column, target in FOREIGN_KEYS.get(source, {}).items():
        value = record[column]
        if value is None:  # a missing value is NULL_KEY (or allowed), not a broken reference
            continue
        if value not in known[target]:
            found.add("UNKNOWN_FK")
    return found
