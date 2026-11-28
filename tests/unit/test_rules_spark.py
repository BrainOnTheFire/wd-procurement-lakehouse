"""The generated SQL, evaluated by a local Spark session on a few rows.

Skipped when Java is not available; CI installs it. The bronze rows are built in SQL, and the
foreign key join of pipeline/silver.py is written in SQL too: streaming tables and
expectations exist only in the pipeline.
"""

import os
import shutil
from pathlib import Path

import pytest

from procurement.config import SourceConfig, load_sources
from procurement.pipeline.columns import (
    exploded_line_expressions,
    fk_flag_expression,
    line_flag_expressions,
    line_reference_aliases,
    line_reference_lookup,
    quarantine_expressions,
    reference_alias,
    reference_lookup,
    validation_expressions,
)
from procurement.rules import (
    build_checks,
    expectations,
    fk_flag_column,
    quarantine_filter,
    reason_code_expression,
    reason_detail_expression,
)

pytestmark = [
    pytest.mark.spark,
    pytest.mark.skipif(
        not (os.environ.get("JAVA_HOME") or shutil.which("java")), reason="Java is not available"
    ),
]

CONFIG = load_sources(Path(__file__).parents[2] / "conf" / "sources.yml")


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[1]")
        .appName("test_rules")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        # Databricks serverless runs in ANSI mode: a plain cast would fail, not give NULL.
        .config("spark.sql.ansi.enabled", "true")
        .getOrCreate()
    )
    yield session
    session.stop()


def literal(value: str | tuple | None, data_type=None) -> str:
    """A bronze value in SQL. A tuple gives the fields of a STRUCT, in schema order."""
    if isinstance(value, list):
        items = ", ".join(literal(item, data_type.element) for item in value)
        return f"array({items})"
    if isinstance(value, tuple):
        fields = ", ".join(
            f"'{field.name}', {literal(item)}"
            for field, item in zip(data_type.fields, value, strict=True)
        )
        return f"named_struct({fields})"
    if value is None:  # a missing line is a NULL STRUCT, whose type array() finds itself
        is_struct = data_type is not None and data_type.name == "STRUCT"
        return "NULL" if is_struct else "CAST(NULL AS STRING)"
    return f"'{value}'"


def split(spark, source: SourceConfig, rows: dict, referenced: dict | None = None):
    """Run the quality split. `rows` maps a row id to its values in bronze column order.

    `referenced` gives the known keys of each foreign key to another source, also of the
    lines (by line column). A reference of the source to itself is looked up in `rows`, as the
    pipeline does in bronze.

    Returns (ids in clean, {id: quarantine row}, the validation DataFrame).
    """
    names = [field.name for field in source.fields]
    values = ", ".join(
        "("
        + ", ".join(
            [
                *(
                    literal(value, field.type)
                    for value, field in zip(row, source.fields, strict=True)
                ),
                literal(row_id),  # _source_file doubles as the row id
                "current_timestamp()",
                "current_timestamp()",
                literal(None),
            ]
        )
        + ")"
        for row_id, row in rows.items()
    )
    columns = ", ".join(
        [*names, "_source_file", "_file_modification_time", "_ingested_at", "_rescued_data"]
    )
    bronze = spark.sql(f"SELECT * FROM VALUES {values} AS bronze({columns})")
    view = bronze.selectExpr(*validation_expressions(source))
    for column, target in source.foreign_keys.items():
        alias = reference_alias(column)
        if target == source.name:
            _, key_expression = reference_lookup(source, column, CONFIG, "unused")
            keys = bronze.selectExpr(key_expression).distinct()
        else:
            known = ", ".join(f"({literal(key)})" for key in referenced[column])
            keys = spark.sql(f"SELECT * FROM VALUES {known} AS ref({alias})")
        keys.createOrReplaceTempView("known_keys")
        view.createOrReplaceTempView("rows_to_check")
        view = spark.sql(
            f"SELECT * FROM rows_to_check LEFT JOIN known_keys ON `{column}` = {alias}"
        )
        view = view.selectExpr(
            "*", f"{fk_flag_expression(column)} AS {fk_flag_column(column)}"
        ).drop(alias)
    if source.lines:
        for column in source.lines.foreign_keys:
            _, aggregate, _ = line_reference_lookup(source, column, CONFIG, "unused")
            # The aggregate of the pipeline, over the referenced table's key column.
            key = CONFIG[source.lines.foreign_keys[column]].keys[0]
            known = referenced[column]
            values_of_key = ", ".join(f"({literal(value)})" for value in known) or "(NULL)"
            table = f"SELECT * FROM VALUES {values_of_key} AS ref({key})"
            if not known:
                table += " WHERE false"
            view = view.crossJoin(spark.sql(table).selectExpr(aggregate))
        view = view.selectExpr("*", *line_flag_expressions(source))
        for alias in line_reference_aliases(source):
            view = view.drop(alias)

    checks = build_checks(source)
    # What expect_all_or_drop keeps: the rows for which every expectation is true.
    clean = view
    for predicate in expectations(checks).values():
        clean = clean.where(predicate)
    quarantine = view.where(quarantine_filter(checks)).selectExpr(
        *quarantine_expressions(reason_code_expression(checks), reason_detail_expression(checks))
    )
    clean_ids = {row["_source_file"] for row in clean.collect()}
    quarantined = {row["_source_file"]: row for row in quarantine.collect()}

    # Every row is on exactly one side.
    assert not clean_ids & set(quarantined)
    assert clean_ids | set(quarantined) == set(rows)
    return clean_ids, quarantined, view


def reasons(quarantined: dict) -> dict:
    return {row_id: (r["reason_code"], r["reason_detail"]) for row_id, r in quarantined.items()}


def test_exchange_rate_split(spark):
    # rate_date, currency_code, rate_to_usd
    rows = {
        "good": ("2026-01-01", "EUR", "1.08"),
        "null_key": ("2026-01-01", None, "1.08"),
        "blank_key": ("2026-01-01", "  ", "1.08"),
        "bad_date": ("2026-13-45", "EUR", "1.08"),
        "bad_number": ("2026-01-01", "EUR", "abc"),
        "no_rate": ("2026-01-01", "EUR", None),
        "negative": ("2026-01-01", "EUR", "-1.08"),
        "unknown_currency": ("2026-01-01", "XXX", "1.08"),
        "two_defects": ("2026-13-45", None, "-1"),
    }

    clean, quarantined, _ = split(
        spark, CONFIG["exchange_rate"], rows, {"currency_code": ["EUR", "USD"]}
    )

    out_of_range = "OUT_OF_RANGE (rate_to_usd > 0)"
    assert clean == {"good"}
    assert reasons(quarantined) == {
        "null_key": ("NULL_KEY", "NULL_KEY:currency_code"),
        "blank_key": ("NULL_KEY", "NULL_KEY:currency_code"),
        # One bad value gives one reason: no NULL_REQUIRED and no range failure on top.
        "bad_date": ("BAD_TYPE", "BAD_TYPE:rate_date"),
        "bad_number": ("BAD_TYPE", "BAD_TYPE:rate_to_usd"),
        "no_rate": ("NULL_REQUIRED", "NULL_REQUIRED:rate_to_usd"),
        "negative": ("OUT_OF_RANGE", out_of_range),
        "unknown_currency": ("UNKNOWN_FK", "UNKNOWN_FK:currency_code"),
        "two_defects": (
            "NULL_KEY",
            f"NULL_KEY:currency_code; BAD_TYPE:rate_date; {out_of_range}",
        ),
    }


def test_quarantine_keeps_the_values_as_received(spark):
    rows = {"bad": ("2026-13-45", " EUR ", "abc")}

    _, quarantined, _ = split(spark, CONFIG["exchange_rate"], rows, {"currency_code": ["EUR"]})

    row = quarantined["bad"]
    assert (row["rate_date"], row["currency_code"], row["rate_to_usd"]) == rows["bad"]


def test_optional_columns_and_cross_column_rule(spark):
    # payment_terms_code, description, due_days, discount_pct, discount_days
    rows = {
        "no_discount": ("NET15", "Net 15", "15", None, None),
        "discount": ("NET30", "Net 30", "30", "2.00", "10"),
        "days_missing": ("NET45", "Net 45", "45", "2.00", None),
        "bad_optional": ("NET60", "Net 60", "60", "two", None),
        "negative_days": ("EOM", "End of month", "-1", None, None),
    }

    clean, quarantined, view = split(spark, CONFIG["payment_terms"], rows)

    rule = "RULE_VIOLATION (discount_pct IS NULL OR discount_days IS NOT NULL)"
    assert clean == {"no_discount", "discount"}
    assert reasons(quarantined) == {
        "days_missing": ("RULE_VIOLATION", rule),
        "bad_optional": ("BAD_TYPE", "BAD_TYPE:discount_pct"),
        "negative_days": ("OUT_OF_RANGE", "OUT_OF_RANGE (due_days >= 0)"),
    }
    types = dict(view.dtypes)
    assert (types["due_days"], types["discount_pct"]) == ("int", "decimal(5,2)")


TIME = "2026-01-01T10:00:00Z"


def test_location_split_flattens_the_address(spark):
    # location_id, location_name, country_code, city, region, address, is_active, updated_at
    def location(region="EMEA", address=("Rua Exemplo 10", "1000-001"), updated_at=TIME):
        return ("LOC-0001", "Lisbon Hub", "PT", "Lisbon", region, address, "true", updated_at)

    rows = {
        "good": location(),
        "bad_region": location(region="MARS"),
        "no_postal_code": location(address=("Rua Exemplo 10", None)),
        "bad_time": location(updated_at="2026-13-45T00:00:00Z"),
    }

    clean, quarantined, view = split(spark, CONFIG["location"], rows)

    assert clean == {"good"}
    assert reasons(quarantined) == {
        "bad_region": ("BAD_ENUM", "BAD_ENUM (region IN ('NA','EMEA','APAC','LATAM'))"),
        "no_postal_code": ("NULL_REQUIRED", "NULL_REQUIRED:postal_code"),
        "bad_time": ("BAD_TYPE", "BAD_TYPE:updated_at"),
    }
    types = dict(view.dtypes)
    assert (types["is_active"], types["updated_at"]) == ("boolean", "timestamp")
    assert quarantined["no_postal_code"]["address_line1"] == "Rua Exemplo 10"


def test_a_category_parent_must_be_a_key_that_bronze_has_received(spark):
    # category_id, category_name, parent_category_id, level, is_active, updated_at
    def category(category_id, parent, level="2"):
        return (category_id, "Name", parent, level, "true", TIME)

    rows = {
        # The child comes before its parent: the whole batch counts.
        "child": category("CAT-002", "CAT-001"),
        "root": category("CAT-001", None, level="1"),
        "blank_parent": category("CAT-003", "  ", level="1"),
        "orphan": category("CAT-004", "CAT-999"),
        # A documented limit: the parent key counts although its own row is quarantined.
        "bad_parent": category("CAT-005", None, level="9"),
        "child_of_bad_parent": category("CAT-006", "CAT-005"),
    }

    clean, quarantined, _ = split(spark, CONFIG["spend_category"], rows)

    assert clean == {"child", "root", "blank_parent", "child_of_bad_parent"}
    assert reasons(quarantined) == {
        "orphan": ("UNKNOWN_FK", "UNKNOWN_FK:parent_category_id"),
        "bad_parent": ("OUT_OF_RANGE", "OUT_OF_RANGE (level BETWEEN 1 AND 3)"),
    }


def test_cost_center_split_checks_its_parent_and_location(spark):
    # cost_center_id, cost_center_name, parent_cost_center_id, owner, location_id, is_active,
    # updated_at
    def cost_center(cost_center_id, parent=None, location="LOC-0001", email="a@corp.example"):
        return (cost_center_id, "Name", parent, ("Owner", email), location, "true", TIME)

    rows = {
        "root": cost_center("CC-100"),
        "child": cost_center("CC-101", parent="CC-100"),
        "unknown_parent": cost_center("CC-102", parent="CC-999"),
        "unknown_location": cost_center("CC-103", location="LOC-9999"),
        "no_email": cost_center("CC-104", email=None),
    }

    clean, quarantined, _ = split(spark, CONFIG["cost_center"], rows, {"location_id": ["LOC-0001"]})

    assert clean == {"root", "child"}
    assert reasons(quarantined) == {
        "unknown_parent": ("UNKNOWN_FK", "UNKNOWN_FK:parent_cost_center_id"),
        "unknown_location": ("UNKNOWN_FK", "UNKNOWN_FK:location_id"),
        "no_email": ("NULL_REQUIRED", "NULL_REQUIRED:owner_email"),
    }


def test_supplier_split_checks_status_and_three_references(spark):
    def supplier(status="ACTIVE", category="CAT-001", terms="NET30", currency="EUR"):
        address = ("SUP-00001", "Name", "XX-0000001", "DE", "City", "Street 1")
        return (*address, category, terms, currency, status, "ap@name.example", TIME)

    rows = {
        "good": supplier(),
        "bad_status": supplier(status="ACTIV"),
        "unknown_all": supplier(category="CAT-999", terms="NET99", currency="XXX"),
    }
    known = {
        "spend_category_id": ["CAT-001"],
        "payment_terms_code": ["NET30"],
        "default_currency_code": ["EUR"],
    }

    clean, quarantined, _ = split(spark, CONFIG["supplier"], rows, known)

    assert clean == {"good"}
    assert reasons(quarantined) == {
        "bad_status": ("BAD_ENUM", "BAD_ENUM (status IN ('ACTIVE','ON_HOLD','INACTIVE'))"),
        "unknown_all": (
            "UNKNOWN_FK",
            "UNKNOWN_FK:spend_category_id; UNKNOWN_FK:payment_terms_code; "
            "UNKNOWN_FK:default_currency_code",
        ),
    }


def test_supplier_invoice_split_reads_the_xml_names(spark):
    # InvoiceId, PoId, SupplierId, InvoiceDate, DueDate, Currency, Amount, TaxAmount, Status,
    # UpdatedAt
    def invoice(
        po="PO-0000001",
        supplier="SUP-00001",
        invoice_date="2026-01-10",
        due="2026-02-09",
        amount="370.00",
        tax="0.00",
        status="APPROVED",
    ):
        values = ("INV-0000001", po, supplier, invoice_date, due, "EUR", amount, tax, status)
        return (*values, TIME)

    rows = {
        "good": invoice(),
        "non_po": invoice(po=None),
        "due_same_day": invoice(due="2026-01-10"),
        "bad_date": invoice(invoice_date="2026-13-45"),
        "bad_status": invoice(status="APPROVD"),
        "negative_amount": invoice(amount="-370.00"),
        "negative_tax": invoice(tax="-0.01"),
        "due_before_invoice": invoice(due="2026-01-09"),
        "unknown_supplier": invoice(supplier="SUP-99999"),
    }
    known = {"po_id": ["PO-0000001"], "supplier_id": ["SUP-00001"], "currency_code": ["EUR"]}

    clean, quarantined, view = split(spark, CONFIG["supplier_invoice"], rows, known)

    out_of_range = ("OUT_OF_RANGE", "OUT_OF_RANGE (amount > 0 AND tax_amount >= 0)")
    assert clean == {"good", "non_po", "due_same_day"}
    assert reasons(quarantined) == {
        "bad_date": ("BAD_TYPE", "BAD_TYPE:invoice_date"),
        "bad_status": (
            "BAD_ENUM",
            "BAD_ENUM (status IN ('RECEIVED','APPROVED','PAID','DISPUTED','VOID'))",
        ),
        "negative_amount": out_of_range,
        "negative_tax": out_of_range,
        "due_before_invoice": ("RULE_VIOLATION", "RULE_VIOLATION (due_date >= invoice_date)"),
        "unknown_supplier": ("UNKNOWN_FK", "UNKNOWN_FK:supplier_id"),
    }
    types = dict(view.dtypes)
    assert (types["due_date"], types["tax_amount"]) == ("date", "decimal(18,2)")
    assert quarantined["bad_date"]["invoice_date"] == "2026-13-45"


# line_no, spend_category_id, item_description, quantity, unit_price, line_amount. The JSON
# reader gives numbers to STRING fields as their text, "200.0" for 200.0.
def po_line(
    line_no="1",
    category="CAT-001",
    description="Bearings",
    quantity="200.0",
    price="1.85",
    amount="370.0",
):
    return (line_no, category, description, quantity, price, amount)


def purchase_order(
    lines=None,
    po_id="PO-0000001",
    supplier="SUP-00001",
    order_date="2026-01-01",
    status="APPROVED",
):
    # po_id, supplier_id, cost_center_id, order_date, currency_code, status, buyer_name,
    # updated_at, lines
    lines = [po_line()] if lines is None else lines
    header = (po_id, supplier, "CC-100", order_date, "EUR", status, "J. Doe", TIME)
    return (*header, lines)


PO_REFERENCES = {
    "supplier_id": ["SUP-00001"],
    "cost_center_id": ["CC-100"],
    "currency_code": ["EUR"],
    "spend_category_id": ["CAT-001", "CAT-002"],
}


def explode_lines(spark, clean_ids, view):
    """The line view of the pipeline, over the rows that passed."""
    explode, flatten = exploded_line_expressions(CONFIG["purchase_order"])
    clean = view.where(view["_source_file"].isin(sorted(clean_ids)))
    return clean.selectExpr(*explode).selectExpr(*flatten)


def test_one_bad_line_quarantines_the_whole_purchase_order(spark):
    bad_lines = [po_line("1"), po_line("2", quantity="-1", amount="-1.85"), po_line("3")]
    rows = {
        "good": purchase_order([po_line("1"), po_line("2", category="CAT-002")]),
        "one_bad_line": purchase_order(bad_lines, po_id="PO-0000002"),
    }

    clean, quarantined, view = split(spark, CONFIG["purchase_order"], rows, PO_REFERENCES)

    assert clean == {"good"}
    assert quarantined["one_bad_line"]["reason_code"] == "OUT_OF_RANGE"
    # One quarantine row for the PO, with all of its lines as received.
    assert [tuple(line) for line in quarantined["one_bad_line"]["lines"]] == bad_lines
    lines = explode_lines(spark, clean, view).collect()
    assert [(line["po_id"], line["line_no"]) for line in lines] == [
        ("PO-0000001", 1),
        ("PO-0000001", 2),
    ]
    assert lines[0].asDict().keys() == {
        "po_id",
        "line_no",
        "spend_category_id",
        "item_description",
        "quantity",
        "unit_price",
        "line_amount",
        "updated_at",
        "_source_file",
        "_ingested_at",
    }


def test_each_line_defect_has_its_reason(spark):
    second = {
        "null_line_no": po_line(None),
        "bad_quantity": po_line("2", quantity="many"),
        "bad_line_no": po_line("two"),
        "blank_description": po_line("2", description="  "),
        "no_amount": po_line("2", amount=None),
        "repeated_line_no": po_line("1"),
        "negative_price": po_line("2", price="-1.85", amount="-370.00"),
        "zero_quantity": po_line("2", quantity="0", amount="0"),
        "mismatch": po_line("2", amount="470.00"),
        "unknown_category": po_line("2", category="CAT-999"),
    }
    rows = {row_id: purchase_order([po_line("1"), line]) for row_id, line in second.items()}

    clean, quarantined, _ = split(spark, CONFIG["purchase_order"], rows, PO_REFERENCES)

    out_of_range = (
        "OUT_OF_RANGE",
        "OUT_OF_RANGE (lines: line.quantity > 0 AND line.unit_price > 0)",
    )
    assert clean == set()
    assert reasons(quarantined) == {
        "null_line_no": ("NULL_KEY", "NULL_KEY:lines.line_no"),
        "bad_quantity": ("BAD_TYPE", "BAD_TYPE:lines.quantity"),
        "bad_line_no": ("BAD_TYPE", "BAD_TYPE:lines.line_no"),
        "blank_description": ("NULL_REQUIRED", "NULL_REQUIRED:lines.item_description"),
        "no_amount": ("NULL_REQUIRED", "NULL_REQUIRED:lines.line_amount"),
        "repeated_line_no": (
            "RULE_VIOLATION",
            "RULE_VIOLATION (lines: line_no is unique)",
        ),
        "negative_price": out_of_range,
        "zero_quantity": out_of_range,
        "mismatch": (
            "RULE_VIOLATION",
            "RULE_VIOLATION (lines: abs(line.line_amount - line.quantity * line.unit_price) "
            "<= 0.01)",
        ),
        "unknown_category": ("UNKNOWN_FK", "UNKNOWN_FK:lines.spend_category_id"),
    }


def test_the_line_amount_may_differ_by_one_cent(spark):
    rows = {
        "cent_above": purchase_order([po_line(amount="370.01")]),
        "cent_below": purchase_order([po_line(amount="369.99")]),
        "two_cents": purchase_order([po_line(amount="370.02")]),
    }

    clean, _, _ = split(spark, CONFIG["purchase_order"], rows, PO_REFERENCES)

    assert clean == {"cent_above", "cent_below"}


def test_header_defects_order_date_and_empty_lines(spark):
    rows = {
        "same_day": purchase_order(order_date="2026-01-01"),
        "future_order": purchase_order(order_date="2026-01-02"),
        "bad_date": purchase_order(order_date="2026-13-45"),
        "bad_status": purchase_order(status="APPROVD"),
        "unknown_supplier": purchase_order(supplier="SUP-99999"),
        "no_lines": purchase_order(lines=[]),
        "null_line": purchase_order(lines=[po_line(), None]),
        # The header comes first within a group, whatever the lines have.
        "both": purchase_order([po_line(quantity="-1", amount="-1.85")], status="APPROVD"),
    }

    clean, quarantined, _ = split(spark, CONFIG["purchase_order"], rows, PO_REFERENCES)

    codes = {row_id: row["reason_code"] for row_id, row in quarantined.items()}
    assert clean == {"same_day"}
    assert codes == {
        "future_order": "RULE_VIOLATION",
        "bad_date": "BAD_TYPE",
        "bad_status": "BAD_ENUM",
        "unknown_supplier": "UNKNOWN_FK",
        "no_lines": "NULL_REQUIRED",
        "null_line": "NULL_KEY",
        "both": "BAD_ENUM",
    }
    assert quarantined["no_lines"]["reason_detail"] == "NULL_REQUIRED:lines"
    assert quarantined["both"]["reason_detail"].split("; ")[1].startswith("OUT_OF_RANGE (lines:")


def test_total_amount_is_the_sum_of_the_lines(spark):
    lines = [po_line("1"), po_line("2", quantity="3", price="0.10", amount="0.30")]

    _, _, view = split(
        spark, CONFIG["purchase_order"], {"po": purchase_order(lines)}, PO_REFERENCES
    )

    (row,) = view.select("total_amount", "lines").collect()
    assert str(row["total_amount"]) == "370.30"
    assert dict(view.dtypes)["total_amount"] == "decimal(18,2)"
    assert [line["line_no"] for line in row["lines"]] == [1, 2]


def test_an_empty_category_table_quarantines_orders_and_loses_none(spark):
    """collect_set without GROUP BY still gives one row, so the cross join drops nothing."""
    rows = {"first": purchase_order(), "second": purchase_order(po_id="PO-0000002")}

    clean, quarantined, view = split(
        spark, CONFIG["purchase_order"], rows, PO_REFERENCES | {"spend_category_id": []}
    )

    assert clean == set()
    assert view.count() == 2
    assert reasons(quarantined) == {
        row_id: ("UNKNOWN_FK", "UNKNOWN_FK:lines.spend_category_id") for row_id in rows
    }


def test_an_invoice_of_a_rejected_purchase_order_is_rejected_too(spark):
    """po_id is checked against silver purchase_order, which a rejected PO never reaches."""
    orders = {
        "PO-0000001": purchase_order(po_id="PO-0000001"),
        "PO-0000002": purchase_order(
            [po_line("1"), po_line("2", amount="999.00")], po_id="PO-0000002"
        ),
    }
    accepted, _, _ = split(spark, CONFIG["purchase_order"], orders, PO_REFERENCES)
    assert accepted == {"PO-0000001"}

    def invoice(po_id):
        header = ("INV-0000001", po_id, "SUP-00001", "2026-01-10", "2026-02-09")
        return (*header, "EUR", "370.00", "0.00", "APPROVED", TIME)

    rows = {"of_accepted_po": invoice("PO-0000001"), "of_rejected_po": invoice("PO-0000002")}
    known = {
        "po_id": sorted(accepted),  # the keys that silver purchase_order has
        "supplier_id": ["SUP-00001"],
        "currency_code": ["EUR"],
    }

    clean, quarantined, _ = split(spark, CONFIG["supplier_invoice"], rows, known)

    assert clean == {"of_accepted_po"}
    assert reasons(quarantined) == {"of_rejected_po": ("UNKNOWN_FK", "UNKNOWN_FK:po_id")}


def test_a_column_missing_from_the_file_fails_every_row(spark):
    """What stage 8 relies on to reject a file: bronze reads the absent column as NULL."""
    rows = {
        "first": (None, "Net 15", "15", None, None),
        "second": (None, "Net 30", "x", None, None),  # a second defect does not hide it
    }

    _, quarantined, _ = split(spark, CONFIG["payment_terms"], rows)

    assert all(
        "NULL_KEY:payment_terms_code" in row["reason_detail"].split("; ")
        for row in quarantined.values()
    )
