"""The queries of the gold marts, run by a local Spark session on a few hand-written rows.

Skipped when Java is not available; CI installs it. Every table is a temporary view, and the
schema is removed from the queries before they run: a schema of its own would need a catalog
on disk. The SCD-2 versions are written by hand: AUTO CDC exists only in the pipeline.

fct_spend runs the query of fct_spend.sql itself, with the ${...} parameters replaced as the
pipeline does, and its expectations are the CONSTRAINTs of that file.
"""

import re
from datetime import date
from decimal import Decimal

import pytest
from pipeline import sql_mv  # tests/unit/pipeline/sql_mv.py

from procurement.ops.merge import sql_literal
from procurement.pipeline import marts

pytestmark = pytest.mark.spark  # skipped without Java (tests/unit/conftest.py)

SILVER, GOLD = "test_silver", "test_gold"

# The SQL source of fct_spend, and the pipeline configuration its parameters are replaced with.
FCT_SPEND = sql_mv.read()
CONFIGURATION = {"procurement.silver_schema": SILVER, "procurement.gold_schema": GOLD}

VERSION = {"__START_AT": "TIMESTAMP", "__END_AT": "TIMESTAMP"}

# Only the columns that the marts read.
TABLES = {
    "supplier": {
        "supplier_id": "STRING",
        "supplier_name": "STRING",
        "country_code": "STRING",
        "spend_category_id": "STRING",
        "payment_terms_code": "STRING",
        **VERSION,
    },
    "cost_center": {"cost_center_id": "STRING", "cost_center_name": "STRING", **VERSION},
    "spend_category": {
        "category_id": "STRING",
        "category_name": "STRING",
        "parent_category_id": "STRING",
        "level": "INT",
        **VERSION,
    },
    "payment_terms": {"payment_terms_code": "STRING", "due_days": "INT"},
    "exchange_rate": {
        "rate_date": "DATE",
        "currency_code": "STRING",
        "rate_to_usd": "DECIMAL(18,8)",
    },
    "purchase_order": {
        "po_id": "STRING",
        "cost_center_id": "STRING",
        "order_date": "DATE",
        "currency_code": "STRING",
        "status": "STRING",
    },
    "purchase_order_line": {
        "po_id": "STRING",
        "line_no": "INT",
        "spend_category_id": "STRING",
        "line_amount": "DECIMAL(18,2)",
    },
    "supplier_invoice": {
        "invoice_id": "STRING",
        "po_id": "STRING",
        "supplier_id": "STRING",
        "invoice_date": "DATE",
        "due_date": "DATE",
        "currency_code": "STRING",
        "amount": "DECIMAL(18,2)",
        "tax_amount": "DECIMAL(18,2)",
        "status": "STRING",
    },
    "invoice_payment": {
        "payment_id": "STRING",
        "invoice_id": "STRING",
        "payment_date": "DATE",
        "amount": "DECIMAL(18,2)",
        "currency_code": "STRING",
    },
}

DAY0 = "2024-03-01T09:00:00Z"
CHANGE = "2026-01-02T21:48:56Z"  # late in the day, after the midnight of an invoice date


def supplier(terms="NET15", start=DAY0, end=None, **values):
    row = {
        "supplier_id": "SUP-1",
        "supplier_name": "Name",
        "country_code": "DE",
        "spend_category_id": "CAT-3",
        "payment_terms_code": terms,
        "__START_AT": start,
        "__END_AT": end,
    }
    return row | values


def cost_center(name="Old name", start=DAY0, end=None, cost_center_id="CC-1"):
    return {
        "cost_center_id": cost_center_id,
        "cost_center_name": name,
        "__START_AT": start,
        "__END_AT": end,
    }


def category(category_id, parent=None, level=1, name=None, start=DAY0, end=None):
    return {
        "category_id": category_id,
        "category_name": name or f"{category_id} name",
        "parent_category_id": parent,
        "level": level,
        "__START_AT": start,
        "__END_AT": end,
    }


# CAT-1 > CAT-2 > CAT-3, and CAT-4 as a second top category.
CATEGORIES = [
    category("CAT-1"),
    category("CAT-2", "CAT-1", 2),
    category("CAT-3", "CAT-2", 3),
    category("CAT-4"),
]


def rate(day, value="1.00000000", currency="EUR"):
    return {"rate_date": day, "currency_code": currency, "rate_to_usd": value}


def invoice(invoice_id="INV-1", day="2026-01-10", **values):
    row = {
        "invoice_id": invoice_id,
        "po_id": None,
        "supplier_id": "SUP-1",
        "invoice_date": day,
        "due_date": day,
        "currency_code": "EUR",
        "amount": "100.00",
        "tax_amount": "10.00",
        "status": "APPROVED",
    }
    return row | values


def order(po_id="PO-1", day="2026-01-05", cost_center_id="CC-1", status="APPROVED"):
    return {
        "po_id": po_id,
        "cost_center_id": cost_center_id,
        "order_date": day,
        "currency_code": "EUR",
        "status": status,
    }


def line(po_id="PO-1", line_no=1, category_id="CAT-3", amount="100.00"):
    return {
        "po_id": po_id,
        "line_no": line_no,
        "spend_category_id": category_id,
        "line_amount": amount,
    }


def payment(payment_id="PAY-1", day="2026-01-20", amount="110.00", **values):
    row = {
        "payment_id": payment_id,
        "invoice_id": "INV-1",
        "payment_date": day,
        "amount": amount,
        "currency_code": "EUR",
    }
    return row | values


TERMS = [
    {"payment_terms_code": "NET15", "due_days": 15},
    {"payment_terms_code": "NET30", "due_days": 30},
]


def _table_query(columns: dict, rows: list[dict]) -> str:
    # An empty table is one row of NULLs that is filtered out.
    data = rows or [dict.fromkeys(columns)]
    for row in data:
        assert row.keys() == columns.keys()
    values = ", ".join(
        "(" + ", ".join(sql_literal(row[name]) for name in columns) + ")" for row in data
    )
    casts = ", ".join(f"CAST(`{name}` AS {kind}) AS `{name}`" for name, kind in columns.items())
    names = ", ".join(f"`{name}`" for name in columns)
    query = f"SELECT {casts} FROM VALUES {values} AS t({names})"
    return query if rows else f"{query} WHERE false"


def local(query: str) -> str:
    """`query` over the temporary views. A table in the wrong schema keeps it, and fails."""
    for table in TABLES:
        query = re.sub(rf"\b{SILVER}\.{table}\b", table, query)
    return re.sub(rf"\b{GOLD}\.fct_spend\b", "fct_spend", query)


class Marts:
    """Runs the queries in the order of the pipeline, over the given silver rows."""

    def __init__(self, spark):
        self.spark = spark

    def load(self, **tables):
        assert tables.keys() <= TABLES.keys()
        defaults = {"payment_terms": TERMS, "spend_category": CATEGORIES}
        for name, columns in TABLES.items():
            rows = tables.get(name, defaults.get(name, []))
            self.spark.sql(_table_query(columns, rows)).createOrReplaceTempView(name)
        # fct_spend.sql cross joins the guard, as in the pipeline.
        guard = self.spark.sql(marts.TIME_ZONE_GUARD_QUERY)
        guard.createOrReplaceTempView(marts.TIME_ZONE_GUARD_VIEW)
        fct = self.spark.sql(local(sql_mv.substitute(FCT_SPEND.query, CONFIGURATION)))
        fct.createOrReplaceTempView("fct_spend")
        checks = self.spark.sql(local(marts.invoice_payment_checks_query(SILVER)))
        checks.createOrReplaceTempView(marts.PAYMENT_CHECKS_VIEW)
        return self

    def fct_spend(self):
        return self.spark.table("fct_spend")

    def invoices(self) -> dict:
        """fct_spend by invoice_id. Fails if a join repeated an invoice."""
        rows = self.fct_spend().drop("supplier_version_start", "cost_center_version_start")
        collected = rows.collect()
        by_id = {row["invoice_id"]: row for row in collected}
        assert len(by_id) == len(collected)
        assert len(by_id) == self.spark.table("supplier_invoice").count()
        return by_id

    def payment_checks(self):
        return self.spark.table(marts.PAYMENT_CHECKS_VIEW)

    def performance(self):
        return self.spark.sql(local(marts.supplier_payment_performance_query(SILVER, GOLD)))

    def by_category(self):
        return self.spark.sql(local(marts.spend_by_category_month_query(SILVER, GOLD)))


@pytest.fixture
def run(spark):
    return Marts(spark).load


def failed(rows, expectations: dict, key: str) -> dict:
    """{expectation: keys of the rows that break it}. A predicate must never be NULL."""
    result = {}
    for name, predicate in expectations.items():
        assert rows.where(f"({predicate}) IS NULL").count() == 0, name
        broken = sorted(row[key] for row in rows.where(f"NOT ({predicate})").collect())
        if broken:
            result[name] = broken
    return result


# Time zone guard


@pytest.mark.parametrize(("time_zone", "passes"), [("UTC", True), ("Etc/UTC", False)])
def test_the_guard_passes_only_if_the_time_zone_setting_is_applied(spark, time_zone, passes):
    # Etc/UTC is the default of serverless: the same clock, but not what the pipeline sets.
    spark.conf.set("spark.sql.session.timeZone", time_zone)
    try:
        rows = spark.sql(marts.TIME_ZONE_GUARD_QUERY)
        assert rows.where(marts.TIME_ZONE_CONDITION).count() == int(passes)
    finally:
        spark.conf.set("spark.sql.session.timeZone", marts.SESSION_TIME_ZONE)


# Point-in-time join


@pytest.mark.parametrize(
    ("invoice_date", "terms"),
    [
        ("2026-01-01", "NET15"),
        # The change applies to the documents of its day, although it happened at 21:48.
        ("2026-01-02", "NET30"),
        ("2026-01-03", "NET30"),
        ("2027-06-30", "NET30"),  # the open version
    ],
)
def test_the_supplier_version_is_chosen_by_the_day_of_the_invoice(run, invoice_date, terms):
    versions = [supplier("NET15", DAY0, CHANGE), supplier("NET30", CHANGE)]

    row = run(supplier=versions, supplier_invoice=[invoice(day=invoice_date)]).invoices()["INV-1"]

    assert row["payment_terms_code"] == terms


@pytest.mark.parametrize(
    ("day", "valid"),
    [
        ("2026-01-01", False),  # the day before to_date(__START_AT)
        ("2026-01-02", True),  # exactly to_date(__START_AT), although it starts at 21:48
        ("2026-01-04", True),
        ("2026-01-05", False),  # exactly to_date(__END_AT), although it ends at 08:00
    ],
)
def test_a_version_is_valid_from_its_start_day_up_to_not_including_its_end_day(run, day, valid):
    # One closed version and no other, so only the bounds of that version decide.
    start, end = CHANGE, "2026-01-05T08:00:00Z"

    row = run(
        supplier=[supplier("NET30", start, end)],
        cost_center=[cost_center("Name", start, end)],
        purchase_order=[order(day=day)],
        supplier_invoice=[invoice(day=day, po_id="PO-1")],
    ).invoices()["INV-1"]

    # The supplier as of the invoice date, the cost center as of the order date.
    assert (row["payment_terms_code"] == "NET30") is valid
    assert (row["cost_center_name"] == "Name") is valid


def test_a_version_that_starts_at_midnight_gives_one_row(run):
    midnight = "2026-01-02T00:00:00Z"
    tables = run(
        supplier=[supplier("NET15", DAY0, midnight), supplier("NET30", midnight)],
        supplier_invoice=[invoice("INV-1", "2026-01-01"), invoice("INV-2", "2026-01-02")],
    )

    terms = {key: row["payment_terms_code"] for key, row in tables.invoices().items()}

    assert terms == {"INV-1": "NET15", "INV-2": "NET30"}


def test_the_day_of_a_version_is_its_utc_day(run):
    late = "2026-01-02T23:30:00Z"  # already the next day east of UTC

    row = run(
        supplier=[supplier("NET15", DAY0, late), supplier("NET30", late)],
        supplier_invoice=[invoice(day="2026-01-02")],
    ).invoices()["INV-1"]

    assert row["payment_terms_code"] == "NET30"


def test_of_two_versions_of_one_day_the_later_one_wins(run):
    first, second = "2026-01-02T08:00:00Z", "2026-01-02T17:00:00Z"

    row = run(
        supplier=[
            supplier("NET15", DAY0, first, supplier_name="before"),
            supplier("NET30", first, second, supplier_name="morning"),
            supplier("NET30", second, supplier_name="evening"),
        ],
        supplier_invoice=[invoice(day="2026-01-02")],
    ).invoices()["INV-1"]

    assert row["supplier_name"] == "evening"


def test_an_early_version_from_a_late_record_covers_its_own_days(run):
    # The stale record of the generator: filed before the version that was already there.
    stale, first = "2024-02-28T08:00:00Z", DAY0

    tables = run(
        supplier=[supplier("NET30", stale, first), supplier("NET15", first)],
        supplier_invoice=[invoice("INV-1", "2024-02-29"), invoice("INV-2", "2024-03-01")],
    )

    terms = {key: row["payment_terms_code"] for key, row in tables.invoices().items()}
    assert terms == {"INV-1": "NET30", "INV-2": "NET15"}


def test_an_invoice_before_the_first_version_is_kept_and_reported(run):
    tables = run(
        supplier=[supplier()],
        supplier_invoice=[invoice(day="2024-02-29")],
        exchange_rate=[rate("2024-02-29")],
    )

    row = tables.invoices()["INV-1"]

    for column in (
        "supplier_name",
        "spend_category_id",
        "payment_terms_code",
        "payment_terms_due_days",
        "terms_due_date",
    ):
        assert row[column] is None, column
    assert row["amount_usd"] == Decimal("100.00")
    assert failed(tables.fct_spend(), FCT_SPEND.expectations, "invoice_id") == {
        "supplier_version_found": ["INV-1"]
    }


# fct_spend


def test_fct_spend_columns_and_types(run):
    tables = run()

    assert tables.fct_spend().dtypes == [
        ("invoice_id", "string"),
        ("po_id", "string"),
        ("supplier_id", "string"),
        ("invoice_date", "date"),
        ("invoice_month", "date"),
        ("due_date", "date"),
        ("status", "string"),
        ("currency_code", "string"),
        ("amount", "decimal(18,2)"),
        ("tax_amount", "decimal(18,2)"),
        ("supplier_name", "string"),
        ("supplier_country_code", "string"),
        ("spend_category_id", "string"),
        ("payment_terms_code", "string"),
        ("supplier_version_start", "timestamp"),
        ("payment_terms_due_days", "int"),
        ("terms_due_date", "date"),
        ("order_date", "date"),
        ("cost_center_id", "string"),
        ("cost_center_name", "string"),
        ("cost_center_version_start", "timestamp"),
        ("rate_to_usd", "decimal(18,8)"),
        ("amount_usd", "decimal(18,2)"),
        ("tax_amount_usd", "decimal(18,2)"),
    ]


def test_fct_spend_is_clustered_by_columns_of_its_own(run):
    columns = run().fct_spend().columns

    assert FCT_SPEND.cluster_by
    assert set(FCT_SPEND.cluster_by) <= set(columns)


def test_fct_spend_cannot_run_without_the_time_zone_guard(run, spark):
    run()
    spark.catalog.dropTempView(marts.TIME_ZONE_GUARD_VIEW)

    with pytest.raises(Exception, match=marts.TIME_ZONE_GUARD_VIEW):
        spark.sql(local(sql_mv.substitute(FCT_SPEND.query, CONFIGURATION))).collect()


def test_the_cost_center_is_as_of_the_order_date_and_the_supplier_as_of_the_invoice(run):
    tables = run(
        supplier=[supplier("NET15", DAY0, CHANGE), supplier("NET30", CHANGE)],
        cost_center=[cost_center("Old name", DAY0, CHANGE), cost_center("New name", CHANGE)],
        purchase_order=[order(day="2026-01-01")],
        supplier_invoice=[invoice(day="2026-01-10", po_id="PO-1")],
        exchange_rate=[rate("2026-01-10")],
    )

    row = tables.invoices()["INV-1"]

    assert (row["order_date"], row["cost_center_name"]) == (date(2026, 1, 1), "Old name")
    assert row["payment_terms_code"] == "NET30"
    assert row["terms_due_date"] == date(2026, 2, 9)  # invoice_date + 30 days
    assert row["invoice_month"] == date(2026, 1, 1)
    assert failed(tables.fct_spend(), FCT_SPEND.expectations, "invoice_id") == {}


def test_a_non_po_invoice_has_no_cost_center_and_breaks_nothing(run):
    tables = run(
        supplier=[supplier()],
        cost_center=[cost_center()],
        supplier_invoice=[invoice()],
        exchange_rate=[rate("2026-01-10")],
    )

    row = tables.invoices()["INV-1"]

    assert (row["po_id"], row["order_date"], row["cost_center_id"]) == (None, None, None)
    assert failed(tables.fct_spend(), FCT_SPEND.expectations, "invoice_id") == {}


def test_an_order_before_the_first_cost_center_version_is_reported(run):
    tables = run(
        supplier=[supplier()],
        cost_center=[cost_center()],
        purchase_order=[order(day="2024-02-29")],
        supplier_invoice=[invoice(po_id="PO-1")],
        exchange_rate=[rate("2026-01-10")],
    )

    row = tables.invoices()["INV-1"]

    assert (row["cost_center_id"], row["cost_center_name"]) == ("CC-1", None)
    assert failed(tables.fct_spend(), FCT_SPEND.expectations, "invoice_id") == {
        "cost_center_version_found": ["INV-1"]
    }


def test_usd_amounts_use_the_rate_of_the_invoice_date_and_round_half_up(run):
    tables = run(
        supplier=[supplier()],
        supplier_invoice=[invoice(amount="10.05", tax_amount="1.00")],
        exchange_rate=[
            rate("2026-01-10", "0.50000000"),
            rate("2026-01-11", "9.00000000"),
            rate("2026-01-10", "7.00000000", "GBP"),
        ],
    )

    row = tables.invoices()["INV-1"]

    assert row["rate_to_usd"] == Decimal("0.50000000")
    assert (row["amount_usd"], row["tax_amount_usd"]) == (Decimal("5.03"), Decimal("0.50"))


def test_a_missing_rate_keeps_the_invoice_without_usd_amounts(run):
    tables = run(supplier=[supplier()], supplier_invoice=[invoice()])

    row = tables.invoices()["INV-1"]

    assert (row["amount"], row["amount_usd"], row["tax_amount_usd"]) == (100, None, None)
    assert failed(tables.fct_spend(), FCT_SPEND.expectations, "invoice_id") == {
        "exchange_rate_found": ["INV-1"]
    }


# supplier_payment_performance


def performance_of(run, invoices, payments, **tables):
    """The single row of supplier_payment_performance."""
    days = {row["invoice_date"] for row in invoices}
    defaults = {"supplier": [supplier("NET15")], "exchange_rate": [rate(d, "2") for d in days]}
    marts_run = run(supplier_invoice=invoices, invoice_payment=payments, **(defaults | tables))
    (row,) = marts_run.performance().collect()
    return row


def test_performance_columns_and_types(run):
    assert run().performance().dtypes == [
        ("supplier_id", "string"),
        ("invoice_month", "date"),
        ("supplier_name", "string"),
        ("invoice_count", "bigint"),
        ("paid_invoice_count", "bigint"),
        ("avg_days_to_pay", "decimal(10,2)"),
        ("paid_on_time_count", "bigint"),
        ("paid_on_time_pct", "decimal(5,2)"),
        ("invoiced_amount_usd", "decimal(18,2)"),
        ("open_amount_usd", "decimal(18,2)"),
    ]


def test_an_unpaid_invoice_is_open_with_tax(run):
    row = performance_of(run, [invoice()], [])

    assert (row["invoice_count"], row["paid_invoice_count"], row["paid_on_time_count"]) == (1, 0, 0)
    assert (row["avg_days_to_pay"], row["paid_on_time_pct"]) == (None, None)
    assert (row["invoiced_amount_usd"], row["open_amount_usd"]) == (220, 220)


def test_a_partly_paid_invoice_is_not_paid(run):
    # PAID in the status column does not count: only the payments do.
    row = performance_of(run, [invoice(status="PAID")], [payment(amount="100.00")])

    assert (row["paid_invoice_count"], row["open_amount_usd"]) == (0, 20)


@pytest.mark.parametrize(
    ("paid_on", "days", "on_time"),
    [
        ("2026-01-24", 14, 1),
        ("2026-01-25", 15, 1),  # invoice_date + 15: the due date itself is on time
        ("2026-01-26", 16, 0),
    ],
)
def test_on_time_is_measured_by_the_payment_terms(run, paid_on, days, on_time):
    # A due_date that was moved later does not make a late payment on time.
    invoices = [invoice(day="2026-01-10", due_date="2026-03-01")]

    row = performance_of(run, invoices, [payment(day=paid_on)])

    assert (row["paid_invoice_count"], row["paid_on_time_count"]) == (1, on_time)
    assert (row["avg_days_to_pay"], row["paid_on_time_pct"]) == (days, 100 * on_time)
    assert row["open_amount_usd"] == 0


def test_the_last_payment_decides_when_the_invoice_was_paid(run):
    payments = [
        payment("PAY-1", "2026-01-12", "60.00"),
        payment("PAY-2", "2026-01-30", "50.00"),
    ]

    row = performance_of(run, [invoice()], payments)

    assert (row["paid_invoice_count"], row["paid_on_time_count"]) == (1, 0)
    assert row["avg_days_to_pay"] == 20


def test_the_terms_are_those_of_the_invoice_date(run):
    versions = [supplier("NET15", DAY0, CHANGE), supplier("NET30", CHANGE)]

    # 20 days after the invoice: late under NET15, although the supplier has NET30 now.
    row = performance_of(
        run, [invoice(day="2026-01-01")], [payment(day="2026-01-21")], supplier=versions
    )

    assert row["paid_on_time_count"] == 0


def test_month_aggregates_exclude_void_and_keep_disputed(run):
    invoices = [
        invoice("INV-1", "2026-01-10"),  # paid after 10 days, on time
        invoice("INV-2", "2026-01-10"),  # paid after 21 days, late
        invoice("INV-3", "2026-01-10"),  # paid after 12 days, on time
        invoice("INV-4", "2026-01-31", status="DISPUTED"),
        invoice("INV-5", "2026-01-10", status="VOID"),
    ]
    payments = [
        payment("PAY-1", "2026-01-20"),
        payment("PAY-2", "2026-01-31", invoice_id="INV-2"),
        payment("PAY-3", "2026-01-22", invoice_id="INV-3"),
    ]

    row = performance_of(run, invoices, payments)

    assert (row["invoice_count"], row["paid_invoice_count"], row["paid_on_time_count"]) == (4, 3, 2)
    assert row["avg_days_to_pay"] == Decimal("14.33")
    assert row["paid_on_time_pct"] == Decimal("66.67")
    assert (row["invoiced_amount_usd"], row["open_amount_usd"]) == (880, 220)


def test_one_row_per_supplier_and_month_with_the_current_name(run):
    versions = [
        supplier(start=DAY0, end=CHANGE, supplier_name="Old name"),
        supplier(start=CHANGE, supplier_name="New name"),
    ]
    tables = run(
        supplier=[*versions, supplier(supplier_id="SUP-2", supplier_name="Other")],
        supplier_invoice=[
            invoice("INV-1", "2025-12-31"),
            invoice("INV-2", "2026-01-01"),
            invoice("INV-3", "2026-01-31"),
            invoice("INV-4", "2026-01-31", supplier_id="SUP-2"),
        ],
    )

    rows = tables.performance().collect()

    assert sorted(
        (r["supplier_id"], r["invoice_month"], r["supplier_name"], r["invoice_count"]) for r in rows
    ) == [
        ("SUP-1", date(2025, 12, 1), "New name", 1),
        ("SUP-1", date(2026, 1, 1), "New name", 2),
        ("SUP-2", date(2026, 1, 1), "Other", 1),
    ]


def test_an_overpaid_invoice_has_nothing_open(run):
    invoices = [invoice("INV-1"), invoice("INV-2")]

    row = performance_of(run, invoices, [payment(amount="150.00")])

    # The surplus of INV-1 does not reduce what is open on INV-2.
    assert (row["paid_invoice_count"], row["open_amount_usd"]) == (1, 220)


def test_a_payment_before_the_invoice_date_counts_and_is_reported(run):
    invoices = [invoice()]
    payments = [payment(day="2026-01-09")]
    row = performance_of(run, invoices, payments)
    tables = run(supplier=[supplier()], supplier_invoice=invoices, invoice_payment=payments)

    assert (row["paid_invoice_count"], row["avg_days_to_pay"]) == (1, -1)
    assert failed(tables.payment_checks(), marts.PAYMENT_EXPECTATIONS, "payment_id") == {
        "paid_on_or_after_invoice_date": ["PAY-1"]
    }


def test_a_payment_in_another_currency_is_not_counted_and_is_reported(run):
    invoices = [invoice()]
    payments = [payment(currency_code="GBP")]
    row = performance_of(run, invoices, payments)
    tables = run(supplier=[supplier()], supplier_invoice=invoices, invoice_payment=payments)

    assert (row["paid_invoice_count"], row["open_amount_usd"]) == (0, 220)
    assert failed(tables.payment_checks(), marts.PAYMENT_EXPECTATIONS, "payment_id") == {
        "same_currency_as_invoice": ["PAY-1"]
    }


def test_a_payment_on_the_invoice_date_breaks_nothing(run):
    tables = run(
        supplier=[supplier()],
        supplier_invoice=[invoice()],
        invoice_payment=[payment(day="2026-01-10")],
    )

    assert failed(tables.payment_checks(), marts.PAYMENT_EXPECTATIONS, "payment_id") == {}


# spend_by_category_month


def spend(tables) -> dict:
    """{(month, category_id, cost_center_id): (committed, invoiced)}"""
    rows = tables.by_category().collect()
    result = {
        (str(r["month"]), r["category_id"], r["cost_center_id"]): (
            r["committed_amount_usd"],
            r["invoiced_amount_usd"],
        )
        for r in rows
    }
    assert len(result) == len(rows), "the grain is not unique"
    return result


def test_spend_by_category_columns_and_types(run):
    assert run().by_category().dtypes == [
        ("month", "date"),
        ("category_id", "string"),
        ("category_name", "string"),
        ("parent_category_id", "string"),
        ("category_level", "int"),
        ("cost_center_id", "string"),
        ("committed_amount_usd", "decimal(18,2)"),
        ("invoiced_amount_usd", "decimal(18,2)"),
        ("amounts_without_rate", "bigint"),
    ]


def test_spend_rolls_up_through_three_levels(run):
    tables = run(
        purchase_order=[order()],
        purchase_order_line=[
            line(line_no=1, category_id="CAT-3", amount="100.00"),
            line(line_no=2, category_id="CAT-2", amount="10.00"),  # directly on a parent
            line(line_no=3, category_id="CAT-1", amount="1.00"),
            line(line_no=4, category_id="CAT-4", amount="7.00"),
        ],
        exchange_rate=[rate("2026-01-05", "2")],
    )

    january = {key[1]: amounts for key, amounts in spend(tables).items()}

    assert january == {
        "CAT-3": (200, 0),
        "CAT-2": (220, 0),
        "CAT-1": (222, 0),
        "CAT-4": (14, 0),
    }


def test_a_category_that_is_its_own_parent_counts_once(run):
    tables = run(
        spend_category=[category("CAT-1", "CAT-1")],
        purchase_order=[order()],
        purchase_order_line=[line(category_id="CAT-1")],
        exchange_rate=[rate("2026-01-05")],
    )

    assert spend(tables) == {("2026-01-01", "CAT-1", "CC-1"): (100, 0)}


def test_the_hierarchy_is_the_current_one(run):
    tables = run(
        spend_category=[
            category("CAT-1"),
            category("CAT-4"),
            category("CAT-2", "CAT-1", 2, "Old name", DAY0, CHANGE),
            category("CAT-2", "CAT-4", 2, "New name", CHANGE),
        ],
        purchase_order=[order(day="2025-06-01")],  # long before the change
        purchase_order_line=[line(category_id="CAT-2")],
        exchange_rate=[rate("2025-06-01")],
    )

    rows = {r["category_id"]: r for r in tables.by_category().collect()}

    assert rows.keys() == {"CAT-2", "CAT-4"}
    child = rows["CAT-2"]
    assert (child["category_name"], child["parent_category_id"], child["category_level"]) == (
        "New name",
        "CAT-4",
        2,
    )


def test_committed_and_invoiced_spend_use_their_own_dates_and_categories(run):
    tables = run(
        supplier=[supplier(spend_category_id="CAT-4")],
        cost_center=[cost_center()],
        purchase_order=[order(day="2026-01-31")],
        # Two lines and two invoices: neither side may multiply the other.
        purchase_order_line=[
            line(line_no=1, category_id="CAT-4", amount="30.00"),
            line(line_no=2, category_id="CAT-4", amount="20.00"),
        ],
        supplier_invoice=[
            invoice("INV-1", "2026-01-31", po_id="PO-1", amount="40.00"),
            invoice("INV-2", "2026-02-01", po_id="PO-1", amount="5.00"),
            invoice("INV-3", "2026-02-01", amount="8.00"),  # no PO, so no cost center
        ],
        exchange_rate=[rate("2026-01-31", "2"), rate("2026-02-01", "3")],
    )

    assert spend(tables) == {
        # Net of tax, like the lines.
        ("2026-01-01", "CAT-4", "CC-1"): (100, 80),
        ("2026-02-01", "CAT-4", "CC-1"): (0, 15),
        ("2026-02-01", "CAT-4", None): (0, 24),
    }


def test_cancelled_and_draft_orders_and_void_invoices_are_not_spend(run):
    statuses = ["DRAFT", "APPROVED", "SENT", "RECEIVED", "CLOSED", "CANCELLED"]
    invoice_statuses = ["RECEIVED", "APPROVED", "PAID", "DISPUTED", "VOID"]
    tables = run(
        supplier=[supplier(spend_category_id="CAT-4")],
        purchase_order=[order(f"PO-{status}", status=status) for status in statuses],
        # A different power of two each, so the sum names the rows that were counted.
        purchase_order_line=[
            line(f"PO-{status}", category_id="CAT-4", amount=str(2**n))
            for n, status in enumerate(statuses)
        ],
        supplier_invoice=[
            invoice(f"INV-{status}", "2026-01-05", status=status, amount=str(2**n))
            for n, status in enumerate(invoice_statuses)
        ],
        exchange_rate=[rate("2026-01-05")],
    )

    committed = sum(amounts[0] for amounts in spend(tables).values())
    invoiced = sum(amounts[1] for amounts in spend(tables).values())

    assert committed == 2 + 4 + 8 + 16
    assert invoiced == 1 + 2 + 4 + 8


def test_spend_without_a_known_category_stays_in_a_null_row(run):
    tables = run(
        supplier=[supplier()],
        purchase_order=[order()],
        purchase_order_line=[line(category_id="CAT-999")],
        supplier_invoice=[invoice(day="2024-02-29")],  # no supplier version, so no category
        exchange_rate=[rate("2026-01-05"), rate("2024-02-29")],
    )

    assert spend(tables) == {
        ("2026-01-01", None, "CC-1"): (100, 0),
        ("2024-02-01", None, None): (0, 100),
    }


def test_amounts_without_a_rate_are_counted_at_every_level(run):
    tables = run(
        purchase_order=[order()],
        purchase_order_line=[line(line_no=1), line(line_no=2)],
    )

    rows = tables.by_category()

    assert {r["category_id"]: r["amounts_without_rate"] for r in rows.collect()} == {
        "CAT-1": 2,
        "CAT-2": 2,
        "CAT-3": 2,
    }
    assert {r["committed_amount_usd"] for r in rows.collect()} == {0}
    assert failed(rows, marts.SPEND_BY_CATEGORY_EXPECTATIONS, "category_id") == {
        "every_amount_has_a_rate": ["CAT-1", "CAT-2", "CAT-3"]
    }
