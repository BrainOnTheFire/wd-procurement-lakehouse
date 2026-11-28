"""The values that tests/integration/stage7_gold_checks.sql expects for the point-in-time join.

SUP-00019 changes its payment terms in delta 2, and has invoices on both sides of the change
once delta 3 is generated. If the generator changes, these tests fail before the SQL does.
USD is recalculated here in Python; the join itself is tested in tests/unit/test_marts_spark.py.
"""

from datetime import date, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

import pytest

from procurement.generator import run
from procurement.generator.config import SCALES
from procurement.generator.reference import PAYMENT_TERMS
from procurement.generator.state import World

from .conftest import SEED

SUPPLIER = "SUP-00019"
CHANGED_AT = datetime(2026, 1, 2, 21, 48, 56)
LATER_INVOICE = "INV-0000411"
CHECKS = Path(__file__).parents[2] / "integration" / "stage7_gold_checks.sql"


@pytest.fixture(scope="module")
def replay():
    """The source system after delta 3, every batch up to it, and the exchange rates."""
    scale = SCALES["small"]
    world = World()
    batches = [run.build_initial_state(SEED, scale, world)]
    batches += [run.advance_one_day(SEED, day, scale, world) for day in (1, 2, 3)]
    rates = {
        (row["rate_date"], row["currency_code"]): row["rate_to_usd"]
        for batch in batches
        for row in batch.rows["exchange_rate"]
    }
    return world, batches, rates


def usd(invoice: dict, rates: dict) -> Decimal:
    rate = rates[(invoice["invoice_date"], invoice["currency_code"])]
    return (invoice["amount"] * rate).quantize(Decimal("0.01"), ROUND_HALF_UP)


def invoices_of_the_supplier(world) -> tuple[list, list]:
    """(dated before the day of the change, dated on or after it)"""
    mine = [i for i in world.invoices.values() if i["supplier_id"] == SUPPLIER]
    before = [i for i in mine if i["invoice_date"] < CHANGED_AT.date()]
    return before, [i for i in mine if i["invoice_date"] >= CHANGED_AT.date()]


def test_the_terms_of_the_supplier_change_once_in_delta_2(replay):
    _, batches, _ = replay

    changes = [
        (day, c)
        for day, batch in enumerate(batches)
        for c in batch.changes
        if c.change_type == "PAYMENT_TERMS_CHANGE" and c.row["supplier_id"] == SUPPLIER
    ]

    ((day, change),) = changes
    assert (day, change.row["updated_at"]) == (2, CHANGED_AT)
    assert change.previous["payment_terms_code"] == "NET15"
    assert change.row["payment_terms_code"] == "NET30"


def test_the_invoices_before_the_change(replay):
    world, _, rates = replay

    before, _ = invoices_of_the_supplier(world)

    assert len(before) == 20
    assert sum(usd(i, rates) for i in before) == Decimal("2370494.50")


def test_the_one_invoice_after_the_change(replay):
    world, batches, rates = replay

    _, after = invoices_of_the_supplier(world)

    (invoice,) = after
    assert invoice["invoice_id"] == LATER_INVOICE
    assert invoice["invoice_id"] in {r["invoice_id"] for r in batches[3].rows["supplier_invoice"]}
    assert (invoice["invoice_date"], invoice["currency_code"]) == (date(2026, 1, 3), "CAD")
    assert invoice["amount"] == Decimal("225090.45")
    assert rates[(date(2026, 1, 3), "CAD")] == Decimal("0.730219")
    assert usd(invoice, rates) == Decimal("164365.32")
    # The generator set due_date from the new terms: an independent view of NET30.
    due = invoice["invoice_date"] + timedelta(days=PAYMENT_TERMS["NET30"][1])
    assert invoice["due_date"] == due == date(2026, 2, 2)


def test_the_totals_after_delta_3(replay):
    world, _, rates = replay

    assert len(world.invoices) == 412
    assert sum(usd(i, rates) for i in world.invoices.values()) == Decimal("46937706.28")


@pytest.mark.parametrize(
    "value",
    [
        SUPPLIER,
        LATER_INVOICE,
        f"TIMESTAMP '{CHANGED_AT.isoformat()}Z'",
        "20, 2370494.50",
        "225090.45",
        "0.73021900",
        "164365.32",
        "DATE '2026-02-02'",
        "412, 46937706.28",
    ],
)
def test_the_sql_checks_use_these_values(value):
    assert value in CHECKS.read_text(encoding="utf-8")
