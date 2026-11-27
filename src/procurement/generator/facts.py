"""Facts: purchase orders with lines, supplier invoices, payments, and their daily updates."""

import random
from datetime import date, timedelta
from decimal import Decimal

from procurement.generator.common import (
    draw,
    money,
    other_than,
    random_date,
    random_money,
    rng_for,
    time_on,
    weighted,
    word,
)
from procurement.generator.config import BASE_DATE, HISTORY_DAYS, Scale
from procurement.generator.reference import PAYMENT_TERMS
from procurement.generator.state import Batch, Change, World

HISTORY_FIRST = BASE_DATE - timedelta(days=HISTORY_DAYS - 1)

PO_STATUSES = ("DRAFT", "APPROVED", "SENT", "RECEIVED", "CLOSED", "CANCELLED")
PO_DAY0_WEIGHTS = {"DRAFT": 0.05, "APPROVED": 0.15, "SENT": 0.20, "RECEIVED": 0.25,
                   "CLOSED": 0.30, "CANCELLED": 0.05}  # fmt: skip
# CLOSED and CANCELLED are final. In each tuple the normal next step comes first.
PO_NEXT = {
    "DRAFT": ("APPROVED", "CANCELLED"),
    "APPROVED": ("SENT", "CANCELLED"),
    "SENT": ("RECEIVED",),
    "RECEIVED": ("CLOSED",),
}

INVOICE_STATUSES = ("RECEIVED", "APPROVED", "PAID", "DISPUTED", "VOID")
INVOICE_DAY0_WEIGHTS = {"RECEIVED": 0.08, "APPROVED": 0.25, "PAID": 0.62, "DISPUTED": 0.03,
                        "VOID": 0.02}  # fmt: skip
INVOICE_NEXT = {
    "RECEIVED": ("APPROVED", "DISPUTED"),
    "APPROVED": ("PAID", "DISPUTED"),
    "DISPUTED": ("APPROVED", "VOID"),
}
PAYABLE_STATUSES = ("APPROVED", "PAID")
NON_PO_SHARE = 0.05
# Share of updates that take the normal next step. Cancellations and disputes must stay rare,
# or open records run out and later deltas shrink.
NORMAL_STEP_SHARE = 0.95

PAYMENT_METHODS = ("ACH", "WIRE", "CARD", "CHECK")


def new_purchase_order(
    rng: random.Random,
    world: World,
    po_id: str,
    order_date: date,
    updated_at,
    status: str,
    supplier_ids: list[str],
    cost_center_ids: list[str],
    category_ids: list[str],
) -> dict:
    supplier = world.suppliers[rng.choice(supplier_ids)]
    lines = []
    for line_no in range(1, rng.randint(1, 5) + 1):
        quantity = Decimal(rng.randint(1, 500))
        unit_price = random_money(rng, 0.50, 500)
        lines.append(
            {
                "line_no": line_no,
                "spend_category_id": rng.choice(category_ids),
                "item_description": f"{word(rng)} part {rng.randint(100, 9999)}",
                "quantity": quantity,
                "unit_price": unit_price,
                "line_amount": money(quantity * unit_price),
            }
        )
    return {
        "po_id": po_id,
        "supplier_id": supplier["supplier_id"],
        "cost_center_id": rng.choice(cost_center_ids),
        "order_date": order_date,
        "currency_code": supplier["default_currency_code"],
        "status": status,
        "buyer_name": f"{word(rng)[0]}. {word(rng)}",
        "updated_at": updated_at,
        "lines": lines,
    }


def new_invoice(
    rng: random.Random,
    world: World,
    invoice_id: str,
    po: dict | None,
    invoice_date: date,
    updated_at,
    status: str,
    supplier_ids: list[str],
) -> dict:
    if po is None:  # non-PO invoice
        supplier_id = rng.choice(supplier_ids)
        currency = world.suppliers[supplier_id]["default_currency_code"]
        amount = random_money(rng, 50, 20_000)
    else:
        supplier_id = po["supplier_id"]
        currency = po["currency_code"]
        amount = sum((line["line_amount"] for line in po["lines"]), Decimal(0))
    due_days = PAYMENT_TERMS[world.suppliers[supplier_id]["payment_terms_code"]][1]
    return {
        "invoice_id": invoice_id,
        "po_id": po["po_id"] if po else None,
        "supplier_id": supplier_id,
        "invoice_date": invoice_date,
        "due_date": invoice_date + timedelta(days=due_days),
        "currency_code": currency,
        "amount": amount,
        "tax_amount": money(amount * rng.choice((Decimal("0"), Decimal("0.10"), Decimal("0.19")))),
        "status": status,
        "updated_at": updated_at,
    }


def new_payment(
    rng: random.Random, payment_id: str, invoice: dict, payment_date: date, amount: Decimal
) -> dict:
    return {
        "payment_id": payment_id,
        "invoice_id": invoice["invoice_id"],
        "payment_date": payment_date,
        "amount": amount,
        "currency_code": invoice["currency_code"],
        "payment_method": rng.choice(PAYMENT_METHODS),
    }


def _invoiceable(po: dict) -> bool:
    return po["status"] not in ("DRAFT", "CANCELLED")


def outstanding(world: World, invoice: dict) -> Decimal:
    total = invoice["amount"] + invoice["tax_amount"]
    return total - world.paid.get(invoice["invoice_id"], Decimal(0))


def _add_payments(
    rng: random.Random,
    world: World,
    batch: Batch,
    count: int,
    open_ids: list[str],
    payment_date_for,
) -> None:
    """Pay random open invoices, in full or partially. Stops early if nothing is left to pay."""
    for _ in range(count):
        if not open_ids:
            return
        index = rng.randrange(len(open_ids))
        invoice = world.invoices[open_ids[index]]
        due = outstanding(world, invoice)
        partial = rng.random() < 0.2 and due >= 1
        amount = money(due * rng.randint(20, 80) / 100) if partial else due
        payment_id = f"PAY-{len(world.payments) + 1:07d}"
        row = new_payment(rng, payment_id, invoice, payment_date_for(invoice), amount)
        world.payments[payment_id] = row
        world.paid[invoice["invoice_id"]] = world.paid.get(invoice["invoice_id"], 0) + amount
        batch.add("invoice_payment", row)
        if amount == due:
            open_ids[index] = open_ids[-1]
            open_ids.pop()


def _open_invoice_ids(world: World) -> list[str]:
    return [
        key
        for key, invoice in world.invoices.items()
        if invoice["status"] in PAYABLE_STATUSES and outstanding(world, invoice) > 0
    ]


def build_day0(seed: int, scale: Scale, world: World, batch: Batch) -> None:
    rng = rng_for(seed, "purchase_order", 0)
    supplier_ids = list(world.suppliers)
    cost_center_ids = list(world.cost_centers)
    category_ids = world.leaf_categories()
    for n in range(1, scale.purchase_orders + 1):
        order_date = random_date(rng, HISTORY_FIRST, BASE_DATE)
        row = new_purchase_order(
            rng,
            world,
            f"PO-{n:07d}",
            order_date,
            time_on(rng, random_date(rng, order_date, BASE_DATE)),
            weighted(rng, PO_DAY0_WEIGHTS),
            supplier_ids,
            cost_center_ids,
            category_ids,
        )
        world.purchase_orders[row["po_id"]] = row
        batch.add("purchase_order", row)

    rng = rng_for(seed, "supplier_invoice", 0)
    eligible = [po for po in world.purchase_orders.values() if _invoiceable(po)]
    for n in range(1, scale.invoices + 1):
        po = None if rng.random() < NON_PO_SHARE else rng.choice(eligible)
        first = po["order_date"] if po else HISTORY_FIRST
        invoice_date = random_date(rng, first, BASE_DATE)
        row = new_invoice(
            rng,
            world,
            f"INV-{n:07d}",
            po,
            invoice_date,
            time_on(rng, random_date(rng, invoice_date, BASE_DATE)),
            weighted(rng, INVOICE_DAY0_WEIGHTS),
            supplier_ids,
        )
        world.invoices[row["invoice_id"]] = row
        batch.add("supplier_invoice", row)

    rng = rng_for(seed, "invoice_payment", 0)
    _add_payments(
        rng,
        world,
        batch,
        scale.payments,
        _open_invoice_ids(world),
        lambda invoice: random_date(rng, invoice["invoice_date"], BASE_DATE),
    )


def _next_status(rng: random.Random, options: tuple[str, ...]) -> str:
    if len(options) == 1 or rng.random() < NORMAL_STEP_SHARE:
        return options[0]
    return rng.choice(options[1:])


def _status_updates(
    rng: random.Random,
    batch: Batch,
    source: str,
    table: dict[str, dict],
    transitions: dict[str, tuple[str, ...]],
    all_statuses: tuple[str, ...],
    count: int,
    today: date,
) -> None:
    """Move `count` records one status forward, and send one stale record for another one."""
    movable = [key for key, row in table.items() if row["status"] in transitions]
    picked = rng.sample(movable, min(count + 1, len(movable)))
    *to_update, stale = picked

    for key in to_update:
        row = {
            **table[key],
            "status": _next_status(rng, transitions[table[key]["status"]]),
            "updated_at": time_on(rng, today),
        }
        table[key] = row
        batch.add(source, row)

    # Older than the current version, so SEQUENCE BY updated_at must ignore it.
    previous = table[stale]
    row = {
        **previous,
        "status": other_than(rng, all_statuses, previous["status"]),
        "updated_at": previous["updated_at"] - timedelta(hours=1),
    }
    batch.add(source, row)
    batch.changes.append(Change(source, "OUT_OF_ORDER", "IGNORED", row=row, previous=previous))


def apply_delta(
    seed: int, day: int, scale: Scale, world: World, batch: Batch, today: date, existing: dict
) -> None:
    """New and updated facts for one day.

    New records only reference parents listed in `existing` (taken before today's changes),
    so no reference depends on the processing order inside one pipeline update.
    """
    rng = rng_for(seed, "purchase_order", day)
    _status_updates(
        rng,
        batch,
        "purchase_order",
        world.purchase_orders,
        PO_NEXT,
        PO_STATUSES,
        draw(rng, scale.updated_purchase_orders),
        today,
    )
    category_ids = world.leaf_categories()
    for _ in range(draw(rng, scale.new_purchase_orders)):
        row = new_purchase_order(
            rng,
            world,
            f"PO-{len(world.purchase_orders) + 1:07d}",
            today,
            time_on(rng, today),
            weighted(rng, {"DRAFT": 0.5, "APPROVED": 0.5}),
            existing["suppliers"],
            existing["cost_centers"],
            category_ids,
        )
        world.purchase_orders[row["po_id"]] = row
        batch.add("purchase_order", row)

    open_ids = _open_invoice_ids(world)  # before today's invoice changes

    rng = rng_for(seed, "supplier_invoice", day)
    _status_updates(
        rng,
        batch,
        "supplier_invoice",
        world.invoices,
        INVOICE_NEXT,
        INVOICE_STATUSES,
        draw(rng, scale.updated_invoices),
        today,
    )
    eligible = [
        world.purchase_orders[key]
        for key in existing["purchase_orders"]
        if _invoiceable(world.purchase_orders[key])
    ]
    for _ in range(draw(rng, scale.new_invoices)):
        po = None if rng.random() < NON_PO_SHARE else rng.choice(eligible)
        row = new_invoice(
            rng,
            world,
            f"INV-{len(world.invoices) + 1:07d}",
            po,
            today,
            time_on(rng, today),
            "RECEIVED",
            existing["suppliers"],
        )
        world.invoices[row["invoice_id"]] = row
        batch.add("supplier_invoice", row)

    rng = rng_for(seed, "invoice_payment", day)
    _add_payments(rng, world, batch, draw(rng, scale.new_payments), open_ids, lambda _: today)
