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
# PAID is never drawn or picked: an APPROVED invoice becomes PAID once payments cover its total.
INVOICE_DAY0_WEIGHTS = {"RECEIVED": 0.08, "APPROVED": 0.87, "DISPUTED": 0.03, "VOID": 0.02}
# Only unpaid invoices can be disputed or voided.
INVOICE_NEXT = {
    "RECEIVED": ("APPROVED", "DISPUTED"),
    "DISPUTED": ("APPROVED", "VOID"),
}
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
) -> list[str]:
    """Pay random open invoices, in full or partially. Stops early if nothing is left to pay.

    Returns the invoices that are now fully paid; the caller marks them PAID.
    """
    fully_paid: list[str] = []
    for _ in range(count):
        if not open_ids:
            break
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
            fully_paid.append(invoice["invoice_id"])
            open_ids[index] = open_ids[-1]
            open_ids.pop()
    return fully_paid


def _open_invoice_ids(world: World) -> list[str]:
    return [
        key
        for key, invoice in world.invoices.items()
        if invoice["status"] == "APPROVED" and outstanding(world, invoice) > 0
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

    rng = rng_for(seed, "invoice_payment", 0)
    fully_paid = _add_payments(
        rng,
        world,
        batch,
        scale.payments,
        _open_invoice_ids(world),
        lambda invoice: random_date(rng, invoice["invoice_date"], BASE_DATE),
    )
    last_payment: dict[str, date] = {}
    for payment in world.payments.values():
        previous = last_payment.get(payment["invoice_id"], payment["payment_date"])
        last_payment[payment["invoice_id"]] = max(previous, payment["payment_date"])
    for key in fully_paid:
        paid_on = random_date(rng, last_payment[key], BASE_DATE)
        world.invoices[key] = {
            **world.invoices[key],
            "status": "PAID",
            "updated_at": time_on(rng, paid_on),
        }
    # Day0 is a snapshot, so each invoice appears once, with its status after the payments.
    for row in world.invoices.values():
        batch.add("supplier_invoice", row)


def _next_status(rng: random.Random, options: tuple[str, ...]) -> str:
    if len(options) == 1 or rng.random() < NORMAL_STEP_SHARE:
        return options[0]
    return rng.choice(options[1:])


def _update(batch: Batch, source: str, table: dict[str, dict], key: str, updates: dict) -> None:
    table[key] = {**table[key], **updates}
    batch.add(source, table[key])


def _send_stale_record(
    rng: random.Random, batch: Batch, source: str, previous: dict, statuses: tuple[str, ...]
) -> None:
    """Emit a record older than the current version, so SEQUENCE BY updated_at must ignore it."""
    row = {
        **previous,
        "status": other_than(rng, statuses, previous["status"]),
        "updated_at": previous["updated_at"] - timedelta(hours=1),
    }
    batch.add(source, row)
    batch.changes.append(Change(source, "OUT_OF_ORDER", "IGNORED", row=row, previous=previous))


def _update_purchase_orders(
    rng: random.Random, world: World, batch: Batch, count: int, today: date
) -> None:
    """Move `count` orders one status forward, and send one stale record for another one."""
    table = world.purchase_orders
    movable = [key for key, row in table.items() if row["status"] in PO_NEXT]
    *to_update, stale = rng.sample(movable, min(count + 1, len(movable)))
    for key in to_update:
        status = _next_status(rng, PO_NEXT[table[key]["status"]])
        updates = {"status": status, "updated_at": time_on(rng, today)}
        _update(batch, "purchase_order", table, key, updates)
    _send_stale_record(rng, batch, "purchase_order", table[stale], PO_STATUSES)


def _update_invoices(
    rng: random.Random,
    world: World,
    batch: Batch,
    count: int,
    today: date,
    fully_paid: list[str],
    still_open: list[str],
) -> None:
    """Emit `count` invoice updates and one stale record.

    Invoices fully paid today come first (they become PAID), then status steps of unpaid
    invoices. If there are too few of those, open invoices get a later due date.
    """
    table = world.invoices
    remaining = max(0, count - len(fully_paid))
    movable = [key for key, row in table.items() if row["status"] in INVOICE_NEXT]
    stepped = rng.sample(movable, min(remaining, len(movable)))
    remaining -= len(stepped)
    extended = rng.sample(still_open, min(remaining, len(still_open)))

    updates = {key: {"status": "PAID"} for key in fully_paid}
    for key in stepped:
        updates[key] = {"status": _next_status(rng, INVOICE_NEXT[table[key]["status"]])}
    for key in extended:
        updates[key] = {"due_date": table[key]["due_date"] + timedelta(days=rng.randint(7, 30))}

    stale = rng.choice([key for key in table if key not in updates])
    for key, change in updates.items():
        _update(
            batch, "supplier_invoice", table, key, {**change, "updated_at": time_on(rng, today)}
        )
    # A stale PAID record would contradict the payments, so PAID is not used for it.
    statuses = tuple(s for s in INVOICE_STATUSES if s != "PAID")
    _send_stale_record(rng, batch, "supplier_invoice", table[stale], statuses)


def apply_delta(
    seed: int, day: int, scale: Scale, world: World, batch: Batch, today: date, existing: dict
) -> None:
    """New and updated facts for one day.

    New records only reference parents listed in `existing` (taken before today's changes),
    so no reference depends on the processing order inside one pipeline update.
    """
    rng = rng_for(seed, "purchase_order", day)
    _update_purchase_orders(rng, world, batch, draw(rng, scale.updated_purchase_orders), today)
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

    # Payments come first: they decide which invoices turn PAID today.
    open_ids = _open_invoice_ids(world)  # approved before today
    rng = rng_for(seed, "invoice_payment", day)
    count = draw(rng, scale.new_payments)
    fully_paid = _add_payments(rng, world, batch, count, open_ids, lambda _: today)

    rng = rng_for(seed, "supplier_invoice", day)
    count = draw(rng, scale.updated_invoices)
    _update_invoices(rng, world, batch, count, today, fully_paid, still_open=open_ids)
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
