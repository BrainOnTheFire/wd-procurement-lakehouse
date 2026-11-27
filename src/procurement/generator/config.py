"""Static settings of the generator: sources, columns, volumes and dates."""

from dataclasses import dataclass
from datetime import date

# Business date covered by day0. Delta N happens N days later.
# Nothing in the generator reads the current time, so output depends only on the arguments.
BASE_DATE = date(2025, 12, 31)
HISTORY_DAYS = 365  # day0 facts and exchange rates cover this many days, ending at BASE_DATE
MAX_DAY = 365

BAD_ROW_SHARE = 0.03  # target share of bad rows per delta file; small files exceed it


@dataclass(frozen=True)
class Source:
    name: str
    extension: str
    columns: tuple[str, ...]
    key: tuple[str, ...]


# Listed in dependency order. Nested JSON objects count as one column here.
SOURCES: dict[str, Source] = {
    s.name: s
    for s in (
        Source(
            "currency",
            "csv",
            ("currency_code", "currency_name", "minor_units", "is_active"),
            ("currency_code",),
        ),
        Source(
            "payment_terms",
            "csv",
            ("payment_terms_code", "description", "due_days", "discount_pct", "discount_days"),
            ("payment_terms_code",),
        ),
        Source(
            "exchange_rate",
            "csv",
            ("rate_date", "currency_code", "rate_to_usd"),
            ("rate_date", "currency_code"),
        ),
        Source(
            "location",
            "json",
            (
                "location_id",
                "location_name",
                "country_code",
                "city",
                "region",
                "address",
                "is_active",
                "updated_at",
            ),
            ("location_id",),
        ),
        Source(
            "spend_category",
            "csv",
            (
                "category_id",
                "category_name",
                "parent_category_id",
                "level",
                "is_active",
                "updated_at",
            ),
            ("category_id",),
        ),
        Source(
            "supplier",
            "csv",
            (
                "supplier_id",
                "supplier_name",
                "tax_id",
                "country_code",
                "city",
                "address_line1",
                "spend_category_id",
                "payment_terms_code",
                "default_currency_code",
                "status",
                "contact_email",
                "updated_at",
            ),
            ("supplier_id",),
        ),
        Source(
            "cost_center",
            "json",
            (
                "cost_center_id",
                "cost_center_name",
                "parent_cost_center_id",
                "owner",
                "location_id",
                "is_active",
                "updated_at",
            ),
            ("cost_center_id",),
        ),
        Source(
            "purchase_order",
            "jsonl",
            (
                "po_id",
                "supplier_id",
                "cost_center_id",
                "order_date",
                "currency_code",
                "status",
                "buyer_name",
                "updated_at",
                "lines",
            ),
            ("po_id",),
        ),
        Source(
            "supplier_invoice",
            "xml",
            (
                "invoice_id",
                "po_id",
                "supplier_id",
                "invoice_date",
                "due_date",
                "currency_code",
                "amount",
                "tax_amount",
                "status",
                "updated_at",
            ),
            ("invoice_id",),
        ),
        Source(
            "invoice_payment",
            "parquet",
            (
                "payment_id",
                "invoice_id",
                "payment_date",
                "amount",
                "currency_code",
                "payment_method",
            ),
            ("payment_id",),
        ),
    )
}


@dataclass(frozen=True)
class Span:
    """Inclusive range for a daily count; the actual value is drawn from the seed."""

    low: int
    high: int


def exactly(n: int) -> Span:
    return Span(n, n)


@dataclass(frozen=True)
class Scale:
    # day0 row counts (currency and payment_terms are fixed lists)
    locations: int
    spend_categories: int
    suppliers: int
    cost_centers: int
    purchase_orders: int
    invoices: int
    payments: int
    # per delta
    location_changes: Span
    category_changes: Span
    new_suppliers: Span
    changed_suppliers: Span
    changed_cost_centers: Span
    new_purchase_orders: Span
    updated_purchase_orders: Span
    new_invoices: Span
    updated_invoices: Span
    new_payments: Span


SCALES: dict[str, Scale] = {
    "full": Scale(
        locations=50,
        spend_categories=40,
        suppliers=3_000,
        cost_centers=300,
        purchase_orders=50_000,
        invoices=40_000,
        payments=35_000,
        location_changes=Span(0, 3),
        category_changes=Span(0, 2),
        new_suppliers=exactly(30),
        changed_suppliers=exactly(60),
        changed_cost_centers=exactly(5),
        new_purchase_orders=exactly(500),
        updated_purchase_orders=exactly(1_500),
        new_invoices=exactly(400),
        updated_invoices=exactly(800),
        new_payments=exactly(400),
    ),
    "small": Scale(
        locations=5,
        spend_categories=12,
        suppliers=30,
        cost_centers=10,
        purchase_orders=500,
        invoices=400,
        payments=350,
        location_changes=Span(0, 1),
        category_changes=Span(0, 1),
        new_suppliers=exactly(1),
        # two, so that every delta has a payment-terms change and an email-only change
        changed_suppliers=exactly(2),
        changed_cost_centers=exactly(1),
        new_purchase_orders=exactly(5),
        updated_purchase_orders=exactly(15),
        new_invoices=exactly(4),
        updated_invoices=exactly(8),
        new_payments=exactly(4),
    ),
}
