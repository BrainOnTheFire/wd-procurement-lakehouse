"""Reference data: currency, payment_terms, exchange_rate."""

from datetime import date
from decimal import Decimal

from procurement.generator.common import rng_for

# code: (name, minor units, approximate USD rate)
CURRENCIES = {
    "USD": ("US Dollar", 2, "1"),
    "EUR": ("Euro", 2, "1.08"),
    "GBP": ("Pound Sterling", 2, "1.27"),
    "JPY": ("Japanese Yen", 0, "0.0067"),
    "CHF": ("Swiss Franc", 2, "1.12"),
    "CAD": ("Canadian Dollar", 2, "0.73"),
    "AUD": ("Australian Dollar", 2, "0.66"),
    "SEK": ("Swedish Krona", 2, "0.095"),
    "PLN": ("Polish Zloty", 2, "0.25"),
    "BHD": ("Bahraini Dinar", 3, "2.65"),
    "CNY": ("Chinese Yuan", 2, "0.14"),
    "INR": ("Indian Rupee", 2, "0.012"),
}

# code: (description, due_days, discount_pct, discount_days)
PAYMENT_TERMS = {
    "DUE_ON_RECEIPT": ("Due on receipt", 0, None, None),
    "NET15": ("Net 15 days", 15, None, None),
    "NET30": ("Net 30 days, 2% discount within 10 days", 30, Decimal("2.00"), 10),
    "NET45": ("Net 45 days", 45, None, None),
    "NET60": ("Net 60 days, 1.5% discount within 15 days", 60, Decimal("1.50"), 15),
    "EOM": ("End of month", 30, None, None),
}


def currency_rows() -> list[dict]:
    return [
        {"currency_code": code, "currency_name": name, "minor_units": units, "is_active": True}
        for code, (name, units, _) in CURRENCIES.items()
    ]


def payment_terms_rows() -> list[dict]:
    return [
        {
            "payment_terms_code": code,
            "description": description,
            "due_days": due_days,
            "discount_pct": discount_pct,
            "discount_days": discount_days,
        }
        for code, (description, due_days, discount_pct, discount_days) in PAYMENT_TERMS.items()
    ]


def exchange_rate_rows(seed: int, rate_date: date) -> list[dict]:
    """One rate per currency for the date. Depends only on the seed and the date."""
    rng = rng_for(seed, "exchange_rate", rate_date)
    rows = []
    for code, (_, _, base_rate) in CURRENCIES.items():
        noise = Decimal(1) if code == "USD" else Decimal(rng.randint(9_800, 10_200)) / 10_000
        rate = (Decimal(base_rate) * noise).quantize(Decimal("0.00000001"))
        rows.append({"rate_date": rate_date, "currency_code": code, "rate_to_usd": rate})
    return rows
