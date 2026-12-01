"""Rules of sources.yml -> expectations, quarantine filter and reason expressions.

These tests look at the SQL text. tests/unit/test_rules_spark.py checks how Spark evaluates it.
"""

from pathlib import Path

import pytest

from procurement.config import load_sources, parse_sources
from procurement.rules import (
    build_checks,
    expectations,
    quarantine_filter,
    reason_code_expression,
    reason_detail_expression,
)

CONFIG = load_sources(Path(__file__).parents[2] / "conf" / "sources.yml")

ITEM = {
    "format": "csv",
    "schema": "item_id STRING, shop_id STRING, price STRING, note STRING, state STRING",
    "types": {"price": "DECIMAL(18,2)"},
    "optional_columns": ["note"],
    "keys": ["item_id", "shop_id"],
    "load_type": "scd1",
    "sequence_by": "_file_modification_time",
    "rules": {"OUT_OF_RANGE": "price > 0", "BAD_ENUM": "state IN ('A', 'B')"},
    "foreign_keys": {"state": "state"},
}
STATE = {
    "format": "csv",
    "schema": "state STRING",
    "keys": ["state"],
    "load_type": "scd1",
    "sequence_by": "_file_modification_time",
}


@pytest.fixture(scope="module")
def checks():
    return build_checks(parse_sources({"item": ITEM, "state": STATE})["item"])


def by_name(checks) -> dict:
    return {check.name: check for check in checks}


def test_checks_and_their_order(checks):
    assert [check.name for check in checks] == [
        "NULL_KEY__item_id",
        "NULL_KEY__shop_id",
        "BAD_TYPE__price",
        "NULL_REQUIRED__price",
        "NULL_REQUIRED__state",
        "OUT_OF_RANGE",  # configured rules keep the order of the file
        "BAD_ENUM",
        "UNKNOWN_FK__state",
    ]


def test_keys_get_null_key_and_not_null_required(checks):
    columns = {check.name for check in checks}

    assert {"NULL_KEY__item_id", "NULL_KEY__shop_id"} <= columns
    assert not {"NULL_REQUIRED__item_id", "NULL_REQUIRED__shop_id"} & columns


def test_optional_columns_may_be_empty(checks):
    assert "NULL_REQUIRED__note" not in by_name(checks)


def test_null_checks_use_the_raw_value_and_treat_blank_as_missing(checks):
    assert by_name(checks)["NULL_REQUIRED__price"].passes == (
        "coalesce(trim(_raw.`price`) != '', false)"
    )


def test_bad_type_means_a_value_that_is_lost_by_the_cast(checks):
    assert by_name(checks)["BAD_TYPE__price"].passes == (
        "NOT (coalesce(trim(_raw.`price`) != '', false)) OR `price` IS NOT NULL"
    )


def test_only_cast_columns_get_bad_type(checks):
    assert [check.name for check in checks if check.reason_code == "BAD_TYPE"] == [
        "BAD_TYPE__price"
    ]


def test_parquet_columns_are_tested_for_null_only():
    checks = by_name(build_checks(CONFIG["invoice_payment"]))

    assert checks["NULL_REQUIRED__amount"].passes == "_raw.`amount` IS NOT NULL"
    assert not any(name.startswith("BAD_TYPE") for name in checks)


def test_configured_rules_pass_when_they_are_null(checks):
    assert by_name(checks)["OUT_OF_RANGE"].passes == "coalesce((price > 0), true)"


def test_foreign_keys_use_the_flag_of_the_validation_view(checks):
    assert by_name(checks)["UNKNOWN_FK__state"].passes == "fk_ok_state"


def test_details_name_the_column_or_show_the_rule(checks):
    details = by_name(checks)

    assert details["NULL_KEY__item_id"].detail == "NULL_KEY:item_id"
    assert details["NULL_REQUIRED__price"].detail == "NULL_REQUIRED:price"
    assert details["UNKNOWN_FK__state"].detail == "UNKNOWN_FK:state"
    assert details["BAD_ENUM"].detail == "BAD_ENUM (state IN ('A', 'B'))"


def test_expectations_hold_every_check(checks):
    assert expectations(checks) == {check.name: check.passes for check in checks}


def test_quarantine_is_the_negation_of_all_expectations(checks):
    all_pass = " AND ".join(f"({predicate})" for predicate in expectations(checks).values())

    assert quarantine_filter(checks) == f"NOT ({all_pass})"


def test_reason_code_takes_the_first_failing_check(checks):
    expression = reason_code_expression(checks)

    assert expression.startswith(f"CASE WHEN NOT ({checks[0].passes}) THEN 'NULL_KEY' ")
    assert expression.endswith(f"WHEN NOT ({checks[-1].passes}) THEN 'UNKNOWN_FK' END")
    positions = [expression.index(f"WHEN NOT ({check.passes})") for check in checks]
    assert positions == sorted(positions)


def test_reason_detail_lists_every_check_and_escapes_quotes(checks):
    expression = reason_detail_expression(checks)

    assert expression.startswith("concat_ws('; ', CASE WHEN ")
    assert expression.count("CASE WHEN NOT (") == len(checks)
    assert r"THEN 'BAD_ENUM (state IN (\'A\', \'B\'))' END" in expression


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        (
            "currency",
            [
                "NULL_KEY__currency_code",
                "BAD_TYPE__minor_units",
                "BAD_TYPE__is_active",
                "NULL_REQUIRED__currency_name",
                "NULL_REQUIRED__minor_units",
                "NULL_REQUIRED__is_active",
                "OUT_OF_RANGE",
            ],
        ),
        (
            "payment_terms",
            [
                "NULL_KEY__payment_terms_code",
                "BAD_TYPE__due_days",
                "BAD_TYPE__discount_pct",
                "BAD_TYPE__discount_days",
                "NULL_REQUIRED__description",
                "NULL_REQUIRED__due_days",
                "OUT_OF_RANGE",
                "RULE_VIOLATION",
            ],
        ),
        (
            "exchange_rate",
            [
                "NULL_KEY__rate_date",
                "NULL_KEY__currency_code",
                "BAD_TYPE__rate_date",
                "BAD_TYPE__rate_to_usd",
                "NULL_REQUIRED__rate_to_usd",
                "OUT_OF_RANGE",
                "UNKNOWN_FK__currency_code",
            ],
        ),
    ],
)
def test_checks_of_the_stage_4_sources(name, expected):
    assert [check.name for check in build_checks(CONFIG[name])] == expected


def required(*columns):
    return [f"NULL_REQUIRED__{column}" for column in columns]


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        (
            "location",
            [
                "NULL_KEY__location_id",
                "BAD_TYPE__is_active",
                "BAD_TYPE__updated_at",
                *required("location_name", "country_code", "city", "region"),
                *required("address_line1", "postal_code", "is_active", "updated_at"),
                "BAD_ENUM",
            ],
        ),
        (
            "spend_category",
            [
                "NULL_KEY__category_id",
                "BAD_TYPE__level",
                "BAD_TYPE__is_active",
                "BAD_TYPE__updated_at",
                *required("category_name", "level", "is_active", "updated_at"),
                "OUT_OF_RANGE",
                "UNKNOWN_FK__parent_category_id",
            ],
        ),
        (
            "supplier",
            [
                "NULL_KEY__supplier_id",
                "BAD_TYPE__updated_at",
                *required("supplier_name", "tax_id", "country_code", "city", "address_line1"),
                *required("spend_category_id", "payment_terms_code", "default_currency_code"),
                *required("status", "contact_email", "updated_at"),
                "BAD_ENUM",
                "UNKNOWN_FK__spend_category_id",
                "UNKNOWN_FK__payment_terms_code",
                "UNKNOWN_FK__default_currency_code",
            ],
        ),
        (
            "cost_center",
            [
                "NULL_KEY__cost_center_id",
                "BAD_TYPE__is_active",
                "BAD_TYPE__updated_at",
                *required("cost_center_name", "owner_name", "owner_email", "location_id"),
                *required("is_active", "updated_at"),
                "UNKNOWN_FK__parent_cost_center_id",
                "UNKNOWN_FK__location_id",
            ],
        ),
    ],
)
def test_checks_of_the_scd2_dimensions(name, expected):
    assert [check.name for check in build_checks(CONFIG[name])] == expected


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        (
            "supplier_invoice",
            [
                "NULL_KEY__invoice_id",
                "BAD_TYPE__invoice_date",
                "BAD_TYPE__due_date",
                "BAD_TYPE__amount",
                "BAD_TYPE__tax_amount",
                "BAD_TYPE__updated_at",
                *required("supplier_id", "invoice_date", "due_date", "currency_code"),
                *required("amount", "tax_amount", "status", "updated_at"),
                "BAD_ENUM",
                "OUT_OF_RANGE",
                "RULE_VIOLATION",
                "UNKNOWN_FK__po_id",
                "UNKNOWN_FK__supplier_id",
                "UNKNOWN_FK__currency_code",
            ],
        ),
        (
            "invoice_payment",
            [
                "NULL_KEY__payment_id",
                *required("invoice_id", "payment_date", "amount", "currency_code"),
                *required("payment_method"),
                "BAD_ENUM",
                "OUT_OF_RANGE",
                "UNKNOWN_FK__invoice_id",
                "UNKNOWN_FK__currency_code",
            ],
        ),
    ],
)
def test_checks_of_the_invoice_and_payment_facts(name, expected):
    assert [check.name for check in build_checks(CONFIG[name])] == expected


def line_checks(code, *columns):
    return [f"{code}__lines_{column}" for column in columns]


def test_checks_of_the_purchase_order_cover_header_and_lines_in_one_set():
    every_column = ("spend_category_id", "item_description", "quantity", "unit_price")

    assert [check.name for check in build_checks(CONFIG["purchase_order"])] == [
        "NULL_KEY__po_id",
        *line_checks("NULL_KEY", "line_no"),
        "BAD_TYPE__order_date",
        "BAD_TYPE__updated_at",
        *line_checks("BAD_TYPE", "line_no", "quantity", "unit_price", "line_amount"),
        *required("supplier_id", "cost_center_id", "order_date", "currency_code"),
        *required("status", "buyer_name", "updated_at", "lines"),
        *line_checks("NULL_REQUIRED", *every_column, "line_amount"),
        "BAD_ENUM",
        "RULE_VIOLATION",
        "RULE_VIOLATION__lines_unique_key",
        "OUT_OF_RANGE__lines",
        "RULE_VIOLATION__lines",
        "UNKNOWN_FK__supplier_id",
        "UNKNOWN_FK__cost_center_id",
        "UNKNOWN_FK__currency_code",
        "UNKNOWN_FK__lines_spend_category_id",
    ]


@pytest.fixture(scope="module")
def po_checks():
    return build_checks(CONFIG["purchase_order"])


def test_only_line_checks_have_a_flag(po_checks):
    of_lines = {check.name for check in po_checks if "__lines" in check.name}

    # NULL_REQUIRED__lines is about the array itself, a column of the record.
    assert {check.name for check in po_checks if check.flag} == of_lines - {"NULL_REQUIRED__lines"}


def test_no_expectation_or_quarantine_expression_contains_a_lambda(po_checks):
    """Lambdas run in the validation view; expectations read the flag columns."""
    for text in (
        *expectations(po_checks).values(),
        quarantine_filter(po_checks),
        reason_code_expression(po_checks),
        reason_detail_expression(po_checks),
    ):
        assert "->" not in text and "forall" not in text
    for check in po_checks:
        if check.flag:
            assert check.passes in (f"line_ok_{check.name}", "fk_ok_lines_spend_category_id")


def test_a_line_flag_is_wrapped_in_coalesce_true(po_checks):
    """The text only. That a flag is never NULL, for an empty array and a NULL line, is run on
    Spark in test_rules_spark.py::test_header_defects_order_date_and_empty_lines."""
    for check in po_checks:
        if check.flag:
            assert check.flag.startswith("coalesce(")
            assert check.flag.endswith(", true)")


def test_a_record_needs_at_least_one_line(po_checks):
    assert by_name(po_checks)["NULL_REQUIRED__lines"].passes == (
        "_raw.`lines` IS NOT NULL AND size(_raw.`lines`) > 0"
    )


def test_details_of_line_checks_name_the_lines(po_checks):
    details = by_name(po_checks)

    assert details["BAD_TYPE__lines_quantity"].detail == "BAD_TYPE:lines.quantity"
    assert details["NULL_KEY__lines_line_no"].detail == "NULL_KEY:lines.line_no"
    assert details["UNKNOWN_FK__lines_spend_category_id"].detail == (
        "UNKNOWN_FK:lines.spend_category_id"
    )
    assert details["OUT_OF_RANGE__lines"].detail == (
        "OUT_OF_RANGE (lines: line.quantity > 0 AND line.unit_price > 0)"
    )
    assert details["RULE_VIOLATION__lines_unique_key"].detail == (
        "RULE_VIOLATION (lines: line_no is unique)"
    )
    assert len({check.name for check in po_checks}) == len(po_checks)
