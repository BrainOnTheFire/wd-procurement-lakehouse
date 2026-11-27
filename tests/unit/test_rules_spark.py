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
    fk_flag_expression,
    quarantine_expressions,
    reference_alias,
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


def literal(value: str | None) -> str:
    return "CAST(NULL AS STRING)" if value is None else f"'{value}'"


def split(spark, source: SourceConfig, rows: dict, referenced: dict | None = None):
    """Run the quality split. `rows` maps a row id to its values in bronze column order.

    Returns (ids in clean, {id: quarantine row}, the validation DataFrame).
    """
    names = [field.name for field in source.fields]
    values = ", ".join(
        "("
        + ", ".join(
            [
                *map(literal, row),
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
    for column, keys in (referenced or {}).items():
        alias = reference_alias(column)
        view.createOrReplaceTempView("rows_to_check")
        known = ", ".join(f"({literal(key)})" for key in keys)
        view = spark.sql(
            f"SELECT * FROM rows_to_check LEFT JOIN VALUES {known} AS ref({alias}) "
            f"ON `{column}` = {alias}"
        )
        view = view.selectExpr(
            "*", f"{fk_flag_expression(column)} AS {fk_flag_column(column)}"
        ).drop(alias)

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
