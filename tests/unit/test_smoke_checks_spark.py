"""The queries of the smoke checks, run by a local Spark session.

Each table is a temporary view with the columns that the checks read. Skipped when Java is not
available; CI installs it.
"""

import os
import shutil

import pytest

from procurement.ops.setup import OPS_TABLES
from procurement.ops.smoke_checks import SmokeError, SmokeTables, run_smoke
from procurement.rules import sql_string

pytestmark = [
    pytest.mark.spark,
    pytest.mark.skipif(
        not (os.environ.get("JAVA_HOME") or shutil.which("java")), reason="Java is not available"
    ),
]

HASH, OTHER_HASH = "a" * 64, "c" * 64
TABLES = SmokeTables(
    pipeline_package="smoke_pipeline_package",
    bronze={"supplier": "smoke_bronze_supplier", "currency": "smoke_bronze_currency"},
    supplier_invoice="smoke_supplier_invoice",
    fct_spend="smoke_fct_spend",
    ingestion_log="smoke_ingestion_log",
)

# A healthy target. Each row of ingestion_log: status, bronze, clean, quarantined.
RECORDED = (HASH,)
INVOICES = ("INV-1", "INV-2")
LOG = (("LOADED", 3, 3, 0), ("PARTIAL", 5, 4, 1), ("REJECTED", 0, 0, 0))


def literal(value: int | str | None) -> str:
    if value is None:
        return "NULL"
    return str(value) if isinstance(value, int) else sql_string(value)


def view(spark, name: str, columns, rows) -> None:
    """A view with the `columns` (name, type). SQL only: no Python worker has to start."""
    names = ", ".join(column for column, _ in columns)
    casts = ", ".join(f"CAST({column} AS {data_type}) AS {column}" for column, data_type in columns)
    # Without rows, one row of NULLs that the filter removes keeps the column types.
    values = ", ".join(
        "(" + ", ".join(literal(value) for value in row) + ")"
        for row in rows or [(None,) * len(columns)]
    )
    keep = "" if rows else " WHERE false"
    spark.sql(f"SELECT {casts} FROM VALUES {values} AS v({names}){keep}").createOrReplaceTempView(
        name
    )


def target(
    spark,
    *,
    recorded=RECORDED,
    bronze_rows=(1, 1),
    invoices=INVOICES,
    fct=INVOICES,
    log=LOG,
) -> None:
    view(
        spark,
        TABLES.pipeline_package,
        (("content_hash", "STRING"), ("recorded_at", "STRING")),
        [(value, "2026-11-28 10:00:00") for value in recorded],
    )
    for table, rows in zip(TABLES.bronze.values(), bronze_rows, strict=True):
        view(spark, table, (("id", "INT"),), [(i,) for i in range(rows)])
    for table, ids in ((TABLES.supplier_invoice, invoices), (TABLES.fct_spend, fct)):
        view(spark, table, (("invoice_id", "STRING"),), [(value,) for value in ids])
    view(
        spark,
        TABLES.ingestion_log,
        OPS_TABLES["ingestion_log"],
        [
            (1, "supplier", f"supplier/{i}.csv", bronze, clean, quarantined, 0, status, None)
            for i, (status, bronze, clean, quarantined) in enumerate(log)
        ],
    )


def failures(spark, expected: str = HASH) -> list[str]:
    """The names of the checks that fail."""
    try:
        run_smoke(spark.sql, TABLES, expected)
    except SmokeError as error:
        return [line.split()[1].rstrip(":") for line in str(error).splitlines()]
    return []


def test_a_healthy_target_passes_also_with_a_rejected_file(spark, capsys):
    target(spark)

    assert failures(spark) == []
    output = capsys.readouterr().out
    assert output.count("OK ") == 4
    assert "recorded_at 2026-11-28 10:00:00" in output


@pytest.mark.parametrize("recorded", [(OTHER_HASH,), (), (HASH, HASH), (None,)])
def test_package_fails_unless_one_row_has_the_expected_hash(spark, recorded):
    target(spark, recorded=recorded)

    assert failures(spark) == ["package"]


@pytest.mark.parametrize("value", ["unset", "unbuilt", "", "A" * 64])
def test_package_fails_for_a_value_that_is_not_a_hash_even_if_it_is_recorded(spark, value):
    target(spark, recorded=(value,))

    assert failures(spark, expected=value) == ["package"]


def test_bronze_names_the_empty_table(spark):
    target(spark, bronze_rows=(1, 0))

    with pytest.raises(SmokeError, match="FAILED bronze: no rows in: currency"):
        run_smoke(spark.sql, TABLES, HASH)


@pytest.mark.parametrize(
    ("invoices", "fct"),
    [
        pytest.param((), (), id="empty"),
        pytest.param(INVOICES, ("INV-1",), id="an invoice is missing"),
        pytest.param(("INV-1",), INVOICES, id="an extra invoice"),
        pytest.param(INVOICES, ("INV-1", "INV-1"), id="a repeated id"),
        pytest.param(INVOICES, ("INV-1", None), id="no id"),
    ],
)
def test_fct_spend_has_one_row_per_silver_invoice(spark, invoices, fct):
    target(spark, invoices=invoices, fct=fct)

    assert failures(spark) == ["fct_spend"]


@pytest.mark.parametrize(
    "log",
    [
        pytest.param((), id="empty"),
        pytest.param((*LOG, ("MISMATCH", 3, 3, 0)), id="a mismatch, even if the counts add up"),
        pytest.param((*LOG, ("LOADED", 3, 2, 0)), id="counts that do not add up"),
        pytest.param((*LOG, ("LOADED", 3, None, 0)), id="a missing count"),
        pytest.param((*LOG, ("LOADED", None, None, None)), id="no counts at all"),
    ],
)
def test_ingestion_log_reconciles(spark, log):
    target(spark, log=log)

    assert failures(spark) == ["ingestion_log"]


def test_every_failing_check_is_reported(spark):
    target(spark, recorded=(), bronze_rows=(0, 0), fct=(), log=())

    assert failures(spark) == ["package", "bronze", "fct_spend", "ingestion_log"]
