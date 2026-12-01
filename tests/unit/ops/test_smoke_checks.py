"""The smoke checks without Spark: table names, and how the task runs and reports its checks.

tests/unit/test_smoke_checks_spark.py runs the queries themselves.
"""

import types
from pathlib import Path

import pytest

from procurement.config import load_sources
from procurement.ops import smoke_checks
from procurement.ops.smoke_checks import SmokeError, run_smoke, smoke_tables

SOURCES = load_sources(Path(__file__).parents[3] / "conf" / "sources.yml")
HASH = "a" * 64


@pytest.mark.parametrize(("prefix", "schema"), [("dev_", "dev_"), ("", "")])
def test_the_tables_are_those_of_the_target(prefix, schema):
    tables = smoke_tables("procurement", prefix, SOURCES)

    assert tables.pipeline_package == f"procurement.{schema}ops.pipeline_package"
    assert tables.ingestion_log == f"procurement.{schema}ops.ingestion_log"
    assert tables.supplier_invoice == f"procurement.{schema}silver.supplier_invoice"
    assert tables.fct_spend == f"procurement.{schema}gold.fct_spend"
    assert tables.bronze["supplier"] == f"procurement.{schema}bronze.bronze_supplier"


def test_every_source_has_its_bronze_table_checked():
    tables = smoke_tables("procurement", "", SOURCES)

    assert sorted(tables.bronze) == sorted(SOURCES)
    assert len(tables.bronze) == 10


@pytest.mark.parametrize(("catalog", "prefix"), [("a;b", ""), ("procurement", "x.")])
def test_a_name_that_could_change_the_sql_is_refused(catalog, prefix):
    with pytest.raises(ValueError):
        smoke_tables(catalog, prefix, SOURCES)


class FailingSql:
    """Every query fails, for example because nothing is set up."""

    def __init__(self):
        self.statements = []

    def __call__(self, statement):
        self.statements.append(statement)
        raise RuntimeError("TABLE_OR_VIEW_NOT_FOUND")


def test_a_query_that_fails_does_not_hide_the_other_checks(capsys):
    sql = FailingSql()

    with pytest.raises(SmokeError) as failure:
        run_smoke(sql, smoke_tables("procurement", "", SOURCES), HASH)

    assert len(sql.statements) == len(smoke_checks.checks(HASH)) == 4
    message = str(failure.value)
    for name, _ in smoke_checks.checks(HASH):
        assert f"FAILED {name}: RuntimeError: TABLE_OR_VIEW_NOT_FOUND" in message
    assert capsys.readouterr().out.count("FAILED") == 4


class HealthySql:
    """Answers each check's query with the rows of a healthy target, so every check runs to its end.

    A FailingSql stops each check at its first statement and would never see a later write.
    """

    def __init__(self, tables):
        self.tables = tables
        self.statements = []

    def __call__(self, statement):
        self.statements.append(statement)
        return types.SimpleNamespace(collect=lambda: self.rows(statement))

    def rows(self, statement):
        if self.tables.pipeline_package in statement:
            return [{"content_hash": HASH, "recorded_at": "2026-11-28 10:00:00"}]
        if self.tables.fct_spend in statement:
            return [{"row_count": 2, "ids": 2, "invoices": 2}]
        if self.tables.ingestion_log in statement:
            return [{"files": 3, "mismatches": 0, "unbalanced": 0}]
        if all(table in statement for table in self.tables.bronze.values()):
            return [{"source": source, "row_count": 1} for source in self.tables.bronze]
        raise AssertionError(f"unexpected statement: {statement}")


def test_the_smoke_task_writes_nothing(capsys):
    tables = smoke_tables("procurement", "", SOURCES)
    sql = HealthySql(tables)

    run_smoke(sql, tables, HASH)

    assert capsys.readouterr().out.count("OK ") == len(smoke_checks.checks(HASH))
    assert len(sql.statements) >= len(smoke_checks.checks(HASH))
    assert all(s.lstrip().startswith(("SELECT", "WITH")) for s in sql.statements)
