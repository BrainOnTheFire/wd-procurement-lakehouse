"""The entry point of apply_tags: it reads the sources and runs the tags on the Spark session."""

import runpy
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).parents[3]


class FakeResult:
    def collect(self):
        return []


def run_entry_point(monkeypatch, *arguments):
    statements = []

    class FakeSpark:
        def sql(self, statement):
            statements.append(statement)
            return FakeResult()

    class FakeBuilder:
        def getOrCreate(self):
            return FakeSpark()

    class FakeSparkSession:
        builder = FakeBuilder()

    monkeypatch.setattr("pyspark.sql.SparkSession", FakeSparkSession)
    script = ROOT / "jobs" / "apply_tags.py"
    monkeypatch.setattr(sys, "argv", [str(script), *arguments])
    runpy.run_path(str(script), run_name="__main__")
    return statements


def test_the_entry_point_reads_the_tags_of_the_target_and_sets_the_schema_tags(monkeypatch):
    statements = run_entry_point(
        monkeypatch,
        "--catalog=procurement",
        "--schema-prefix=dev_",
        f"--sources-path={ROOT / 'conf' / 'sources.yml'}",
    )

    # An empty catalog: nothing to tag but the schemas.
    altered = [s for s in statements if s.startswith("ALTER")]
    assert len(altered) == 4
    assert all(s.startswith("ALTER SCHEMA `procurement`.`dev_") for s in altered)


def test_names_that_do_not_fit_into_sql_text_are_rejected_before_any_statement(monkeypatch):
    with pytest.raises(ValueError, match="invalid catalog"):
        run_entry_point(
            monkeypatch,
            "--catalog=Procurement; DROP",
            "--schema-prefix=dev_",
            f"--sources-path={ROOT / 'conf' / 'sources.yml'}",
        )
