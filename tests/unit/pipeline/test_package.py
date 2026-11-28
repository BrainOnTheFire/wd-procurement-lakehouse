"""Run package.py with stand-ins for Lakeflow and Spark: what it records, and from where."""

import runpy
import sys
import types
from pathlib import Path

import pyspark
import pytest

import procurement
from procurement import build_info
from procurement.pipeline.package_record import record_query

ROOT = Path(__file__).parents[3]
OPS = "test.ops"


@pytest.fixture
def imported_build(monkeypatch) -> build_info.BuildInfo:
    """A build information module in memory, as an installed wheel would provide it."""
    info = build_info.BuildInfo("a" * 64, "b" * 40, True, "2026-11-28T10:00:00+00:00")
    module = types.ModuleType(build_info.BUILD_INFO_MODULE)
    exec(build_info.render_module(info), module.__dict__)
    monkeypatch.setitem(sys.modules, build_info.BUILD_INFO_MODULE, module)
    return info


@pytest.fixture
def datasets(monkeypatch) -> dict:
    found = {}

    def materialized_view(*, name, comment):
        def register(function):
            found[name] = function
            return function

        return register

    fake = types.ModuleType("pyspark.pipelines")
    fake.materialized_view = materialized_view
    # Only the schema may come from the pipeline configuration, never a recorded value.
    spark = types.SimpleNamespace(
        conf=types.SimpleNamespace(get={"procurement.ops_schema": OPS}.__getitem__),
        sql=lambda query: query,
    )
    builder = types.SimpleNamespace(getOrCreate=lambda: spark)
    monkeypatch.setitem(sys.modules, "pyspark.pipelines", fake)
    monkeypatch.setattr(pyspark, "pipelines", fake, raising=False)
    monkeypatch.setattr("pyspark.sql.SparkSession", types.SimpleNamespace(builder=builder))
    runpy.run_path(str(ROOT / "src" / "procurement" / "pipeline" / "package.py"))
    return found


def test_it_defines_one_materialized_view_in_the_ops_schema(datasets):
    assert list(datasets) == [f"{OPS}.pipeline_package"]


def test_it_records_the_build_information_of_the_imported_package(imported_build, datasets):
    query = datasets[f"{OPS}.pipeline_package"]()

    assert query == record_query(imported_build, procurement.__version__)
    assert imported_build.content_hash in query


def test_a_package_without_build_information_is_recorded_as_unbuilt(datasets):
    assert "'unbuilt' AS content_hash" in datasets[f"{OPS}.pipeline_package"]()
