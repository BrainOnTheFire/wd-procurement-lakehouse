"""Run bronze.py with stand-ins for Lakeflow and Spark.

`pyspark.pipelines` exists only on Databricks (and in newer PySpark than the one used here), so
these tests cover what the code asks for, not what Auto Loader does with it.
"""

import runpy
import sys
import types
from pathlib import Path

import pyspark
import pytest

from procurement.config import load_sources
from procurement.pipeline.options import auto_loader_options

ROOT = Path(__file__).parents[3]
SOURCES_PATH = ROOT / "conf" / "sources.yml"
CONFIG = load_sources(SOURCES_PATH)
LANDING = "/Volumes/test/ops/landing"


class FakeStream:
    """Records the calls of one `spark.readStream` chain."""

    def __init__(self):
        self.calls = {}

    def format(self, name):
        self.calls["format"] = name
        return self

    def options(self, **options):
        self.calls["options"] = options
        return self

    def schema(self, schema):
        self.calls["schema"] = schema
        return self

    def load(self, path):
        self.calls["path"] = path
        return self

    def selectExpr(self, *expressions):
        self.calls["select"] = expressions
        return self


class FakeSpark:
    def __init__(self, conf: dict):
        self.conf = types.SimpleNamespace(get=conf.__getitem__)

    @property
    def readStream(self):
        return FakeStream()


@pytest.fixture
def tables(monkeypatch) -> dict:
    """Table name -> the function that `@dp.table` received."""
    registered = {}

    def table(*, name, comment):
        def register(function):
            assert name not in registered
            registered[name] = function
            return function

        return register

    pipelines = types.ModuleType("pyspark.pipelines")
    pipelines.table = table
    monkeypatch.setitem(sys.modules, "pyspark.pipelines", pipelines)
    monkeypatch.setattr(pyspark, "pipelines", pipelines, raising=False)

    spark = FakeSpark(
        {"procurement.sources_path": str(SOURCES_PATH), "procurement.landing_path": LANDING}
    )
    builder = types.SimpleNamespace(getOrCreate=lambda: spark)
    monkeypatch.setattr("pyspark.sql.SparkSession", types.SimpleNamespace(builder=builder))

    runpy.run_path(str(ROOT / "src" / "procurement" / "pipeline" / "bronze.py"))
    return registered


def test_one_table_per_source(tables):
    assert list(tables) == [f"bronze_{name}" for name in CONFIG]


@pytest.mark.parametrize("name", CONFIG)
def test_each_table_reads_its_own_source(tables, name):
    """The functions run after the loop has finished, as they do in Lakeflow."""
    calls = tables[f"bronze_{name}"]().calls

    assert calls["format"] == "cloudFiles"
    assert calls["options"] == auto_loader_options(CONFIG[name])
    assert calls["schema"] == CONFIG[name].schema
    assert calls["path"] == f"{LANDING}/{name}/"


def test_metadata_columns_are_added(tables):
    assert tables["bronze_supplier"]().calls["select"] == (
        "*",
        "_metadata.file_path AS _source_file",
        "_metadata.file_modification_time AS _file_modification_time",
        "current_timestamp() AS _ingested_at",
    )
