"""Run silver.py with stand-ins for Lakeflow and Spark.

These tests cover what the code asks for, not what Lakeflow does with it.
"""

import runpy
import sys
import types
from graphlib import TopologicalSorter
from pathlib import Path

import pyspark
import pytest

from procurement.config import load_sources
from procurement.pipeline.columns import (
    columns_not_in_target,
    exploded_line_expressions,
    line_flag_expressions,
    validation_expressions,
)
from procurement.rules import build_checks, expectations, quarantine_filter

ROOT = Path(__file__).parents[3]
SOURCES_PATH = ROOT / "conf" / "sources.yml"
CONFIG = load_sources(SOURCES_PATH)
SILVER = "test.silver"
SCD1 = ("currency", "payment_terms", "exchange_rate")
SCD2 = ("location", "spend_category", "supplier", "cost_center")
FACTS = ("purchase_order", "supplier_invoice", "invoice_payment")
ENABLED = tuple(CONFIG)  # every source of the config gets silver tables
SELF_REFERENCES = {
    "spend_category": ("parent_category_id", "category_id"),
    "cost_center": ("parent_cost_center_id", "cost_center_id"),
}


class FakeFrame:
    """Records the calls of one DataFrame chain, starting with the table that was read."""

    def __init__(self, calls: list):
        self.calls = calls

    def __getattr__(self, method):
        def call(*args):
            self.calls.append((method, *args))
            return self

        return call

    def __getitem__(self, column):
        return column


class FakeReader:
    def __init__(self, kind: str):
        self.kind = kind

    def table(self, name):
        return FakeFrame([(self.kind, name)])


class FakeSpark:
    def __init__(self, conf: dict):
        self.conf = types.SimpleNamespace(get=conf.__getitem__)
        self.read = FakeReader("read")
        self.readStream = FakeReader("readStream")


class FakePipelines(types.ModuleType):
    """Records what the pipeline code defines."""

    def __init__(self):
        super().__init__("pyspark.pipelines")
        self.views = {}
        self.tables = {}
        self.expectations = {}  # by function name, then moved to the table name
        self.streaming_tables = []
        self.flows = {}

    def temporary_view(self, *, name):
        def register(function):
            assert name not in self.views
            self.views[name] = function
            return function

        return register

    def table(self, *, name, comment):
        def register(function):
            assert name not in self.tables
            self.tables[name] = function
            if hasattr(function, "expected"):
                self.expectations[name] = function.expected
            return function

        return register

    def expect_all_or_drop(self, rules):
        # It is written below @dp.table, so it runs first.
        def register(function):
            function.expected = rules
            return function

        return register

    def create_streaming_table(self, *, name, comment):
        self.streaming_tables.append(name)

    def create_auto_cdc_flow(self, **arguments):
        assert arguments["target"] not in self.flows
        self.flows[arguments["target"]] = arguments


@pytest.fixture(scope="module")
def pipeline():
    fake = FakePipelines()
    spark = FakeSpark(
        {"procurement.sources_path": str(SOURCES_PATH), "procurement.silver_schema": SILVER}
    )
    builder = types.SimpleNamespace(getOrCreate=lambda: spark)
    with pytest.MonkeyPatch.context() as patch:
        patch.setitem(sys.modules, "pyspark.pipelines", fake)
        patch.setattr(pyspark, "pipelines", fake, raising=False)
        patch.setattr("pyspark.sql.SparkSession", types.SimpleNamespace(builder=builder))
        runpy.run_path(str(ROOT / "src" / "procurement" / "pipeline" / "silver.py"))
        yield fake


def test_every_source_gets_silver_tables(pipeline):
    views = [f"validation_{name}" for name in ENABLED]
    views.insert(views.index("validation_purchase_order") + 1, "exploded_purchase_order_line")
    assert list(pipeline.views) == views
    # The lines have no clean or quarantine table of their own: they are checked with their PO.
    assert sorted(pipeline.tables) == sorted(
        f"{SILVER}.{table}"
        for name in ENABLED
        for table in (f"silver_{name}_clean", f"quarantine_{name}")
    )
    targets = [f"{SILVER}.{name}" for name in ENABLED]
    targets.insert(targets.index(f"{SILVER}.purchase_order") + 1, f"{SILVER}.purchase_order_line")
    assert pipeline.streaming_tables == targets
    assert list(pipeline.flows) == targets


def test_the_lines_are_exploded_from_the_clean_purchase_orders_only(pipeline, referenced):
    calls = pipeline.views["exploded_purchase_order_line"]().calls

    explode, flatten = exploded_line_expressions(CONFIG["purchase_order"])
    assert calls == [
        ("readStream", f"{SILVER}.silver_purchase_order_clean"),
        ("selectExpr", *explode),
        ("selectExpr", *flatten),
    ]
    assert referenced == []


def test_the_lines_are_loaded_by_auto_cdc_with_the_sequence_of_their_po(pipeline):
    assert pipeline.flows[f"{SILVER}.purchase_order_line"] == {
        "target": f"{SILVER}.purchase_order_line",
        "source": "exploded_purchase_order_line",
        "keys": ["po_id", "line_no"],
        "sequence_by": "updated_at",
        "stored_as_scd_type": 1,
    }


def test_line_references_are_cross_joined_before_the_line_flags(pipeline, referenced):
    source = CONFIG["purchase_order"]

    calls = pipeline.views["validation_purchase_order"]().calls

    categories = referenced[-1]
    assert categories.calls == [
        ("read", f"{SILVER}.spend_category"),
        ("where", "__END_AT IS NULL"),
        ("selectExpr", "collect_set(`category_id`) AS `_ref_lines_spend_category_id`"),
    ]
    cross_join, flags, drop = calls[-3:]
    assert cross_join == ("crossJoin", categories)
    assert flags == ("selectExpr", "*", *line_flag_expressions(source))
    assert drop == ("drop", "_ref_lines_spend_category_id")


@pytest.mark.parametrize("name", ENABLED)
def test_referenced_sources_come_first_in_the_config(name):
    """Lakeflow does not need this order; it keeps sources.yml readable as a dependency list."""
    lines = CONFIG[name].lines
    line_targets = set(lines.foreign_keys.values()) if lines else set()
    earlier = set(ENABLED[: ENABLED.index(name)])

    assert set(CONFIG[name].foreign_keys.values()) | line_targets <= earlier | {name}


@pytest.mark.parametrize("name", ENABLED)
def test_the_view_reads_its_bronze_table(pipeline, name):
    """The functions run after the loop has finished, as they do in Lakeflow."""
    calls = pipeline.views[f"validation_{name}"]().calls

    assert calls[:2] == [
        ("readStream", f"bronze_{name}"),
        ("selectExpr", *validation_expressions(CONFIG[name])),
    ]


@pytest.fixture
def referenced(monkeypatch):
    """The batch reads that happen while a test runs: the lookups of referenced keys."""
    frames = []
    original = FakeReader.table

    def table(reader, name):
        frame = original(reader, name)
        if reader.kind == "read":
            frames.append(frame)
        return frame

    monkeypatch.setattr(FakeReader, "table", table)
    return frames


def test_foreign_keys_are_joined_to_the_distinct_keys_of_the_silver_table(pipeline, referenced):
    calls = pipeline.views["validation_exchange_rate"]().calls

    (keys,) = referenced
    assert keys.calls == [
        ("read", f"{SILVER}.currency"),
        ("selectExpr", "`currency_code` AS `_ref_currency_code`"),
        ("distinct",),
    ]
    join, flag, drop = calls[2:]
    assert (join[0], join[1], join[3]) == ("join", keys, "left")
    assert flag == (
        "selectExpr",
        "*",
        "`currency_code` IS NULL OR `_ref_currency_code` IS NOT NULL AS fk_ok_currency_code",
    )
    assert drop == ("drop", "_ref_currency_code")


def test_a_lookup_in_an_scd2_table_reads_current_versions_only(pipeline, referenced):
    pipeline.views["validation_supplier_invoice"]()

    orders, supplier, currency = referenced
    assert [call[0] for call in orders.calls] == ["read", "selectExpr", "distinct"]  # SCD-1
    assert supplier.calls[:2] == [("read", f"{SILVER}.supplier"), ("where", "__END_AT IS NULL")]
    assert [call[0] for call in currency.calls] == ["read", "selectExpr", "distinct"]


@pytest.mark.parametrize("name", SELF_REFERENCES)
def test_a_self_reference_reads_the_keys_of_its_bronze_table(pipeline, referenced, name):
    column, key = SELF_REFERENCES[name]

    pipeline.views[f"validation_{name}"]()

    assert referenced[0].calls == [
        ("read", f"bronze_{name}"),
        ("selectExpr", f"`{key}` AS `_ref_{column}`"),
        ("distinct",),
    ]


def test_silver_tables_do_not_depend_on_each_other_in_a_cycle(pipeline, referenced):
    reads = {}
    for name in ENABLED:
        referenced.clear()
        pipeline.views[f"validation_{name}"]()
        tables = [frame.calls[0][1] for frame in referenced]
        reads[name] = {t.removeprefix(f"{SILVER}.") for t in tables if t.startswith(f"{SILVER}.")}

    assert reads["supplier"] == {"spend_category", "payment_terms", "currency"}
    assert reads["cost_center"] == {"location"}
    assert reads["purchase_order"] == {"supplier", "cost_center", "currency", "spend_category"}
    assert reads["supplier_invoice"] == {"purchase_order", "supplier", "currency"}
    assert reads["invoice_payment"] == {"supplier_invoice", "currency"}
    # static_order raises CycleError, also for a table that reads itself.
    assert set(TopologicalSorter(reads).static_order()) == set(ENABLED)


@pytest.mark.parametrize("name", ENABLED)
def test_clean_and_quarantine_split_the_view(pipeline, name):
    checks = build_checks(CONFIG[name])
    clean = f"{SILVER}.silver_{name}_clean"
    quarantine = f"{SILVER}.quarantine_{name}"

    assert pipeline.tables[clean]().calls == [("readStream", f"validation_{name}")]
    assert pipeline.expectations[clean] == expectations(checks)
    read, where, select = pipeline.tables[quarantine]().calls
    assert read == ("readStream", f"validation_{name}")
    assert where == ("where", quarantine_filter(checks))
    assert select[1] == "_raw.*"
    assert quarantine not in pipeline.expectations


@pytest.mark.parametrize("name", SCD2)
def test_dimensions_keep_history_of_the_tracked_columns(pipeline, name):
    assert pipeline.flows[f"{SILVER}.{name}"] == {
        "target": f"{SILVER}.{name}",
        "source": f"{SILVER}.silver_{name}_clean",
        "keys": list(CONFIG[name].keys),
        "sequence_by": "updated_at",
        "stored_as_scd_type": 2,
        "track_history_column_list": list(CONFIG[name].track_history_columns),
        "except_column_list": columns_not_in_target(CONFIG[name]),
    }


@pytest.mark.parametrize(
    ("name", "sequence_by"),
    [
        *((name, "_file_modification_time") for name in SCD1),
        ("purchase_order", "updated_at"),
        ("supplier_invoice", "updated_at"),
        ("invoice_payment", "_file_modification_time"),
    ],
)
def test_silver_is_loaded_by_auto_cdc_from_clean(pipeline, name, sequence_by):
    assert pipeline.flows[f"{SILVER}.{name}"] == {
        "target": f"{SILVER}.{name}",
        "source": f"{SILVER}.silver_{name}_clean",
        "keys": list(CONFIG[name].keys),
        "sequence_by": sequence_by,
        "stored_as_scd_type": 1,
        "except_column_list": columns_not_in_target(CONFIG[name]),
    }
