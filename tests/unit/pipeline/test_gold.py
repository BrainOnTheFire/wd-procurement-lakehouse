"""Run gold.py with stand-ins for Lakeflow and Spark.

These tests cover what the code asks for, not what Lakeflow does with it. What the queries
return is covered by tests/unit/test_marts_spark.py.
"""

import runpy
import sys
import types
from pathlib import Path

import pyspark
import pytest

from procurement.pipeline import marts

ROOT = Path(__file__).parents[3]
SILVER, GOLD = "test.silver", "test.gold"
MARTS = ("fct_spend", "supplier_payment_performance", "spend_by_category_month")


class FakeFrame(str):
    """The text of a query or table name, followed by the DataFrame calls made on it."""

    def __new__(cls, source: str, *calls):
        frame = super().__new__(cls, source)
        frame.calls = calls
        return frame

    def crossJoin(self, other):
        return FakeFrame(self, *self.calls, ("crossJoin", str(other)))

    def drop(self, *columns):
        return FakeFrame(self, *self.calls, ("drop", *columns))


class FakePipelines(types.ModuleType):
    """Records the datasets that the pipeline code defines."""

    def __init__(self):
        super().__init__("pyspark.pipelines")
        self.datasets = {}  # name -> (kind, function)

    def _register(self, kind, name):
        def register(function):
            assert name not in self.datasets
            self.datasets[name] = (kind, function)
            return function

        return register

    def temporary_view(self, *, name):
        return self._register("temporary_view", name)

    def materialized_view(self, *, name, comment):
        return self._register("materialized_view", name)

    def expect_or_fail(self, name, predicate):
        def register(function):
            function.failing = {name: predicate}
            return function

        return register

    def expect_all(self, rules):
        # It is written below the dataset decorator, so it runs first.
        def register(function):
            function.expected = rules
            return function

        return register


@pytest.fixture(scope="module")
def pipeline():
    fake = FakePipelines()
    conf = {"procurement.silver_schema": SILVER, "procurement.gold_schema": GOLD}
    spark = types.SimpleNamespace(
        conf=types.SimpleNamespace(get=conf.__getitem__),
        sql=FakeFrame,  # a dataset then compares equal to the text of its query
        read=types.SimpleNamespace(table=FakeFrame),
    )
    builder = types.SimpleNamespace(getOrCreate=lambda: spark)
    with pytest.MonkeyPatch.context() as patch:
        patch.setitem(sys.modules, "pyspark.pipelines", fake)
        patch.setattr(pyspark, "pipelines", fake, raising=False)
        patch.setattr("pyspark.sql.SparkSession", types.SimpleNamespace(builder=builder))
        runpy.run_path(str(ROOT / "src" / "procurement" / "pipeline" / "gold.py"))
        yield fake


def test_gold_is_three_materialized_views_and_two_temporary_views(pipeline):
    kinds = {name: kind for name, (kind, _) in pipeline.datasets.items()}

    assert kinds == {
        marts.TIME_ZONE_GUARD_VIEW: "temporary_view",
        marts.PAYMENT_CHECKS_VIEW: "temporary_view",
        **{f"{GOLD}.{mart}": "materialized_view" for mart in MARTS},
    }


@pytest.mark.parametrize(
    ("name", "query"),
    [
        (marts.TIME_ZONE_GUARD_VIEW, "SELECT current_timezone() AS tz"),
        (marts.PAYMENT_CHECKS_VIEW, marts.invoice_payment_checks_query(SILVER)),
        (f"{GOLD}.fct_spend", marts.fct_spend_query(SILVER)),
        (
            f"{GOLD}.supplier_payment_performance",
            marts.supplier_payment_performance_query(SILVER, GOLD),
        ),
        (f"{GOLD}.spend_by_category_month", marts.spend_by_category_month_query(SILVER, GOLD)),
    ],
)
def test_each_dataset_runs_its_query(pipeline, name, query):
    _, function = pipeline.datasets[name]

    assert function() == query


def test_the_expectations_warn_on_their_datasets(pipeline):
    """expect_all keeps the rows; the fake has no decorator that drops or fails."""
    expected = {
        name: function.expected
        for name, (_, function) in pipeline.datasets.items()
        if hasattr(function, "expected")
    }

    assert expected == {
        marts.PAYMENT_CHECKS_VIEW: marts.PAYMENT_EXPECTATIONS,
        f"{GOLD}.fct_spend": marts.FCT_SPEND_EXPECTATIONS,
        f"{GOLD}.spend_by_category_month": marts.SPEND_BY_CATEGORY_EXPECTATIONS,
    }


def test_only_the_time_zone_guard_can_fail_an_update(pipeline):
    failing = {
        name: function.failing
        for name, (_, function) in pipeline.datasets.items()
        if hasattr(function, "failing")
    }

    assert failing == {marts.TIME_ZONE_GUARD_VIEW: {"session_time_zone_is_utc": "tz = 'UTC'"}}


def test_fct_spend_reads_the_guard_so_that_the_guard_runs(pipeline):
    """Lakeflow does not evaluate the expectations of a view that no table reads."""
    calls = {name: function().calls for name, (_, function) in pipeline.datasets.items()}

    # One row, so the cross join adds no invoice, and its column is dropped again.
    assert calls.pop(f"{GOLD}.fct_spend") == (
        ("crossJoin", marts.TIME_ZONE_GUARD_VIEW),
        ("drop", "tz"),
    )
    assert set(calls.values()) == {()}


@pytest.mark.parametrize("mart", ["supplier_payment_performance", "spend_by_category_month"])
def test_the_other_marts_come_after_the_guard(pipeline, mart):
    """They read fct_spend, so a failed guard stops them too."""
    _, function = pipeline.datasets[f"{GOLD}.{mart}"]

    assert f"FROM {GOLD}.fct_spend" in function()
