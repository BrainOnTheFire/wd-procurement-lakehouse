"""The reconcile and notify tasks against a fake `sql` function.

MERGE and event_log() exist only on Databricks; the queries inside them run on local Spark in
test_ops_sql_spark.py and test_reconcile_spark.py.
"""

import os
import runpy
from pathlib import Path

import pytest

from procurement.config import load_sources
from procurement.ops import notify, reconcile
from procurement.ops.event_log import events_of, metrics_statement
from procurement.ops.merge import rows_query
from procurement.ops.reconcile import ReconcileError, RunContext, list_files, run_reconcile
from procurement.ops.run_log import MAX_ERROR_LENGTH, RunLogEntry, run_log_statement

ROOT = Path(__file__).parents[3]
CONFIG = load_sources(ROOT / "conf" / "sources.yml")
PIPELINE_ID = "e634fd4e-5d91-471b-bc7c-d4b256ef5f77"
LANDING = "/Volumes/procurement/dev_ops/landing"
FILE = "supplier/supplier_20260104_230000.csv"


class Row(dict):
    def asDict(self):  # noqa: N802 - the name of pyspark.sql.Row
        return dict(self)


class FakeSql:
    """Answers the reads of the task; records every statement."""

    def __init__(self, counts=(), log=(), fail_on: str | None = None):
        self.counts = list(counts)
        self.log = list(log)
        self.fail_on = fail_on
        self.statements: list[str] = []

    def __call__(self, statement: str):
        self.statements.append(statement)
        # The start only: the error text goes into the run_log statement that follows.
        if self.fail_on and statement.startswith(self.fail_on):
            raise RuntimeError(f"boom in {self.fail_on}")
        rows = []
        if statement.startswith("SELECT file, job_run_id, status"):
            rows = self.log
        elif statement.startswith("WITH bronze AS") and "bronze_supplier\n" in statement:
            rows = self.counts
        return type("Result", (), {"collect": lambda _: [Row(row) for row in rows]})()

    def merges(self, table: str) -> list[str]:
        target = f"MERGE INTO `procurement`.`dev_ops`.`{table}` "
        return [s for s in self.statements if s.startswith(target)]


def count_row(bronze=8, clean=8, quarantined=0) -> dict:
    return {
        "_source_file": f"{LANDING}/{FILE}",
        "rows_bronze": bronze,
        "rows_silver_clean": clean,
        "rows_quarantined": quarantined,
        "distinct_keys": clean,
        "rows_rescued": 0,
    }


def context(state="success") -> RunContext:
    return RunContext("procurement", "dev_", PIPELINE_ID, 100, 1_000_000, state, LANDING)


def execute(sql: FakeSql, state="success", listed=None) -> None:
    files = {FILE: 1} if listed is None else listed
    ticks = iter(range(2_000_000, 2_000_100))
    run_reconcile(sql, context(state), CONFIG, lambda path: files, lambda: next(ticks))


def test_a_good_run_writes_the_three_ops_tables_and_passes():
    sql = FakeSql(counts=[count_row()])

    execute(sql)

    (ingestion,) = sql.merges("ingestion_log")
    assert f"(100, 'supplier', '{FILE}', 8, 8, 0, 0, 'LOADED', NULL)" in ingestion
    assert "ON t.source = s.source AND t.file = s.file" in ingestion
    assert len(sql.merges("expectation_metrics")) == 1
    (log,) = sql.merges("run_log")
    assert "(100, 'ingest_pipeline', NULL, NULL, 'SUCCESS', NULL)" in log
    assert "(100, 'reconcile', 2000000, 2000001, 'SUCCESS', NULL)" in log


def test_it_counts_the_rows_of_every_source_and_changes_no_business_table():
    sql = FakeSql()

    execute(sql, listed={})

    counted = [s for s in sql.statements if s.startswith("WITH bronze AS")]
    assert len(counted) == len(CONFIG)
    assert all(
        s.startswith(("SELECT", "WITH", "MERGE INTO `procurement`.`dev_ops`."))
        for s in sql.statements
    )


def test_nothing_to_check_is_a_success_without_an_ingestion_merge():
    sql = FakeSql(log=[{"file": FILE, "job_run_id": 99, "status": "LOADED"}], counts=[count_row()])

    execute(sql)

    assert sql.merges("ingestion_log") == []
    assert "'reconcile', 2000000, 2000001, 'SUCCESS'" in sql.merges("run_log")[0]


@pytest.mark.parametrize(
    ("counts", "expected"),
    [([count_row(8, 5, 2)], "MISMATCH"), ([], "REJECTED EMPTY_FILE")],
)
def test_a_problem_is_stored_before_the_task_fails(counts, expected):
    sql = FakeSql(counts=counts)

    with pytest.raises(ReconcileError, match=expected):
        execute(sql)

    assert len(sql.merges("ingestion_log")) == 1
    assert len(sql.merges("expectation_metrics")) == 1
    (log,) = sql.merges("run_log")
    assert "'FAILED'" in log and expected in log


def test_a_failed_pipeline_fails_the_task_and_is_in_run_log():
    sql = FakeSql(counts=[count_row()])

    with pytest.raises(ReconcileError, match="ingest_pipeline did not succeed: failed"):
        execute(sql, state="failed")

    assert "(100, 'ingest_pipeline', NULL, NULL, 'FAILED', NULL)" in sql.merges("run_log")[0]


def test_a_metrics_error_fails_the_task_without_hiding_the_reconciliation():
    metrics = "MERGE INTO `procurement`.`dev_ops`.`expectation_metrics`"
    sql = FakeSql(counts=[count_row(8, 5, 2)], fail_on=metrics)

    with pytest.raises(ReconcileError) as error:
        execute(sql)

    first, second = str(error.value).split("\n")[:2]
    assert first.startswith("MISMATCH")
    assert second.startswith("expectation metrics: RuntimeError")
    assert len(sql.merges("ingestion_log")) == 1
    assert "'FAILED'" in sql.merges("run_log")[0]


def test_an_unexpected_error_is_written_to_run_log_and_raised():
    sql = FakeSql(fail_on="WITH bronze AS")

    with pytest.raises(RuntimeError, match="boom"):
        execute(sql)

    assert "RuntimeError: boom" in sql.merges("run_log")[0]
    assert sql.merges("ingestion_log") == []


def test_the_log_is_read_before_the_volume_is_listed():
    sql = FakeSql()
    order = []

    def listing(path):
        order.append((path, len(sql.statements)))
        return {}

    run_reconcile(sql, context(), CONFIG, listing)

    # One statement so far, the log; every count comes after the listing.
    assert order == [(LANDING, 1)]


# --- the Volume listing --------------------------------------------------------------------


def test_files_are_listed_with_their_path_and_time(tmp_path):
    (tmp_path / "supplier" / "late").mkdir(parents=True)
    for name in ("supplier/a.csv", "supplier/late/b.csv"):
        (tmp_path / name).write_text("")
        os.utime(tmp_path / name, ns=(1_700_000_000_123_000_000,) * 2)

    assert list_files(str(tmp_path)) == {
        "supplier/a.csv": 1_700_000_000_123,
        "supplier/late/b.csv": 1_700_000_000_123,
    }


def test_a_missing_landing_path_is_an_error_not_an_empty_listing(tmp_path):
    with pytest.raises(FileNotFoundError):
        list_files(str(tmp_path / "nowhere"))


# --- notify --------------------------------------------------------------------------------


@pytest.mark.parametrize("fail_on", [None, "MERGE"], ids=["logged", "run_log fails"])
def test_notify_always_fails(fail_on):
    sql = FakeSql(fail_on=fail_on)

    with pytest.raises(notify.JobRunFailed, match="run 100 failed: ingest_pipeline=success"):
        notify.run_notify(sql, "procurement", "dev_", 100, "success", "failed", lambda: 5)

    (log,) = sql.merges("run_log")
    assert "(100, 'notify_on_failure', 5, 5, 'FAILED', " in log


# --- statements ----------------------------------------------------------------------------


def test_a_long_error_message_is_cut_in_run_log():
    entry = RunLogEntry("reconcile", "FAILED", error_message="x" * (MAX_ERROR_LENGTH + 1))

    statement = run_log_statement("procurement", "dev_", 1, [entry])

    assert "x" * MAX_ERROR_LENGTH in statement
    assert "x" * (MAX_ERROR_LENGTH + 1) not in statement


def test_a_row_with_other_columns_is_refused():
    with pytest.raises(ValueError, match="needs the columns"):
        rows_query("run_log", [{"job_run_id": 1}])


@pytest.mark.parametrize("value", ["", "not-an-id", "{{tasks.x.id}}", f"{PIPELINE_ID}') --"])
def test_only_a_pipeline_id_goes_into_the_event_log_call(value):
    with pytest.raises(ValueError):
        events_of(value)


def test_metrics_are_merged_by_run_update_and_expectation():
    statement = metrics_statement("procurement", "dev_", PIPELINE_ID, 100, 1_000)

    assert f"event_log('{PIPELINE_ID}')" in statement
    assert "timestamp_millis(1000)" in statement
    assert (
        "ON t.job_run_id <=> s.job_run_id AND t.update_id <=> s.update_id AND t.flow <=> s.flow "
        "AND t.dataset <=> s.dataset AND t.expectation <=> s.expectation"
    ) in statement


# --- entry points --------------------------------------------------------------------------


@pytest.mark.parametrize(("script", "module"), [("reconcile", reconcile), ("notify", notify)])
def test_the_entry_points_call_the_package(script, module, monkeypatch):
    called = []
    monkeypatch.setattr(module, "main", lambda: called.append(script))

    runpy.run_path(str(ROOT / "jobs" / f"{script}.py"), run_name="__main__")

    assert called == [script]


def test_the_command_lines_accept_what_a_job_passes():
    args = reconcile.parse_args(
        [
            "--catalog=procurement",
            "--schema-prefix=",
            "--sources-path=/Workspace/x/conf/sources.yml",
            f"--pipeline-id={PIPELINE_ID}",
            "--job-run-id=454492775927400",
            "--job-start-ms=1795865015297",
            "--pipeline-state=success",
            "--landing-path=/Volumes/procurement/ops/landing",
        ]
    )
    failed = notify.parse_args(
        [
            "--catalog=procurement",
            "--schema-prefix=dev_",
            "--job-run-id=1",
            "--pipeline-state=success",
            "--reconcile-state=failed",
        ]
    )

    assert (args.schema_prefix, args.job_run_id) == ("", 454492775927400)
    assert args.landing_path == "/Volumes/procurement/ops/landing"
    assert failed.reconcile_state == "failed"
