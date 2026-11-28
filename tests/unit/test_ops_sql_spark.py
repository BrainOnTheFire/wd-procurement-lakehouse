"""The queries inside the MERGE statements of the ops tables, on local Spark.

MERGE needs Delta and event_log() needs Databricks, so only their source queries run here: the
event log is a view that has the three columns the query reads.
"""

import json
import os
import shutil

import pytest

from procurement.ops.event_log import metrics_query
from procurement.ops.merge import rows_query
from procurement.ops.setup import OPS_TABLES

pytestmark = [
    pytest.mark.spark,
    pytest.mark.skipif(
        not (os.environ.get("JAVA_HOME") or shutil.which("java")), reason="Java is not available"
    ),
]


def test_rows_come_back_with_the_types_of_the_table(spark):
    message = "MISMATCH supplier/it's.csv: a \\ b\nBAD_ENUM (status IN ('A'))"
    row = {
        "job_run_id": 454492775927400,
        "task": "reconcile",
        "started_at": 1_767_225_600_123,
        "finished_at": None,
        "status": "FAILED",
        "error_message": message,
    }

    frame = spark.sql(rows_query("run_log", [row, row | {"task": "ingest_pipeline"}]))

    types = [(name, data_type.upper()) for name, data_type in frame.dtypes]
    assert types == list(OPS_TABLES["run_log"])
    stored = frame.selectExpr("*", "unix_millis(started_at) AS millis").collect()[0]
    assert stored["error_message"] == message
    assert (stored["millis"], stored["finished_at"]) == (1_767_225_600_123, None)


def test_a_column_that_is_null_in_every_row_keeps_its_type(spark):
    row = {name: None for name, _ in OPS_TABLES["ingestion_log"]}

    frame = spark.sql(rows_query("ingestion_log", [row]))

    assert dict(frame.dtypes)["reject_reason"] == "string"
    assert dict(frame.dtypes)["rows_bronze"] == "bigint"


JOB_START = 1_767_225_600_000


def event(event_type, update_id, at, flow=None, expectations=None) -> str:
    progress = {"status": "RUNNING"}
    if expectations is not None:
        progress["data_quality"] = {
            "expectations": [
                {"name": name, "dataset": dataset, "passed_records": ok, "failed_records": bad}
                for name, dataset, ok, bad in expectations
            ]
        }
    details = json.dumps({"flow_progress": progress}).replace("'", "\\'")
    flow_sql = f"'{flow}'" if flow else "CAST(NULL AS STRING)"
    return (
        f"(named_struct('update_id', '{update_id}', 'flow_name', {flow_sql}), "
        f"'{event_type}', timestamp_millis({at}), '{details}')"
    )


def test_metrics_are_those_of_the_updates_of_this_job_run(spark):
    check = ("amount_positive", "view_a")
    events = [
        event("create_update", "before", JOB_START - 1),
        event("flow_progress", "before", JOB_START, "gold.mart", [(*check, 100, 100)]),
        event("create_update", "mine", JOB_START),
        # Two events of one flow are added up.
        event("flow_progress", "mine", JOB_START + 1, "gold.mart", [(*check, 3, 1)]),
        event("flow_progress", "mine", JOB_START + 2, "gold.mart", [(*check, 2, 0)]),
        # A flow without expectations, for example one that was not refreshed.
        event("flow_progress", "mine", JOB_START + 3, "gold.other"),
        event("create_update", "retry", JOB_START + 10),
        event("flow_progress", "retry", JOB_START + 11, "gold.mart", [(*check, 5, 0)]),
    ]
    spark.sql(
        f"SELECT * FROM VALUES {', '.join(events)} AS e(origin, event_type, timestamp, details)"
    ).createOrReplaceTempView("events")

    frame = spark.sql(metrics_query("events", 100, JOB_START))

    types = [(name, data_type.upper()) for name, data_type in frame.dtypes]
    assert types == list(OPS_TABLES["expectation_metrics"])
    assert sorted(tuple(row) for row in frame.collect()) == [
        (100, "mine", "gold.mart", "view_a", "amount_positive", 5, 1),
        (100, "retry", "gold.mart", "view_a", "amount_positive", 5, 0),
    ]


def test_no_metrics_gives_no_rows_and_no_error(spark):
    events = event("create_update", "mine", JOB_START)
    spark.sql(
        f"SELECT * FROM VALUES {events} AS e(origin, event_type, timestamp, details)"
    ).createOrReplaceTempView("events")

    assert spark.sql(metrics_query("events", 100, JOB_START)).collect() == []
