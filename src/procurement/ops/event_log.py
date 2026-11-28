"""Expectation metrics of a job run, from the pipeline event log. Pure Python.

The job has no reference to the update that its pipeline task started, so the metrics are those
of every update created since the job started; that includes retries. `update_id` is stored with
each row, because a manual update in that time would be included too.

A dataset that an update did not refresh has no metrics (docs/architecture.md, section 5): no
row is written for it, and finding no metrics at all is not an error. The counts never decide
whether a run passes.
"""

import re

from procurement.ops.merge import merge_statement, ops_table

UPDATE_ID_AND_NAMES = ("job_run_id", "update_id", "flow", "dataset", "expectation")
EXPECTATIONS_PATH = "$.flow_progress.data_quality.expectations"
EXPECTATIONS_TYPE = (
    "ARRAY<STRUCT<name: STRING, dataset: STRING, passed_records: BIGINT, failed_records: BIGINT>>"
)
PIPELINE_ID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")


def events_of(pipeline_id: str) -> str:
    """The event log of a pipeline. Only its owner or run-as user may read it."""
    if not PIPELINE_ID.fullmatch(pipeline_id):
        raise ValueError(f"not a pipeline id: {pipeline_id!r}")
    return f"event_log('{pipeline_id}')"


def metrics_query(events: str, job_run_id: int, job_start_ms: int) -> str:
    """Rows of ops.expectation_metrics. Counts of several events of a flow are added up."""
    return f"""
WITH updates AS (
  SELECT DISTINCT origin.update_id AS update_id
  FROM {events}
  WHERE event_type = 'create_update' AND timestamp >= timestamp_millis({int(job_start_ms)})
),
reported AS (
  SELECT origin.update_id AS update_id, origin.flow_name AS flow,
    explode(from_json(
      get_json_object(details, '{EXPECTATIONS_PATH}'), '{EXPECTATIONS_TYPE}')) AS result
  FROM {events}
  WHERE event_type = 'flow_progress'
)
SELECT CAST({int(job_run_id)} AS BIGINT) AS job_run_id, update_id, flow,
  result.dataset AS dataset, result.name AS expectation,
  sum(result.passed_records) AS passed_records,
  sum(result.failed_records) AS failed_records
FROM reported
JOIN updates USING (update_id)
GROUP BY update_id, flow, result.dataset, result.name
""".strip()


def metrics_statement(
    catalog: str, schema_prefix: str, pipeline_id: str, job_run_id: int, job_start_ms: int
) -> str:
    return merge_statement(
        ops_table(catalog, schema_prefix, "expectation_metrics"),
        "expectation_metrics",
        metrics_query(events_of(pipeline_id), job_run_id, job_start_ms),
        UPDATE_ID_AND_NAMES,
        match="<=>",  # a NULL name must still match itself, or a retry would add the row again
    )
