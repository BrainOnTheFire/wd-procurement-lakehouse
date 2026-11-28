"""The `notify_on_failure` task. It always fails, on purpose.

Databricks judges a job run by its leaf tasks. If this task succeeded after a failed one, the
run would be "Succeeded with failures", which counts as success and sends no failure
notification. The task sends nothing itself: the email is the job's failure notification
(resources/jobs.yml).
"""

import argparse
import time
from collections.abc import Callable, Sequence

from procurement.ops.reconcile_rules import notify_message
from procurement.ops.run_log import FAILED, RunLogEntry, run_log_statement
from procurement.ops.setup import Sql, check_names

TASK = "notify_on_failure"


class JobRunFailed(Exception):
    """Raised by notify_on_failure so that the job run ends as failed."""


def run_notify(
    sql: Sql,
    catalog: str,
    schema_prefix: str,
    job_run_id: int,
    pipeline_state: str,
    reconcile_state: str,
    clock: Callable[[], int] = lambda: time.time_ns() // 1_000_000,
) -> None:
    check_names(catalog, schema_prefix)
    started = clock()
    message = notify_message(
        job_run_id, {"ingest_pipeline": pipeline_state, "reconcile": reconcile_state}
    )
    print(message)
    try:
        entry = RunLogEntry(TASK, FAILED, started, clock(), message)
        sql(run_log_statement(catalog, schema_prefix, job_run_id, [entry]))
    except Exception as error:
        # The failure of the run matters more than its log row; keep both in the error.
        raise JobRunFailed(f"{message} (run_log not written: {error})") from error
    raise JobRunFailed(message)


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Report a failed run and fail.")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema-prefix", required=True, help="may be empty (prod)")
    parser.add_argument("--job-run-id", required=True, type=int)
    parser.add_argument("--pipeline-state", required=True)
    parser.add_argument("--reconcile-state", required=True)
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> None:
    args = parse_args(argv)
    # Imported here: PySpark is provided by serverless and is not a package dependency.
    from pyspark.sql import SparkSession

    run_notify(
        SparkSession.builder.getOrCreate().sql,
        args.catalog,
        args.schema_prefix,
        args.job_run_id,
        args.pipeline_state,
        args.reconcile_state,
    )
