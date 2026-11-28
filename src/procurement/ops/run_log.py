"""ops.run_log: one row per job run and task."""

from dataclasses import dataclass

from procurement.ops.merge import merge_statement, ops_table, rows_query

SUCCESS = "SUCCESS"
FAILED = "FAILED"
MAX_ERROR_LENGTH = 4000  # Spark error messages can be very long


@dataclass(frozen=True)
class RunLogEntry:
    task: str
    status: str
    started_at_ms: int | None = None
    finished_at_ms: int | None = None
    error_message: str | None = None


def run_log_statement(
    catalog: str, schema_prefix: str, job_run_id: int, entries: list[RunLogEntry]
) -> str:
    rows = [
        {
            "job_run_id": job_run_id,
            "task": entry.task,
            "started_at": entry.started_at_ms,
            "finished_at": entry.finished_at_ms,
            "status": entry.status,
            "error_message": entry.error_message[:MAX_ERROR_LENGTH]
            if entry.error_message
            else None,
        }
        for entry in entries
    ]
    return merge_statement(
        ops_table(catalog, schema_prefix, "run_log"),
        "run_log",
        rows_query("run_log", rows),
        ("job_run_id", "task"),
    )
