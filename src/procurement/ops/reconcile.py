"""The `reconcile` task: reconcile every file, write the ops tables, fail on a problem.

Order: ingestion_log first, then the expectation metrics, then run_log, then the failure. So
the evidence is stored when the task fails. This module only reads the business tables.

The decisions are in reconcile_rules.py; here is what touches Spark and the Volume.
"""

import argparse
import os
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

from procurement.config import SourceConfig, load_sources
from procurement.ops.event_log import metrics_statement
from procurement.ops.merge import merge_statement, ops_table, rows_query
from procurement.ops.reconcile_queries import (
    file_counts_query,
    reason_entries_query,
    source_tables,
)
from procurement.ops.reconcile_rules import (
    PIPELINE_SUCCESS,
    FileResult,
    LoggedFile,
    Reconciliation,
    error_message,
    file_counts,
    problems,
    reconcile,
)
from procurement.ops.run_log import FAILED, SUCCESS, RunLogEntry, run_log_statement
from procurement.ops.setup import Sql, check_names

TASK = "reconcile"
PIPELINE_TASK = "ingest_pipeline"


class ReconcileError(Exception):
    """A file does not reconcile or is rejected, or the pipeline did not succeed."""


@dataclass(frozen=True)
class RunContext:
    catalog: str
    schema_prefix: str
    pipeline_id: str
    job_run_id: int
    job_start_ms: int
    pipeline_state: str
    landing_path: str  # the folder the pipeline reads, from resources/jobs.yml


def list_files(root: str) -> dict[str, int]:
    """Every file under `root`: path below it -> modification time in epoch milliseconds."""

    def fail(error: OSError) -> None:
        raise error

    # os.walk reports nothing for a folder it cannot read, which would hide empty files.
    if not os.path.isdir(root):
        raise FileNotFoundError(f"landing path not found: {root}")
    found = {}
    for folder, _, names in os.walk(root, onerror=fail):
        for name in names:
            path = Path(folder, name)
            found[path.relative_to(root).as_posix()] = path.stat().st_mtime_ns // 1_000_000
    return found


def _rows(sql: Sql, statement: str) -> list[dict]:
    return [row.asDict() for row in sql(statement).collect()]


def read_log(sql: Sql, table: str) -> dict[str, LoggedFile]:
    return {
        row["file"]: LoggedFile(row["job_run_id"], row["status"])
        for row in _rows(sql, f"SELECT file, job_run_id, status FROM {table}")
    }


def ingestion_row(job_run_id: int, result: FileResult) -> dict:
    return {
        "job_run_id": job_run_id,
        "source": result.source,
        "file": result.file,
        "rows_bronze": result.counts.rows_bronze,
        "rows_silver_clean": result.counts.rows_silver_clean,
        "rows_quarantined": result.counts.rows_quarantined,
        "rows_deduped": result.counts.rows_deduped,
        "status": result.status,
        "reject_reason": result.reject_reason,
    }


def reconcile_files(
    sql: Sql,
    context: RunContext,
    sources: Mapping[str, SourceConfig],
    list_landing: Callable[[str], dict[str, int]],
) -> Reconciliation:
    """Check the open files and merge their rows into ingestion_log."""
    log_table = ops_table(context.catalog, context.schema_prefix, "ingestion_log")
    log = read_log(sql, log_table)
    # Listed before counting: a file that arrives in between has rows but no listing, and is
    # checked by its rows. The other way round it would look empty.
    listed = list_landing(context.landing_path)

    counts = {}
    for source in sources.values():
        tables = source_tables(
            source,
            f"{context.catalog}.{context.schema_prefix}bronze",
            f"{context.catalog}.{context.schema_prefix}silver",
        )
        counts |= file_counts(
            _rows(sql, file_counts_query(source, tables)),
            _rows(sql, reason_entries_query(tables)),
            context.landing_path,
            listed,
        )

    found = reconcile(
        sources,
        listed,
        counts,
        log,
        job_run_id=context.job_run_id,
        job_start_ms=context.job_start_ms,
        pipeline_succeeded=context.pipeline_state == PIPELINE_SUCCESS,
    )
    if found.results:
        rows = [ingestion_row(context.job_run_id, result) for result in found.results]
        sql(
            merge_statement(
                log_table, "ingestion_log", rows_query("ingestion_log", rows), ("source", "file")
            )
        )
    return found


def report(found: Reconciliation) -> str:
    """What the task prints."""
    lines = [
        f"{result.status:<8} {result.file} bronze={result.counts.rows_bronze} "
        f"clean={result.counts.rows_silver_clean} quarantined={result.counts.rows_quarantined} "
        f"deduped={result.counts.rows_deduped} {result.reject_reason or ''}".rstrip()
        for result in found.results
    ]
    lines += [f"waits for the next run: {file}" for file in found.deferred]
    lines += [f"not loaded: {file}" for file in found.not_loaded]
    lines.append(f"{len(found.results)} files checked")
    return "\n".join(lines)


def _now_ms() -> int:
    return time.time_ns() // 1_000_000


def run_reconcile(
    sql: Sql,
    context: RunContext,
    sources: Mapping[str, SourceConfig],
    list_landing: Callable[[str], dict[str, int]] = list_files,
    clock: Callable[[], int] = _now_ms,
) -> None:
    check_names(context.catalog, context.schema_prefix)
    started = clock()

    def write_run_log(error: str | None) -> None:
        entries = [
            # The pipeline task cannot write its own row; its times are not known here.
            RunLogEntry(PIPELINE_TASK, context.pipeline_state.upper() or "UNKNOWN"),
            RunLogEntry(TASK, FAILED if error else SUCCESS, started, clock(), error),
        ]
        sql(run_log_statement(context.catalog, context.schema_prefix, context.job_run_id, entries))

    try:
        found = reconcile_files(sql, context, sources, list_landing)
        print(report(found))
        failures = problems(found, context.pipeline_state)
        try:
            sql(
                metrics_statement(
                    context.catalog,
                    context.schema_prefix,
                    context.pipeline_id,
                    context.job_run_id,
                    context.job_start_ms,
                )
            )
        except Exception as error:
            # Reported with the other problems, so that it does not hide them.
            failures.append(f"expectation metrics: {type(error).__name__}: {error}")
    except Exception as error:
        write_run_log(f"{type(error).__name__}: {error}")
        raise

    message = error_message(failures) if failures else None
    write_run_log(message)
    if message:
        raise ReconcileError(message)


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Reconcile the files of the landing Volume.")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema-prefix", required=True, help="may be empty (prod)")
    parser.add_argument("--sources-path", required=True, help="conf/sources.yml")
    parser.add_argument("--pipeline-id", required=True)
    parser.add_argument("--job-run-id", required=True, type=int)
    parser.add_argument("--job-start-ms", required=True, type=int)
    parser.add_argument("--pipeline-state", required=True, help="result state of ingest_pipeline")
    parser.add_argument("--landing-path", required=True, help="the Volume the pipeline reads")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> None:
    args = parse_args(argv)
    # Imported here: PySpark is provided by serverless and is not a package dependency.
    from pyspark.sql import SparkSession

    context = RunContext(
        catalog=args.catalog,
        schema_prefix=args.schema_prefix,
        pipeline_id=args.pipeline_id,
        job_run_id=args.job_run_id,
        job_start_ms=args.job_start_ms,
        pipeline_state=args.pipeline_state,
        landing_path=args.landing_path,
    )
    sources = load_sources(args.sources_path)
    run_reconcile(SparkSession.builder.getOrCreate().sql, context, sources)
