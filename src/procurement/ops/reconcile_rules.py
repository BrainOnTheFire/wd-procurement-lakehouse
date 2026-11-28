"""Per-file reconciliation: which files a run checks, and what it records about each. No Spark.

A file is identified by its path below the landing Volume, `<source>/<name>`. For every checked
file `rows_bronze = rows_silver_clean + rows_quarantined` must hold (docs/architecture.md,
section 6).
"""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from urllib.parse import unquote

from procurement.config import SourceConfig
from procurement.rules import NULL_KEY, NULL_REQUIRED, build_checks

# ingestion_log.status
LOADED = "LOADED"
PARTIAL = "PARTIAL"  # some rows are quarantined
REJECTED = "REJECTED"  # a file-level defect
MISMATCH = "MISMATCH"  # the counts do not add up; a later run checks the file again

# ingestion_log.reject_reason
EMPTY_FILE = "EMPTY_FILE"
MISSING_COLUMN = "MISSING_COLUMN"
SCHEMA_DRIFT = "SCHEMA_DRIFT"

# More rows with rescued data than this means that the file does not match its schema. It says
# nothing about bad values: bad rows never reject a file, however many there are.
MAX_RESCUED_PERCENT = 5

PIPELINE_SUCCESS = "success"  # `{{tasks.ingest_pipeline.result_state}}`
MAX_LISTED_PROBLEMS = 20


@dataclass(frozen=True)
class FileCounts:
    """What bronze, clean and quarantine hold of one file."""

    rows_bronze: int = 0
    rows_silver_clean: int = 0
    rows_quarantined: int = 0
    distinct_keys: int = 0  # among the clean rows
    rows_rescued: int = 0  # bronze rows with `_rescued_data`
    # reason_detail entry -> number of quarantined rows that have it
    entry_counts: Mapping[str, int] = field(default_factory=dict)

    @property
    def rows_deduped(self) -> int:
        """Clean rows that repeat a key of the file. Not part of the equation."""
        return self.rows_silver_clean - self.distinct_keys

    @property
    def reconciles(self) -> bool:
        return self.rows_bronze == self.rows_silver_clean + self.rows_quarantined

    @property
    def has_no_rows(self) -> bool:
        return not (self.rows_bronze or self.rows_silver_clean or self.rows_quarantined)


@dataclass(frozen=True)
class LoggedFile:
    """The ingestion_log row that a file already has."""

    job_run_id: int
    status: str


@dataclass(frozen=True)
class FileResult:
    """One ingestion_log row to write, and what to say about it."""

    source: str
    file: str
    counts: FileCounts
    status: str
    reject_reason: str | None = None
    detail: str = ""  # for the error message of a REJECTED or MISMATCH file


@dataclass(frozen=True)
class Reconciliation:
    results: tuple[FileResult, ...] = ()  # to merge into ingestion_log
    # Without rows, and newer than the job start: the pipeline may not have seen them.
    deferred: tuple[str, ...] = ()
    # Without rows after an update that did not succeed.
    not_loaded: tuple[str, ...] = ()
    # Logged before, no rows now: the logged row stays as it is.
    unresolved: tuple[str, ...] = ()


# --- paths ---------------------------------------------------------------------------------


def relative_path(path: str, landing_path: str) -> str:
    """`<source>/<name>` of a path in the landing Volume, with or without `dbfs:`."""
    root = landing_path.removeprefix("dbfs:").rstrip("/") + "/"
    plain = path.removeprefix("dbfs:")
    if not plain.startswith(root):
        raise ValueError(f"{path!r} is not under the landing path {landing_path!r}")
    return plain.removeprefix(root)


def source_of(file: str, sources: Mapping[str, SourceConfig]) -> str | None:
    """The source whose folder holds the file; None for a file the pipeline does not read."""
    folder, separator, rest = file.partition("/")
    # Spark skips files and folders whose names start with `_` or `.`.
    hidden = any(part.startswith(("_", ".")) for part in rest.split("/"))
    return folder if separator and folder in sources and not hidden else None


def listed_name(file: str, listed: Iterable[str]) -> str:
    """The name under which the Volume listing knows a file of `_source_file`.

    `_metadata.file_path` can be URI-encoded (a space as `%20`). Only a name that the listing
    does not have is decoded, so a real `%20` in a file name stays.
    """
    if file in listed:
        return file
    decoded = unquote(file)
    return decoded if decoded in listed else file


def file_counts(
    count_rows: Iterable[Mapping],
    entry_rows: Iterable[Mapping],
    landing_path: str,
    listed: Iterable[str],
) -> dict[str, FileCounts]:
    """The rows of the two queries in reconcile_queries.py, by file."""
    known = set(listed)

    def name(row: Mapping) -> str:
        return listed_name(relative_path(row["_source_file"], landing_path), known)

    entries: dict[str, dict[str, int]] = {}
    for row in entry_rows:
        entries.setdefault(name(row), {})[row["entry"]] = row["row_count"]
    return {
        name(row): FileCounts(
            rows_bronze=row["rows_bronze"],
            rows_silver_clean=row["rows_silver_clean"],
            rows_quarantined=row["rows_quarantined"],
            distinct_keys=row["distinct_keys"],
            rows_rescued=row["rows_rescued"],
            entry_counts=entries.get(name(row), {}),
        )
        for row in count_rows
    }


# --- one file ------------------------------------------------------------------------------


def missing_columns(source: SourceConfig, counts: FileCounts) -> tuple[str, ...]:
    """Required columns that are empty in every row of the file.

    Bronze reads an absent column as NULL, so such a file fails the null check of that column
    in 100 % of its rows. `reason_detail` lists every failure of a row, so another defect does
    not hide it.
    """
    if not counts.rows_bronze:
        return ()
    return tuple(
        check.detail.partition(":")[2]
        for check in build_checks(source)
        if check.reason_code in (NULL_KEY, NULL_REQUIRED)
        and counts.entry_counts.get(check.detail, 0) == counts.rows_bronze
    )


def check_file(source: SourceConfig, file: str, counts: FileCounts) -> FileResult:
    """Status of a file that has rows."""

    def result(status: str, reason: str | None = None, detail: str = "") -> FileResult:
        return FileResult(source.name, file, counts, status, reason, detail)

    # First: nothing else can be trusted while rows are unaccounted for.
    if not counts.reconciles:
        return result(
            MISMATCH,
            detail=f"bronze {counts.rows_bronze} != clean {counts.rows_silver_clean} "
            f"+ quarantined {counts.rows_quarantined}",
        )
    missing = missing_columns(source, counts)
    if missing:
        return result(REJECTED, MISSING_COLUMN, f"empty in every row: {', '.join(missing)}")
    if counts.rows_rescued * 100 > counts.rows_bronze * MAX_RESCUED_PERCENT:
        return result(
            REJECTED,
            SCHEMA_DRIFT,
            f"{counts.rows_rescued} of {counts.rows_bronze} rows have rescued data",
        )
    return result(PARTIAL if counts.rows_quarantined else LOADED)


# --- one run -------------------------------------------------------------------------------


def is_settled(logged: LoggedFile | None, job_run_id: int) -> bool:
    """True if this run leaves the file alone: another run gave it a final status.

    Rows of this run are checked again, so a retry or repair gives the same verdict instead of
    passing because the first attempt had logged the file. MISMATCH is never final.
    """
    return logged is not None and logged.status != MISMATCH and logged.job_run_id != job_run_id


def reconcile(
    sources: Mapping[str, SourceConfig],
    listed: Mapping[str, int],
    counts: Mapping[str, FileCounts],
    log: Mapping[str, LoggedFile],
    *,
    job_run_id: int,
    job_start_ms: int,
    pipeline_succeeded: bool,
) -> Reconciliation:
    """Check the files that have no final status yet.

    `listed` maps the files in the landing Volume to their modification time in milliseconds.
    It is where an empty file shows up: it has no rows anywhere.
    """
    results: list[FileResult] = []
    deferred: list[str] = []
    not_loaded: list[str] = []
    unresolved: list[str] = []
    mismatched = {file for file, logged in log.items() if logged.status == MISMATCH}

    for file in sorted({*listed, *counts, *mismatched}):
        name = source_of(file, sources)
        logged = log.get(file)
        if name is None or is_settled(logged, job_run_id):
            continue
        found = counts.get(file, FileCounts())
        if not found.has_no_rows:
            results.append(check_file(sources[name], file, found))
        elif logged and (logged.status != REJECTED or file not in listed):
            unresolved.append(file)  # it had rows, or it has left the Volume
        elif not pipeline_succeeded:
            not_loaded.append(file)
        elif listed[file] > job_start_ms:
            deferred.append(file)
        else:
            results.append(
                FileResult(name, file, found, REJECTED, EMPTY_FILE, "the file gave no rows")
            )
    return Reconciliation(tuple(results), tuple(deferred), tuple(not_loaded), tuple(unresolved))


# --- messages ------------------------------------------------------------------------------


def problems(reconciliation: Reconciliation, pipeline_state: str) -> list[str]:
    """Why the reconcile task must fail; empty if it must not."""
    found = []
    if pipeline_state != PIPELINE_SUCCESS:
        found.append(f"ingest_pipeline did not succeed: {pipeline_state or 'unknown state'}")
    for result in reconciliation.results:
        if result.status in (REJECTED, MISMATCH):
            reason = f" {result.reject_reason}" if result.reject_reason else ""
            found.append(f"{result.status}{reason} {result.file}: {result.detail}")
    found += [
        f"unresolved {file}: it has a row in ingestion_log, but no rows in the tables now"
        for file in reconciliation.unresolved
    ]
    return found


def error_message(found: list[str]) -> str:
    """One line per problem. Long lists are cut; ingestion_log has every file."""
    lines = found[:MAX_LISTED_PROBLEMS]
    if len(found) > len(lines):
        lines.append(f"... and {len(found) - len(lines)} more")
    return "\n".join(lines)


def notify_message(job_run_id: int, task_states: Mapping[str, str]) -> str:
    """What notify_on_failure logs, and fails with."""
    states = ", ".join(f"{task}={state or 'unknown'}" for task, state in task_states.items())
    return (
        f"procurement_ingest run {job_run_id} failed: {states}. "
        "See ops.run_log and ops.ingestion_log."
    )
