"""Reconciliation decisions: which files a run checks and what it records."""

from pathlib import Path

import pytest

from procurement.config import load_sources
from procurement.ops.reconcile_rules import (
    EMPTY_FILE,
    LOADED,
    MAX_LISTED_PROBLEMS,
    MISMATCH,
    MISSING_COLUMN,
    PARTIAL,
    REJECTED,
    SCHEMA_DRIFT,
    FileCounts,
    LoggedFile,
    Reconciliation,
    check_file,
    error_message,
    file_counts,
    listed_name,
    missing_columns,
    notify_message,
    problems,
    reconcile,
    relative_path,
    source_of,
)

CONFIG = load_sources(Path(__file__).parents[3] / "conf" / "sources.yml")
LANDING = "/Volumes/procurement/dev_ops/landing"
FILE = "supplier/supplier_20260104_230000.csv"
RUN = 100
OTHER_RUN = 99
START = 1_000_000


def counts(bronze=8, clean=8, quarantined=0, keys=None, rescued=0, entries=None) -> FileCounts:
    return FileCounts(
        bronze, clean, quarantined, clean if keys is None else keys, rescued, entries or {}
    )


def run(listed=None, found=None, log=None, succeeded=True) -> Reconciliation:
    return reconcile(
        CONFIG,
        {FILE: START - 1} if listed is None else listed,
        found or {},
        log or {},
        job_run_id=RUN,
        job_start_ms=START,
        pipeline_succeeded=succeeded,
    )


def statuses(reconciliation: Reconciliation) -> dict:
    return {r.file: (r.status, r.reject_reason) for r in reconciliation.results}


# --- paths ---------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "path", [f"{LANDING}/{FILE}", f"dbfs:{LANDING}/{FILE}"], ids=["plain", "dbfs"]
)
@pytest.mark.parametrize("landing", [LANDING, f"{LANDING}/"], ids=["no slash", "slash"])
def test_a_file_is_named_by_its_path_below_the_landing_volume(path, landing):
    assert relative_path(path, landing) == FILE


def test_a_path_outside_the_landing_volume_is_an_error():
    # Skipping it would make its file look empty in the Volume listing.
    with pytest.raises(ValueError, match="not under the landing path"):
        relative_path(f"/Volumes/procurement/ops/landing/{FILE}", LANDING)


@pytest.mark.parametrize(
    ("file", "source"),
    [
        (FILE, "supplier"),
        ("supplier/2026/late.csv", "supplier"),  # Auto Loader reads subfolders too
        ("unknown/file.csv", None),
        ("supplier.csv", None),
        ("supplier/_SUCCESS", None),
        ("supplier/.part.crc", None),
        ("supplier/_tmp/file.csv", None),
    ],
)
def test_only_files_that_the_pipeline_reads_are_checked(file, source):
    assert source_of(file, CONFIG) == source


def test_an_encoded_source_file_is_matched_with_the_listing():
    assert listed_name("supplier/my%20file.csv", {"supplier/my file.csv"}) == (
        "supplier/my file.csv"
    )
    assert listed_name("supplier/a%20b.csv", {"supplier/a%20b.csv"}) == "supplier/a%20b.csv"
    assert listed_name("supplier/gone%20.csv", set()) == "supplier/gone%20.csv"


def test_query_rows_become_counts_by_file():
    row = {
        "_source_file": f"{LANDING}/{FILE}",
        "rows_bronze": 8,
        "rows_silver_clean": 5,
        "rows_quarantined": 3,
        "distinct_keys": 4,
        "rows_rescued": 0,
    }
    entry = {"_source_file": f"{LANDING}/{FILE}", "entry": "NULL_KEY:supplier_id", "row_count": 1}

    found = file_counts([row], [entry], LANDING, [FILE])

    assert found == {FILE: counts(8, 5, 3, keys=4, entries={"NULL_KEY:supplier_id": 1})}
    assert found[FILE].rows_deduped == 1


# --- one file ------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("found", "status"),
    [
        (counts(8, 8, 0), LOADED),
        (counts(8, 8, 0, keys=7), LOADED),  # duplicates are not part of the equation
        (counts(8, 5, 3), PARTIAL),
        (counts(8, 0, 8), PARTIAL),  # any number of bad rows: no row-share threshold
        (counts(8, 5, 2), MISMATCH),
        (counts(8, 8, 1), MISMATCH),
        (counts(0, 1, 0), MISMATCH),  # rows in silver that bronze does not have
    ],
)
def test_status_follows_from_the_counts(found, status):
    result = check_file(CONFIG["supplier"], FILE, found)

    assert (result.status, result.reject_reason) == (status, None)


def test_a_required_column_that_is_empty_in_every_row_rejects_the_file():
    found = counts(5, 0, 5, entries={"NULL_KEY:supplier_id": 5, "BAD_ENUM (status IN ('A'))": 2})

    result = check_file(CONFIG["supplier"], FILE, found)

    assert (result.status, result.reject_reason) == (REJECTED, MISSING_COLUMN)
    assert result.detail == "empty in every row: supplier_id"


def test_below_every_row_nothing_is_rejected():
    found = counts(100, 1, 99, entries={"NULL_REQUIRED:city": 99, "NULL_KEY:supplier_id": 99})

    assert check_file(CONFIG["supplier"], FILE, found).status == PARTIAL


def test_two_columns_that_are_each_empty_in_part_of_the_rows_are_not_added_up():
    found = counts(4, 0, 4, entries={"NULL_REQUIRED:city": 2, "NULL_REQUIRED:tax_id": 2})

    assert missing_columns(CONFIG["supplier"], found) == ()


def test_all_missing_columns_are_named():
    found = counts(2, 0, 2, entries={"NULL_REQUIRED:city": 2, "NULL_REQUIRED:tax_id": 2})

    assert set(missing_columns(CONFIG["supplier"], found)) == {"city", "tax_id"}


def test_a_missing_line_column_is_a_missing_column():
    found = counts(3, 0, 3, entries={"NULL_REQUIRED:lines.quantity": 3})

    assert missing_columns(CONFIG["purchase_order"], found) == ("lines.quantity",)


def test_other_reasons_never_reject_a_file():
    found = counts(3, 0, 3, entries={"BAD_TYPE:updated_at": 3, "UNKNOWN_FK:spend_category_id": 3})

    assert check_file(CONFIG["supplier"], FILE, found).status == PARTIAL


@pytest.mark.parametrize(
    ("rows", "rescued", "status"),
    [(100, 5, LOADED), (100, 6, REJECTED), (20, 1, LOADED), (19, 1, REJECTED), (1, 1, REJECTED)],
)
def test_more_than_five_percent_rows_with_rescued_data_is_schema_drift(rows, rescued, status):
    result = check_file(CONFIG["supplier"], FILE, counts(rows, rows, rescued=rescued))

    assert result.status == status
    assert result.reject_reason == (SCHEMA_DRIFT if status == REJECTED else None)


def test_a_mismatch_comes_before_a_file_defect():
    found = counts(5, 0, 4, rescued=5, entries={"NULL_KEY:supplier_id": 5})

    assert check_file(CONFIG["supplier"], FILE, found).status == MISMATCH


def test_a_missing_column_comes_before_schema_drift():
    found = counts(5, 0, 5, rescued=5, entries={"NULL_KEY:supplier_id": 5})

    assert check_file(CONFIG["supplier"], FILE, found).reject_reason == MISSING_COLUMN


# --- which files a run checks --------------------------------------------------------------


def test_a_new_file_is_checked():
    assert statuses(run(found={FILE: counts()})) == {FILE: (LOADED, None)}


@pytest.mark.parametrize("status", [LOADED, PARTIAL, REJECTED])
def test_a_final_status_of_another_run_is_left_alone(status):
    reconciliation = run(found={FILE: counts(8, 1, 1)}, log={FILE: LoggedFile(OTHER_RUN, status)})

    assert reconciliation == Reconciliation()


def test_an_old_rejected_file_does_not_fail_later_runs():
    reconciliation = run(log={FILE: LoggedFile(OTHER_RUN, REJECTED)})

    assert problems(reconciliation, "success") == []


def test_a_retry_checks_the_files_of_its_own_run_again_and_fails_again():
    first = run()
    retry = run(log={FILE: LoggedFile(RUN, REJECTED)})

    assert statuses(first) == statuses(retry) == {FILE: (REJECTED, EMPTY_FILE)}
    assert problems(retry, "success")


@pytest.mark.parametrize("logged_by", [OTHER_RUN, RUN])
@pytest.mark.parametrize(
    ("found", "status"),
    [(counts(8, 5, 3), PARTIAL), (counts(8, 5, 2), MISMATCH)],
    ids=["resolved", "still wrong"],
)
def test_a_mismatch_is_checked_again(logged_by, found, status):
    reconciliation = run(found={FILE: found}, log={FILE: LoggedFile(logged_by, MISMATCH)})

    assert statuses(reconciliation) == {FILE: (status, None)}
    # The task fails for as long as the mismatch remains.
    assert bool(problems(reconciliation, "success")) == (status == MISMATCH)


def test_a_mismatch_is_checked_again_after_its_file_has_left_the_volume():
    log = {FILE: LoggedFile(OTHER_RUN, MISMATCH)}

    reconciliation = run(listed={}, found={FILE: counts(8, 8)}, log=log)

    assert statuses(reconciliation) == {FILE: (LOADED, None)}


@pytest.mark.parametrize("listed", [{}, {FILE: START - 1}], ids=["file gone", "file there"])
def test_a_mismatch_without_any_rows_stays_unresolved(listed):
    # For example during a full refresh. It must not turn into an empty file.
    reconciliation = run(listed=listed, log={FILE: LoggedFile(OTHER_RUN, MISMATCH)})

    assert reconciliation == Reconciliation(unresolved=(FILE,))
    assert problems(reconciliation, "success")


@pytest.mark.parametrize("modified", [START - 1, START])
def test_a_file_without_rows_that_was_there_at_the_start_is_empty(modified):
    reconciliation = run(listed={FILE: modified})

    assert statuses(reconciliation) == {FILE: (REJECTED, EMPTY_FILE)}


def test_a_file_without_rows_that_arrived_during_the_run_waits():
    reconciliation = run(listed={FILE: START + 1})

    assert reconciliation == Reconciliation(deferred=(FILE,))
    assert problems(reconciliation, "success") == []


def test_a_file_that_arrived_during_the_run_and_was_loaded_is_checked():
    reconciliation = run(listed={FILE: START + 1}, found={FILE: counts()})

    assert statuses(reconciliation) == {FILE: (LOADED, None)}


@pytest.mark.parametrize("state", ["failed", "canceled", "upstream_failed", ""])
def test_after_a_failed_update_no_file_is_called_empty_and_the_task_fails(state):
    reconciliation = run(succeeded=False)

    assert reconciliation == Reconciliation(not_loaded=(FILE,))
    assert problems(reconciliation, state) == [
        f"ingest_pipeline did not succeed: {state or 'unknown state'}"
    ]


def test_a_half_loaded_file_of_a_failed_update_is_a_mismatch():
    reconciliation = run(found={FILE: counts(8, 0, 0)}, succeeded=False)

    assert statuses(reconciliation) == {FILE: (MISMATCH, None)}


def test_files_outside_the_source_folders_are_ignored():
    reconciliation = run(listed={"notes.txt": 0, "unknown/a.csv": 0, "supplier/_SUCCESS": 0})

    assert reconciliation == Reconciliation()


# --- messages ------------------------------------------------------------------------------


def test_good_and_partial_files_are_no_problem():
    reconciliation = run(found={FILE: counts(8, 5, 3)})

    assert problems(reconciliation, "success") == []


def test_each_problem_names_the_file_and_why():
    other = "supplier/other.csv"  # sorts before FILE
    reconciliation = run(listed={FILE: 0, other: 0}, found={other: counts(8, 5, 2)})

    assert problems(reconciliation, "success") == [
        f"MISMATCH {other}: bronze 8 != clean 5 + quarantined 2",
        f"REJECTED EMPTY_FILE {FILE}: the file gave no rows",
    ]


def test_a_long_error_message_is_cut():
    found = [f"problem {number}" for number in range(MAX_LISTED_PROBLEMS + 3)]

    lines = error_message(found).splitlines()

    assert lines == [*found[:MAX_LISTED_PROBLEMS], "... and 3 more"]


def test_the_notify_message_names_the_run_and_the_task_states():
    message = notify_message(RUN, {"ingest_pipeline": "success", "reconcile": "failed"})

    assert message == (
        "procurement_ingest run 100 failed: ingest_pipeline=success, reconcile=failed. "
        "See ops.run_log and ops.ingestion_log."
    )
