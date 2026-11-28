"""The reconciliation queries on a local Spark session, over the output of the real checks.

Quarantine comes from the quality split of test_rules_spark.py, so `reason_detail` is what the
pipeline would write. `_rescued_data` is filled by hand: only Databricks fills it, so
SCHEMA_DRIFT is checked here and in the unit tests, not on dev.
"""

import os
import shutil

import pytest
from test_rules_spark import CONFIG, TIME, literal, purchase_order, split

from procurement.ops.reconcile_queries import (
    SourceTables,
    file_counts_query,
    reason_entries_query,
    source_tables,
)
from procurement.ops.reconcile_rules import (
    LOADED,
    MISMATCH,
    MISSING_COLUMN,
    PARTIAL,
    REJECTED,
    SCHEMA_DRIFT,
    check_file,
    file_counts,
)

pytestmark = [
    pytest.mark.spark,
    pytest.mark.skipif(
        not (os.environ.get("JAVA_HOME") or shutil.which("java")), reason="Java is not available"
    ),
]

LANDING = "/Volumes/procurement/dev_ops/landing"
TABLES = SourceTables("recon_bronze", "recon_clean", "recon_quarantine")


def text(value: str | None) -> str:
    """Like `literal`, with escaping: reason_detail holds predicates with quotes."""
    return literal(value.replace("'", "\\'") if value else value)


def view(spark, name: str, columns: str, rows: list[tuple]) -> None:
    """A temporary view of text columns. Built in SQL, which needs no Python worker."""
    values = ", ".join(
        "(" + ", ".join(text(value) for value in row) + ")"
        # An empty view still needs one row for its column types, filtered out below.
        for row in rows or [(None,) * len(columns.split(", "))]
    )
    where = "" if rows else " WHERE false"
    spark.sql(f"SELECT * FROM VALUES {values} AS t({columns}){where}").createOrReplaceTempView(name)


def results(spark, source, listed: list[str]) -> dict:
    """What reconcile would record for the files in the three views."""
    found = file_counts(
        [row.asDict() for row in spark.sql(file_counts_query(source, TABLES)).collect()],
        [row.asDict() for row in spark.sql(reason_entries_query(TABLES)).collect()],
        LANDING,
        listed,
    )
    return {file: check_file(source, file, counts) for file, counts in found.items()}


def supplier(supplier_id, status="ACTIVE"):
    address = (supplier_id, "Name", "XX-0000001", "DE", "City", "Street 1")
    return (*address, "CAT-001", "NET30", "EUR", status, "ap@name.example", TIME)


def test_supplier_files_with_a_missing_column_bad_rows_and_duplicates(spark):
    source = CONFIG["supplier"]
    files = {
        # The key column is absent from the file; one row has a second defect.
        "supplier/missing.csv": [supplier(None), supplier(None, status="ACTIV")],
        # One null key among good rows is a bad row, not a missing column.
        "supplier/mixed.csv": [
            supplier("SUP-00001"),
            supplier("SUP-00001"),
            supplier("SUP-00002"),
            supplier(None),
            supplier("SUP-00003", status="ACTIV"),
        ],
        "supplier/good.csv": [supplier("SUP-00004")],
    }
    rows = {
        f"{file}#{number}": row for file, found in files.items() for number, row in enumerate(found)
    }
    references = {
        "spend_category_id": ["CAT-001"],
        "payment_terms_code": ["NET30"],
        "default_currency_code": ["EUR"],
    }
    # split() uses _source_file as the row id; the views below put the file path back.
    clean_ids, quarantined, validation = split(spark, source, rows, references)

    def path(row_id: str) -> str:
        return f"{LANDING}/{row_id.partition('#')[0]}"

    clean = {
        row["_source_file"]: row["supplier_id"]
        for row in validation.select("_source_file", "supplier_id").collect()
    }
    view(spark, TABLES.bronze, "_source_file, _rescued_data", [(path(i), None) for i in rows])
    view(
        spark,
        TABLES.clean,
        "_source_file, supplier_id",
        [(path(i), clean[i]) for i in sorted(clean_ids)],
    )
    view(
        spark,
        TABLES.quarantine,
        "_source_file, reason_detail",
        [(path(i), row["reason_detail"]) for i, row in quarantined.items()],
    )

    found = results(spark, source, list(files))

    assert {file: (r.status, r.reject_reason) for file, r in found.items()} == {
        "supplier/missing.csv": (REJECTED, MISSING_COLUMN),
        "supplier/mixed.csv": (PARTIAL, None),
        "supplier/good.csv": (LOADED, None),
    }
    assert found["supplier/missing.csv"].detail == "empty in every row: supplier_id"
    mixed = found["supplier/mixed.csv"].counts
    assert (mixed.rows_bronze, mixed.rows_silver_clean, mixed.rows_quarantined) == (5, 3, 2)
    assert mixed.rows_deduped == 1


def test_unaccounted_rows_and_rescued_data(spark):
    source = CONFIG["supplier"]
    lost, silver_only, drift = (f"supplier/{n}.csv" for n in ("lost", "silver_only", "drift"))
    view(
        spark,
        TABLES.bronze,
        "_source_file, _rescued_data",
        [(f"{LANDING}/{lost}", None)] * 2 + [(f"{LANDING}/{drift}", '{"extra":"1"}')],
    )
    view(
        spark,
        TABLES.clean,
        "_source_file, supplier_id",
        [(f"{LANDING}/{f}", "SUP-00001") for f in (lost, silver_only, drift)],
    )
    view(spark, TABLES.quarantine, "_source_file, reason_detail", [])

    found = results(spark, source, [lost, silver_only, drift])

    assert {file: (r.status, r.reject_reason) for file, r in found.items()} == {
        lost: (MISMATCH, None),
        silver_only: (MISMATCH, None),
        drift: (REJECTED, SCHEMA_DRIFT),
    }


def test_distinct_keys_use_every_key_column(spark):
    source = CONFIG["exchange_rate"]
    path = f"{LANDING}/exchange_rate/a.csv"
    view(spark, TABLES.bronze, "_source_file, _rescued_data", [(path, None)] * 4)
    view(
        spark,
        TABLES.clean,
        "_source_file, rate_date, currency_code",
        [
            (path, "2026-01-01", "EUR"),
            (path, "2026-01-01", "EUR"),
            (path, "2026-01-01", "USD"),
            (path, "2026-01-02", "EUR"),
        ],
    )
    view(spark, TABLES.quarantine, "_source_file, reason_detail", [])

    found = results(spark, source, ["exchange_rate/a.csv"])["exchange_rate/a.csv"]

    assert (found.counts.distinct_keys, found.counts.rows_deduped) == (3, 1)


def test_a_purchase_order_file_without_a_line_column_is_rejected(spark):
    source = CONFIG["purchase_order"]
    line = ("1", "CAT-001", "Bearings", None, "1.85", "370.0")  # no quantity
    rows = {
        "first": purchase_order([line]),
        "second": purchase_order([line], po_id="PO-0000002"),
    }
    references = {
        "supplier_id": ["SUP-00001"],
        "cost_center_id": ["CC-100"],
        "currency_code": ["EUR"],
        "spend_category_id": ["CAT-001"],
    }
    _, quarantined, _ = split(spark, source, rows, references)
    path = f"{LANDING}/purchase_order/a.jsonl"
    view(spark, TABLES.bronze, "_source_file, _rescued_data", [(path, None)] * 2)
    view(spark, TABLES.clean, "_source_file, po_id", [])
    view(
        spark,
        TABLES.quarantine,
        "_source_file, reason_detail",
        [(path, row["reason_detail"]) for row in quarantined.values()],
    )

    found = results(spark, source, ["purchase_order/a.jsonl"])["purchase_order/a.jsonl"]

    assert (found.status, found.reject_reason) == (REJECTED, MISSING_COLUMN)
    assert found.detail == "empty in every row: lines.quantity"


def test_the_queries_read_the_tables_of_the_pipeline():
    tables = source_tables(CONFIG["supplier"], "procurement.dev_bronze", "procurement.dev_silver")

    assert tables == SourceTables(
        "procurement.dev_bronze.bronze_supplier",
        "procurement.dev_silver.silver_supplier_clean",
        "procurement.dev_silver.quarantine_supplier",
    )
