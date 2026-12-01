"""The `smoke` task: is a deployed target healthy? It reads tables and writes nothing.

It runs after a procurement_ingest run, mainly in CD. The checks must hold after any data, so
they compare tables with each other and hold no counts of a particular delta. Every check runs,
also after another one failed, and the task fails if any of them did.
"""

import argparse
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from functools import partial

from procurement.config import SourceConfig, load_sources
from procurement.ops.reconcile_rules import MISMATCH
from procurement.ops.setup import Sql, check_names
from procurement.pipeline.options import bronze_table_name
from procurement.pipeline.package_record import TABLE_NAME as PACKAGE_TABLE

CONTENT_HASH = re.compile(r"[0-9a-f]{64}")


class SmokeError(Exception):
    """At least one smoke check failed."""


@dataclass(frozen=True)
class SmokeTables:
    pipeline_package: str
    bronze: Mapping[str, str]  # source name -> table
    supplier_invoice: str  # silver
    fct_spend: str
    ingestion_log: str


def smoke_tables(
    catalog: str, schema_prefix: str, sources: Mapping[str, SourceConfig]
) -> SmokeTables:
    check_names(catalog, schema_prefix)

    def table(schema: str, name: str) -> str:
        return f"{catalog}.{schema_prefix}{schema}.{name}"

    return SmokeTables(
        pipeline_package=table("ops", PACKAGE_TABLE),
        bronze={
            name: table("bronze", bronze_table_name(source)) for name, source in sources.items()
        },
        supplier_invoice=table("silver", "supplier_invoice"),
        fct_spend=table("gold", "fct_spend"),
        ingestion_log=table("ops", "ingestion_log"),
    )


# A check returns whether it passed, and what it saw.
Outcome = tuple[bool, str]
Check = Callable[[Sql, SmokeTables], Outcome]


def check_package(sql: Sql, tables: SmokeTables, expected_hash: str) -> Outcome:
    """The rule of tests/integration/stage7a_package_checks.sql.

    `recorded_at` is shown, not checked: whether an update without new data refreshes the row
    has not been verified.
    """
    rows = sql(
        "SELECT content_hash, CAST(recorded_at AS STRING) AS recorded_at\n"
        f"FROM {tables.pipeline_package}"
    ).collect()
    if not CONTENT_HASH.fullmatch(expected_hash):
        return False, f"the expected content hash is not a SHA-256: {expected_hash!r}"
    if len(rows) != 1:
        return False, f"expected one recorded row, found {len(rows)}"
    recorded = rows[0]["content_hash"]
    seen = f"recorded {recorded}, recorded_at {rows[0]['recorded_at']}"
    return recorded == expected_hash, f"{seen}, expected {expected_hash}"


def check_bronze(sql: Sql, tables: SmokeTables) -> Outcome:
    query = "\nUNION ALL\n".join(
        f"SELECT '{source}' AS source, count(*) AS row_count FROM {table}"
        for source, table in tables.bronze.items()
    )
    counts = {row["source"]: row["row_count"] for row in sql(query).collect()}
    empty = sorted(source for source in tables.bronze if not counts.get(source))
    if empty:
        return False, f"no rows in: {', '.join(empty)}"
    return True, f"{len(counts)} tables, {sum(counts.values())} rows"


def check_fct_spend(sql: Sql, tables: SmokeTables) -> Outcome:
    """One row per silver invoice. count(DISTINCT) skips NULL, so a NULL id fails too."""
    (row,) = sql(
        "SELECT count(*) AS row_count, count(DISTINCT invoice_id) AS ids,\n"
        f"  (SELECT count(*) FROM {tables.supplier_invoice}) AS invoices\n"
        f"FROM {tables.fct_spend}"
    ).collect()
    ok = row["row_count"] > 0 and row["row_count"] == row["ids"] == row["invoices"]
    return ok, (
        f"{row['row_count']} rows, {row['ids']} distinct invoice ids, "
        f"{row['invoices']} silver invoices"
    )


def check_ingestion_log(sql: Sql, tables: SmokeTables) -> Outcome:
    """REJECTED rows are allowed: a bad file of a demo must not fail every later deploy."""
    (row,) = sql(
        "SELECT count(*) AS files,\n"
        f"  count_if(status = '{MISMATCH}') AS mismatches,\n"
        "  count_if(NOT coalesce(rows_bronze = rows_silver_clean + rows_quarantined, false))\n"
        "    AS unbalanced\n"
        f"FROM {tables.ingestion_log}"
    ).collect()
    ok = row["files"] > 0 and row["mismatches"] == 0 and row["unbalanced"] == 0
    return ok, (
        f"{row['files']} files, {row['mismatches']} {MISMATCH}, "
        f"{row['unbalanced']} that do not add up"
    )


def checks(expected_hash: str) -> tuple[tuple[str, Check], ...]:
    """The checks, in the order they are reported. Only the package check needs the hash."""
    return (
        ("package", partial(check_package, expected_hash=expected_hash)),
        ("bronze", check_bronze),
        ("fct_spend", check_fct_spend),
        ("ingestion_log", check_ingestion_log),
    )


def run_smoke(sql: Sql, tables: SmokeTables, expected_hash: str) -> None:
    failed = []
    for name, check in checks(expected_hash):
        try:
            ok, detail = check(sql, tables)
        except Exception as error:  # for example a missing table
            ok, detail = False, f"{type(error).__name__}: {error}"
        # One line per check, also for a long Spark error.
        line = f"{'OK' if ok else 'FAILED'} {name}: {' '.join(detail.split())}"
        print(line)
        if not ok:
            failed.append(line)
    if failed:
        raise SmokeError("\n".join(failed))


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Smoke checks of a deployed target.")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema-prefix", required=True, help="may be empty (prod)")
    parser.add_argument("--sources-path", required=True, help="conf/sources.yml")
    parser.add_argument(
        "--expected-content-hash",
        required=True,
        help="printed by python -m procurement.ops.deployed_package",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> None:
    args = parse_args(argv)
    # Imported here: PySpark is provided by serverless and is not a package dependency.
    from pyspark.sql import SparkSession

    tables = smoke_tables(args.catalog, args.schema_prefix, load_sources(args.sources_path))
    run_smoke(SparkSession.builder.getOrCreate().sql, tables, args.expected_content_hash)
