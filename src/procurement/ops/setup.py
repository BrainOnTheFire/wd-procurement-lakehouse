"""Create the catalog, schemas, Volumes and ops tables (docs/architecture.md sections 3 and 6).

Safe to re-run: every object is created only if it is missing. The flip side is that a table
that already exists with different columns is neither changed nor reported.
"""

import argparse
import re
from collections.abc import Callable, Sequence
from typing import Any

SCHEMAS = ("bronze", "silver", "gold", "ops")
VOLUMES = ("landing", "manifests")
OPS_TABLES = {
    "run_log": (
        ("job_run_id", "BIGINT"),
        ("task", "STRING"),
        ("started_at", "TIMESTAMP"),
        ("finished_at", "TIMESTAMP"),
        ("status", "STRING"),
        ("error_message", "STRING"),
    ),
    "ingestion_log": (
        ("job_run_id", "BIGINT"),
        ("source", "STRING"),
        ("file", "STRING"),
        ("rows_bronze", "BIGINT"),
        ("rows_silver_clean", "BIGINT"),
        ("rows_quarantined", "BIGINT"),
        ("rows_deduped", "BIGINT"),
        ("status", "STRING"),
        # For reconcile's REJECTED files. Last, because ALTER TABLE ADD COLUMNS adds it at the
        # end of an existing table.
        ("reject_reason", "STRING"),
    ),
    "expectation_metrics": (
        ("job_run_id", "BIGINT"),
        ("update_id", "STRING"),
        ("flow", "STRING"),
        ("dataset", "STRING"),
        ("expectation", "STRING"),
        ("passed_records", "BIGINT"),
        ("failed_records", "BIGINT"),
    ),
}

# Names go into SQL text, so only plain lower-case identifiers are accepted.
CATALOG_PATTERN = re.compile(r"[a-z][a-z0-9_]*")
PREFIX_PATTERN = re.compile(r"([a-z][a-z0-9_]*)?")

# `spark.sql` or a stand-in: runs one statement and returns something with `collect()`.
Sql = Callable[[str], Any]


def quoted(*parts: str) -> str:
    return ".".join(f"`{part}`" for part in parts)


def check_names(catalog: str, schema_prefix: str) -> None:
    if not CATALOG_PATTERN.fullmatch(catalog):
        raise ValueError(f"invalid catalog name: {catalog!r}")
    if not PREFIX_PATTERN.fullmatch(schema_prefix):
        raise ValueError(f"invalid schema prefix: {schema_prefix!r}")


def setup_statements(catalog: str, schema_prefix: str) -> list[str]:
    """DDL for everything inside the catalog, in dependency order."""
    check_names(catalog, schema_prefix)
    ops = f"{schema_prefix}ops"
    statements = [
        f"CREATE SCHEMA IF NOT EXISTS {quoted(catalog, schema_prefix + schema)}"
        for schema in SCHEMAS
    ]
    statements += [
        f"CREATE VOLUME IF NOT EXISTS {quoted(catalog, ops, volume)}" for volume in VOLUMES
    ]
    for table, columns in OPS_TABLES.items():
        column_list = ", ".join(f"{name} {data_type}" for name, data_type in columns)
        statements.append(
            f"CREATE TABLE IF NOT EXISTS {quoted(catalog, ops, table)} ({column_list})"
        )
    return statements


def ensure_catalog(sql: Sql, catalog: str) -> None:
    """Create the catalog if it is missing.

    An existing catalog is left alone without running CREATE CATALOG: some Free Edition
    workspaces reject that statement, and there the catalog is created in the UI.
    """
    if any(row[0].lower() == catalog for row in sql("SHOW CATALOGS").collect()):
        print(f"catalog {catalog} exists")
        return
    statement = f"CREATE CATALOG IF NOT EXISTS {quoted(catalog)}"
    print(statement)
    try:
        sql(statement)
    except Exception as error:
        raise RuntimeError(
            f"Could not create catalog {catalog!r}. Create it once in Catalog Explorer "
            f"(Default Storage), then run the setup job again. Cause: {error}"
        ) from error


def run_setup(sql: Sql, catalog: str, schema_prefix: str) -> None:
    statements = setup_statements(catalog, schema_prefix)  # validates before any SQL runs
    ensure_catalog(sql, catalog)
    for statement in statements:
        print(statement)
        sql(statement)


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Create the Unity Catalog objects of the project.")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema-prefix", required=True, help="may be empty (prod)")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> None:
    args = parse_args(argv)
    # Imported here: PySpark is provided by serverless and is not a package dependency.
    from pyspark.sql import SparkSession

    run_setup(SparkSession.builder.getOrCreate().sql, args.catalog, args.schema_prefix)
