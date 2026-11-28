"""The SQL that counts the rows of every file. Pure Python, so it can be unit-tested.

Both queries read all files of a source: which files a run checks is decided in
reconcile_rules.py, and at this size a full count is cheap.
"""

from dataclasses import dataclass

from procurement.config import SourceConfig
from procurement.pipeline.columns import clean_table_name, quarantine_table_name
from procurement.pipeline.options import RESCUED_DATA_COLUMN, bronze_table_name
from procurement.rules import DETAIL_SEPARATOR


@dataclass(frozen=True)
class SourceTables:
    bronze: str
    clean: str
    quarantine: str


def source_tables(source: SourceConfig, bronze_schema: str, silver_schema: str) -> SourceTables:
    return SourceTables(
        bronze=f"{bronze_schema}.{bronze_table_name(source)}",
        clean=clean_table_name(silver_schema, source),
        quarantine=quarantine_table_name(silver_schema, source),
    )


def file_counts_query(source: SourceConfig, tables: SourceTables) -> str:
    """One row per `_source_file` that any of the three tables has."""
    keys = ", ".join(f"`{key}`" for key in source.keys)
    return f"""
WITH bronze AS (
  SELECT _source_file, count(*) AS rows_bronze,
    count({RESCUED_DATA_COLUMN}) AS rows_rescued
  FROM {tables.bronze}
  GROUP BY _source_file
),
clean AS (
  SELECT _source_file, count(*) AS rows_silver_clean,
    count(DISTINCT struct({keys})) AS distinct_keys
  FROM {tables.clean}
  GROUP BY _source_file
),
quarantine AS (
  SELECT _source_file, count(*) AS rows_quarantined
  FROM {tables.quarantine}
  GROUP BY _source_file
)
SELECT _source_file,
  coalesce(rows_bronze, 0) AS rows_bronze,
  coalesce(rows_silver_clean, 0) AS rows_silver_clean,
  coalesce(rows_quarantined, 0) AS rows_quarantined,
  coalesce(distinct_keys, 0) AS distinct_keys,
  coalesce(rows_rescued, 0) AS rows_rescued
FROM bronze
FULL OUTER JOIN clean USING (_source_file)
FULL OUTER JOIN quarantine USING (_source_file)
""".strip()


def reason_entries_query(tables: SourceTables) -> str:
    """Per file and `reason_detail` entry, the number of quarantined rows that have it."""
    return f"""
SELECT _source_file, entry, count(*) AS row_count
FROM (
  SELECT _source_file, explode(split(reason_detail, '{DETAIL_SEPARATOR}')) AS entry
  FROM {tables.quarantine}
)
GROUP BY _source_file, entry
""".strip()
