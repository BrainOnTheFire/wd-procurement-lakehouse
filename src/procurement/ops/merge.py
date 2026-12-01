"""MERGE statements for the ops tables. Pure Python, so it can be unit-tested.

Rows are written with MERGE, so a retried or repaired task updates its rows instead of adding
them again. Column names and types come from the table definitions in setup.py.
"""

from collections.abc import Mapping, Sequence

from procurement.ops.setup import OPS_TABLES, quoted
from procurement.rules import sql_string


def ops_table(catalog: str, schema_prefix: str, table: str) -> str:
    return quoted(catalog, f"{schema_prefix}ops", table)


def sql_literal(value: int | str | None) -> str:
    """A Spark SQL literal: NULL, a number, or a quoted string."""
    if value is None:
        return "NULL"
    return str(value) if isinstance(value, int) else sql_string(value)


def rows_query(table: str, rows: Sequence[Mapping]) -> str:
    """A query that returns `rows` with the columns of an ops table.

    A TIMESTAMP value is given in epoch milliseconds, which no time zone setting changes.
    """
    columns = OPS_TABLES[table]
    names = [name for name, _ in columns]
    for row in rows:
        if sorted(row) != sorted(names):
            raise ValueError(f"a row of {table} needs the columns {names}, got {sorted(row)}")
    values = ",\n  ".join(
        "(" + ", ".join(sql_literal(row[name]) for name in names) + ")" for row in rows
    )
    # The casts give a column that is NULL in every row its type.
    selected = ", ".join(
        f"timestamp_millis(CAST({name} AS BIGINT)) AS {name}"
        if data_type == "TIMESTAMP"
        else f"CAST({name} AS {data_type}) AS {name}"
        for name, data_type in columns
    )
    return f"SELECT {selected}\nFROM VALUES\n  {values}\nAS v({', '.join(names)})"


def merge_statement(
    target: str, table: str, source_query: str, keys: Sequence[str], match: str = "="
) -> str:
    """Update the rows of `target` that have the same keys, insert the others."""
    names = [name for name, _ in OPS_TABLES[table]]
    on = " AND ".join(f"t.{key} {match} s.{key}" for key in keys)
    updates = ", ".join(f"{name} = s.{name}" for name in names if name not in keys)
    return (
        f"MERGE INTO {target} AS t\n"
        f"USING (\n{source_query}\n) AS s\n"
        f"ON {on}\n"
        f"WHEN MATCHED THEN UPDATE SET {updates}\n"
        f"WHEN NOT MATCHED THEN INSERT ({', '.join(names)}) "
        f"VALUES ({', '.join(f's.{name}' for name in names)})"
    )
