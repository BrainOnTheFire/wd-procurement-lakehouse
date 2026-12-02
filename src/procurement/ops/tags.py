"""Unity Catalog tags of the project, as a desired state (docs/architecture.md section 3).

The tags are plain tags: metadata for discovery and governance. They mask nothing.

    schema   layer = bronze | silver | gold | ops     domain = procurement
    table    layer, on every streaming table and materialized view of those schemas
    column   pii = email | tax_id | person_name, from `pii_columns` in conf/sources.yml

The functions that decide are pure: desired tags in, current tags in, statements out. `reconcile`
reads the current tags of our keys from information_schema and runs only the difference, so a
second run issues nothing, a tag that left the configuration is unset, and tags with other keys
are never touched.
"""

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass

from procurement.config import SourceConfig
from procurement.ops.sql import Sql, quoted
from procurement.rules import sql_string

LAYER = "layer"
DOMAIN_KEY = "domain"
DOMAIN = "procurement"
PII = "pii"

# The keys that this project owns on each kind of object. Others are left alone.
SCHEMA_KEYS = (LAYER, DOMAIN_KEY)
TABLE_KEYS = (LAYER,)
COLUMN_KEYS = (PII,)
MANAGED_KEYS = {1: SCHEMA_KEYS, 2: TABLE_KEYS, 3: COLUMN_KEYS}

# What a pipeline owns. The other tables of a pipeline schema, `__materialization_*`, are its
# internal storage: they are not ours to tag.
PIPELINE_TABLE_TYPES = ("STREAMING_TABLE", "MATERIALIZED_VIEW")

# An object is a tuple: (schema,), (schema, table) or (schema, table, column).
Target = tuple[str, ...]
Tags = Mapping[str, str]


def layer_of(schema: str, schema_prefix: str, layers: Sequence[str]) -> str:
    """The layer a schema holds: its name without the prefix, `silver` for `dev_silver`."""
    if schema.startswith(schema_prefix) and schema.removeprefix(schema_prefix) in layers:
        return schema.removeprefix(schema_prefix)
    raise ValueError(f"schema {schema!r} is not {schema_prefix!r} + one of {tuple(layers)}")


def schema_tags(schema_prefix: str, layers: Sequence[str]) -> dict[Target, Tags]:
    return {(f"{schema_prefix}{layer}",): {LAYER: layer, DOMAIN_KEY: DOMAIN} for layer in layers}


def table_tags(
    tables: Iterable[tuple[str, str]], schema_prefix: str, layers: Sequence[str]
) -> dict[Target, Tags]:
    return {
        (schema, table): {LAYER: layer_of(schema, schema_prefix, layers)}
        for schema, table in tables
    }


def silver_tables_of(source: SourceConfig) -> tuple[str, ...]:
    """The tables of silver that hold the columns of a source: the final one, the cleaned
    rows it is built from, and the rows that failed a check."""
    return (source.name, f"silver_{source.name}_clean", f"quarantine_{source.name}")


def column_tags(
    sources: Mapping[str, SourceConfig],
    columns: Mapping[tuple[str, str], Sequence[str]],
    schema_prefix: str,
) -> dict[Target, Tags]:
    """`pii` on the configured columns of silver, and on a gold column of the same name.

    `columns` has the column names of the pipeline tables that exist, by (schema, table). A
    table of a source that is not there yet is skipped; one that is there without a configured
    column is an error: the same data would be left unmarked.
    """
    silver, gold = f"{schema_prefix}silver", f"{schema_prefix}gold"
    desired: dict[Target, Tags] = {}
    for source in sources.values():
        for table in silver_tables_of(source):
            if (silver, table) not in columns:
                continue
            missing = sorted(set(source.pii_columns) - set(columns[silver, table]))
            if missing:
                raise ValueError(f"{silver}.{table} has no column {missing} (pii_columns)")
            for column, kind in source.pii_columns.items():
                desired[silver, table, column] = {PII: kind}
    kinds = {column: kind for s in sources.values() for column, kind in s.pii_columns.items()}
    for (schema, table), names in columns.items():
        if schema == gold:
            for column in names:
                if column in kinds:
                    desired[gold, table, column] = {PII: kinds[column]}
    return desired


@dataclass(frozen=True)
class TagChange:
    target: Target
    unset: tuple[str, ...]  # keys that are no longer wanted
    set: tuple[tuple[str, str], ...]  # keys that are missing or have another value


def diff(desired: Mapping[Target, Tags], current: Mapping[Target, Tags]) -> list[TagChange]:
    """What turns the current tags of our keys into the desired ones. Sorted, so reproducible."""
    changes = []
    for target in sorted(set(desired) | set(current)):
        managed = MANAGED_KEYS[len(target)]
        want = desired.get(target, {})
        if not set(want) <= set(managed):
            raise ValueError(f"{target}: {sorted(set(want) - set(managed))} are not our keys")
        have = {key: value for key, value in current.get(target, {}).items() if key in managed}
        unset = tuple(sorted(key for key in have if key not in want))
        update = tuple(
            sorted((key, value) for key, value in want.items() if have.get(key) != value)
        )
        if unset or update:
            changes.append(TagChange(target, unset, update))
    return changes


def statements(catalog: str, change: TagChange) -> list[str]:
    """UNSET first, then SET. A column is one statement of its own."""
    schema, *rest = change.target
    if not rest:
        head = f"ALTER SCHEMA {quoted(catalog, schema)}"
    else:
        head = f"ALTER TABLE {quoted(catalog, schema, rest[0])}"
        if len(rest) == 2:
            head += f" ALTER COLUMN {quoted(rest[1])}"
    result = []
    if change.unset:
        result.append(f"{head} UNSET TAGS ({', '.join(sql_string(key) for key in change.unset)})")
    if change.set:
        pairs = ", ".join(f"{sql_string(key)} = {sql_string(value)}" for key, value in change.set)
        result.append(f"{head} SET TAGS ({pairs})")
    return result


# Reading the current state. Names are validated lower-case identifiers (setup.check_names).


def _in(values: Iterable[str]) -> str:
    return ", ".join(sql_string(value) for value in sorted(set(values)))


def read_current(sql: Sql, catalog: str, schemas: Sequence[str], depth: int) -> dict[Target, Tags]:
    """Our tags on the objects of `schemas`: schemas (1), tables (2) or columns (3)."""
    keys = _in(MANAGED_KEYS[depth])
    view = {1: "schema_tags", 2: "table_tags", 3: "column_tags"}[depth]
    places = {
        1: "schema_name",
        2: "schema_name, table_name",
        3: "schema_name, table_name, column_name",
    }
    where = f"schema_name IN ({_in(schemas)}) AND tag_name IN ({keys})"
    query = (
        f"SELECT {places[depth]}, tag_name, tag_value "
        f"FROM {quoted(catalog, 'information_schema', view)} WHERE {where}"
    )
    current: dict[Target, dict[str, str]] = {}
    for row in sql(query).collect():
        current.setdefault(tuple(row[:depth]), {})[row[depth]] = row[depth + 1]
    return current


def read_pipeline_tables(sql: Sql, catalog: str, schemas: Sequence[str]) -> list[tuple[str, str]]:
    query = (
        "SELECT table_schema, table_name "
        f"FROM {quoted(catalog, 'information_schema', 'tables')} "
        f"WHERE table_schema IN ({_in(schemas)}) AND table_type IN ({_in(PIPELINE_TABLE_TYPES)})"
    )
    return sorted((row[0], row[1]) for row in sql(query).collect())


def read_columns(
    sql: Sql, catalog: str, tables: Iterable[tuple[str, str]]
) -> dict[tuple[str, str], list[str]]:
    wanted = set(tables)
    query = (
        "SELECT table_schema, table_name, column_name "
        f"FROM {quoted(catalog, 'information_schema', 'columns')} "
        f"WHERE table_schema IN ({_in(schema for schema, _ in wanted)})"
    )
    columns: dict[tuple[str, str], list[str]] = {table: [] for table in wanted}
    for schema, table, column in sql(query).collect():
        if (schema, table) in wanted:
            columns[schema, table].append(column)
    return columns


def reconcile(
    sql: Sql, catalog: str, desired: Mapping[Target, Tags], current: Mapping[Target, Tags]
) -> int:
    """Run the statements that make `current` equal `desired`. Returns how many ran.

    A failed statement does not stop the others, so one table cannot keep the rest untagged;
    the failures are raised together at the end.
    """
    failures = []
    count = 0
    for change in diff(desired, current):
        for statement in statements(catalog, change):
            print(statement)
            try:
                sql(statement)
                count += 1
            except Exception as error:
                failures.append(f"{statement}: {error}")
    if failures:
        raise RuntimeError(f"{len(failures)} tag statements failed:\n" + "\n".join(failures))
    print(f"{count} tag statements" if count else "tags are up to date")
    return count


def apply_schema_tags(sql: Sql, catalog: str, schema_prefix: str, layers: Sequence[str]) -> int:
    """Tags of the schemas only. The setup job runs it right after creating them."""
    desired = schema_tags(schema_prefix, layers)
    current = read_current(sql, catalog, [schema for (schema,) in desired], depth=1)
    return reconcile(sql, catalog, desired, current)


def apply_tags(
    sql: Sql,
    catalog: str,
    schema_prefix: str,
    layers: Sequence[str],
    sources: Mapping[str, SourceConfig],
) -> int:
    """Schema, table and column tags, from the objects that exist now."""
    schemas = [f"{schema_prefix}{layer}" for layer in layers]
    tables = read_pipeline_tables(sql, catalog, schemas)
    # Only silver and gold can hold a configured column.
    in_scope = {f"{schema_prefix}silver", f"{schema_prefix}gold"}
    columns = read_columns(sql, catalog, [table for table in tables if table[0] in in_scope])
    desired = {
        **schema_tags(schema_prefix, layers),
        **table_tags(tables, schema_prefix, layers),
        **column_tags(sources, columns, schema_prefix),
    }
    # Tables that are not the pipeline's, such as the ops tables of setup, are not touched.
    known = set(tables)
    current = {
        target: found
        for depth in (1, 2, 3)
        for target, found in read_current(sql, catalog, schemas, depth).items()
        if depth == 1 or target[:2] in known
    }
    return reconcile(sql, catalog, desired, current)
