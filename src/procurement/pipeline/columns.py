"""SQL expressions and table names of the silver layer. Pure Python, so it can be unit-tested."""

from procurement.config import FILE_TIME_COLUMN, SourceConfig
from procurement.pipeline.options import RESCUED_DATA_COLUMN, bronze_table_name
from procurement.rules import (
    RAW_COLUMN,
    build_checks,
    fk_flag_column,
    line_reference_name,
    reference_alias,
)

# Added by bronze and carried through the validation view into clean and quarantine.
CARRIED_COLUMNS = ("_source_file", FILE_TIME_COLUMN, "_ingested_at", RESCUED_DATA_COLUMN)


def _quoted_path(path: tuple[str, ...]) -> str:
    return ".".join(f"`{part}`" for part in path)


def typed_expressions(source: SourceConfig) -> list[str]:
    """The silver columns: renamed, nested fields flattened, text cast to the silver type.

    A blank value becomes NULL. Any other text stays exactly as it was received.
    """
    expressions = []
    for column in source.columns:
        value = _quoted_path(column.path)
        if source.lines and column.name == source.lines.column:
            value = _typed_lines(source, value)
        elif column.type.name == "STRING":  # `types` can only name STRING columns
            value = _typed_value(value, source.types.get(column.name))
        expressions.append(f"{value} AS `{column.name}`")
    return expressions


def _typed_value(value: str, silver_type: str | None) -> str:
    if silver_type:
        # try_cast gives NULL, not an error, for blank text and for a value it cannot read.
        return f"try_cast({value} AS {silver_type})"
    return f"CASE WHEN trim({value}) != '' THEN {value} END"


def _typed_lines(source: SourceConfig, array: str) -> str:
    """The array with every line column cast or blank-to-NULL, like the columns of a record."""
    fields = []
    for field in source.lines.fields:
        value = _typed_value(f"line.`{field.name}`", source.lines.types.get(field.name))
        fields.append(f"'{field.name}', {value}")
    return f"transform({array}, line -> named_struct({', '.join(fields)}))"


def raw_struct_expression(source: SourceConfig) -> str:
    """The record as bronze read it, under silver names. Checks and quarantine use it."""
    fields = ", ".join(
        f"{_quoted_path(column.path)} AS `{column.name}`" for column in source.columns
    )
    return f"struct({fields}) AS {RAW_COLUMN}"


def validation_expressions(source: SourceConfig) -> list[str]:
    """`selectExpr` of the validation view over the bronze table, before the FK flags."""
    return [*typed_expressions(source), raw_struct_expression(source), *CARRIED_COLUMNS]


def quarantine_expressions(reason_code: str, reason_detail: str) -> list[str]:
    """`selectExpr` of the quarantine table over the validation view."""
    return [
        f"{RAW_COLUMN}.*",
        f"{reason_code} AS reason_code",
        f"{reason_detail} AS reason_detail",
        *CARRIED_COLUMNS,
    ]


def reference_lookup(
    source: SourceConfig, column: str, all_sources: dict, silver_schema: str
) -> tuple[str, str]:
    """Where the known values of the foreign key `column` are: (table, `selectExpr` of the key).

    Normally the referenced silver table. A reference of a source to itself cannot use it,
    because the table would depend on itself. It uses the source's own bronze table instead:
    every key ever received, including the ones that arrive in the same file.
    """
    target = source.foreign_keys[column]
    referenced = all_sources[target]
    key = referenced.keys[0]
    if target == source.name:
        # Bronze keeps the names of the files, so a renamed key has another name there.
        path = next(c.path for c in source.columns if c.name == key)
        table, value = bronze_table_name(source), _quoted_path(path)
    else:
        table, value = silver_table_name(silver_schema, referenced), f"`{key}`"
    return table, f"{value} AS `{reference_alias(column)}`"


def reference_condition(source: SourceConfig, column: str, all_sources: dict) -> str | None:
    """Filter on the referenced table: only the current versions of an SCD-2 table count.

    Nothing is ever deleted, so every key has a current version: the filter does not change
    the result, it states the intent and reads fewer rows. A self-reference reads bronze,
    which has no versions.
    """
    target = source.foreign_keys[column]
    if target == source.name:
        return None
    return _current_versions(all_sources[target])


def _current_versions(referenced: SourceConfig) -> str | None:
    return "__END_AT IS NULL" if referenced.load_type == "scd2" else None


def line_reference_lookup(
    source: SourceConfig, column: str, all_sources: dict, silver_schema: str
) -> tuple[str, str, str | None]:
    """Known values of a foreign key of the lines: (table, aggregate expression, filter).

    A line is inside an array, so there is nothing to join it on. All known keys are collected
    into one array in a single row, which is cross joined to every record. The aggregate has no
    GROUP BY, so it gives that one row for an empty table too, with an empty array: records are
    then reported as UNKNOWN_FK, not lost.
    """
    referenced = all_sources[source.lines.foreign_keys[column]]
    alias = reference_alias(line_reference_name(source, column))
    return (
        silver_table_name(silver_schema, referenced),
        f"collect_set(`{referenced.keys[0]}`) AS `{alias}`",
        _current_versions(referenced),
    )


def line_reference_aliases(source: SourceConfig) -> list[str]:
    foreign_keys = source.lines.foreign_keys if source.lines else {}
    return [reference_alias(line_reference_name(source, column)) for column in foreign_keys]


def line_flag_expressions(source: SourceConfig) -> list[str]:
    """Columns the validation view adds for a source with lines, after the cross joins.

    The flags of the line checks, and the total of the lines.
    """
    expressions = [
        f"{check.flag} AS `{check.passes}`" for check in build_checks(source) if check.flag
    ]
    total = source.lines.total
    if total:
        # A NULL amount gives a NULL total, but then the record is quarantined anyway.
        expressions.append(
            f"aggregate(`{source.lines.column}`, CAST(0 AS {total.type}), "
            f"(total, line) -> try_cast(total + line.`{total.of}` AS {total.type})) "
            f"AS `{total.column}`"
        )
    return expressions


def exploded_line_expressions(source: SourceConfig) -> tuple[list[str], list[str]]:
    """The two `selectExpr` that turn the clean records into one row per line."""
    carried = [f"`{source.sequence_by}`", "_source_file", "_ingested_at"]
    keys = [f"`{key}`" for key in source.keys]
    explode = [*keys, *carried, f"explode(`{source.lines.column}`) AS line"]
    return explode, [*keys, "line.*", *carried]


def fk_flag_expression(column: str) -> str:
    """True if the foreign key is empty or was found. An empty one is for the null checks."""
    return f"`{column}` IS NULL OR `{reference_alias(column)}` IS NOT NULL"


def columns_not_in_target(source: SourceConfig) -> list[str]:
    """Columns of `silver_<source>_clean` that the final silver table leaves out.

    The clean table needs the helper columns because expectations can only use columns of
    their own table. `_source_file` and `_ingested_at` stay for provenance.
    """
    return [
        RAW_COLUMN,
        *(fk_flag_column(column) for column in source.foreign_keys),
        *(check.passes for check in build_checks(source) if check.flag),
        # The lines get a table of their own.
        *([source.lines.column] if source.lines else []),
        FILE_TIME_COLUMN,
        RESCUED_DATA_COLUMN,
    ]


def validation_view_name(source: SourceConfig) -> str:
    return f"validation_{source.name}"


def exploded_view_name(source: SourceConfig) -> str:
    return f"exploded_{source.lines.table}"


def clean_table_name(schema: str, source: SourceConfig) -> str:
    return f"{schema}.silver_{source.name}_clean"


def quarantine_table_name(schema: str, source: SourceConfig) -> str:
    return f"{schema}.quarantine_{source.name}"


def silver_table_name(schema: str, source: SourceConfig) -> str:
    return f"{schema}.{source.name}"
