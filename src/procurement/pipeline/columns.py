"""SQL expressions and table names of the silver layer. Pure Python, so it can be unit-tested."""

from procurement.config import FILE_TIME_COLUMN, SourceConfig
from procurement.pipeline.options import RESCUED_DATA_COLUMN, bronze_table_name
from procurement.rules import RAW_COLUMN, fk_flag_column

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
        if column.name in source.types:
            # try_cast gives NULL, not an error, for blank text and for a value it cannot read.
            value = f"try_cast({value} AS {source.types[column.name]})"
        elif column.type.name == "STRING":
            value = f"CASE WHEN trim({value}) != '' THEN {value} END"
        expressions.append(f"{value} AS `{column.name}`")
    return expressions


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


def reference_alias(column: str) -> str:
    """Name of the referenced key while it is joined to the foreign key `column`."""
    return f"_ref_{column}"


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
    if target != source.name and all_sources[target].load_type == "scd2":
        return "__END_AT IS NULL"
    return None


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
        FILE_TIME_COLUMN,
        RESCUED_DATA_COLUMN,
    ]


def validation_view_name(source: SourceConfig) -> str:
    return f"validation_{source.name}"


def clean_table_name(schema: str, source: SourceConfig) -> str:
    return f"{schema}.silver_{source.name}_clean"


def quarantine_table_name(schema: str, source: SourceConfig) -> str:
    return f"{schema}.quarantine_{source.name}"


def silver_table_name(schema: str, source: SourceConfig) -> str:
    return f"{schema}.{source.name}"
