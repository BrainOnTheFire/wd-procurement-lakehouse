"""Row-level quality checks of a source, as SQL text. Pure Python, no Spark.

Every check is a predicate that is true for a good row and never NULL. `silver_<source>_clean`
keeps the rows that pass all of them, `quarantine_<source>` takes the negation of that same
condition, so every row lands in exactly one of the two.

The predicates run on the validation view (pipeline/silver.py), which has the typed silver
columns, the values as bronze read them in the `_raw` struct, and one `fk_ok_<column>` flag per
foreign key.
"""

from collections.abc import Sequence
from dataclasses import dataclass

from procurement.config import SourceConfig

# Generated codes. The ones that sources.yml may use are in config.RULE_CODES.
NULL_KEY = "NULL_KEY"
BAD_TYPE = "BAD_TYPE"
NULL_REQUIRED = "NULL_REQUIRED"
UNKNOWN_FK = "UNKNOWN_FK"

RAW_COLUMN = "_raw"
DETAIL_SEPARATOR = "; "


def fk_flag_column(column: str) -> str:
    return f"fk_ok_{column}"


@dataclass(frozen=True)
class Check:
    name: str  # name of the expectation, unique within a source
    reason_code: str
    detail: str  # this check's entry in reason_detail
    passes: str  # SQL predicate: true or false, never NULL


def _column_check(code: str, column: str, passes: str) -> Check:
    return Check(f"{code}__{column}", code, f"{code}:{column}", passes)


def _has_value(source: SourceConfig) -> dict[str, str]:
    """Silver column -> predicate on the raw value: it is there and, if text, not blank."""
    predicates = {}
    for column in source.columns:
        raw = f"{RAW_COLUMN}.`{column.name}`"
        if column.type.name == "STRING":
            predicates[column.name] = f"coalesce(trim({raw}) != '', false)"
        else:  # a typed Parquet column, a struct or an array
            predicates[column.name] = f"{raw} IS NOT NULL"
    return predicates


def build_checks(source: SourceConfig) -> tuple[Check, ...]:
    """All checks of a source. The order matters: the first failing one gives `reason_code`.

    NULL_KEY, BAD_TYPE, NULL_REQUIRED, the rules of sources.yml in file order, UNKNOWN_FK.
    """
    has_value = _has_value(source)
    checks = [_column_check(NULL_KEY, key, has_value[key]) for key in source.keys]

    # A value that is present but became NULL in try_cast.
    checks += [
        _column_check(BAD_TYPE, name, f"NOT ({has_value[name]}) OR `{name}` IS NOT NULL")
        for name in source.silver_columns
        if name in source.types
    ]

    # The raw value is tested, so a BAD_TYPE value does not count as missing too.
    not_required = {*source.keys, *source.optional_columns}
    checks += [
        _column_check(NULL_REQUIRED, name, has_value[name])
        for name in source.silver_columns
        if name not in not_required
    ]

    # A rule that evaluates to NULL passes: missing and badly typed values are reported above.
    checks += [
        Check(code, code, f"{code} ({predicate})", f"coalesce(({predicate}), true)")
        for code, predicate in source.rules.items()
    ]

    checks += [
        _column_check(UNKNOWN_FK, column, fk_flag_column(column)) for column in source.foreign_keys
    ]
    return tuple(checks)


def expectations(checks: Sequence[Check]) -> dict[str, str]:
    """For `@dp.expect_all_or_drop`: expectation name -> predicate."""
    return {check.name: check.passes for check in checks}


def quarantine_filter(checks: Sequence[Check]) -> str:
    """True for exactly the rows that the expectations drop."""
    all_pass = " AND ".join(f"({check.passes})" for check in checks)
    return f"NOT ({all_pass})"


def _sql_string(text: str) -> str:
    """A Spark SQL string literal."""
    escaped = text.replace("\\", "\\\\").replace("'", "\\'")
    return f"'{escaped}'"


def reason_code_expression(checks: Sequence[Check]) -> str:
    """Code of the first failing check."""
    branches = " ".join(
        f"WHEN NOT ({check.passes}) THEN {_sql_string(check.reason_code)}" for check in checks
    )
    return f"CASE {branches} END"


def reason_detail_expression(checks: Sequence[Check]) -> str:
    """Every failing check, in check order: `NULL_KEY:supplier_id; BAD_ENUM (status IN (...))`.

    All of them, not only the first: stage 8 looks for a column that is empty in every row of
    a file, whatever else is wrong with those rows.
    """
    # concat_ws leaves out the NULLs, which are the checks that passed.
    entries = ", ".join(
        f"CASE WHEN NOT ({check.passes}) THEN {_sql_string(check.detail)} END" for check in checks
    )
    return f"concat_ws({_sql_string(DETAIL_SEPARATOR)}, {entries})"
