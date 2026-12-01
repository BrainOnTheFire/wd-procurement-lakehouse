"""Row-level quality checks of a source, as SQL text. Pure Python, no Spark.

Every check is a predicate that is true for a good row and never NULL. `silver_<source>_clean`
keeps the rows that pass all of them, `quarantine_<source>` takes the negation of that same
condition, so every row lands in exactly one of the two.

The predicates run on the validation view (pipeline/silver.py), which has the typed silver
columns, the values as bronze read them in the `_raw` struct, and one `fk_ok_<column>` flag per
foreign key.

Lines (an array that silver explodes later) are checked before the explode, on the record that
holds them, so one bad line rejects the whole record. Such a check needs a lambda over the array.
The view computes it into a boolean flag column, and the check reads only that column: no
expectation contains a lambda.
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


def reference_alias(column: str) -> str:
    """Name of the referenced key, or of all of them, while it is joined to check `column`."""
    return f"_ref_{column}"


def line_reference_name(source: SourceConfig, column: str) -> str:
    """Name of a foreign key of the lines in flags and aliases, e.g. `lines_spend_category_id`."""
    return f"{source.lines.column}_{column}"


@dataclass(frozen=True)
class Check:
    name: str  # name of the expectation, unique within a source
    reason_code: str
    detail: str  # this check's entry in reason_detail
    passes: str  # SQL predicate: true or false, never NULL
    # Line checks only: the SQL the validation view computes into the column named in `passes`.
    flag: str | None = None


def _column_check(code: str, column: str, passes: str) -> Check:
    return Check(f"{code}__{column}", code, f"{code}:{column}", passes)


def _has_value(source: SourceConfig) -> dict[str, str]:
    """Silver column -> predicate on the raw value: it is there and, if text, not blank."""
    predicates = {}
    for column in source.columns:
        raw = f"{RAW_COLUMN}.`{column.name}`"
        if column.type.name == "STRING":
            predicates[column.name] = f"coalesce(trim({raw}) != '', false)"
        elif source.lines and column.name == source.lines.column:
            # A record without lines is incomplete. size(NULL) is NULL, and false AND NULL
            # is false, so the predicate is never NULL.
            predicates[column.name] = f"{raw} IS NOT NULL AND size({raw}) > 0"
        else:  # a typed Parquet column, a struct or an array
            predicates[column.name] = f"{raw} IS NOT NULL"
    return predicates


def _flag_check(name: str, code: str, detail: str, flag: str) -> Check:
    return Check(name, code, detail, f"line_ok_{name}", flag)


def _every_line(array: str, predicate: str) -> str:
    """True if `predicate` is true for every line. A missing array is for the null checks."""
    return f"coalesce(forall({array}, line -> {predicate}), true)"


def _line_column_check(source: SourceConfig, code: str, column: str, predicate: str) -> Check:
    """A check of one line column, on the lines as bronze read them."""
    array = source.lines.column
    return _flag_check(
        f"{code}__{array}_{column}",
        code,
        f"{code}:{array}.{column}",
        _every_line(f"{RAW_COLUMN}.`{array}`", predicate),
    )


def _line_checks(source: SourceConfig) -> dict[str, list[Check]]:
    """The checks of the lines, grouped by their place in the check order."""
    lines = source.lines
    groups = {NULL_KEY: [], BAD_TYPE: [], NULL_REQUIRED: [], "rules": [], UNKNOWN_FK: []}
    if lines is None:
        return groups
    array = lines.column

    def has_value(column: str) -> str:
        return f"coalesce(trim(line.`{column}`) != '', false)"

    for field in lines.fields:
        code = NULL_KEY if field.name in lines.keys else NULL_REQUIRED
        groups[code].append(_line_column_check(source, code, field.name, has_value(field.name)))
        if field.name in lines.types:
            cast = f"try_cast(line.`{field.name}` AS {lines.types[field.name]})"
            lost = f"NOT ({has_value(field.name)}) OR {cast} IS NOT NULL"
            groups[BAD_TYPE].append(_line_column_check(source, BAD_TYPE, field.name, lost))

    # Two lines with one key would leave AUTO CDC to pick one of them at random.
    key_struct = ", ".join(f"line.`{key}`" for key in lines.keys)
    groups["rules"].append(
        _flag_check(
            f"RULE_VIOLATION__{array}_unique_key",
            "RULE_VIOLATION",
            f"RULE_VIOLATION ({array}: {', '.join(lines.keys)} is unique)",
            f"coalesce(size(array_distinct(transform(`{array}`, line -> struct({key_struct})))) "
            f"= size(`{array}`), true)",
        )
    )
    groups["rules"] += [
        _flag_check(
            f"{code}__{array}",
            code,
            f"{code} ({array}: {predicate})",
            _every_line(f"`{array}`", f"coalesce(({predicate}), true)"),
        )
        for code, predicate in lines.rules.items()
    ]

    for column in lines.foreign_keys:
        name = line_reference_name(source, column)
        found = f"array_contains({reference_alias(name)}, line.`{column}`)"
        groups[UNKNOWN_FK].append(
            Check(
                f"{UNKNOWN_FK}__{name}",
                UNKNOWN_FK,
                f"{UNKNOWN_FK}:{array}.{column}",
                fk_flag_column(name),
                _every_line(f"`{array}`", f"line.`{column}` IS NULL OR {found}"),
            )
        )
    return groups


def build_checks(source: SourceConfig) -> tuple[Check, ...]:
    """All checks of a source. The order matters: the first failing one gives `reason_code`.

    NULL_KEY, BAD_TYPE, NULL_REQUIRED, the rules of sources.yml in file order, UNKNOWN_FK.
    In each group the checks of the record come before the checks of its lines.
    """
    has_value = _has_value(source)
    lines = _line_checks(source)
    checks = [_column_check(NULL_KEY, key, has_value[key]) for key in source.keys]
    checks += lines[NULL_KEY]

    # A value that is present but became NULL in try_cast.
    checks += [
        _column_check(BAD_TYPE, name, f"NOT ({has_value[name]}) OR `{name}` IS NOT NULL")
        for name in source.silver_columns
        if name in source.types
    ]
    checks += lines[BAD_TYPE]

    # The raw value is tested, so a BAD_TYPE value does not count as missing too.
    not_required = {*source.keys, *source.optional_columns}
    checks += [
        _column_check(NULL_REQUIRED, name, has_value[name])
        for name in source.silver_columns
        if name not in not_required
    ]
    checks += lines[NULL_REQUIRED]

    # A rule that evaluates to NULL passes: missing and badly typed values are reported above.
    checks += [
        Check(code, code, f"{code} ({predicate})", f"coalesce(({predicate}), true)")
        for code, predicate in source.rules.items()
    ]
    checks += lines["rules"]

    checks += [
        _column_check(UNKNOWN_FK, column, fk_flag_column(column)) for column in source.foreign_keys
    ]
    checks += lines[UNKNOWN_FK]
    return tuple(checks)


def expectations(checks: Sequence[Check]) -> dict[str, str]:
    """For `@dp.expect_all_or_drop`: expectation name -> predicate."""
    return {check.name: check.passes for check in checks}


def quarantine_filter(checks: Sequence[Check]) -> str:
    """True for exactly the rows that the expectations drop."""
    all_pass = " AND ".join(f"({check.passes})" for check in checks)
    return f"NOT ({all_pass})"


def sql_string(text: str) -> str:
    """A Spark SQL string literal."""
    escaped = text.replace("\\", "\\\\").replace("'", "\\'")
    return f"'{escaped}'"


def reason_code_expression(checks: Sequence[Check]) -> str:
    """Code of the first failing check."""
    branches = " ".join(
        f"WHEN NOT ({check.passes}) THEN {sql_string(check.reason_code)}" for check in checks
    )
    return f"CASE {branches} END"


def reason_detail_expression(checks: Sequence[Check]) -> str:
    """Every failing check, in check order: `NULL_KEY:supplier_id; BAD_ENUM (status IN (...))`.

    All of them, not only the first: reconcile's MISSING_COLUMN check looks for a column that
    is empty in every row of a file, whatever else is wrong with those rows.
    """
    # concat_ws leaves out the NULLs, which are the checks that passed.
    entries = ", ".join(
        f"CASE WHEN NOT ({check.passes}) THEN {sql_string(check.detail)} END" for check in checks
    )
    return f"concat_ws({sql_string(DETAIL_SEPARATOR)}, {entries})"
