"""Setup DDL, checked against a fake `sql` function. Unity Catalog itself is only checked on dev."""

import re

import pytest

from procurement.ops.setup import run_setup, setup_statements


class FakeSql:
    """Records statements; answers SHOW CATALOGS with the given catalog names, and the query
    for schema tags with `schema_tags` rows (schema_name, tag_name, tag_value)."""

    def __init__(self, catalogs=("system", "workspace"), create_catalog_error=None, tags=()):
        self.catalogs = list(catalogs)
        self.tags = list(tags)
        self.create_catalog_error = create_catalog_error
        self.statements: list[str] = []

    def __call__(self, statement: str):
        self.statements.append(statement)
        if statement.startswith("CREATE CATALOG") and self.create_catalog_error:
            raise self.create_catalog_error
        rows = [(name,) for name in self.catalogs] if statement == "SHOW CATALOGS" else []
        if "information_schema" in statement:
            rows = self.tags
        return FakeResult(rows)

    @property
    def created(self) -> list[str]:
        return [s for s in self.statements if s.startswith("CREATE")]


class FakeResult:
    def __init__(self, rows):
        self.rows = rows

    def collect(self):
        return self.rows


def object_names(statements: list[str]) -> list[tuple[str, str]]:
    """(kind, name without backticks) of every CREATE statement."""
    matches = [
        re.match(r"CREATE (CATALOG|SCHEMA|VOLUME|TABLE) IF NOT EXISTS (\S+)", s) for s in statements
    ]
    return [(m.group(1), m.group(2).replace("`", "")) for m in matches]


def table_columns(statements: list[str], table: str) -> list[tuple[str, str]]:
    (statement,) = [s for s in statements if s.startswith("CREATE TABLE") and f"`{table}`" in s]
    body = statement[statement.index("(") + 1 : statement.rindex(")")]
    return [tuple(column.split()) for column in body.split(",")]


@pytest.mark.parametrize("prefix", ["dev_", ""])
def test_objects_are_created_in_dependency_order(prefix):
    ops = f"procurement.{prefix}ops"

    assert object_names(setup_statements("procurement", prefix)) == [
        ("SCHEMA", f"procurement.{prefix}bronze"),
        ("SCHEMA", f"procurement.{prefix}silver"),
        ("SCHEMA", f"procurement.{prefix}gold"),
        ("SCHEMA", ops),
        ("VOLUME", f"{ops}.landing"),
        ("VOLUME", f"{ops}.manifests"),
        ("TABLE", f"{ops}.run_log"),
        ("TABLE", f"{ops}.ingestion_log"),
        ("TABLE", f"{ops}.expectation_metrics"),
    ]


def test_run_log_columns():
    assert table_columns(setup_statements("procurement", "dev_"), "run_log") == [
        ("job_run_id", "BIGINT"),
        ("task", "STRING"),
        ("started_at", "TIMESTAMP"),
        ("finished_at", "TIMESTAMP"),
        ("status", "STRING"),
        ("error_message", "STRING"),
    ]


def test_ingestion_log_columns():
    assert table_columns(setup_statements("procurement", "dev_"), "ingestion_log") == [
        ("job_run_id", "BIGINT"),
        ("source", "STRING"),
        ("file", "STRING"),
        ("rows_bronze", "BIGINT"),
        ("rows_silver_clean", "BIGINT"),
        ("rows_quarantined", "BIGINT"),
        ("rows_deduped", "BIGINT"),
        ("status", "STRING"),
        ("reject_reason", "STRING"),
    ]


def test_expectation_metrics_columns():
    assert table_columns(setup_statements("procurement", "dev_"), "expectation_metrics") == [
        ("job_run_id", "BIGINT"),
        ("update_id", "STRING"),
        ("flow", "STRING"),
        ("dataset", "STRING"),
        ("expectation", "STRING"),
        ("passed_records", "BIGINT"),
        ("failed_records", "BIGINT"),
    ]


def test_missing_catalog_is_created_first():
    sql = FakeSql()

    run_setup(sql, "procurement", "dev_")

    assert sql.created[0] == "CREATE CATALOG IF NOT EXISTS `procurement`"
    assert sql.created[1:] == setup_statements("procurement", "dev_")


@pytest.mark.parametrize("listed_as", ["procurement", "Procurement"])
def test_existing_catalog_is_not_created(listed_as):
    sql = FakeSql(catalogs=["workspace", listed_as])

    run_setup(sql, "procurement", "dev_")

    assert sql.created == setup_statements("procurement", "dev_")


def schema_tag_rows(prefix="dev_"):
    return [
        (f"{prefix}{layer}", key, value)
        for layer in ("bronze", "silver", "gold", "ops")
        for key, value in (("layer", layer), ("domain", "procurement"))
    ]


def test_every_statement_is_safe_to_repeat():
    """Re-running must be a no-op: CREATE ... IF NOT EXISTS, and tags only where they differ."""
    sql = FakeSql(tags=schema_tag_rows())

    run_setup(sql, "procurement", "dev_")

    first, *rest = sql.statements
    assert first == "SHOW CATALOGS"
    *creates, read_tags = rest
    for statement in creates:
        assert re.match(r"CREATE (CATALOG|SCHEMA|VOLUME|TABLE) IF NOT EXISTS ", statement)
    # The tags are in place: the run only reads them.
    assert "information_schema" in read_tags
    assert not [s for s in sql.statements if re.search(r"\b(DROP|ALTER|INSERT|DELETE)\b", s)]


@pytest.mark.parametrize(("prefix", "silver"), [("dev_", "dev_silver"), ("", "silver")])
def test_schemas_are_tagged_with_their_layer_without_the_prefix(prefix, silver):
    sql = FakeSql()

    run_setup(sql, "procurement", prefix)

    alter = [s for s in sql.statements if s.startswith("ALTER SCHEMA")]
    tags = "('domain' = 'procurement', 'layer' = 'silver')"
    assert f"ALTER SCHEMA `procurement`.`{silver}` SET TAGS {tags}" in alter
    assert len(alter) == 4


def test_a_wrong_schema_tag_is_corrected_and_others_are_left():
    rows = schema_tag_rows()
    rows[2] = ("dev_silver", "layer", "bronze")  # wrong value of our key
    sql = FakeSql(tags=rows)

    run_setup(sql, "procurement", "dev_")

    assert [s for s in sql.statements if s.startswith("ALTER")] == [
        "ALTER SCHEMA `procurement`.`dev_silver` SET TAGS ('layer' = 'silver')"
    ]


def test_failed_catalog_creation_explains_the_manual_step():
    cause = Exception("Metastore storage root URL does not exist")
    sql = FakeSql(create_catalog_error=cause)

    with pytest.raises(RuntimeError, match="Catalog Explorer") as error:
        run_setup(sql, "procurement", "dev_")

    assert error.value.__cause__ is cause
    assert "storage root" in str(error.value)
    assert len(sql.created) == 1  # nothing else was attempted


@pytest.mark.parametrize(
    ("catalog", "prefix"),
    [
        ("", "dev_"),
        ("pro-curement", "dev_"),
        ("a.b", "dev_"),
        ("procurement`; DROP CATALOG x", "dev_"),
        ("procurement", "dev."),
        ("procurement", "Dev_"),
        ("procurement", "dev_ "),
    ],
)
def test_invalid_names_are_rejected_before_any_sql(catalog, prefix):
    sql = FakeSql()

    with pytest.raises(ValueError):
        run_setup(sql, catalog, prefix)

    assert sql.statements == []
