"""The tags of the project: what is wanted, what changes, and the statements, without Spark.

The last tests run `apply_tags` against a fake catalog that applies the ALTER statements it is
given, so the text of the statements is what decides the result. Unity Catalog itself is
checked on dev.
"""

import re
from dataclasses import replace
from pathlib import Path

import pytest

from procurement.config import load_sources
from procurement.ops import tags
from procurement.ops.setup import SCHEMAS
from procurement.pipeline.columns import clean_table_name, quarantine_table_name, silver_table_name

SOURCES = load_sources(Path(__file__).parents[3] / "conf" / "sources.yml")
CATALOG = "procurement"


# Layer of a schema


@pytest.mark.parametrize(
    ("schema", "prefix", "layer"),
    [("dev_silver", "dev_", "silver"), ("silver", "", "silver"), ("dev_ops", "dev_", "ops")],
)
def test_the_layer_is_the_schema_without_the_prefix(schema, prefix, layer):
    assert tags.layer_of(schema, prefix, SCHEMAS) == layer


@pytest.mark.parametrize(
    ("schema", "prefix"), [("dev_other", "dev_"), ("silver", "dev_"), ("dev_dev_silver", "dev_")]
)
def test_a_schema_that_is_not_prefix_plus_layer_is_rejected(schema, prefix):
    with pytest.raises(ValueError):
        tags.layer_of(schema, prefix, SCHEMAS)


def test_schema_tags_name_layer_and_domain():
    assert tags.schema_tags("dev_", SCHEMAS) == {
        (f"dev_{layer}",): {"layer": layer, "domain": "procurement"} for layer in SCHEMAS
    }


def test_table_tags_give_every_table_the_layer_of_its_schema():
    assert tags.table_tags(
        [("dev_gold", "fct_spend"), ("dev_bronze", "bronze_supplier")], "dev_", SCHEMAS
    ) == {
        ("dev_gold", "fct_spend"): {"layer": "gold"},
        ("dev_bronze", "bronze_supplier"): {"layer": "bronze"},
    }


# PII columns


def test_the_tables_of_a_source_are_named_as_the_pipeline_names_them():
    for source in SOURCES.values():
        names = tags.silver_tables_of(source)

        assert [f"s.{name}" for name in names] == [
            silver_table_name("s", source),
            clean_table_name("s", source),
            quarantine_table_name("s", source),
        ]


def all_columns(prefix="dev_"):
    """Every silver table of every source with the columns of its source, as dev has them."""
    columns = {}
    for source in SOURCES.values():
        for table in tags.silver_tables_of(source):
            columns[f"{prefix}silver", table] = [*source.silver_columns, "other"]
    return columns


def test_the_configured_columns_are_tagged_in_the_three_tables_of_their_source():
    desired = tags.column_tags(SOURCES, all_columns(), "dev_")

    expected = {
        ("supplier", "contact_email"): "email",
        ("supplier", "tax_id"): "tax_id",
        ("cost_center", "owner_email"): "email",
        ("cost_center", "owner_name"): "person_name",
        ("purchase_order", "buyer_name"): "person_name",
    }
    assert desired == {
        ("dev_silver", table, column): {"pii": kind}
        for (source, column), kind in expected.items()
        for table in tags.silver_tables_of(SOURCES[source])
    }


def test_a_gold_column_with_the_name_of_a_pii_column_is_tagged_too():
    columns = {**all_columns(), ("dev_gold", "fct_supplier"): ["supplier_id", "contact_email"]}

    desired = tags.column_tags(SOURCES, columns, "dev_")

    assert desired["dev_gold", "fct_supplier", "contact_email"] == {"pii": "email"}
    assert ("dev_gold", "fct_supplier", "supplier_id") not in desired


def test_a_table_of_a_source_that_does_not_exist_yet_is_skipped():
    columns = {key: value for key, value in all_columns().items() if key[1] != "supplier"}

    desired = tags.column_tags(SOURCES, columns, "dev_")

    assert not [target for target in desired if target[1] == "supplier"]


def test_a_table_without_its_pii_column_is_an_error():
    columns = all_columns()
    columns["dev_silver", "quarantine_supplier"] = ["supplier_id"]

    with pytest.raises(ValueError, match="quarantine_supplier.*contact_email"):
        tags.column_tags(SOURCES, columns, "dev_")


# The difference


def change(target, unset=(), set=()):
    return tags.TagChange(target, tuple(unset), tuple(set))


def test_nothing_changes_when_the_tags_are_in_place():
    desired = {("dev_silver", "supplier"): {"layer": "silver"}}

    assert tags.diff(desired, desired) == []


def test_a_missing_tag_is_set_and_a_wrong_value_is_set_again():
    desired = {("dev_silver", "a"): {"layer": "silver"}, ("dev_silver", "b"): {"layer": "silver"}}
    current = {("dev_silver", "b"): {"layer": "gold"}}

    assert tags.diff(desired, current) == [
        change(("dev_silver", "a"), set=[("layer", "silver")]),
        change(("dev_silver", "b"), set=[("layer", "silver")]),
    ]


def test_a_tag_that_is_no_longer_wanted_is_unset():
    current = {("dev_silver", "supplier", "tax_id"): {"pii": "tax_id"}}

    assert tags.diff({}, current) == [change(("dev_silver", "supplier", "tax_id"), unset=["pii"])]


def test_a_new_kind_replaces_the_old_one_with_one_set():
    target = ("dev_silver", "supplier", "tax_id")

    assert tags.diff({target: {"pii": "email"}}, {target: {"pii": "tax_id"}}) == [
        change(target, set=[("pii", "email")])
    ]


def test_tags_with_other_keys_are_ignored():
    target = ("dev_silver", "supplier")
    current = {target: {"layer": "silver", "owner": "someone", "pii": "email"}}

    # `pii` is not a key of tables, so it is not ours there either.
    assert tags.diff({target: {"layer": "silver"}}, current) == []


def test_a_tag_of_a_key_that_is_not_ours_cannot_be_wanted():
    with pytest.raises(ValueError, match="not our keys"):
        tags.diff({("dev_silver", "supplier"): {"pii": "email"}}, {})


def test_changes_come_in_the_same_order_every_time():
    desired = {("b", "t"): {"layer": "x"}, ("a", "t"): {"layer": "x"}, ("a",): {"layer": "x"}}

    assert [c.target for c in tags.diff(desired, {})] == [("a",), ("a", "t"), ("b", "t")]


# The statements


def test_schema_table_and_column_statements():
    assert tags.statements(
        CATALOG, change(("dev_gold",), set=[("domain", "p"), ("layer", "gold")])
    ) == ["ALTER SCHEMA `procurement`.`dev_gold` SET TAGS ('domain' = 'p', 'layer' = 'gold')"]
    assert tags.statements(CATALOG, change(("dev_gold", "fct_spend"), set=[("layer", "gold")])) == [
        "ALTER TABLE `procurement`.`dev_gold`.`fct_spend` SET TAGS ('layer' = 'gold')"
    ]
    assert tags.statements(CATALOG, change(("s", "t", "c"), set=[("pii", "email")])) == [
        "ALTER TABLE `procurement`.`s`.`t` ALTER COLUMN `c` SET TAGS ('pii' = 'email')"
    ]


def test_unset_comes_before_set_and_a_value_is_quoted():
    result = tags.statements(CATALOG, change(("s", "t"), unset=["layer"], set=[("x", "it's")]))

    assert result == [
        "ALTER TABLE `procurement`.`s`.`t` UNSET TAGS ('layer')",
        "ALTER TABLE `procurement`.`s`.`t` SET TAGS ('x' = 'it\\'s')",
    ]


# The reading


class FakeCatalog:
    """Answers the reads of tags.py from its own state, and applies the ALTER statements."""

    def __init__(self, tables, columns, tag_store=None):
        self.tables = tables  # (schema, table, type)
        self.columns = columns  # (schema, table) -> column names
        self.tags = dict(tag_store or {})  # target -> {key: value}
        self.statements = []
        self.fail_on = None

    def __call__(self, statement):
        self.statements.append(statement)
        if statement.startswith("ALTER"):
            if self.fail_on and self.fail_on in statement:
                raise RuntimeError("denied")
            self._alter(statement)
            return Result([])
        if "information_schema`.`tables`" in statement:
            types = re.search(r"table_type IN \(([^)]*)\)", statement).group(1)
            wanted = set(re.findall(r"'([A-Z_]+)'", types))
            return Result([(s, t) for s, t, kind in self.tables if kind in wanted])
        if "information_schema`.`columns`" in statement:
            return Result([(s, t, c) for (s, t), names in self.columns.items() for c in names])
        view = re.search(r"`(schema|table|column)_tags`", statement).group(1)
        depth = {"schema": 1, "table": 2, "column": 3}[view]
        keys = set(re.findall(r"'(\w+)'", statement.split("tag_name IN")[1]))
        return Result(
            [
                (*target, key, value)
                for target, found in self.tags.items()
                if len(target) == depth
                for key, value in found.items()
                if key in keys
            ]
        )

    def _alter(self, statement):
        match = re.fullmatch(
            r"ALTER (SCHEMA|TABLE) ((?:`\w+`\.?)+?)(?: ALTER COLUMN `(\w+)`)?"
            r" (SET|UNSET) TAGS \((.*)\)",
            statement,
        )
        assert match, statement
        names = re.findall(r"`(\w+)`", match.group(2))[1:]  # without the catalog
        target = (*names, *([match.group(3)] if match.group(3) else []))
        found = self.tags.setdefault(target, {})
        if match.group(4) == "SET":
            found.update(re.findall(r"'(\w+)' = '(\w+)'", match.group(5)))
        else:
            for key in re.findall(r"'(\w+)'", match.group(5)):
                found.pop(key)
        if not found:
            del self.tags[target]

    @property
    def altered(self):
        return [s for s in self.statements if s.startswith("ALTER")]


class Result:
    def __init__(self, rows):
        self.rows = rows

    def collect(self):
        return self.rows


def dev_catalog(**kwargs):
    tables = [
        ("dev_bronze", "bronze_supplier", "STREAMING_TABLE"),
        ("dev_bronze", "__materialization_mat_1_x_1", "MANAGED"),
        ("dev_silver", "supplier", "STREAMING_TABLE"),
        ("dev_silver", "silver_supplier_clean", "STREAMING_TABLE"),
        ("dev_silver", "quarantine_supplier", "STREAMING_TABLE"),
        ("dev_gold", "fct_spend", "MATERIALIZED_VIEW"),
        ("dev_ops", "pipeline_package", "MATERIALIZED_VIEW"),
        ("dev_ops", "run_log", "MANAGED"),
    ]
    columns = {
        ("dev_silver", "supplier"): ["supplier_id", "tax_id", "contact_email"],
        ("dev_silver", "silver_supplier_clean"): ["supplier_id", "tax_id", "contact_email"],
        ("dev_silver", "quarantine_supplier"): ["supplier_id", "tax_id", "contact_email"],
        ("dev_gold", "fct_spend"): ["invoice_id", "supplier_id"],
    }
    return FakeCatalog(tables, columns, **kwargs)


def run(catalog, sources=SOURCES):
    return tags.apply_tags(catalog, CATALOG, "dev_", SCHEMAS, sources)


def test_the_first_run_tags_schemas_pipeline_tables_and_pii_columns():
    catalog = dev_catalog()

    run(catalog)

    assert catalog.tags == {
        **{(f"dev_{layer}",): {"layer": layer, "domain": "procurement"} for layer in SCHEMAS},
        ("dev_bronze", "bronze_supplier"): {"layer": "bronze"},
        ("dev_silver", "supplier"): {"layer": "silver"},
        ("dev_silver", "silver_supplier_clean"): {"layer": "silver"},
        ("dev_silver", "quarantine_supplier"): {"layer": "silver"},
        ("dev_gold", "fct_spend"): {"layer": "gold"},
        ("dev_ops", "pipeline_package"): {"layer": "ops"},
        **{
            ("dev_silver", table, column): {"pii": kind}
            for table in ("supplier", "silver_supplier_clean", "quarantine_supplier")
            for column, kind in (("contact_email", "email"), ("tax_id", "tax_id"))
        },
    }


def test_internal_and_setup_tables_are_not_tagged():
    catalog = dev_catalog()

    run(catalog)

    assert not [
        t for t in catalog.tags if t[1:2] in [("__materialization_mat_1_x_1",), ("run_log",)]
    ]


def test_a_second_run_issues_no_statement():
    catalog = dev_catalog()
    run(catalog)
    catalog.statements.clear()

    assert run(catalog) == 0
    assert catalog.altered == []


def test_a_column_that_left_the_configuration_is_unset_and_nothing_else_changes():
    catalog = dev_catalog()
    run(catalog)
    catalog.statements.clear()
    dropped = {name: source for name, source in SOURCES.items()}
    dropped["supplier"] = replace(SOURCES["supplier"], pii_columns={"contact_email": "email"})

    run(catalog, dropped)

    assert catalog.altered == [
        f"ALTER TABLE `procurement`.`dev_silver`.`{table}` ALTER COLUMN `tax_id` UNSET TAGS ('pii')"
        for table in ("quarantine_supplier", "silver_supplier_clean", "supplier")
    ]


def test_a_changed_kind_is_set_again():
    catalog = dev_catalog()
    run(catalog)
    catalog.statements.clear()
    changed = {
        **SOURCES,
        "supplier": replace(
            SOURCES["supplier"], pii_columns={"contact_email": "email", "tax_id": "email"}
        ),
    }

    run(catalog, changed)

    assert len(catalog.altered) == 3
    assert all("SET TAGS ('pii' = 'email')" in s for s in catalog.altered)


def test_tags_with_other_keys_survive_every_run():
    catalog = dev_catalog(
        tag_store={
            ("dev_silver", "supplier"): {"owner": "team"},
            ("dev_silver", "supplier", "tax_id"): {"classification": "secret"},
            ("dev_ops", "run_log"): {"layer": "wrong"},  # not a pipeline table: not touched
        }
    )

    run(catalog)

    assert catalog.tags["dev_silver", "supplier"] == {"owner": "team", "layer": "silver"}
    assert catalog.tags["dev_silver", "supplier", "tax_id"] == {
        "classification": "secret",
        "pii": "tax_id",
    }
    assert catalog.tags["dev_ops", "run_log"] == {"layer": "wrong"}


def test_one_failed_statement_does_not_stop_the_others_but_fails_the_run():
    catalog = dev_catalog()
    catalog.fail_on = "`fct_spend`"

    with pytest.raises(RuntimeError, match="(?s)1 tag statements failed.*fct_spend.*denied"):
        run(catalog)

    assert ("dev_gold",) in catalog.tags  # later statements still ran
    assert ("dev_silver", "supplier") in catalog.tags


def test_the_listing_of_tables_asks_only_for_streaming_tables_and_views():
    catalog = dev_catalog()

    run(catalog)

    (query,) = [s for s in catalog.statements if "information_schema`.`tables`" in s]
    assert "'STREAMING_TABLE'" in query and "'MATERIALIZED_VIEW'" in query
    assert "MANAGED" not in query


def test_prod_has_no_prefix_and_its_layers_are_the_schema_names():
    catalog = FakeCatalog(
        [("silver", "supplier", "STREAMING_TABLE")],
        {("silver", "supplier"): ["tax_id", "contact_email"]},
    )

    tags.apply_tags(catalog, CATALOG, "", SCHEMAS, SOURCES)

    assert catalog.tags[("silver", "supplier")] == {"layer": "silver"}
    assert catalog.tags[("silver",)] == {"layer": "silver", "domain": "procurement"}
