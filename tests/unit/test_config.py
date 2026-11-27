"""Loading and validation of the source metadata."""

import copy
from pathlib import Path

import pytest

from procurement.config import (
    ConfigError,
    DataType,
    Field,
    load_sources,
    parse_schema,
    parse_sources,
)

SOURCES_PATH = Path(__file__).parents[2] / "conf" / "sources.yml"

VALID = {
    "format": "csv",
    "schema": "item_id STRING, name STRING, parent_id STRING, updated_at STRING",
    "keys": ["item_id"],
    "load_type": "scd2",
    "sequence_by": "updated_at",
    "track_history_columns": ["name"],
    "foreign_keys": {"parent_id": "item"},
    "rules": {"RULE_VIOLATION": "name != item_id"},
}


def parse_item(**changes) -> object:
    """Parse the valid block with some fields replaced; None removes a field."""
    block = copy.deepcopy(VALID) | changes
    return parse_sources({"item": {k: v for k, v in block.items() if v is not None}})["item"]


def test_the_project_file_is_valid():
    sources = load_sources(SOURCES_PATH)

    assert len(sources) == 10
    assert {s.format for s in sources.values()} == {"csv", "json", "xml", "parquet"}


def test_load_types_follow_the_architecture():
    sources = load_sources(SOURCES_PATH)
    by_type = {t: {n for n, s in sources.items() if s.load_type == t} for t in ("scd2", "snapshot")}

    assert by_type["scd2"] == {"location", "spend_category", "supplier", "cost_center"}
    assert by_type["snapshot"] == {"currency", "payment_terms"}
    assert {n for n, s in sources.items() if s.sequence_by == "_file_modification_time"} == {
        "currency",
        "payment_terms",
        "exchange_rate",
        "invoice_payment",
    }


def test_valid_block():
    source = parse_item()

    assert source.keys == ("item_id",)
    assert source.rules == {"RULE_VIOLATION": "name != item_id"}


@pytest.mark.parametrize("field", ["format", "schema", "keys", "load_type", "sequence_by"])
def test_required_fields(field):
    with pytest.raises(ConfigError, match=f"missing fields.*{field}"):
        parse_item(**{field: None})


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"primary_key": ["item_id"]}, "unknown fields"),
        ({"format": "avro"}, "format must be one of"),
        ({"load_type": "merge"}, "load_type must be one of"),
        ({"keys": []}, "keys must not be empty"),
        ({"keys": "item_id"}, "keys must be a list"),
        ({"keys": ["id"]}, "keys refers to unknown columns"),
        ({"sequence_by": "changed_at"}, "sequence_by refers to an unknown column"),
        ({"track_history_columns": ["colour"]}, "track_history_columns refers to unknown"),
        ({"track_history_columns": None}, "required for scd2"),
        ({"load_type": "scd1"}, "only allowed there"),
        ({"track_history_columns": ["item_id"]}, "cannot be tracked"),
        ({"foreign_keys": {"owner_id": "item"}}, "foreign_keys refers to unknown columns"),
        ({"foreign_keys": {"parent_id": "owner"}}, "unknown sources"),
        ({"rules": {"NULL_KEY": "item_id IS NOT NULL"}}, "rules map one of"),
        ({"rules": {"BAD_ENUM": ""}}, "rules map one of"),
        ({"types": {"price": "INT"}}, "types refers to unknown columns"),
        ({"types": {"name": "VARCHAR(10)"}}, "unsupported type"),
        ({"types": {"name": 5}}, "unsupported type"),
        ({"optional_columns": ["price"]}, "optional_columns refers to unknown columns"),
        ({"optional_columns": ["item_id"]}, "cannot be optional"),
        ({"optional_columns": ["updated_at"]}, "cannot be optional"),
        ({"keys": ["item_id", "name"], "track_history_columns": ["parent_id"]}, "single-column"),
        ({"rules": ["item_id IS NOT NULL"]}, "rules must be a mapping"),
        ({"schema": "item_id STRING, item_id STRING"}, "duplicate column"),
        ({"schema": VALID["schema"] + ", price DECIMAL(18,2)"}, "must all be STRING"),
        ({"schema": VALID["schema"] + ", tags ARRAY<INT>"}, "must all be STRING"),
        ({"format": "xml"}, "rowTag"),
    ],
)
def test_invalid_blocks(changes, message):
    with pytest.raises(ConfigError, match=message):
        parse_item(**changes)


def test_parquet_may_have_typed_columns():
    parse_item(format="parquet", schema=VALID["schema"] + ", price DECIMAL(18,2)")


def test_types_and_optional_columns():
    source = parse_item(types={"name": "DECIMAL(18,2)"}, optional_columns=["parent_id"])

    assert source.types == {"name": "DECIMAL(18,2)"}
    assert source.optional_columns == ("parent_id",)


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"format": "parquet", "types": {"name": "INT"}}, "only for text formats"),
        (
            {
                "format": "json",
                "schema": VALID["schema"] + ", tags ARRAY<STRING>",
                "types": {"tags": "INT"},
            },
            "can only cast STRING columns",
        ),
    ],
)
def test_columns_that_cannot_be_cast(changes, message):
    with pytest.raises(ConfigError, match=message):
        parse_item(**changes)


def test_errors_name_the_source():
    with pytest.raises(ConfigError, match="source 'item'"):
        parse_item(format="avro")


def test_repeated_source_in_the_file_is_rejected(tmp_path):
    path = tmp_path / "sources.yml"
    path.write_text("item: {}\nitem: {}\n", encoding="utf-8")

    with pytest.raises(ConfigError, match="repeated keys"):
        load_sources(path)


# --- rename ---------------------------------------------------------------------------------

NESTED = {
    "format": "json",
    "schema": "ItemId STRING, address STRUCT<line1: STRING, zip: STRING>, updated_at STRING",
    "keys": ["item_id"],
    "track_history_columns": ["address_line1"],
    "rename": {"ItemId": "item_id", "address.line1": "address_line1", "address.zip": "zip"},
    "foreign_keys": {},
}


def test_columns_are_checked_by_their_silver_names():
    source = parse_item(**NESTED)

    assert source.silver_columns == ("item_id", "address_line1", "zip", "updated_at")


def test_a_struct_with_fields_left_stays_a_column():
    rename = {"ItemId": "item_id", "address.line1": "address_line1"}

    source = parse_item(**NESTED | {"rename": rename})

    assert source.silver_columns == ("item_id", "address_line1", "address", "updated_at")


def test_the_old_name_is_gone_after_a_rename():
    with pytest.raises(ConfigError, match="keys refers to unknown columns"):
        parse_item(**NESTED | {"keys": ["ItemId"]})


@pytest.mark.parametrize(
    ("extra", "message"),
    [
        ({"address.street": "street"}, "not in the schema"),
        ({"updated_at": "item_id"}, "duplicate columns"),
        ({"updated_at": "UpdatedAt"}, "snake_case"),
    ],
)
def test_invalid_rename(extra, message):
    with pytest.raises(ConfigError, match=message):
        parse_item(**NESTED | {"rename": NESTED["rename"] | extra})


# --- schema strings -------------------------------------------------------------------------


def test_schema_with_nested_and_parameterized_types():
    fields = parse_schema("a string, b ARRAY<STRUCT<c: STRING, d: DECIMAL(18, 2)>>")

    inner = (Field("c", DataType("STRING")), Field("d", DataType("DECIMAL(18,2)")))
    assert fields == (
        Field("a", DataType("STRING")),
        Field("b", DataType("ARRAY", element=DataType("STRUCT", fields=inner))),
    )
    assert fields[1].type.leaves() == ["STRING", "DECIMAL(18,2)"]


@pytest.mark.parametrize(
    "text",
    [
        "",
        "a",
        "a STRING,",
        "a STRING b STRING",
        "a STRUCT<b STRING>",
        "a ARRAY<STRING",
        "a DECIMAL(x)",
        "a STRING; b STRING",
        "1 STRING",
    ],
)
def test_invalid_schema(text):
    with pytest.raises(ConfigError):
        parse_schema(text)
