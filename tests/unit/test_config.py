"""Loading and validation of the source metadata."""

import copy
from pathlib import Path

import pytest

from procurement.config import (
    PII_KINDS,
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
    by_type = {t: {n for n, s in sources.items() if s.load_type == t} for t in ("scd2", "scd1")}

    assert by_type["scd2"] == {"location", "spend_category", "supplier", "cost_center"}
    assert by_type["scd1"] == set(sources) - by_type["scd2"]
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
        # Removed: it was loaded exactly like scd1.
        ({"load_type": "snapshot"}, "load_type must be one of"),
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
    source = parse_item(format="parquet", schema=VALID["schema"] + ", price DECIMAL(18,2)")

    assert source.fields[-1].type.name == "DECIMAL(18,2)"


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


# --- lines ------------------------------------------------------------------------------------

LINES = {
    "column": "rows",
    "table": "item_row",
    "keys": ["row_no"],
    "types": {"row_no": "INT", "price": "DECIMAL(18,2)"},
    "rules": {"OUT_OF_RANGE": "line.price > 0"},
    "foreign_keys": {"shop_id": "shop"},
    "total": {"column": "total_price", "of": "price", "type": "DECIMAL(18,2)"},
}
SHOP = {
    "format": "csv",
    "schema": "shop_id STRING",
    "keys": ["shop_id"],
    "load_type": "scd1",
    "sequence_by": "_file_modification_time",
}


def parse_with_lines(lines: object, **changes):
    block = copy.deepcopy(VALID) | {
        "format": "json",
        "schema": VALID["schema"]
        + ", rows ARRAY<STRUCT<row_no: STRING, shop_id: STRING, price: STRING>>"
        + ", tags ARRAY<STRING>",
    }
    return parse_sources({"item": block | {"lines": lines} | changes, "shop": SHOP})["item"]


def test_lines():
    lines = parse_with_lines(LINES).lines

    assert (lines.column, lines.table, lines.keys) == ("rows", "item_row", ("row_no",))
    assert [field.name for field in lines.fields] == ["row_no", "shop_id", "price"]
    assert (lines.total.column, lines.total.of) == ("total_price", "price")


def test_a_source_without_lines_has_none():
    assert parse_item().lines is None


def test_the_purchase_order_lines_of_the_project():
    lines = load_sources(SOURCES_PATH)["purchase_order"].lines

    assert (lines.table, lines.keys) == ("purchase_order_line", ("line_no",))
    assert dict(lines.foreign_keys) == {"spend_category_id": "spend_category"}
    assert lines.total.column == "total_amount"


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"column": "missing"}, "not a column"),
        ({"column": "name"}, "must be an ARRAY<STRUCT"),
        ({"column": "tags"}, "must be an ARRAY<STRUCT"),
        ({"table": None}, "missing fields"),
        ({"order": "row_no"}, "unknown fields"),
        ({"table": "ItemRow"}, "snake_case"),
        ({"table": "shop"}, "name of a source"),
        ({"keys": []}, "keys must not be empty"),
        ({"keys": ["id"]}, "keys refers to unknown columns"),
        ({"types": {"colour": "INT"}}, "types refers to unknown columns"),
        ({"types": {"price": "MONEY"}}, "unsupported type"),
        ({"rules": {"UNKNOWN_FK": "true"}}, "rules map one of"),
        ({"foreign_keys": {"colour": "shop"}}, "foreign_keys refers to unknown columns"),
        ({"foreign_keys": {"shop_id": "owner"}}, "unknown sources"),
        ({"foreign_keys": {"shop_id": "item"}}, "cannot reference their own source"),
        ({"total": {"column": "total_price"}}, "total needs exactly"),
        ({"total": LINES["total"] | {"column": "name"}}, "must be a new column"),
        ({"total": LINES["total"] | {"of": "shop_id"}}, "typed line column"),
        ({"total": LINES["total"] | {"type": "MONEY"}}, "unsupported total type"),
    ],
)
def test_invalid_lines(changes, message):
    lines = {k: v for k, v in (LINES | changes).items() if v is not None}

    with pytest.raises(ConfigError, match=message):
        parse_with_lines(lines)


def test_lines_are_only_for_text_formats():
    with pytest.raises(ConfigError, match="only for text formats"):
        parse_with_lines(LINES, format="parquet", rules={})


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


# pii_columns


def test_pii_columns_are_optional_and_map_a_column_to_a_kind():
    assert parse_item().pii_columns == {}
    assert parse_item(pii_columns={"name": "person_name"}).pii_columns == {"name": "person_name"}


def test_the_kinds_are_a_fixed_set():
    # A governed tag `pii` can list exactly these values (docs/architecture.md, section 5).
    assert PII_KINDS == ("email", "tax_id", "person_name")


@pytest.mark.parametrize("kind", PII_KINDS)
def test_every_kind_is_accepted(kind):
    assert parse_item(pii_columns={"name": kind}).pii_columns == {"name": kind}


@pytest.mark.parametrize(
    ("value", "message"),
    [
        ({"name": "phone"}, "kinds must be one of"),  # not a kind
        ({"name": True}, "kinds must be one of"),
        ({"name": None}, "kinds must be one of"),
        ({"missing": "email"}, "unknown columns"),  # not a silver column
        (["name"], "must be a mapping"),  # the list form is not supported
        ("name", "must be a mapping"),
        ({1: "email"}, "must be a mapping with text keys"),
    ],
)
def test_invalid_pii_columns(value, message):
    with pytest.raises(ConfigError, match=message):
        parse_item(pii_columns=value)


def test_a_pii_column_is_checked_against_the_names_after_rename():
    block = {
        "format": "json",
        "schema": "id STRING, owner STRUCT<name: STRING, email: STRING>",
        "keys": ["id"],
        "load_type": "scd1",
        "sequence_by": "_file_modification_time",
        "rename": {"owner.name": "owner_name", "owner.email": "owner_email"},
    }

    ok = parse_sources({"s": block | {"pii_columns": {"owner_email": "email"}}})["s"]
    assert ok.pii_columns == {"owner_email": "email"}
    for bronze_path in ("owner.email", "owner"):
        with pytest.raises(ConfigError, match="unknown columns"):
            parse_sources({"s": block | {"pii_columns": {bronze_path: "email"}}})


def test_one_column_name_cannot_have_two_kinds_in_two_sources():
    block = dict(VALID, foreign_keys={}, track_history_columns=["name"])
    raw = {
        "item": block | {"pii_columns": {"name": "person_name"}},
        "other": block | {"pii_columns": {"name": "email"}},
    }

    with pytest.raises(ConfigError, match="different kinds"):
        parse_sources(raw)


def test_the_project_marks_the_columns_that_hold_personal_data():
    pii = {name: s.pii_columns for name, s in load_sources(SOURCES_PATH).items() if s.pii_columns}

    assert pii == {
        "supplier": {"contact_email": "email", "tax_id": "tax_id"},
        "cost_center": {"owner_email": "email", "owner_name": "person_name"},
        "purchase_order": {"buyer_name": "person_name"},
    }
