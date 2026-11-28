"""SQL expressions of the silver layer: rename, flatten, cast, helper columns."""

from pathlib import Path

import pytest

from procurement.config import load_sources, parse_sources
from procurement.pipeline.columns import (
    columns_not_in_target,
    fk_flag_expression,
    quarantine_expressions,
    raw_struct_expression,
    reference_condition,
    reference_lookup,
    typed_expressions,
    validation_expressions,
)

CONFIG = load_sources(Path(__file__).parents[3] / "conf" / "sources.yml")


def test_typed_columns_use_try_cast_and_text_turns_blank_into_null():
    assert typed_expressions(CONFIG["exchange_rate"]) == [
        "try_cast(`rate_date` AS DATE) AS `rate_date`",
        "CASE WHEN trim(`currency_code`) != '' THEN `currency_code` END AS `currency_code`",
        "try_cast(`rate_to_usd` AS DECIMAL(18,8)) AS `rate_to_usd`",
    ]


def test_xml_elements_are_renamed():
    expressions = typed_expressions(CONFIG["supplier_invoice"])

    assert expressions[0] == (
        "CASE WHEN trim(`InvoiceId`) != '' THEN `InvoiceId` END AS `invoice_id`"
    )
    assert "`InvoiceId` AS `invoice_id`" in raw_struct_expression(CONFIG["supplier_invoice"])


def test_nested_fields_are_flattened():
    source = CONFIG["location"]

    assert (
        "CASE WHEN trim(`address`.`line1`) != '' THEN `address`.`line1` END AS `address_line1`"
        in typed_expressions(source)
    )
    assert "`address`.`postal_code` AS `postal_code`" in raw_struct_expression(source)


def test_arrays_and_parquet_types_are_passed_through():
    assert "`lines` AS `lines`" in typed_expressions(CONFIG["purchase_order"])
    assert "`amount` AS `amount`" in typed_expressions(CONFIG["invoice_payment"])


def test_the_raw_struct_keeps_values_as_read():
    assert raw_struct_expression(CONFIG["exchange_rate"]) == (
        "struct(`rate_date` AS `rate_date`, `currency_code` AS `currency_code`, "
        "`rate_to_usd` AS `rate_to_usd`) AS _raw"
    )


def test_the_validation_view_has_typed_raw_and_metadata_columns():
    source = CONFIG["exchange_rate"]

    assert validation_expressions(source) == [
        *typed_expressions(source),
        raw_struct_expression(source),
        "_source_file",
        "_file_modification_time",
        "_ingested_at",
        "_rescued_data",
    ]


def test_quarantine_has_the_raw_record_the_reason_and_metadata():
    assert quarantine_expressions("CODE", "DETAIL") == [
        "_raw.*",
        "CODE AS reason_code",
        "DETAIL AS reason_detail",
        "_source_file",
        "_file_modification_time",
        "_ingested_at",
        "_rescued_data",
    ]


@pytest.mark.parametrize(
    ("name", "column", "table", "key"),
    [
        ("exchange_rate", "currency_code", "currency", "currency_code"),
        ("supplier", "spend_category_id", "spend_category", "category_id"),
        ("supplier", "default_currency_code", "currency", "currency_code"),
        ("cost_center", "location_id", "location", "location_id"),
    ],
)
def test_a_foreign_key_is_looked_up_in_the_silver_table(name, column, table, key):
    assert reference_lookup(CONFIG[name], column, CONFIG, "cat.silver") == (
        f"cat.silver.{table}",
        f"`{key}` AS `_ref_{column}`",
    )


@pytest.mark.parametrize(
    ("name", "column", "key"),
    [
        ("spend_category", "parent_category_id", "category_id"),
        ("cost_center", "parent_cost_center_id", "cost_center_id"),
    ],
)
def test_a_self_reference_is_looked_up_in_the_own_bronze_table(name, column, key):
    assert reference_lookup(CONFIG[name], column, CONFIG, "cat.silver") == (
        f"bronze_{name}",
        f"`{key}` AS `_ref_{column}`",
    )


def test_a_self_reference_uses_the_bronze_path_of_a_renamed_key():
    sources = parse_sources(
        {
            "node": {
                "format": "xml",
                "reader_options": {"rowTag": "Node"},
                "schema": "NodeId STRING, ParentId STRING",
                "rename": {"NodeId": "node_id", "ParentId": "parent_id"},
                "keys": ["node_id"],
                "load_type": "scd1",
                "sequence_by": "_file_modification_time",
                "foreign_keys": {"parent_id": "node"},
            }
        }
    )

    assert reference_lookup(sources["node"], "parent_id", sources, "cat.silver") == (
        "bronze_node",
        "`NodeId` AS `_ref_parent_id`",
    )


@pytest.mark.parametrize(
    ("name", "column", "condition"),
    [
        ("supplier_invoice", "supplier_id", "__END_AT IS NULL"),
        ("supplier", "spend_category_id", "__END_AT IS NULL"),
        ("cost_center", "location_id", "__END_AT IS NULL"),
        ("supplier_invoice", "currency_code", None),  # snapshot
        ("invoice_payment", "invoice_id", None),  # scd1
        ("spend_category", "parent_category_id", None),  # self-reference: bronze
    ],
)
def test_only_current_versions_of_an_scd2_table_are_referenced(name, column, condition):
    assert reference_condition(CONFIG[name], column, CONFIG) == condition


def test_invoice_columns_are_renamed_from_xml_and_typed():
    source = CONFIG["supplier_invoice"]

    assert source.silver_columns == (
        "invoice_id",
        "po_id",
        "supplier_id",
        "invoice_date",
        "due_date",
        "currency_code",
        "amount",
        "tax_amount",
        "status",
        "updated_at",
    )
    expressions = typed_expressions(source)
    assert "CASE WHEN trim(`PoId`) != '' THEN `PoId` END AS `po_id`" in expressions
    assert "try_cast(`TaxAmount` AS DECIMAL(18,2)) AS `tax_amount`" in expressions
    assert "try_cast(`UpdatedAt` AS TIMESTAMP) AS `updated_at`" in expressions


def test_an_empty_foreign_key_is_not_unknown():
    assert fk_flag_expression("po_id") == "`po_id` IS NULL OR `_ref_po_id` IS NOT NULL"


def test_helper_columns_stay_out_of_the_silver_table():
    assert columns_not_in_target(CONFIG["exchange_rate"]) == [
        "_raw",
        "fk_ok_currency_code",
        "_file_modification_time",
        "_rescued_data",
    ]
    assert columns_not_in_target(CONFIG["currency"]) == [
        "_raw",
        "_file_modification_time",
        "_rescued_data",
    ]
