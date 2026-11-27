"""SQL expressions of the silver layer: rename, flatten, cast, helper columns."""

from pathlib import Path

from procurement.config import load_sources
from procurement.pipeline.columns import (
    columns_not_in_target,
    fk_flag_expression,
    quarantine_expressions,
    raw_struct_expression,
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
