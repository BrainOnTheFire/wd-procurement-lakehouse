"""Silver layer: validate, split into clean and quarantine, load the silver table.

For each source in SILVER_SOURCES:

    bronze_<source> -> validation_<source> (view) -> silver_<source>_clean -> <source>
                                                  -> quarantine_<source>

A source with `lines` has one more output, built from the same clean rows:

    silver_<source>_clean -> exploded_<lines table> (view) -> <lines table>

Runs only inside the pipeline. bronze and the views are named without a schema (the pipeline
default, bronze); everything stored here is fully qualified with the silver schema.
"""

from pyspark import pipelines as dp
from pyspark.sql import SparkSession

from procurement.config import SourceConfig, load_sources
from procurement.pipeline.columns import (
    clean_table_name,
    columns_not_in_target,
    exploded_line_expressions,
    exploded_view_name,
    fk_flag_expression,
    line_flag_expressions,
    line_reference_aliases,
    line_reference_lookup,
    quarantine_expressions,
    quarantine_table_name,
    reference_alias,
    reference_condition,
    reference_lookup,
    silver_table_name,
    validation_expressions,
    validation_view_name,
)
from procurement.pipeline.options import bronze_table_name
from procurement.rules import (
    build_checks,
    expectations,
    fk_flag_column,
    quarantine_filter,
    reason_code_expression,
    reason_detail_expression,
)

# Sources that have a silver table so far. A source can be added once every table it
# references is here.
SILVER_SOURCES = (
    "currency",
    "payment_terms",
    "exchange_rate",
    "location",
    "spend_category",
    "supplier",
    "cost_center",
    "purchase_order",
    "supplier_invoice",
    "invoice_payment",
)

spark = SparkSession.builder.getOrCreate()


def define_validation_view(source: SourceConfig, all_sources: dict, silver_schema: str) -> None:
    @dp.temporary_view(name=validation_view_name(source))
    def validation():
        rows = spark.readStream.table(bronze_table_name(source)).selectExpr(
            *validation_expressions(source)
        )
        # Expectations cannot run subqueries, so each foreign key becomes a flag through a
        # left join. Reading the referenced table here also makes Lakeflow update it first.
        # A self-reference reads bronze (see reference_lookup).
        for column in source.foreign_keys:
            alias = reference_alias(column)
            table, key_expression = reference_lookup(source, column, all_sources, silver_schema)
            referenced = spark.read.table(table)
            condition = reference_condition(source, column, all_sources)
            if condition:
                referenced = referenced.where(condition)
            # Distinct: bronze has several rows per key, which must not repeat ours.
            keys = referenced.selectExpr(key_expression).distinct()
            rows = (
                rows.join(keys, rows[column] == keys[alias], "left")
                .selectExpr("*", f"{fk_flag_expression(column)} AS {fk_flag_column(column)}")
                .drop(alias)
            )
        if source.lines:
            for column in source.lines.foreign_keys:
                table, aggregate, condition = line_reference_lookup(
                    source, column, all_sources, silver_schema
                )
                referenced = spark.read.table(table)
                if condition:
                    referenced = referenced.where(condition)
                rows = rows.crossJoin(referenced.selectExpr(aggregate))
            rows = rows.selectExpr("*", *line_flag_expressions(source))
            for alias in line_reference_aliases(source):
                rows = rows.drop(alias)
        return rows


def define_quality_split(source: SourceConfig, silver_schema: str) -> None:
    checks = build_checks(source)
    view = validation_view_name(source)

    @dp.table(
        name=clean_table_name(silver_schema, source),
        comment=f"{source.name} rows that pass every check, before deduplication.",
    )
    @dp.expect_all_or_drop(expectations(checks))
    def clean():
        return spark.readStream.table(view)

    @dp.table(
        name=quarantine_table_name(silver_schema, source),
        comment=f"{source.name} rows that fail a check, with the reason.",
    )
    def quarantine():
        return (
            spark.readStream.table(view)
            .where(quarantine_filter(checks))
            .selectExpr(
                *quarantine_expressions(
                    reason_code_expression(checks), reason_detail_expression(checks)
                )
            )
        )


def define_scd1_table(source: SourceConfig, silver_schema: str) -> None:
    """One row per key; the row with the highest `sequence_by` wins. Also removes duplicates."""
    target = silver_table_name(silver_schema, source)
    dp.create_streaming_table(name=target, comment=f"Current {source.name} records.")
    dp.create_auto_cdc_flow(
        target=target,
        source=clean_table_name(silver_schema, source),
        keys=list(source.keys),
        sequence_by=source.sequence_by,
        stored_as_scd_type=1,
        except_column_list=columns_not_in_target(source),
    )


def define_lines_table(source: SourceConfig, silver_schema: str) -> None:
    """One row per line key; the newest version of the record that holds the line wins.

    Only clean records are exploded, so a record and its lines are accepted together. A line
    that a newer version of its record no longer has stays in the table (docs/data_model.md).
    """
    view = exploded_view_name(source)

    @dp.temporary_view(name=view)
    def exploded():
        explode, flatten = exploded_line_expressions(source)
        return (
            spark.readStream.table(clean_table_name(silver_schema, source))
            .selectExpr(*explode)
            .selectExpr(*flatten)
        )

    target = f"{silver_schema}.{source.lines.table}"
    dp.create_streaming_table(name=target, comment=f"Current lines of {source.name} records.")
    dp.create_auto_cdc_flow(
        target=target,
        source=view,
        keys=[*source.keys, *source.lines.keys],
        sequence_by=source.sequence_by,
        stored_as_scd_type=1,
    )


def define_scd2_table(source: SourceConfig, silver_schema: str) -> None:
    """One row per version of a key, valid from `__START_AT` to `__END_AT` (NULL: current).

    Only a change of a tracked column starts a new version; any other change updates the
    version in place. A record that arrives late is filed into the history by `sequence_by`.
    Also removes duplicates.
    """
    target = silver_table_name(silver_schema, source)
    dp.create_streaming_table(name=target, comment=f"History of {source.name} records.")
    dp.create_auto_cdc_flow(
        target=target,
        source=clean_table_name(silver_schema, source),
        keys=list(source.keys),
        sequence_by=source.sequence_by,
        stored_as_scd_type=2,
        track_history_column_list=list(source.track_history_columns),
        except_column_list=columns_not_in_target(source),
    )


# Both values come from `configuration` in resources/pipeline.yml.
sources = load_sources(spark.conf.get("procurement.sources_path"))
silver = spark.conf.get("procurement.silver_schema")

for name in SILVER_SOURCES:
    source_config = sources[name]
    define_validation_view(source_config, sources, silver)
    define_quality_split(source_config, silver)
    if source_config.load_type == "scd2":
        define_scd2_table(source_config, silver)
    else:  # `snapshot` is loaded like `scd1`: the latest file wins
        define_scd1_table(source_config, silver)
    if source_config.lines:
        define_lines_table(source_config, silver)
