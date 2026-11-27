"""Bronze layer: one append-only streaming table per source in conf/sources.yml.

Runs only inside the pipeline. Table names have no schema, so they go to the default schema of
the pipeline (resources/pipeline.yml).
"""

from pyspark import pipelines as dp
from pyspark.sql import SparkSession

from procurement.config import SourceConfig, load_sources
from procurement.pipeline.options import (
    METADATA_COLUMNS,
    auto_loader_options,
    bronze_table_name,
    landing_directory,
)

spark = SparkSession.builder.getOrCreate()


def define_bronze_table(source: SourceConfig, landing_path: str) -> None:
    # Lakeflow calls the decorated function later. Defining it inside this function binds
    # `source` per table; a function defined directly in the loop would see only the last one.
    @dp.table(
        name=bronze_table_name(source),
        comment=f"Raw {source.name} records from {source.format} files, as received.",
    )
    def bronze():
        return (
            spark.readStream.format("cloudFiles")
            .options(**auto_loader_options(source))
            .schema(source.schema)
            .load(landing_directory(landing_path, source))
            .selectExpr("*", *METADATA_COLUMNS)
        )


# Both values come from `configuration` in resources/pipeline.yml.
sources = load_sources(spark.conf.get("procurement.sources_path"))
landing = spark.conf.get("procurement.landing_path")

for source_config in sources.values():
    define_bronze_table(source_config, landing)
