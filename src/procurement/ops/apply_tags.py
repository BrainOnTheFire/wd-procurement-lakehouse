"""Apply the Unity Catalog tags: layer on the pipeline tables, pii on the configured columns.

A task of the ingest job after a successful pipeline update. The tags are metadata only. The
decisions are in tags.py; this module reads the command line and the sources.
"""

import argparse
from collections.abc import Sequence

from procurement.config import load_sources
from procurement.ops.setup import SCHEMAS, check_names
from procurement.ops.tags import apply_tags


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Apply the tags of the project.")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema-prefix", required=True, help="may be empty (prod)")
    parser.add_argument("--sources-path", required=True, help="conf/sources.yml")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> None:
    args = parse_args(argv)
    check_names(args.catalog, args.schema_prefix)  # the names go into SQL text
    sources = load_sources(args.sources_path)
    # Imported here: PySpark is provided by serverless and is not a package dependency.
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    apply_tags(spark.sql, args.catalog, args.schema_prefix, SCHEMAS, sources)
