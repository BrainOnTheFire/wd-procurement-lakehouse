"""The local Spark session shared by the tests marked "spark"."""

import os
import shutil

import pytest

from procurement.pipeline.marts import SESSION_TIME_ZONE


def pytest_collection_modifyitems(config, items):
    """Skip the tests marked "spark" when Java is missing: local Spark cannot start. CI has Java."""
    if os.environ.get("JAVA_HOME") or shutil.which("java"):
        return
    skip = pytest.mark.skip(reason="Java is not available")
    for item in items:
        if "spark" in item.keywords:
            item.add_marker(skip)


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[1]")
        .appName("procurement-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        # Databricks serverless runs in ANSI mode: a plain cast would fail, not give NULL.
        .config("spark.sql.ansi.enabled", "true")
        # The time zone of the pipeline. The day of a timestamp depends on it.
        .config("spark.sql.session.timeZone", SESSION_TIME_ZONE)
        .getOrCreate()
    )
    yield session
    session.stop()
