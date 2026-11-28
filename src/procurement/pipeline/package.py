"""Records which `procurement` package the update ran, in ops.pipeline_package.

Runs only inside the pipeline. This file comes from the synced workspace files, which are always
those of the last deploy. The recorded values therefore come only from the imported package:
anything read here from the pipeline configuration or from workspace files would look current
while old package code runs. tests/integration/stage7a_package_checks.sql compares the row with
the deployed wheel.
"""

from pyspark import pipelines as dp
from pyspark.sql import SparkSession

from procurement import __version__, build_info
from procurement.pipeline.package_record import TABLE_NAME, record_query

spark = SparkSession.builder.getOrCreate()

# From `configuration` in resources/pipeline.yml. It names the target table, nothing recorded.
ops = spark.conf.get("procurement.ops_schema")


@dp.materialized_view(
    name=f"{ops}.{TABLE_NAME}",
    comment="Build information of the procurement package that the last refresh imported.",
)
def pipeline_package():
    return spark.sql(record_query(build_info.read(), __version__))
