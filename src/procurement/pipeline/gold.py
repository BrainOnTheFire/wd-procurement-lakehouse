"""Gold layer: the marts, as materialized views over silver.

    silver tables -> fct_spend -> spend_by_category_month (also reads silver)
                         |
                         +------> supplier_payment_performance
    silver invoice_payment + supplier_invoice -> invoice_payment_checks (view) ----^

Runs only inside the pipeline. The queries are in marts.py. Tables are fully qualified with
the silver or gold schema; the view is named without one.
"""

from pyspark import pipelines as dp
from pyspark.sql import SparkSession

from procurement.pipeline import marts

spark = SparkSession.builder.getOrCreate()

# Both values come from `configuration` in resources/pipeline.yml.
silver = spark.conf.get("procurement.silver_schema")
gold = spark.conf.get("procurement.gold_schema")


# expect_all only warns: it counts the rows that break an expectation and keeps them.
@dp.temporary_view(name=marts.PAYMENT_CHECKS_VIEW)
@dp.expect_all(marts.PAYMENT_EXPECTATIONS)
def invoice_payment_checks():
    return spark.sql(marts.invoice_payment_checks_query(silver))


@dp.materialized_view(
    name=f"{gold}.fct_spend",
    comment="One row per invoice, with supplier and cost center as of the business date, in USD.",
)
@dp.expect_all(marts.FCT_SPEND_EXPECTATIONS)
def fct_spend():
    return spark.sql(marts.fct_spend_query(silver))


@dp.materialized_view(
    name=f"{gold}.supplier_payment_performance",
    comment="Per supplier and invoice month: days to pay, share paid on time, open amount.",
)
def supplier_payment_performance():
    return spark.sql(marts.supplier_payment_performance_query(silver, gold))


@dp.materialized_view(
    name=f"{gold}.spend_by_category_month",
    comment="Committed and invoiced spend per month, category (all levels) and cost center.",
)
@dp.expect_all(marts.SPEND_BY_CATEGORY_EXPECTATIONS)
def spend_by_category_month():
    return spark.sql(marts.spend_by_category_month_query(silver, gold))
