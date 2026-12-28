"""Gold: business-level materialized views."""

from pyspark import pipelines as dp
from pyspark.sql import SparkSession

from pipeline.config import GOLD, SILVER
from retail import quality, transforms

spark = SparkSession.getActiveSession()


@dp.materialized_view(name=f"{GOLD}.fct_orders", cluster_by=["order_date"])
@dp.expect_all_or_fail(quality.GOLD_FAIL_RULES)
def fct_orders():
    return transforms.build_order_facts(
        spark.read.table(f"{SILVER}.orders"),
        spark.read.table(f"{SILVER}.customers_history"),
        spark.read.table(f"{SILVER}.products"),
    )


@dp.materialized_view(name=f"{GOLD}.daily_sales")
def daily_sales():
    return transforms.daily_sales(spark.read.table(f"{GOLD}.fct_orders"))


@dp.materialized_view(name=f"{GOLD}.category_sales")
def category_sales():
    return transforms.category_sales(spark.read.table(f"{GOLD}.fct_orders"))


@dp.materialized_view(name=f"{GOLD}.customer_360")
def customer_360():
    return transforms.customer_360(
        spark.read.table(f"{GOLD}.fct_orders"),
        spark.read.table(f"{SILVER}.customers_history"),
    )
