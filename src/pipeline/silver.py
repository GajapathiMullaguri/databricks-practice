"""Silver: validated, de-duplicated tables kept current with AUTO CDC."""

from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pipeline.config import BRONZE, SILVER
from retail import quality, transforms

spark = SparkSession.getActiveSession()
METADATA = ["_source_file", "_ingested_at", "_rescued_data", "batch_id"]


@dp.temporary_view(name="orders_valid")
@dp.expect_all_or_drop(quality.ORDER_DROP_RULES)
@dp.expect_all(quality.ORDER_WARN_RULES)
def orders_valid():
    return spark.readStream.table(f"{BRONZE}.orders_raw")


@dp.table(name=f"{SILVER}.orders_quarantine", comment="Orders rejected by quality rules")
def orders_quarantine():
    return transforms.quarantine_orders(spark.readStream.table(f"{BRONZE}.orders_raw"))


# SCD type 1: one row per order, latest status wins; duplicates collapse.
dp.create_streaming_table(name=f"{SILVER}.orders", cluster_by_auto=True)
dp.create_auto_cdc_flow(
    target=f"{SILVER}.orders",
    source="orders_valid",
    keys=["order_id"],
    sequence_by=F.col("event_ts"),
    except_column_list=METADATA,
    stored_as_scd_type=1,
)


@dp.temporary_view(name="customers_valid")
@dp.expect_all_or_drop(quality.CUSTOMER_DROP_RULES)
def customers_valid():
    return spark.readStream.table(f"{BRONZE}.customers_raw")


# SCD type 2: full history, with __START_AT and __END_AT columns.
dp.create_streaming_table(name=f"{SILVER}.customers_history")
dp.create_auto_cdc_flow(
    target=f"{SILVER}.customers_history",
    source="customers_valid",
    keys=["customer_id"],
    sequence_by=F.col("updated_at"),
    apply_as_deletes=F.expr("op = 'DELETE'"),
    except_column_list=["op", *METADATA],
    stored_as_scd_type=2,
)


@dp.temporary_view(name="products_valid")
@dp.expect_all_or_drop(quality.PRODUCT_DROP_RULES)
def products_valid():
    return spark.readStream.table(f"{BRONZE}.products_raw")


dp.create_streaming_table(name=f"{SILVER}.products")
dp.create_auto_cdc_flow(
    target=f"{SILVER}.products",
    source="products_valid",
    keys=["product_id"],
    sequence_by=F.col("updated_at"),
    except_column_list=METADATA,
    stored_as_scd_type=1,
)
