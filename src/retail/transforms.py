"""Pure DataFrame-in, DataFrame-out transformations. No tables are read or written here."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from retail import quality


def quarantine_orders(orders: DataFrame) -> DataFrame:
    rules = quality.ORDER_DROP_RULES
    return orders.where(quality.invalid_predicate(rules)).withColumn(
        "failed_rules", F.expr(quality.failed_rules_expr(rules))
    )


def build_order_facts(orders: DataFrame, customer_history: DataFrame, products: DataFrame) -> DataFrame:
    """Join each order to the customer version that was valid when the order was placed."""
    o = orders.alias("o")
    c = customer_history.alias("c")
    p = products.alias("p")
    point_in_time = (
        (F.col("o.customer_id") == F.col("c.customer_id"))
        & (F.col("o.order_ts") >= F.col("c.__START_AT"))
        & (F.col("c.__END_AT").isNull() | (F.col("o.order_ts") < F.col("c.__END_AT")))
    )
    return (
        o.join(c, point_in_time, "left")
        .join(p, F.col("o.product_id") == F.col("p.product_id"), "left")
        .select(
            "o.order_id",
            "o.customer_id",
            "o.product_id",
            "o.status",
            "o.order_ts",
            F.to_date("o.order_ts").alias("order_date"),
            "o.quantity",
            "o.unit_price",
            F.when(F.col("o.status") == "CANCELLED", F.lit(0.0))
            .otherwise(F.round(F.col("o.quantity") * F.col("o.unit_price"), 2))
            .alias("revenue"),
            F.col("c.city").alias("customer_city"),
            F.col("c.segment").alias("customer_segment"),
            F.col("p.product_name"),
            F.col("p.category"),
        )
    )


def daily_sales(facts: DataFrame) -> DataFrame:
    return facts.groupBy("order_date").agg(
        F.count("*").alias("orders"),
        F.countDistinct("customer_id").alias("customers"),
        F.round(F.sum("revenue"), 2).alias("revenue"),
    )


def category_sales(facts: DataFrame) -> DataFrame:
    return facts.groupBy("order_date", "category", "customer_segment").agg(
        F.sum("quantity").alias("units"),
        F.round(F.sum("revenue"), 2).alias("revenue"),
    )


def customer_360(facts: DataFrame, customer_history: DataFrame) -> DataFrame:
    """One row per current customer with lifetime totals."""
    current = customer_history.where(F.col("__END_AT").isNull()).select(
        "customer_id", "name", "city", "segment"
    )
    totals = facts.groupBy("customer_id").agg(
        F.count("*").alias("orders"),
        F.round(F.sum("revenue"), 2).alias("revenue"),
        F.max("order_ts").alias("last_order_ts"),
    )
    return current.join(totals, "customer_id", "left").fillna({"orders": 0, "revenue": 0.0})
