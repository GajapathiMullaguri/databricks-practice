from datetime import datetime, timezone

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import functions as F

from retail import generator, quality, schemas, transforms

NOW = datetime(2026, 1, 15, 12, tzinfo=timezone.utc)


def read(spark, path, entity, schema):
    return spark.read.schema(schema).json(f"{path}/{entity}")


@pytest.fixture(scope="module")
def landed(tmp_path_factory, spark):
    path = str(tmp_path_factory.mktemp("landing"))
    generator.write_batch(path, 1, generator.generate_batch(1, NOW, True))
    return path


def test_quarantine_catches_exactly_the_injected_bad_rows(spark, landed):
    bad = transforms.quarantine_orders(read(spark, landed, "orders", schemas.ORDERS))
    assert bad.count() == 15  # 3% of 500
    assert bad.where("failed_rules = ''").count() == 0


def test_end_to_end_gold_tables(spark, landed):
    orders = (
        read(spark, landed, "orders", schemas.ORDERS)
        .where(f"NOT ({quality.invalid_predicate(quality.ORDER_DROP_RULES)})")
        .dropDuplicates(["order_id"])
    )
    customers = (
        read(spark, landed, "customers", schemas.CUSTOMERS)
        .withColumn("__START_AT", F.col("updated_at"))
        .withColumn("__END_AT", F.lit(None).cast("timestamp"))
    )
    products = read(spark, landed, "products", schemas.PRODUCTS)

    facts = transforms.build_order_facts(orders, customers, products)
    assert facts.count() == orders.count() == 485
    assert facts.where("category IS NULL OR customer_city IS NULL").count() == 0
    assert transforms.daily_sales(facts).agg(F.sum("orders")).first()[0] == 485
    assert transforms.customer_360(facts, customers).count() == generator.CUSTOMER_COUNT
    assert transforms.category_sales(facts).count() > 0


def test_order_joins_the_customer_version_valid_at_order_time(spark):
    ts = datetime.fromisoformat
    orders = spark.createDataFrame(
        [("o1", "c1", "p1", "PLACED", ts("2026-01-01T00:00:00"), 1, 10.0),
         ("o2", "c1", "p1", "CANCELLED", ts("2026-03-01T00:00:00"), 1, 10.0)],
        "order_id string, customer_id string, product_id string, status string, "
        "order_ts timestamp, quantity int, unit_price double",
    )
    history = spark.createDataFrame(
        [("c1", "Pune", "consumer", ts("2025-01-01T00:00:00"), ts("2026-02-01T00:00:00")),
         ("c1", "Delhi", "premium", ts("2026-02-01T00:00:00"), None)],
        "customer_id string, city string, segment string, __START_AT timestamp, __END_AT timestamp",
    )
    product_columns = "product_id string, product_name string, category string"
    products = spark.createDataFrame([("p1", "Pen", "books")], product_columns)

    rows = {r.order_id: r for r in transforms.build_order_facts(orders, history, products).collect()}
    assert (rows["o1"].customer_city, rows["o1"].revenue) == ("Pune", 10.0)
    assert (rows["o2"].customer_city, rows["o2"].revenue) == ("Delhi", 0.0)
