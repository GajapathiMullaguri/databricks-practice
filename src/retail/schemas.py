"""Source file schemas (DDL), shared by Auto Loader hints and tests."""

ORDERS = (
    "order_id STRING, customer_id STRING, product_id STRING, quantity INT, "
    "unit_price DOUBLE, status STRING, order_ts TIMESTAMP, event_ts TIMESTAMP, batch_id BIGINT"
)
CUSTOMERS = (
    "customer_id STRING, name STRING, email STRING, city STRING, segment STRING, "
    "op STRING, updated_at TIMESTAMP, batch_id BIGINT"
)
PRODUCTS = (
    "product_id STRING, product_name STRING, category STRING, list_price DOUBLE, "
    "updated_at TIMESTAMP, batch_id BIGINT"
)
