# Databricks notebook source
# Measures the share of rejected orders in the newest batch and hands it to the job.

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("bronze_schema", "")
dbutils.widgets.text("silver_schema", "")
catalog = dbutils.widgets.get("catalog")
bronze = f"{catalog}.{dbutils.widgets.get('bronze_schema')}"
silver = f"{catalog}.{dbutils.widgets.get('silver_schema')}"

# COMMAND ----------

raw = spark.table(f"{bronze}.orders_raw")
latest = raw.agg(F.max("batch_id")).first()[0]
total = raw.where(F.col("batch_id") == latest).count()
assert total > 0, "No orders were ingested"

rejected = spark.table(f"{silver}.orders_quarantine").where(F.col("batch_id") == latest).count()
rate = round(rejected / total, 4)
print(f"batch={latest} total={total} rejected={rejected} rate={rate}")

dbutils.jobs.taskValues.set(key="quarantine_rate", value=rate)
