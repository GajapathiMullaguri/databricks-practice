# Databricks notebook source
# Appends one audit row per job run, whether the run succeeded or failed.
# It is the job's last task, so it must fail after a bad run. Otherwise the run would
# count as successful and no failure email would be sent.

# COMMAND ----------

from pyspark.sql import functions as F

for widget in ("catalog", "ops_schema", "run_id", "quality_result", "publish_result"):
    dbutils.widgets.text(widget, "")
get = dbutils.widgets.get

# COMMAND ----------

(
    spark.createDataFrame(
        [(get("run_id"), get("quality_result"), get("publish_result"))],
        "run_id STRING, quality_result STRING, publish_result STRING",
    )
    .withColumn("recorded_at", F.current_timestamp())
    .write.mode("append")
    .saveAsTable(f"{get('catalog')}.{get('ops_schema')}.run_audit")
)

# COMMAND ----------

assert get("publish_result") == "success", "The run did not publish. Check the earlier tasks."
