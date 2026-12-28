# Databricks notebook source
# Run once per gold table by the job's for_each task.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("gold_schema", "")
dbutils.widgets.text("table", "daily_sales")
name = ".".join(dbutils.widgets.get(k) for k in ("catalog", "gold_schema", "table"))

rows = spark.table(name).count()
assert rows > 0, f"{name} is empty"
print(f"{name}: {rows} rows")
