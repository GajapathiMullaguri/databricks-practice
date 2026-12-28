# Databricks notebook source
# Runs only when the quality gate fails. Failing the run triggers the email notification.

# COMMAND ----------

dbutils.widgets.text("quarantine_rate", "")
dbutils.widgets.text("max_quarantine_rate", "")
raise RuntimeError(
    f"Quarantine rate {dbutils.widgets.get('quarantine_rate')} is above the limit "
    f"{dbutils.widgets.get('max_quarantine_rate')}. See the orders_quarantine table."
)
