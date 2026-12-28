# Databricks notebook source
# Simulates the source system: drops one batch of files into the landing volume.

# COMMAND ----------

import sys
from datetime import datetime, timezone

dbutils.widgets.text("src_path", "")
dbutils.widgets.text("landing_path", "")
dbutils.widgets.text("batch_id", "1")
dbutils.widgets.text("orders", "500")
sys.path.append(dbutils.widgets.get("src_path"))

from retail import generator  # noqa: E402

# COMMAND ----------

landing = dbutils.widgets.get("landing_path")
batch_id = int(dbutils.widgets.get("batch_id"))
initial = generator.is_initial_load(landing, batch_id)
data = generator.generate_batch(
    batch_id, datetime.now(timezone.utc), initial, orders=int(dbutils.widgets.get("orders"))
)
print(generator.write_batch(landing, batch_id, data))
