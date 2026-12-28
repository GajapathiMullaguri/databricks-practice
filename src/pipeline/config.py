"""Pipeline settings, supplied by the `configuration` block in resources/pipeline.yml."""

from pyspark.sql import SparkSession

spark = SparkSession.getActiveSession()

CATALOG = spark.conf.get("retail.catalog")
BRONZE = f"{CATALOG}.{spark.conf.get('retail.bronze_schema')}"
SILVER = f"{CATALOG}.{spark.conf.get('retail.silver_schema')}"
GOLD = f"{CATALOG}.{spark.conf.get('retail.gold_schema')}"
LANDING = spark.conf.get("retail.landing_path")
