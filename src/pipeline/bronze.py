"""Bronze: incremental file ingestion with Auto Loader. Data is kept as received."""

from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pipeline.config import BRONZE, LANDING
from retail import schemas

spark = SparkSession.getActiveSession()


def ingest(entity: str, schema_hints: str):
    """Declare one bronze streaming table for one landing folder."""

    @dp.table(
        name=f"{BRONZE}.{entity}_raw",
        comment=f"Raw {entity} files",
        table_properties={"quality": "bronze"},
    )
    def load():
        return (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("cloudFiles.schemaHints", schema_hints)
            .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
            .load(f"{LANDING}/{entity}")
            .select(
                "*",
                F.col("_metadata.file_path").alias("_source_file"),
                F.current_timestamp().alias("_ingested_at"),
            )
        )


ingest("orders", schemas.ORDERS)
ingest("customers", schemas.CUSTOMERS)
ingest("products", schemas.PRODUCTS)
