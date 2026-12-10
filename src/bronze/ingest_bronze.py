
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, input_file_name
from pyspark.sql import functions as F

# --------------------------------------------------
# Configuration
# --------------------------------------------------

RAW_BASE_PATH = "s3://satya-ecommerc-db/raw-layer/ecommerce_db"
BRONZE_BASE_PATH = "s3://satya-ecommerc-db/bronze-layer"
METADATA_BASE_PATH = "s3://satya-ecommerc-db/bronze-metadata"

# Change this to a catalog that already exists in your workspace
CATALOG_NAME = "ecommerce_catalog"
SCHEMA_NAME = "ecommerce_bronze"

TABLES = [
    "customers",
    "addresses",
    "categories",
    "products",
    "product_price_history",
    "inventory",
    "orders",
    "order_items",
    "payments",
    "payment_transactions"
]

spark = (
    SparkSession.builder
    .appName("Ecommerce-Bronze-Ingestion")
    .getOrCreate()
)

# --------------------------------------------------
# Create schema if it does not exist
# --------------------------------------------------

spark.sql(
    f"CREATE SCHEMA IF NOT EXISTS "
    f"`{CATALOG_NAME}`.`{SCHEMA_NAME}`"
)


# --------------------------------------------------
# Ingest individual table
# --------------------------------------------------

def ingest_table(table_name):

    print(f"Starting Bronze ingestion: {table_name}")

    source_path = f"{RAW_BASE_PATH}/{table_name}/"
    target_path = f"{BRONZE_BASE_PATH}/{table_name}/"

    schema_path = f"{METADATA_BASE_PATH}/schemas/{table_name}/"
    checkpoint_path = f"{METADATA_BASE_PATH}/checkpoints/{table_name}/"

    bronze_table_name = (
        f"{CATALOG_NAME}.{SCHEMA_NAME}.{table_name}"
    )

    # Read new Parquet files using Auto Loader
    source_df = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("cloudFiles.schemaLocation", schema_path)
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(source_path)
    )

    # Add ingestion metadata
    bronze_df = (
            source_df
            .withColumn("_source_file", F.col("_metadata.file_path"))
            .withColumn("_ingested_at", F.current_timestamp())
        )

    # Write to Bronze Delta
    query = (
        bronze_df.writeStream
        .format("delta")
        .outputMode("append")
        .option("path", target_path)
        .option("mergeSchema", "true")
        .option("checkpointLocation", checkpoint_path)
        .trigger(availableNow=True)
        .toTable(bronze_table_name)
    )

    query.awaitTermination()

    print(f"Completed Bronze ingestion: {table_name}")


# --------------------------------------------------
# Process all tables
# --------------------------------------------------

def main():

    for table_name in TABLES:
        try:
            ingest_table(table_name)

        except Exception as error:
            print(f"Failed Bronze ingestion for {table_name}: {error}")
            raise

    print("All Bronze ingestion jobs completed.")


if __name__ == "__main__":
    main()
