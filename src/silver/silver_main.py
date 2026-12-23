
from silver_config import TABLE_CONFIG, SILVER_BASE_PATH, BRONZE_BASE_PATH
from silver_framework import ingest_table
from delta.tables import DeltaTable
from pyspark.sql import functions as F

CATALOG_NAME = "ecommerce_catalog"
SCHEMA_NAME = "ecommerce_silver"

# 1. Create Silver schema
spark.sql(f"""
    CREATE SCHEMA IF NOT EXISTS
    {CATALOG_NAME}.{SCHEMA_NAME}
""")

queries = []

# 2. Initialize and register Silver tables
for table_name, config in TABLE_CONFIG.items():

    bronze_path = f"{BRONZE_BASE_PATH}/{table_name}"
    silver_path = f"{SILVER_BASE_PATH}/{table_name}"

    # Read Bronze schema
    bronze_df = spark.read.format("delta").load(bronze_path)

    # Add Silver-specific column
    silver_schema_df = bronze_df

    if "Op" in bronze_df.columns:
        silver_schema_df = silver_schema_df.drop("Op")

    silver_schema_df = silver_schema_df.withColumn(
        "is_deleted", F.lit(False)
    )

    # Initialize Silver Delta path if it doesn't exist
    if not DeltaTable.isDeltaTable(spark, silver_path):
        (
            silver_schema_df.limit(0)
            .write
            .format("delta")
            .save(silver_path)
        )

    # Register Silver table in Unity Catalog
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS
        {CATALOG_NAME}.{SCHEMA_NAME}.{table_name}
        USING DELTA
        LOCATION '{silver_path}'
    """)

    print(f"Initialized: {table_name}")

# 3. Start independent Silver streaming queries
for table_name, config in TABLE_CONFIG.items():

    query = ingest_table(spark, table_name, config)
    queries.append(query)

# 4. Wait for all queries
for query in queries:
    query.awaitTermination()
