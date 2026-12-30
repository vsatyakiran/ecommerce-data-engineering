from delta.tables import DeltaTable
from pyspark.sql import functions as F

from gold_config import (
    SILVER_BASE_PATH,
    GOLD_BASE_PATH,
    GOLD_CHECKPOINT_PATH,
    CATALOG_NAME,
    SCHEMA_NAME
)


SOURCE_PATH = f"{SILVER_BASE_PATH}/payments"
TARGET_PATH = f"{GOLD_BASE_PATH}/dim_payment_method"
CHECKPOINT_PATH = f"{GOLD_CHECKPOINT_PATH}/dim_payment_method"

TABLE_NAME = f"{CATALOG_NAME}.{SCHEMA_NAME}.dim_payment_method"


# --------------------------------------------------
# Initialize dimension
# --------------------------------------------------

def initialize_dimension(spark):

    if not DeltaTable.isDeltaTable(spark, TARGET_PATH):

        initial_df = (
            spark.createDataFrame(
                [("UNKNOWN",)],
                ["payment_method"]
            )
            .withColumn(
                "payment_method_key",
                F.sha2(F.col("payment_method"), 256)
            )
            .select("payment_method_key", "payment_method")
        )

        (
            initial_df.write
            .format("delta")
            .mode("append")
            .save(TARGET_PATH)
        )

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {TABLE_NAME}
        USING DELTA
        LOCATION '{TARGET_PATH}'
    """)


# --------------------------------------------------
# Process micro-batch
# --------------------------------------------------

def process_batch(batch_df, batch_id):

    if batch_df.isEmpty():
        return

    methods = (
        batch_df
        .filter(
            F.col("_change_type").isin(
                "insert",
                "update_postimage"
            )
        )
        .select(
            F.upper(
                F.trim(F.col("payment_method"))
            ).alias("payment_method")
        )
        .withColumn(
            "payment_method",
            F.when(
                F.col("payment_method").isNull() |
                (F.col("payment_method") == ""),
                F.lit("UNKNOWN")
            ).otherwise(F.col("payment_method"))
        )
        .distinct()
        .withColumn(
            "payment_method_key",
            F.sha2(F.col("payment_method"), 256)
        )
    )

    if methods.isEmpty():
        return

    target = DeltaTable.forPath(
        batch_df.sparkSession,
        TARGET_PATH
    )

    (
        target.alias("t")
        .merge(
            methods.alias("s"),
            "t.payment_method_key = s.payment_method_key"
        )
        .whenNotMatchedInsertAll()
        .execute()
    )


# --------------------------------------------------
# Build dimension
# --------------------------------------------------

def build_dim_payment_method(spark):

    initialize_dimension(spark)

    query = (
        spark.readStream
        .format("delta")
        .option("readChangeFeed", "true")
        .load(SOURCE_PATH)
        .writeStream
        .foreachBatch(process_batch)
        .option("checkpointLocation", CHECKPOINT_PATH)
        .trigger(availableNow=True)
        .start()
    )

    query.awaitTermination()

    print("dim_payment_method completed successfully")