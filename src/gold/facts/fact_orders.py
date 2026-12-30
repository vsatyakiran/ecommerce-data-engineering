from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from gold_config import (
    SILVER_BASE_PATH,
    GOLD_BASE_PATH,
    GOLD_CHECKPOINT_PATH,
    CATALOG_NAME,
    SCHEMA_NAME
)

from utils.dimension_lookup import resolve_dimension_key


SOURCE_PATH = f"{SILVER_BASE_PATH}/orders"
TARGET_PATH = f"{GOLD_BASE_PATH}/fact_orders"
CHECKPOINT_PATH = f"{GOLD_CHECKPOINT_PATH}/fact_orders"

TABLE_NAME = f"{CATALOG_NAME}.{SCHEMA_NAME}.fact_orders"

PRIMARY_KEY = "order_id"

SOURCE_COLUMNS = [
    "order_id",
    "customer_id",
    "shipping_address_id",
    "order_date",
    "order_status",
    "total_amount",
    "currency",
    "created_at",
    "updated_at",
    "is_deleted"
]


def initialize_fact(spark):

    if not DeltaTable.isDeltaTable(spark, TARGET_PATH):

        empty_df = (
            spark.read
            .format("delta")
            .load(SOURCE_PATH)
            .select(*SOURCE_COLUMNS)
            .limit(0)
            .withColumn("customer_key", F.lit(None).cast("string"))
            .withColumn("address_key", F.lit(None).cast("string"))
            .withColumn("date_key", F.lit(None).cast("integer"))
            .withColumn("customer_key_status", F.lit(None).cast("string"))
            .withColumn("address_key_status", F.lit(None).cast("string"))
            .withColumn("date_key_status", F.lit(None).cast("string"))
            .withColumn("_last_processed_version", F.lit(None).cast("long"))
        )

        (
            empty_df.write
            .format("delta")
            .mode("append")
            .save(TARGET_PATH)
        )

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {TABLE_NAME}
        USING DELTA
        LOCATION '{TARGET_PATH}'
    """)


def resolve_order_keys(spark, orders_df):

    orders_df = resolve_dimension_key(
        spark=spark,
        fact_df=orders_df,
        fact_primary_key="order_id",
        fact_business_key="customer_id",
        fact_timestamp="order_date",
        dimension_name="dim_customer",
        dimension_business_key="customer_id",
        dimension_surrogate_key="customer_key",
        output_key="customer_key",
        output_status="customer_key_status"
    )

    orders_df = resolve_dimension_key(
        spark=spark,
        fact_df=orders_df,
        fact_primary_key="order_id",
        fact_business_key="shipping_address_id",
        fact_timestamp="order_date",
        dimension_name="dim_address",
        dimension_business_key="address_id",
        dimension_surrogate_key="address_key",
        output_key="address_key",
        output_status="address_key_status"
    )

    dates = (
        spark.read
        .format("delta")
        .load(f"{GOLD_BASE_PATH}/dim_date")
        .select(F.col("date_key").alias("_valid_date_key"))
    )

    orders_df = (
        orders_df
        .withColumn(
            "date_key",
            F.date_format("order_date", "yyyyMMdd").cast("integer")
        )
        .join(
            dates,
            F.col("date_key") == F.col("_valid_date_key"),
            "left"
        )
        .withColumn(
            "date_key_status",
            F.when(
                F.col("order_date").isNull(),
                F.lit("INVALID_TIMESTAMP")
            ).when(
                F.col("_valid_date_key").isNull(),
                F.lit("OUT_OF_RANGE")
            ).otherwise(F.lit("MATCHED"))
        )
        .withColumn("date_key", F.col("_valid_date_key"))
        .drop("_valid_date_key")
    )

    return orders_df

def process_batch(batch_df, batch_id):

    if batch_df.isEmpty():
        return

    spark = batch_df.sparkSession

    # Reject unexpected physical deletes.

    if not batch_df.filter(
        F.col("_change_type") == "delete"
    ).isEmpty():

        raise ValueError("Unexpected physical delete in Silver orders")

    changes = batch_df.filter(
        F.col("_change_type").isin("insert", "update_postimage")
    )

    if changes.isEmpty():
        return

    # Validate primary key.

    if not changes.filter(
        F.col(PRIMARY_KEY).isNull()
    ).isEmpty():

        raise ValueError("Null order_id detected")

    duplicates = (
        changes
        .groupBy(PRIMARY_KEY, "_commit_version")
        .count()
        .filter(F.col("count") > 1)
    )

    if not duplicates.isEmpty():

        raise ValueError("Duplicate order_id within a Delta commit")

    # Keep latest change per order.

    window = (
        Window
        .partitionBy(PRIMARY_KEY)
        .orderBy(F.col("_commit_version").desc())
    )

    changes = (
        changes
        .withColumn("_row_num", F.row_number().over(window))
        .filter(F.col("_row_num") == 1)
        .select(*SOURCE_COLUMNS, "_commit_version")
        .withColumnRenamed(
            "_commit_version",
            "_last_processed_version"
        )
    )

    target = DeltaTable.forPath(spark, TARGET_PATH)

    # Fetch existing fact information.

    existing_columns = [
        "customer_id",
        "shipping_address_id",
        "order_date",
        "customer_key",
        "address_key",
        "date_key",
        "customer_key_status",
        "address_key_status",
        "date_key_status",
        "_last_processed_version"
    ]

    existing = target.toDF().select(
        PRIMARY_KEY,
        *[
            F.col(column).alias(f"_old_{column}")
            for column in existing_columns
        ]
    )

    changes = (
        changes
        .join(existing, PRIMARY_KEY, "left")
        .filter(
            F.col("_old__last_processed_version").isNull() |
            (
                F.col("_last_processed_version") >
                F.col("_old__last_processed_version")
            )
        )
    )

    if changes.isEmpty():
        return

    # Determine which dimension references need resolution.

    is_new = F.col("_old__last_processed_version").isNull()

    date_changed = ~F.col("order_date").eqNullSafe(
        F.col("_old_order_date")
    )

    changes = (
        changes
        .withColumn(
            "_resolve_customer",
            is_new |
            date_changed |
            ~F.col("customer_id").eqNullSafe(
                F.col("_old_customer_id")
            ) |
            F.col("_old_customer_key").eqNullSafe(F.lit("UNKNOWN"))
        )
        .withColumn(
            "_resolve_address",
            is_new |
            date_changed |
            ~F.col("shipping_address_id").eqNullSafe(
                F.col("_old_shipping_address_id")
            ) |
            F.col("_old_address_key").eqNullSafe(F.lit("UNKNOWN"))
        )
        .withColumn(
            "_resolve_date",
            is_new |
            date_changed |
            F.col("_old_date_key").isNull()
        )
    )

    # Resolve candidate dimension keys.

    changes = resolve_order_keys(spark, changes)

    # Preserve historical keys where references haven't changed.

    for dimension in ["customer", "address", "date"]:

        for suffix in ["key", "key_status"]:

            column = f"{dimension}_{suffix}"

            changes = changes.withColumn(
                column,
                F.when(
                    F.col(f"_resolve_{dimension}"),
                    F.col(column)
                ).otherwise(F.col(f"_old_{column}"))
            )

    fact_columns = [
        *SOURCE_COLUMNS,
        "customer_key",
        "address_key",
        "date_key",
        "customer_key_status",
        "address_key_status",
        "date_key_status",
        "_last_processed_version"
    ]

    changes = changes.select(*fact_columns)

    # Idempotent MERGE.

    (
        target.alias("t")
        .merge(
            changes.alias("s"),
            "t.order_id = s.order_id"
        )
        .whenMatchedUpdateAll(
            condition="""
                s._last_processed_version >
                t._last_processed_version
            """
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

def reconcile_unresolved_keys(spark):

    target = DeltaTable.forPath(spark, TARGET_PATH)

    unresolved = (
        target.toDF()
        .filter(
            (F.col("customer_key") == "UNKNOWN") |
            (F.col("address_key") == "UNKNOWN") |
            F.col("date_key").isNull()
        )
        .select(
            *SOURCE_COLUMNS,
            "_last_processed_version"
        )
    )

    if unresolved.isEmpty():

        print("No unresolved order dimension keys")
        return

    resolved = resolve_order_keys(spark, unresolved)

    updates = {}

    for dimension in ["customer", "address", "date"]:

        key = f"{dimension}_key"
        status = f"{dimension}_key_status"

        condition = (
            f"t.{key} IS NULL"
            if dimension == "date"
            else f"t.{key} = 'UNKNOWN'"
        )

        updates[key] = (
            f"CASE WHEN {condition} "
            f"THEN s.{key} ELSE t.{key} END"
        )

        updates[status] = (
            f"CASE WHEN {condition} "
            f"THEN s.{status} ELSE t.{status} END"
        )

    (
        target.alias("t")
        .merge(
            resolved.alias("s"),
            "t.order_id = s.order_id"
        )
        .whenMatchedUpdate(
            condition="""
                t._last_processed_version =
                s._last_processed_version
                AND (
                    (t.customer_key = 'UNKNOWN'
                     AND s.customer_key <> 'UNKNOWN')
                    OR
                    (t.address_key = 'UNKNOWN'
                     AND s.address_key <> 'UNKNOWN')
                    OR
                    (t.date_key IS NULL
                     AND s.date_key IS NOT NULL)
                    OR
                    (t.customer_key = 'UNKNOWN'
                     AND NOT (t.customer_key_status <=> s.customer_key_status))
                    OR
                    (t.address_key = 'UNKNOWN'
                     AND NOT (t.address_key_status <=> s.address_key_status))
                    OR
                    (t.date_key IS NULL
                     AND NOT (t.date_key_status <=> s.date_key_status))
                )
            """,
            set=updates
        )
        .execute()
    )

    print("Unresolved order dimension key reconciliation completed")



def build_fact_orders(spark):

    initialize_fact(spark)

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

    reconcile_unresolved_keys(spark)

    print("fact_orders completed successfully")

