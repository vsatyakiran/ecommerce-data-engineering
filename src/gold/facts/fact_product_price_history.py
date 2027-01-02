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


SOURCE_PATH = f"{SILVER_BASE_PATH}/product_price_history"
TARGET_PATH = f"{GOLD_BASE_PATH}/fact_product_price_history"

CHECKPOINT_PATH = (
    f"{GOLD_CHECKPOINT_PATH}/fact_product_price_history"
)

TABLE_NAME = (
    f"{CATALOG_NAME}.{SCHEMA_NAME}.fact_product_price_history"
)

PRIMARY_KEY = "price_history_id"

SOURCE_COLUMNS = [
    "price_history_id",
    "product_id",
    "price",
    "effective_from",
    "effective_to",
    "created_at",
    "is_deleted"
]

ADDITIONAL_COLUMNS = {
    "category_id": "integer",
    "product_key": "string",
    "category_key": "string",
    "start_date_key": "integer",
    "end_date_key": "integer",
    "product_key_status": "string",
    "category_key_status": "string",
    "start_date_key_status": "string",
    "end_date_key_status": "string",
    "_last_processed_version": "long"
}

FACT_COLUMNS = [
    *SOURCE_COLUMNS,
    *ADDITIONAL_COLUMNS.keys()
]

def initialize_fact(spark):

    if not DeltaTable.isDeltaTable(spark, TARGET_PATH):

        empty_df = (
            spark.read
            .format("delta")
            .load(SOURCE_PATH)
            .select(*SOURCE_COLUMNS)
            .limit(0)
        )

        for column, data_type in ADDITIONAL_COLUMNS.items():

            empty_df = empty_df.withColumn(
                column,
                F.lit(None).cast(data_type)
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


def validate_records(df):

    invalid_records = df.filter(
        F.col(PRIMARY_KEY).isNull() |
        F.col("product_id").isNull() |
        F.col("price").isNull() |
        F.col("effective_from").isNull() |
        F.col("is_deleted").isNull() |
        (F.col("price") < 0) |
        (
            F.col("effective_to").isNotNull() &
            (
                F.col("effective_to") <=
                F.col("effective_from")
            )
        )
    )

    if not invalid_records.isEmpty():

        raise ValueError(
            "Invalid product price history records detected"
        )



def resolve_product_category_keys(spark, df):

    df = resolve_dimension_key(
        spark=spark,
        fact_df=df,
        fact_primary_key=PRIMARY_KEY,
        fact_business_key="product_id",
        fact_timestamp="effective_from",
        dimension_name="dim_product",
        dimension_business_key="product_id",
        dimension_surrogate_key="product_key",
        output_key="product_key",
        output_status="product_key_status"
    )

    products_df = (
        spark.read
        .format("delta")
        .load(f"{GOLD_BASE_PATH}/dim_product")
        .select("product_key", "category_id")
    )

    df = df.join(
        products_df,
        "product_key",
        "left"
    )

    df = resolve_dimension_key(
        spark=spark,
        fact_df=df,
        fact_primary_key=PRIMARY_KEY,
        fact_business_key="category_id",
        fact_timestamp="effective_from",
        dimension_name="dim_category",
        dimension_business_key="category_id",
        dimension_surrogate_key="category_key",
        output_key="category_key",
        output_status="category_key_status"
    )

    return df



def resolve_date_keys(spark, df):

    dates_df = (
        spark.read
        .format("delta")
        .load(f"{GOLD_BASE_PATH}/dim_date")
        .select("date_key")
    )

    for prefix, timestamp_column in [
        ("start", "effective_from"),
        ("end", "effective_to")
    ]:

        key_column = f"{prefix}_date_key"
        status_column = f"{prefix}_date_key_status"

        df = df.withColumn(
            "_candidate_date_key",
            F.date_format(
                F.col(timestamp_column),
                "yyyyMMdd"
            ).cast("integer")
        )

        lookup_df = dates_df.select(
            F.col("date_key").alias("_matched_date_key")
        )

        df = (
            df.join(
                lookup_df,
                F.col("_candidate_date_key") ==
                F.col("_matched_date_key"),
                "left"
            )
            .withColumn(
                key_column,
                F.col("_matched_date_key")
            )
            .withColumn(
                status_column,
                F.when(
                    F.col(timestamp_column).isNull(),
                    F.lit(
                        "OPEN_ENDED"
                        if prefix == "end"
                        else "INVALID_TIMESTAMP"
                    )
                )
                .when(
                    F.col("_matched_date_key").isNull(),
                    F.lit("OUT_OF_RANGE")
                )
                .otherwise(F.lit("MATCHED"))
            )
            .drop(
                "_candidate_date_key",
                "_matched_date_key"
            )
        )

    return df


def process_batch(batch_df, batch_id):

    if batch_df.isEmpty():
        return

    spark = batch_df.sparkSession

    print(f"Processing price history batch: {batch_id}")

    physical_deletes = batch_df.filter(
        F.col("_change_type") == "delete"
    )

    if not physical_deletes.isEmpty():

        raise ValueError(
            "Unexpected physical deletes in Silver price history"
        )

    changes = batch_df.filter(
        F.col("_change_type").isin(
            "insert",
            "update_postimage"
        )
    )

    if changes.isEmpty():
        return

    validate_records(changes)

    duplicates = (
        changes
        .groupBy(PRIMARY_KEY, "_commit_version")
        .count()
        .filter(F.col("count") > 1)
    )

    if not duplicates.isEmpty():

        raise ValueError(
            "Duplicate price history records within commit"
        )

    window = (
        Window
        .partitionBy(PRIMARY_KEY)
        .orderBy(F.col("_commit_version").desc())
    )

    changes = (
        changes
        .withColumn("_row_num", F.row_number().over(window))
        .filter(F.col("_row_num") == 1)
        .withColumnRenamed(
            "_commit_version",
            "_last_processed_version"
        )
        .select(
            *SOURCE_COLUMNS,
            "_last_processed_version"
        )
    )

    target = DeltaTable.forPath(spark, TARGET_PATH)

    existing = target.toDF().select(
        PRIMARY_KEY,
        F.col("product_id").alias("_old_product_id"),
        F.col("effective_from").alias("_old_effective_from"),
        F.col("category_id").alias("_old_category_id"),
        F.col("product_key").alias("_old_product_key"),
        F.col("category_key").alias("_old_category_key"),
        F.col("product_key_status").alias("_old_product_status"),
        F.col("category_key_status").alias("_old_category_status"),
        F.col("_last_processed_version").alias("_old_version")
    )

    changes = changes.join(
        existing,
        PRIMARY_KEY,
        "left"
    )

    changes = changes.filter(
        F.col("_old_version").isNull() |
        (
            F.col("_last_processed_version") >
            F.col("_old_version")
        )
    )

    if changes.isEmpty():
        return

    changes = changes.withColumn(
        "_resolve_product",
        F.col("_old_version").isNull() |
        (~F.col("product_id").eqNullSafe(
            F.col("_old_product_id")
        )) |
        (~F.col("effective_from").eqNullSafe(
            F.col("_old_effective_from")
        )) |
        F.col("_old_product_key").isNull() |
        (F.col("_old_product_key") == "UNKNOWN")
    )

    changes = resolve_product_category_keys(spark, changes)

    # Preserve historical product attribution when
    # only price or effective_to changes.

    for column, old_column in [
        ("product_key", "_old_product_key"),
        ("product_key_status", "_old_product_status"),
        ("category_id", "_old_category_id")
    ]:

        changes = changes.withColumn(
            column,
            F.when(
                F.col("_resolve_product"),
                F.col(column)
            ).otherwise(F.col(old_column))
        )

    # Resolve category against the final product attribution.

    changes = changes.drop(
        "category_key",
        "category_key_status"
    )

    changes = resolve_dimension_key(
        spark=spark,
        fact_df=changes,
        fact_primary_key=PRIMARY_KEY,
        fact_business_key="category_id",
        fact_timestamp="effective_from",
        dimension_name="dim_category",
        dimension_business_key="category_id",
        dimension_surrogate_key="category_key",
        output_key="category_key",
        output_status="category_key_status"
    )

    resolve_category = (
        F.col("_resolve_product") |
        F.col("_old_category_key").isNull() |
        (F.col("_old_category_key") == "UNKNOWN")
    )

    changes = (
        changes
        .withColumn(
            "category_key",
            F.when(
                resolve_category,
                F.col("category_key")
            ).otherwise(F.col("_old_category_key"))
        )
        .withColumn(
            "category_key_status",
            F.when(
                resolve_category,
                F.col("category_key_status")
            ).otherwise(F.col("_old_category_status"))
        )
    )

    changes = resolve_date_keys(spark, changes)

    changes = changes.select(*FACT_COLUMNS)

    (
        target.alias("t")
        .merge(
            changes.alias("s"),
            "t.price_history_id = s.price_history_id"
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

    print(f"Price history batch {batch_id} completed")



def reconcile_unresolved_keys(spark):

    target = DeltaTable.forPath(spark, TARGET_PATH)

    unresolved = target.toDF().filter(
        F.col("product_key").isNull() |
        F.col("category_key").isNull() |
        (F.col("product_key") == "UNKNOWN") |
        (F.col("category_key") == "UNKNOWN") |
        F.col("start_date_key").isNull() |
        (
            F.col("effective_to").isNotNull() &
            F.col("end_date_key").isNull()
        )
    )

    if unresolved.isEmpty():

        print("No unresolved price history references")
        return

    candidates = unresolved.select(
        *SOURCE_COLUMNS,
        "_last_processed_version"
    )

    candidates = resolve_product_category_keys(
        spark,
        candidates
    )

    candidates = resolve_date_keys(spark, candidates)

    product_unresolved = """
        (t.product_key IS NULL OR t.product_key = 'UNKNOWN')
        AND s.product_key IS NOT NULL
        AND s.product_key <> 'UNKNOWN'
    """

    category_unresolved = """
        (t.category_key IS NULL OR t.category_key = 'UNKNOWN')
        AND s.category_key IS NOT NULL
        AND s.category_key <> 'UNKNOWN'
        AND (
            t.product_key = s.product_key
            OR t.product_key = 'UNKNOWN'
            OR t.product_key IS NULL
        )
    """

    (
        target.alias("t")
        .merge(
            candidates.alias("s"),
            "t.price_history_id = s.price_history_id"
        )
        .whenMatchedUpdate(
            condition=f"""
                t._last_processed_version =
                s._last_processed_version
                AND (
                    ({product_unresolved})
                    OR ({category_unresolved})
                    OR (
                        t.start_date_key IS NULL
                        AND s.start_date_key IS NOT NULL
                    )
                    OR (
                        t.end_date_key IS NULL
                        AND s.end_date_key IS NOT NULL
                    )
                )
            """,
            set={
                "product_key": f"""
                    CASE WHEN {product_unresolved}
                    THEN s.product_key ELSE t.product_key END
                """,
                "product_key_status": f"""
                    CASE WHEN {product_unresolved}
                    THEN s.product_key_status
                    ELSE t.product_key_status END
                """,
                "category_id": f"""
                    CASE WHEN {product_unresolved}
                    THEN s.category_id ELSE t.category_id END
                """,
                "category_key": f"""
                    CASE WHEN ({product_unresolved})
                    OR ({category_unresolved})
                    THEN s.category_key ELSE t.category_key END
                """,
                "category_key_status": f"""
                    CASE WHEN ({product_unresolved})
                    OR ({category_unresolved})
                    THEN s.category_key_status
                    ELSE t.category_key_status END
                """,
                "start_date_key": """
                    COALESCE(t.start_date_key, s.start_date_key)
                """,
                "end_date_key": """
                    COALESCE(t.end_date_key, s.end_date_key)
                """,
                "start_date_key_status": """
                    CASE WHEN t.start_date_key IS NULL
                    AND s.start_date_key IS NOT NULL
                    THEN s.start_date_key_status
                    ELSE t.start_date_key_status END
                """,
                "end_date_key_status": """
                    CASE WHEN t.end_date_key IS NULL
                    AND s.end_date_key IS NOT NULL
                    THEN s.end_date_key_status
                    ELSE t.end_date_key_status END
                """
            }
        )
        .execute()
    )

    print("Price history reference reconciliation completed")


def validate_price_periods(spark):

    df = (
        spark.read
        .format("delta")
        .load(TARGET_PATH)
        .filter(F.col("is_deleted") == False)
    )

    window = (
        Window
        .partitionBy("product_id")
        .orderBy(
            "effective_from",
            "price_history_id"
        )
        .rowsBetween(Window.unboundedPreceding, -1)
    )

    overlaps = (
        df
        .withColumn(
            "_previous_max_end",
            F.max(
                F.coalesce(
                    F.col("effective_to"),
                    F.lit("9999-12-31").cast("timestamp")
                )
            ).over(window)
        )
        .filter(
            F.col("effective_from") <
            F.col("_previous_max_end")
        )
    )

    if not overlaps.isEmpty():

        print(
            "WARNING: Overlapping product price periods detected"
        )

    else:

        print("Product price period validation passed")


def build_fact_product_price_history(spark):

    print("[1] Initializing fact", flush=True)

    initialize_fact(spark)

    print("[2] Initialization completed", flush=True)

    print("[3] Creating streaming reader", flush=True)

    reader = (
        spark.readStream
        .format("delta")
        .option("readChangeFeed", "true")
    )

    print("[4] Loading source", flush=True)

    stream_df = reader.load(SOURCE_PATH)

    print("[5] Configuring streaming writer", flush=True)

    writer = (
        stream_df.writeStream
        .foreachBatch(process_batch)
        .option("checkpointLocation", CHECKPOINT_PATH)
        .trigger(availableNow=True)
    )

    print("[6] Starting stream", flush=True)

    query = writer.start()

    print("[7] Stream started successfully", flush=True)

    query.awaitTermination()

    print("[8] Stream terminated", flush=True)

    reconcile_unresolved_keys(spark)

    print("[9] Reconciliation completed", flush=True)

    validate_price_periods(spark)

    print("[10] Validation completed", flush=True)

    print("fact_product_price_history completed successfully")