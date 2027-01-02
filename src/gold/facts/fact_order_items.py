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


SOURCE_PATH = f"{SILVER_BASE_PATH}/order_items"
ORDERS_PATH = f"{GOLD_BASE_PATH}/fact_orders"
TARGET_PATH = f"{GOLD_BASE_PATH}/fact_order_items"

ITEM_CHECKPOINT_PATH = (
    f"{GOLD_CHECKPOINT_PATH}/fact_order_items/items"
)

ORDER_CHECKPOINT_PATH = (
    f"{GOLD_CHECKPOINT_PATH}/fact_order_items/orders"
)

TABLE_NAME = (
    f"{CATALOG_NAME}.{SCHEMA_NAME}.fact_order_items"
)

PRIMARY_KEY = "order_item_id"

SOURCE_COLUMNS = [
    "order_item_id",
    "order_id",
    "product_id",
    "quantity",
    "unit_price",
    "subtotal",
    "created_at",
    "updated_at",
    "is_deleted"
]

ADDITIONAL_COLUMNS = {
    "category_id": "integer",
    "customer_key": "string",
    "address_key": "string",
    "product_key": "string",
    "category_key": "string",
    "date_key": "integer",
    "order_date": "timestamp",
    "order_status": "string",
    "currency": "string",
    "is_order_deleted": "boolean",
    "product_key_status": "string",
    "category_key_status": "string",
    "customer_key_status": "string",
    "address_key_status": "string",
    "date_key_status": "string",
    "parent_order_status": "string",
    "_last_processed_version": "long",
    "_last_order_processed_version": "long"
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


def attach_parent_order(spark, items_df):

    orders_df = (
        spark.read
        .format("delta")
        .load(ORDERS_PATH)
        .select(
            "order_id",
            "customer_key",
            "address_key",
            "date_key",
            "order_date",
            "order_status",
            "currency",
            "customer_key_status",
            "address_key_status",
            "date_key_status",
            F.col("is_deleted").alias("is_order_deleted"),
            F.lit(True).alias("_parent_exists")
        )
    )

    items_df = items_df.join(
        orders_df,
        "order_id",
        "left"
    )

    items_df = items_df.withColumn(
        "parent_order_status",
        F.when(
            F.col("_parent_exists").isNull(),
            F.lit("MISSING")
        ).otherwise(F.lit("MATCHED"))
    )

    for dimension in ["customer", "address"]:

        items_df = (
            items_df
            .withColumn(
                f"{dimension}_key",
                F.coalesce(
                    F.col(f"{dimension}_key"),
                    F.lit("UNKNOWN")
                )
            )
            .withColumn(
                f"{dimension}_key_status",
                F.coalesce(
                    F.col(f"{dimension}_key_status"),
                    F.lit("UNKNOWN")
                )
            )
        )

    return (
        items_df
        .withColumn(
            "date_key_status",
            F.coalesce(
                F.col("date_key_status"),
                F.lit("UNKNOWN")
            )
        )
        .drop("_parent_exists")
    )



def resolve_product_category(spark, items_df):

    # Resolve historical product version.

    items_df = resolve_dimension_key(
        spark=spark,
        fact_df=items_df,
        fact_primary_key="order_item_id",
        fact_business_key="product_id",
        fact_timestamp="order_date",
        dimension_name="dim_product",
        dimension_business_key="product_id",
        dimension_surrogate_key="product_key",
        output_key="product_key",
        output_status="product_key_status"
    )

    # Fetch category from the resolved product version.

    products_df = (
        spark.read
        .format("delta")
        .load(f"{GOLD_BASE_PATH}/dim_product")
        .select(
            "product_key",
            "category_id"
        )
    )

    items_df = items_df.join(
        products_df,
        "product_key",
        "left"
    )

    # Resolve historical category version.

    items_df = resolve_dimension_key(
        spark=spark,
        fact_df=items_df,
        fact_primary_key="order_item_id",
        fact_business_key="category_id",
        fact_timestamp="order_date",
        dimension_name="dim_category",
        dimension_business_key="category_id",
        dimension_surrogate_key="category_key",
        output_key="category_key",
        output_status="category_key_status"
    )

    return items_df


def get_latest_changes(batch_df, primary_key):

    if not batch_df.filter(
        F.col("_change_type") == "delete"
    ).isEmpty():

        raise ValueError(
            f"Unexpected physical delete for {primary_key}"
        )

    changes = batch_df.filter(
        F.col("_change_type").isin(
            "insert",
            "update_postimage"
        )
    )

    if not changes.filter(
        F.col(primary_key).isNull()
    ).isEmpty():

        raise ValueError(f"Null {primary_key} detected")

    duplicates = (
        changes
        .groupBy(primary_key, "_commit_version")
        .count()
        .filter(F.col("count") > 1)
    )

    if not duplicates.isEmpty():

        raise ValueError(
            f"Duplicate {primary_key} within a commit"
        )

    window = (
        Window
        .partitionBy(primary_key)
        .orderBy(F.col("_commit_version").desc())
    )

    return (
        changes
        .withColumn("_row_num", F.row_number().over(window))
        .filter(F.col("_row_num") == 1)
        .drop("_row_num")
    )


def enrich_items(spark, items_df):

    items_df = attach_parent_order(spark, items_df)

    target = DeltaTable.forPath(spark, TARGET_PATH)

    existing_columns = [
        "order_id",
        "product_id",
        "order_date",
        "product_key",
        "category_id",
        "category_key",
        "product_key_status",
        "category_key_status"
    ]

    existing = target.toDF().select(
        "order_item_id",
        F.lit(True).alias("_existing"),
        *[
            F.col(column).alias(f"_old_{column}")
            for column in existing_columns
        ]
    )

    items_df = items_df.join(
        existing,
        "order_item_id",
        "left"
    )

    resolve_product = (
        F.col("_existing").isNull() |
        ~F.col("order_id").eqNullSafe(
            F.col("_old_order_id")
        ) |
        ~F.col("product_id").eqNullSafe(
            F.col("_old_product_id")
        ) |
        ~F.col("order_date").eqNullSafe(
            F.col("_old_order_date")
        ) |
        F.col("_old_product_key").isNull() |
        (F.col("_old_product_key") == "UNKNOWN")
    )

    items_df = items_df.withColumn(
        "_resolve_product",
        resolve_product
    )

    # Resolve candidate historical product keys.

    items_df = resolve_dimension_key(
        spark=spark,
        fact_df=items_df,
        fact_primary_key="order_item_id",
        fact_business_key="product_id",
        fact_timestamp="order_date",
        dimension_name="dim_product",
        dimension_business_key="product_id",
        dimension_surrogate_key="product_key",
        output_key="product_key",
        output_status="product_key_status"
    )

    # Preserve previously resolved product references.

    for column in ["product_key", "product_key_status"]:

        items_df = items_df.withColumn(
            column,
            F.when(
                F.col("_resolve_product"),
                F.col(column)
            ).otherwise(F.col(f"_old_{column}"))
        )

    products = (
        spark.read
        .format("delta")
        .load(f"{GOLD_BASE_PATH}/dim_product")
        .select("product_key", "category_id")
    )

    items_df = items_df.join(
        products,
        "product_key",
        "left"
    )

    items_df = items_df.withColumn(
        "_resolve_category",
        F.col("_resolve_product") |
        ~F.col("category_id").eqNullSafe(
            F.col("_old_category_id")
        ) |
        F.col("_old_category_key").isNull() |
        (F.col("_old_category_key") == "UNKNOWN")
    )

    items_df = resolve_dimension_key(
        spark=spark,
        fact_df=items_df,
        fact_primary_key="order_item_id",
        fact_business_key="category_id",
        fact_timestamp="order_date",
        dimension_name="dim_category",
        dimension_business_key="category_id",
        dimension_surrogate_key="category_key",
        output_key="category_key",
        output_status="category_key_status"
    )

    for column in ["category_key", "category_key_status"]:

        items_df = items_df.withColumn(
            column,
            F.when(
                F.col("_resolve_category"),
                F.col(column)
            ).otherwise(F.col(f"_old_{column}"))
        )

    return items_df.drop(
        "_existing",
        "_resolve_product",
        "_resolve_category",
        *[
            f"_old_{column}"
            for column in existing_columns
        ]
    )


def process_item_batch(batch_df, batch_id):

    if batch_df.isEmpty():
        return

    spark = batch_df.sparkSession

    changes = get_latest_changes(
        batch_df,
        "order_item_id"
    )

    if changes.isEmpty():
        return

    changes = (
        changes
        .select(*SOURCE_COLUMNS, "_commit_version")
        .withColumnRenamed(
            "_commit_version",
            "_last_processed_version"
        )
    )

    target = DeltaTable.forPath(spark, TARGET_PATH)

    existing = target.toDF().select(
        "order_item_id",
        F.col("order_id").alias("_previous_order_id"),
        F.col("_last_processed_version").alias("_old_version"),
        "_last_order_processed_version"
    )

    changes = (
        changes
        .join(existing, "order_item_id", "left")
        .filter(
            F.col("_old_version").isNull() |
            (
                F.col("_last_processed_version") >
                F.col("_old_version")
            )
        )
        .withColumn(
            "_last_order_processed_version",
            F.when(
                F.col("order_id").eqNullSafe(
                    F.col("_previous_order_id")
                ),
                F.coalesce(
                    F.col("_last_order_processed_version"),
                    F.lit(-1).cast("long")
                )
            ).otherwise(F.lit(-1).cast("long"))
        )
        .drop("_old_version", "_previous_order_id")
    )

    if changes.isEmpty():
        return

    changes = enrich_items(spark, changes)

    (
        target.alias("t")
        .merge(
            changes.select(*FACT_COLUMNS).alias("s"),
            "t.order_item_id = s.order_item_id"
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

    print(f"Order item batch {batch_id} processed successfully")



def process_order_batch(batch_df, batch_id):

    if batch_df.isEmpty():
        return

    spark = batch_df.sparkSession

    changes = get_latest_changes(
        batch_df,
        "order_id"
    )

    if changes.isEmpty():
        return

    affected_orders = changes.select(
        "order_id",
        F.col("_commit_version").alias("_order_version")
    )

    target = DeltaTable.forPath(spark, TARGET_PATH)

    affected_items = (
        target.toDF()
        .join(affected_orders, "order_id", "inner")
        .filter(
            F.col("_last_order_processed_version").isNull() |
            (
                F.col("_order_version") >
                F.col("_last_order_processed_version")
            )
        )
        .select(
            *SOURCE_COLUMNS,
            "_last_processed_version",
            F.col("_order_version").alias(
                "_last_order_processed_version"
            )
        )
    )

    if affected_items.isEmpty():
        return

    affected_items = enrich_items(
        spark,
        affected_items
    )

    (
        target.alias("t")
        .merge(
            affected_items.select(*FACT_COLUMNS).alias("s"),
            "t.order_item_id = s.order_item_id"
        )
        .whenMatchedUpdateAll(
            condition="""
                s._last_processed_version =
                    t._last_processed_version
                AND s._last_order_processed_version >
                    COALESCE(t._last_order_processed_version, -1)
            """
        )
        .execute()
    )

    print(f"Parent order batch {batch_id} processed successfully")



def reconcile_unresolved_keys(spark):

    target = DeltaTable.forPath(spark, TARGET_PATH)

    unresolved = (
        target.toDF()
        .filter(
            (F.col("parent_order_status") == "MISSING") |
            (F.col("product_key") == "UNKNOWN") |
            (F.col("category_key") == "UNKNOWN") |
            (F.col("customer_key") == "UNKNOWN") |
            (F.col("address_key") == "UNKNOWN") |
            F.col("date_key").isNull()
        )
        .select(
            *SOURCE_COLUMNS,
            "_last_processed_version",
            "_last_order_processed_version"
        )
    )

    if unresolved.isEmpty():

        print("No unresolved order item references")
        return

    resolved = enrich_items(spark, unresolved)

    enrichment_columns = [
        column
        for column in ADDITIONAL_COLUMNS
        if not column.startswith("_last_")
    ]

    updates = {
        column: f"s.{column}"
        for column in enrichment_columns
    }

    change_condition = " OR ".join(
        f"NOT (t.{column} <=> s.{column})"
        for column in enrichment_columns
    )

    (
        target.alias("t")
        .merge(
            resolved.select(*FACT_COLUMNS).alias("s"),
            "t.order_item_id = s.order_item_id"
        )
        .whenMatchedUpdate(
            condition=f"""
                t._last_processed_version =
                    s._last_processed_version
                AND (
                    t._last_order_processed_version <=>
                    s._last_order_processed_version
                )
                AND ({change_condition})
            """,
            set=updates
        )
        .execute()
    )

    print("Order item reference reconciliation completed")




def build_fact_order_items(spark):

    initialize_fact(spark)

    # Stream 1: Silver order item changes.

    item_query = (
        spark.readStream
        .format("delta")
        .option("readChangeFeed", "true")
        .load(SOURCE_PATH)
        .writeStream
        .foreachBatch(process_item_batch)
        .option("checkpointLocation", ITEM_CHECKPOINT_PATH)
        .trigger(availableNow=True)
        .start()
    )

    item_query.awaitTermination()

    # Stream 2: Gold parent order changes.

    order_query = (
        spark.readStream
        .format("delta")
        .option("readChangeFeed", "true")
        .load(ORDERS_PATH)
        .writeStream
        .foreachBatch(process_order_batch)
        .option("checkpointLocation", ORDER_CHECKPOINT_PATH)
        .trigger(availableNow=True)
        .start()
    )

    order_query.awaitTermination()

    reconcile_unresolved_keys(spark)

    print("fact_order_items completed successfully")



