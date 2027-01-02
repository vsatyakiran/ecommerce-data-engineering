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


TRANSACTIONS_PATH = f"{SILVER_BASE_PATH}/payment_transactions"
PAYMENTS_PATH = f"{SILVER_BASE_PATH}/payments"
ORDERS_PATH = f"{GOLD_BASE_PATH}/fact_orders"

TARGET_PATH = f"{GOLD_BASE_PATH}/fact_payments"

CHECKPOINT_PATH = f"{GOLD_CHECKPOINT_PATH}/fact_payments"

TRANSACTION_CHECKPOINT = f"{CHECKPOINT_PATH}/transactions"
PAYMENT_CHECKPOINT = f"{CHECKPOINT_PATH}/payments"
ORDER_CHECKPOINT = f"{CHECKPOINT_PATH}/orders"

TABLE_NAME = f"{CATALOG_NAME}.{SCHEMA_NAME}.fact_payments"

PRIMARY_KEY = "transaction_id"

SOURCE_COLUMNS = [
    "transaction_id",
    "payment_id",
    "transaction_reference",
    "transaction_type",
    "transaction_status",
    "amount",
    "transaction_date",
    "gateway_response",
    "is_deleted"
]

TRANSACTION_COLUMNS = [
    "transaction_amount" if column == "amount" else column
    for column in SOURCE_COLUMNS
]

ADDITIONAL_COLUMNS = {
    "order_id": "long",
    "customer_key": "string",
    "payment_method_key": "string",
    "date_key": "integer",
    "payment_method": "string",
    "payment_status": "string",
    "currency": "string",
    "is_payment_deleted": "boolean",
    "is_order_deleted": "boolean",
    "customer_key_status": "string",
    "payment_method_key_status": "string",
    "date_key_status": "string",
    "parent_payment_status": "string",
    "parent_order_status": "string",
    "_last_processed_version": "long",
    "_last_payment_processed_version": "long",
    "_last_order_processed_version": "long"
}

FACT_COLUMNS = [
    *TRANSACTION_COLUMNS,
    *ADDITIONAL_COLUMNS.keys()
]


def initialize_fact(spark):

    if not DeltaTable.isDeltaTable(spark, TARGET_PATH):

        empty_df = (
            spark.read
            .format("delta")
            .load(TRANSACTIONS_PATH)
            .select(*SOURCE_COLUMNS)
            .withColumnRenamed(
                "amount",
                "transaction_amount"
            )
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


def attach_payment(spark, transactions_df):

    payments_df = (
        spark.read
        .format("delta")
        .load(PAYMENTS_PATH)
        .select(
            "payment_id",
            "order_id",
            "payment_method",
            "payment_status",
            F.col("is_deleted").alias("is_payment_deleted"),
            F.lit(True).alias("_payment_exists")
        )
    )

    return (
        transactions_df
        .join(payments_df, "payment_id", "left")
        .withColumn(
            "parent_payment_status",
            F.when(
                F.col("_payment_exists").isNull(),
                F.lit("MISSING")
            ).otherwise(F.lit("MATCHED"))
        )
        .drop("_payment_exists")
    )


def attach_order(spark, transactions_df):

    orders_df = (
        spark.read
        .format("delta")
        .load(ORDERS_PATH)
        .select(
            "order_id",
            "customer_key",
            "customer_key_status",
            "currency",
            F.col("is_deleted").alias("is_order_deleted"),
            F.lit(True).alias("_order_exists")
        )
    )

    return (
        transactions_df
        .join(orders_df, "order_id", "left")
        .withColumn(
            "parent_order_status",
            F.when(
                F.col("_order_exists").isNull(),
                F.lit("MISSING")
            ).otherwise(F.lit("MATCHED"))
        )
        .withColumn(
            "customer_key",
            F.coalesce(
                F.col("customer_key"),
                F.lit("UNKNOWN")
            )
        )
        .withColumn(
            "customer_key_status",
            F.coalesce(
                F.col("customer_key_status"),
                F.lit("UNKNOWN")
            )
        )
        .drop("_order_exists")
    )


def resolve_payment_method(spark, transactions_df):

    methods_df = (
        spark.read
        .format("delta")
        .load(f"{GOLD_BASE_PATH}/dim_payment_method")
        .select(
            F.col("payment_method").alias("_dim_method"),
            F.col("payment_method_key").alias("_dim_method_key")
        )
    )

    normalized_method = F.upper(
        F.trim(F.col("payment_method"))
    )

    transactions_df = transactions_df.withColumn(
        "payment_method",
        F.when(
            normalized_method.isNull() |
            (normalized_method == ""),
            F.lit("UNKNOWN")
        ).otherwise(normalized_method)
    )

    unknown_key = F.sha2(F.lit("UNKNOWN"), 256)

    return (
        transactions_df
        .join(
            methods_df,
            F.col("payment_method") == F.col("_dim_method"),
            "left"
        )
        .withColumn(
            "payment_method_key",
            F.coalesce(
                F.col("_dim_method_key"),
                unknown_key
            )
        )
        .withColumn(
            "payment_method_key_status",
            F.when(
                (F.col("payment_method") == "UNKNOWN") |
                F.col("_dim_method_key").isNull(),
                F.lit("UNKNOWN")
            ).otherwise(F.lit("MATCHED"))
        )
        .drop("_dim_method", "_dim_method_key")
    )


def resolve_date(spark, transactions_df):

    dates_df = (
        spark.read
        .format("delta")
        .load(f"{GOLD_BASE_PATH}/dim_date")
        .select(
            F.col("date_key").alias("_valid_date_key")
        )
    )

    return (
        transactions_df
        .withColumn(
            "date_key",
            F.date_format(
                "transaction_date",
                "yyyyMMdd"
            ).cast("integer")
        )
        .join(
            dates_df,
            F.col("date_key") == F.col("_valid_date_key"),
            "left"
        )
        .withColumn(
            "date_key_status",
            F.when(
                F.col("transaction_date").isNull(),
                F.lit("INVALID_TIMESTAMP")
            ).when(
                F.col("_valid_date_key").isNull(),
                F.lit("OUT_OF_RANGE")
            ).otherwise(F.lit("MATCHED"))
        )
        .withColumn(
            "date_key",
            F.col("_valid_date_key")
        )
        .drop("_valid_date_key")
    )



def enrich_transactions(spark, transactions_df):

    transactions_df = attach_payment(
        spark, transactions_df
    )

    transactions_df = attach_order(
        spark, transactions_df
    )

    transactions_df = resolve_payment_method(
        spark, transactions_df
    )

    transactions_df = resolve_date(
        spark, transactions_df
    )

    return transactions_df


def get_latest_changes(batch_df, primary_key):

    if not batch_df.filter(
        F.col("_change_type") == "delete"
    ).isEmpty():

        raise ValueError(
            f"Unexpected physical delete for {primary_key}"
        )

    changes = batch_df.filter(
        F.col("_change_type").isin(
            "insert", "update_postimage"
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

def process_transaction_batch(batch_df, batch_id):

    if batch_df.isEmpty():
        return

    spark = batch_df.sparkSession

    changes = get_latest_changes(
        batch_df,
        "transaction_id"
    )

    if changes.isEmpty():
        return

    changes = (
        changes
        .select(*SOURCE_COLUMNS, "_commit_version")
        .withColumnRenamed("amount", "transaction_amount")
        .withColumnRenamed(
            "_commit_version",
            "_last_processed_version"
        )
    )

    target = DeltaTable.forPath(spark, TARGET_PATH)

    existing = target.toDF().select(
        "transaction_id",
        F.col("payment_id").alias("_old_payment_id"),
        F.col("order_id").alias("_old_order_id"),
        F.col("_last_processed_version").alias("_old_version"),
        "_last_payment_processed_version",
        "_last_order_processed_version"
    )

    changes = (
        changes
        .join(existing, "transaction_id", "left")
        .filter(
            F.col("_old_version").isNull() |
            (
                F.col("_last_processed_version") >
                F.col("_old_version")
            )
        )
    )

    if changes.isEmpty():
        return

    changes = enrich_transactions(spark, changes)

    same_payment = F.col("payment_id").eqNullSafe(
        F.col("_old_payment_id")
    )

    same_order = F.col("order_id").eqNullSafe(
        F.col("_old_order_id")
    )

    changes = (
        changes
        .withColumn(
            "_last_payment_processed_version",
            F.when(
                same_payment,
                F.coalesce(
                    F.col("_last_payment_processed_version"),
                    F.lit(-1)
                )
            ).otherwise(F.lit(-1)).cast("long")
        )
        .withColumn(
            "_last_order_processed_version",
            F.when(
                same_payment & same_order,
                F.coalesce(
                    F.col("_last_order_processed_version"),
                    F.lit(-1)
                )
            ).otherwise(F.lit(-1)).cast("long")
        )
        .select(*FACT_COLUMNS)
    )

    (
        target.alias("t")
        .merge(
            changes.alias("s"),
            "t.transaction_id = s.transaction_id"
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

    print(
        f"Payment transaction batch {batch_id} "
        "processed successfully"
    )


def process_parent_batch(
    batch_df,
    batch_id,
    parent_key,
    version_column
):

    if batch_df.isEmpty():
        return

    spark = batch_df.sparkSession

    changes = get_latest_changes(
        batch_df,
        parent_key
    )

    if changes.isEmpty():
        return

    affected_parents = changes.select(
        parent_key,
        F.col("_commit_version").alias("_parent_version")
    )

    target = DeltaTable.forPath(spark, TARGET_PATH)

    version_columns = [
        "_last_processed_version",
        "_last_payment_processed_version",
        "_last_order_processed_version"
    ]

    affected_transactions = (
        target.toDF()
        .join(affected_parents, parent_key, "inner")
        .filter(
            F.col("_parent_version") >
            F.coalesce(
                F.col(version_column),
                F.lit(-1)
            )
        )
        .select(
            *TRANSACTION_COLUMNS,
            *version_columns,
            F.col("order_id").alias("_old_order_id"),
            "_parent_version"
        )
    )

    if affected_transactions.isEmpty():
        return

    enriched = enrich_transactions(
        spark,
        affected_transactions
    )

    # Reset order version tracking if the payment
    # becomes associated with a different order.

    if parent_key == "payment_id":

        enriched = enriched.withColumn(
            "_last_order_processed_version",
            F.when(
                F.col("order_id").eqNullSafe(
                    F.col("_old_order_id")
                ),
                F.col("_last_order_processed_version")
            ).otherwise(F.lit(-1).cast("long"))
        )

    enriched = (
        enriched
        .withColumn(
            version_column,
            F.col("_parent_version")
        )
        .select(*FACT_COLUMNS)
    )

    (
        target.alias("t")
        .merge(
            enriched.alias("s"),
            "t.transaction_id = s.transaction_id"
        )
        .whenMatchedUpdateAll(
            condition=f"""
                s._last_processed_version =
                    t._last_processed_version
                AND s.{version_column} >
                    COALESCE(t.{version_column}, -1)
            """
        )
        .execute()
    )

    print(
        f"Parent {parent_key} batch {batch_id} "
        "processed successfully"
    )

def process_payment_batch(batch_df, batch_id):

    process_parent_batch(
        batch_df,
        batch_id,
        parent_key="payment_id",
        version_column="_last_payment_processed_version"
    )


def process_order_batch(batch_df, batch_id):

    process_parent_batch(
        batch_df,
        batch_id,
        parent_key="order_id",
        version_column="_last_order_processed_version"
    )


def reconcile_unresolved_keys(spark):

    target = DeltaTable.forPath(spark, TARGET_PATH)

    version_columns = [
        "_last_processed_version",
        "_last_payment_processed_version",
        "_last_order_processed_version"
    ]

    unresolved = (
        target.toDF()
        .filter(
            (F.col("parent_payment_status") == "MISSING") |
            (F.col("parent_order_status") == "MISSING") |
            (F.col("customer_key") == "UNKNOWN") |
            (F.col("payment_method_key_status") == "UNKNOWN") |
            F.col("date_key").isNull()
        )
        .select(
            *TRANSACTION_COLUMNS,
            *version_columns,
            F.col("order_id").alias("_old_order_id")
        )
    )

    if unresolved.isEmpty():

        print("No unresolved payment references")
        return

    resolved = enrich_transactions(spark, unresolved)

    resolved = resolved.withColumn(
        "_last_order_processed_version",
        F.when(
            F.col("order_id").eqNullSafe(
                F.col("_old_order_id")
            ),
            F.col("_last_order_processed_version")
        ).otherwise(F.lit(-1).cast("long"))
    )

    enrichment_columns = [
        column
        for column in ADDITIONAL_COLUMNS
        if not column.startswith("_last_")
    ]

    update_columns = [
        *enrichment_columns,
        "_last_order_processed_version"
    ]

    updates = {
        column: f"s.{column}"
        for column in update_columns
    }

    change_condition = " OR ".join(
        f"NOT (t.{column} <=> s.{column})"
        for column in update_columns
    )

    (
        target.alias("t")
        .merge(
            resolved.select(*FACT_COLUMNS).alias("s"),
            "t.transaction_id = s.transaction_id"
        )
        .whenMatchedUpdate(
            condition=f"""
                t._last_processed_version =
                    s._last_processed_version
                AND ({change_condition})
            """,
            set=updates
        )
        .execute()
    )

    print("Payment reference reconciliation completed")



def run_cdf_stream(
    spark,
    source_path,
    checkpoint_path,
    process_function
):

    query = (
        spark.readStream
        .format("delta")
        .option("readChangeFeed", "true")
        .load(source_path)
        .writeStream
        .foreachBatch(process_function)
        .option("checkpointLocation", checkpoint_path)
        .trigger(availableNow=True)
        .start()
    )

    query.awaitTermination()



def build_fact_payments(spark):

    initialize_fact(spark)

    run_cdf_stream(
        spark,
        TRANSACTIONS_PATH,
        TRANSACTION_CHECKPOINT,
        process_transaction_batch
    )

    run_cdf_stream(
        spark,
        PAYMENTS_PATH,
        PAYMENT_CHECKPOINT,
        process_payment_batch
    )

    run_cdf_stream(
        spark,
        ORDERS_PATH,
        ORDER_CHECKPOINT,
        process_order_batch
    )

    reconcile_unresolved_keys(spark)

    print("fact_payments completed successfully")




