from delta.tables import DeltaTable
from pyspark.sql import functions as F

from gold_config import (
    SILVER_BASE_PATH,
    GOLD_BASE_PATH,
    GOLD_CHECKPOINT_PATH,
    CATALOG_NAME,
    SCHEMA_NAME
)


SOURCE_PATH = f"{SILVER_BASE_PATH}/customers"
TARGET_PATH = f"{GOLD_BASE_PATH}/dim_customer"
CHECKPOINT_PATH = f"{GOLD_CHECKPOINT_PATH}/dim_customer"

TABLE_NAME = f"{CATALOG_NAME}.{SCHEMA_NAME}.dim_customer"


TYPE_1_COLUMNS = [
    "first_name",
    "last_name",
    "email",
    "phone",
    "date_of_birth",
    "gender"
]

TYPE_2_COLUMNS = [
    "customer_status",
    "is_deleted"
]

CUSTOMER_COLUMNS = [
    "customer_id",
    *TYPE_1_COLUMNS,
    *TYPE_2_COLUMNS,
    "created_at",
    "updated_at"
]


def add_attribute_hash(df):

    return df.withColumn(
        "attribute_hash",
        F.sha2(
            F.to_json(
                F.struct(*TYPE_2_COLUMNS),
                {"ignoreNullFields": "false"}
            ),
            256
        )
    )


def initialize_dimension(spark):

    if not DeltaTable.isDeltaTable(spark, TARGET_PATH):

        df = (
            spark.read.format("delta")
            .load(SOURCE_PATH)
            .select(*CUSTOMER_COLUMNS)
            .limit(0)
        )

        df = (
            add_attribute_hash(df)
            .withColumn(
                "customer_key",
                F.lit(None).cast("string")
            )
            .withColumn(
                "effective_from",
                F.lit(None).cast("timestamp")
            )
            .withColumn(
                "effective_to",
                F.lit(None).cast("timestamp")
            )
            .withColumn("is_current", F.lit(True))
            .withColumn(
                "_last_processed_version",
                F.lit(None).cast("long")
            )
        )

        (
            df.write.format("delta")
            .mode("append")
            .save(TARGET_PATH)
        )

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {TABLE_NAME}
        USING DELTA
        LOCATION '{TARGET_PATH}'
    """)


def process_version(spark, source_df):

    target = DeltaTable.forPath(spark, TARGET_PATH)

    source_df = add_attribute_hash(source_df)

    current_df = (
        target.toDF()
        .filter(F.col("is_current") == True)
        .select(
            "customer_id",
            F.col("attribute_hash").alias("_target_hash"),
            F.col("_last_processed_version").alias(
                "_target_version"
            ),
            F.col("created_at").alias("_original_created_at")
        )
    )

    changes = (
        source_df.join(
            current_df,
            "customer_id",
            "left"
        )
        .filter(
            F.col("_target_version").isNull()
            | (
                F.col("_commit_version")
                > F.col("_target_version")
            )
        )
        .withColumn(
            "_is_new",
            F.col("_target_version").isNull()
        )
        .withColumn(
            "_type2_changed",
            ~F.col("attribute_hash").eqNullSafe(
                F.col("_target_hash")
            )
        )
        .withColumn(
            "created_at",
            F.when(
                F.col("_is_new"),
                F.col("created_at")
            ).otherwise(F.col("_original_created_at"))
        )
        .withColumn(
            "customer_key",
            F.sha2(
                F.concat_ws(
                    "|",
                    F.col("customer_id").cast("string"),
                    F.col("_commit_version").cast("string")
                ),
                256
            )
        )
    )

    # Update existing customer versions
    updates = (
        changes.filter(~F.col("_is_new"))
        .withColumn("_action", F.lit("update"))
    )

    # Insert new customers or new SCD Type 2 versions
    inserts = (
        changes.filter(
            F.col("_is_new") | F.col("_type2_changed")
        )
        .withColumn("_action", F.lit("insert"))
    )

    staged_df = updates.unionByName(inserts)

    update_mapping = {
        column: f"source.{column}"
        for column in TYPE_1_COLUMNS
    }

    update_mapping.update({

        "is_current": """
            CASE
                WHEN target.is_current
                     AND source._type2_changed
                THEN false
                ELSE target.is_current
            END
        """,

        "effective_to": """
            CASE
                WHEN target.is_current
                     AND source._type2_changed
                THEN source._commit_timestamp
                ELSE target.effective_to
            END
        """,

        "_last_processed_version": """
            CASE
                WHEN target.is_current
                THEN source._commit_version
                ELSE target._last_processed_version
            END
        """,

        "updated_at": """
            CASE
                WHEN target.is_current
                     AND NOT source._type2_changed
                THEN source.updated_at
                ELSE target.updated_at
            END
        """
    })

    insert_mapping = {
        column: f"source.{column}"
        for column in CUSTOMER_COLUMNS
    }

    insert_mapping.update({
        "customer_key": "source.customer_key",
        "attribute_hash": "source.attribute_hash",
        "effective_from": "source._commit_timestamp",
        "effective_to": "CAST(NULL AS TIMESTAMP)",
        "is_current": "true",
        "_last_processed_version": "source._commit_version"
    })

    (
        target.alias("target")
        .merge(
            staged_df.alias("source"),
            """
            (
                source._action = 'update'
                AND target.customer_id = source.customer_id
            )
            OR
            (
                source._action = 'insert'
                AND target.customer_key = source.customer_key
            )
            """
        )
        .whenMatchedUpdate(
            condition="source._action = 'update'",
            set=update_mapping
        )
        .whenNotMatchedInsert(
            condition="source._action = 'insert'",
            values=insert_mapping
        )
        .execute()
    )


def process_batch(batch_df, batch_id):

    if batch_df.isEmpty():
        return

    spark = batch_df.sparkSession

    if not batch_df.filter(
        F.col("_change_type") == "delete"
    ).isEmpty():
        raise ValueError(
            "Unexpected physical delete in Silver customers"
        )

    batch_df = batch_df.filter(
        F.col("_change_type").isin(
            "insert",
            "update_postimage"
        )
    )

    if not batch_df.filter(
        F.col("customer_id").isNull()
    ).isEmpty():
        raise ValueError("Null customer_id detected")

    versions = (
        batch_df.select("_commit_version")
        .distinct()
        .orderBy("_commit_version")
        .collect()
    )

    for row in versions:

        version = row["_commit_version"]

        version_df = batch_df.filter(
            F.col("_commit_version") == version
        )

        duplicates = (
            version_df.groupBy("customer_id")
            .count()
            .filter(F.col("count") > 1)
        )

        if not duplicates.isEmpty():
            raise ValueError(
                f"Duplicate customer records in version {version}"
            )

        process_version(spark, version_df)

    print(f"dim_customer batch {batch_id} completed")


def build_dim_customer(spark):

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

    print("dim_customer completed successfully")