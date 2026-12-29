from delta.tables import DeltaTable
from pyspark.sql import functions as F

from gold_config import (
    SILVER_BASE_PATH,
    GOLD_BASE_PATH,
    GOLD_CHECKPOINT_PATH,
    CATALOG_NAME,
    SCHEMA_NAME
)


# --------------------------------------------------
# Configuration
# --------------------------------------------------

SOURCE_PATH = f"{SILVER_BASE_PATH}/addresses"
TARGET_PATH = f"{GOLD_BASE_PATH}/dim_address"
CHECKPOINT_PATH = f"{GOLD_CHECKPOINT_PATH}/dim_address"

TABLE_NAME = f"{CATALOG_NAME}.{SCHEMA_NAME}.dim_address"

PRIMARY_KEY = "address_id"

TYPE_1_COLUMNS = [
    "is_default"
]

TYPE_2_COLUMNS = [
    "customer_id",
    "address_type",
    "address_line",
    "city",
    "state",
    "postal_code",
    "country",
    "is_deleted"
]

SOURCE_COLUMNS = [
    PRIMARY_KEY,
    *TYPE_1_COLUMNS,
    *TYPE_2_COLUMNS,
    "created_at",
    "updated_at"
]


# --------------------------------------------------
# Initialize dimension
# --------------------------------------------------

def initialize_dimension(spark):

    if not DeltaTable.isDeltaTable(spark, TARGET_PATH):

        empty_df = (
            spark.read
            .format("delta")
            .load(SOURCE_PATH)
            .select(*SOURCE_COLUMNS)
            .limit(0)
            .withColumn("address_key", F.lit(None).cast("string"))
            .withColumn("effective_from", F.lit(None).cast("timestamp"))
            .withColumn("effective_to", F.lit(None).cast("timestamp"))
            .withColumn("is_current", F.lit(None).cast("boolean"))
            .withColumn("_type2_hash", F.lit(None).cast("string"))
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


# --------------------------------------------------
# Process individual Delta commit
# --------------------------------------------------

def process_version(spark, changes, commit_version):

    target = DeltaTable.forPath(spark, TARGET_PATH)

    current_records = (
        target.toDF()
        .filter(F.col("is_current") == True)
        .select(
            PRIMARY_KEY,
            F.col("_type2_hash").alias("_target_hash"),
            F.col("_last_processed_version").alias("_target_version"),
            F.col("created_at").alias("_original_created_at")
        )
    )

    source = (
        changes
        .select(*SOURCE_COLUMNS, "_commit_timestamp")
        .withColumn(
            "_type2_hash",
            F.sha2(
                F.to_json(
                    F.struct(*TYPE_2_COLUMNS),
                    {"ignoreNullFields": "false"}
                ),
                256
            )
        )
        .join(current_records, PRIMARY_KEY, "left")
        .filter(
            F.col("_target_version").isNull() |
            (F.lit(commit_version) > F.col("_target_version"))
        )
        .withColumn(
            "_is_new",
            F.col("_target_version").isNull()
        )
        .withColumn(
            "_type2_changed",
            ~F.col("_type2_hash").eqNullSafe(F.col("_target_hash"))
        )
        .withColumn(
            "created_at",
            F.when(
                F.col("_is_new"),
                F.col("created_at")
            ).otherwise(F.col("_original_created_at"))
        )
        .withColumn(
            "address_key",
            F.sha2(
                F.concat_ws(
                    "|",
                    F.col(PRIMARY_KEY).cast("string"),
                    F.lit(commit_version).cast("string")
                ),
                256
            )
        )
        .withColumn(
            "effective_from",
            F.col("_commit_timestamp")
        )
        .withColumn(
            "_last_processed_version",
            F.lit(commit_version).cast("long")
        )
    )

    # Existing addresses

    update_rows = (
        source
        .filter(~F.col("_is_new"))
        .withColumn("_action", F.lit("UPDATE"))
    )

    # New addresses or Type 2 changes

    insert_rows = (
        source
        .filter(
            F.col("_is_new") |
            F.col("_type2_changed")
        )
        .withColumn("_action", F.lit("INSERT"))
    )

    staged = update_rows.unionByName(insert_rows)

    type1_updates = {
        column: f"s.{column}"
        for column in TYPE_1_COLUMNS
    }

    insert_values = {
        column: f"s.{column}"
        for column in SOURCE_COLUMNS
    }

    insert_values.update({
        "address_key": "s.address_key",
        "effective_from": "s.effective_from",
        "effective_to": "CAST(NULL AS TIMESTAMP)",
        "is_current": "true",
        "_type2_hash": "s._type2_hash",
        "_last_processed_version": "s._last_processed_version"
    })

    # Atomic SCD MERGE

    (
        target.alias("t")
        .merge(
            staged.alias("s"),
            """
            t.address_id = s.address_id
            AND s._action = 'UPDATE'
            """
        )

        # Expire current record on Type 2 change

        .whenMatchedUpdate(
            condition="""
                t.is_current = true
                AND s._type2_changed = true
            """,
            set={
                **type1_updates,
                "is_current": "false",
                "effective_to": "s.effective_from",
                "_last_processed_version": "s._last_processed_version"
            }
        )

        # Update current record without creating history

        .whenMatchedUpdate(
            condition="t.is_current = true",
            set={
                **type1_updates,
                "updated_at": "s.updated_at",
                "_last_processed_version": "s._last_processed_version"
            }
        )

        # Apply Type 1 changes to historical records

        .whenMatchedUpdate(
            condition="t.is_current = false",
            set=type1_updates
        )

        # Insert new addresses or new Type 2 versions

        .whenNotMatchedInsert(
            condition="s._action = 'INSERT'",
            values=insert_values
        )
        .execute()
    )


# --------------------------------------------------
# Process micro-batch
# --------------------------------------------------

def process_batch(batch_df, batch_id):

    if batch_df.isEmpty():
        return

    # Reject unexpected physical deletes

    if not batch_df.filter(
        F.col("_change_type") == "delete"
    ).isEmpty():

        raise ValueError(
            "Unexpected physical delete in Silver addresses"
        )

    changes = batch_df.filter(
        F.col("_change_type").isin(
            "insert",
            "update_postimage"
        )
    )

    if changes.isEmpty():
        return

    # Validate primary key

    if not changes.filter(
        F.col(PRIMARY_KEY).isNull()
    ).isEmpty():

        raise ValueError("Null address_id detected")

    # Validate uniqueness within each commit

    duplicates = (
        changes
        .groupBy(PRIMARY_KEY, "_commit_version")
        .count()
        .filter(F.col("count") > 1)
    )

    if not duplicates.isEmpty():

        raise ValueError(
            "Duplicate address_id within a Delta commit"
        )

    # Process commits sequentially

    versions = (
        changes
        .select("_commit_version")
        .distinct()
        .orderBy("_commit_version")
        .collect()
    )

    for row in versions:

        commit_version = row["_commit_version"]

        version_changes = changes.filter(
            F.col("_commit_version") == commit_version
        )

        process_version(
            batch_df.sparkSession,
            version_changes,
            commit_version
        )


# --------------------------------------------------
# Build dimension
# --------------------------------------------------

def build_dim_address(spark):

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

    print("dim_address completed successfully")