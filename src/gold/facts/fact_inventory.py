from delta.tables import DeltaTable
from pyspark.sql import functions as F

from gold_config import (
    SILVER_BASE_PATH,
    GOLD_BASE_PATH,
    CATALOG_NAME,
    SCHEMA_NAME
)

from utils.dimension_lookup import resolve_dimension_key


SOURCE_PATH = f"{SILVER_BASE_PATH}/inventory"
TARGET_PATH = f"{GOLD_BASE_PATH}/fact_inventory"

TABLE_NAME = f"{CATALOG_NAME}.{SCHEMA_NAME}.fact_inventory"

SOURCE_COLUMNS = [
    "inventory_id",
    "product_id",
    "available_quantity",
    "reserved_quantity",
    "updated_at",
    "is_deleted"
]

ADDITIONAL_COLUMNS = {
    "category_id": "integer",
    "product_key": "string",
    "category_key": "string",
    "date_key": "integer",
    "snapshot_date": "date",
    "snapshot_timestamp": "timestamp",
    "is_out_of_stock": "boolean",
    "product_key_status": "string",
    "category_key_status": "string"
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



def validate_inventory(inventory_df):

    invalid_records = inventory_df.filter(
        F.col("inventory_id").isNull() |
        F.col("product_id").isNull() |
        F.col("available_quantity").isNull() |
        F.col("reserved_quantity").isNull() |
        F.col("is_deleted").isNull() |
        (F.col("available_quantity") < 0) |
        (F.col("reserved_quantity") < 0)
    )

    if not invalid_records.isEmpty():

        raise ValueError(
            "Invalid inventory records detected"
        )

    duplicates = (
        inventory_df
        .groupBy("inventory_id")
        .count()
        .filter(F.col("count") > 1)
    )

    if not duplicates.isEmpty():

        raise ValueError(
            "Duplicate inventory_id detected"
        )


def add_snapshot_columns(spark, inventory_df):

    snapshot = spark.sql("""
        SELECT
            current_date() AS snapshot_date,
            current_timestamp() AS snapshot_timestamp
    """).first()

    inventory_df = (
        inventory_df
        .withColumn(
            "snapshot_date",
            F.lit(snapshot["snapshot_date"]).cast("date")
        )
        .withColumn(
            "snapshot_timestamp",
            F.lit(snapshot["snapshot_timestamp"]).cast("timestamp")
        )
        .withColumn(
            "date_key",
            F.date_format(
                "snapshot_date",
                "yyyyMMdd"
            ).cast("integer")
        )
        .withColumn(
            "is_out_of_stock",
            (~F.col("is_deleted")) &
            (F.col("available_quantity") == 0)
        )
    )

    dates_df = (
        spark.read
        .format("delta")
        .load(f"{GOLD_BASE_PATH}/dim_date")
        .select("date_key")
    )

    invalid_dates = inventory_df.join(
        dates_df,
        "date_key",
        "left_anti"
    )

    if not invalid_dates.isEmpty():

        raise ValueError(
            "Snapshot date does not exist in dim_date"
        )

    return inventory_df


def resolve_inventory_keys(spark, inventory_df):

    inventory_df = resolve_dimension_key(
        spark=spark,
        fact_df=inventory_df,
        fact_primary_key="inventory_id",
        fact_business_key="product_id",
        fact_timestamp="snapshot_timestamp",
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
        .select(
            "product_key",
            "category_id"
        )
    )

    inventory_df = inventory_df.join(
        products_df,
        "product_key",
        "left"
    )

    inventory_df = resolve_dimension_key(
        spark=spark,
        fact_df=inventory_df,
        fact_primary_key="inventory_id",
        fact_business_key="category_id",
        fact_timestamp="snapshot_timestamp",
        dimension_name="dim_category",
        dimension_business_key="category_id",
        dimension_surrogate_key="category_key",
        output_key="category_key",
        output_status="category_key_status"
    )

    return inventory_df


def build_fact_inventory(spark):

    initialize_fact(spark)

    inventory_df = (
        spark.read
        .format("delta")
        .load(SOURCE_PATH)
        .select(*SOURCE_COLUMNS)
    )

    if inventory_df.isEmpty():

        print("No inventory records available")
        return

    validate_inventory(inventory_df)

    inventory_df = add_snapshot_columns(
        spark,
        inventory_df
    )

    inventory_df = resolve_inventory_keys(
        spark,
        inventory_df
    )

    inventory_df = inventory_df.select(*FACT_COLUMNS)

    target = DeltaTable.forPath(spark, TARGET_PATH)

    (
        target.alias("t")
        .merge(
            inventory_df.alias("s"),
            """
                t.inventory_id = s.inventory_id
                AND t.date_key = s.date_key
            """
        )
        .whenMatchedUpdateAll(
            condition="""
                s.snapshot_timestamp >=
                t.snapshot_timestamp
            """
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

    print("fact_inventory completed successfully")


