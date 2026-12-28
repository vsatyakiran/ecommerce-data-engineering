from pyspark.sql import functions as F
from delta.tables import DeltaTable

from gold_config import (
    GOLD_BASE_PATH,
    CATALOG_NAME,
    SCHEMA_NAME
)


def build_dim_date(spark):

    target_path = f"{GOLD_BASE_PATH}/dim_date"

    if DeltaTable.isDeltaTable(spark, target_path):
        print("dim_date already exists. Skipping generation.")
        return

    df = spark.sql("""
        SELECT explode(
            sequence(
                DATE '2020-01-01',
                DATE '2035-12-31',
                INTERVAL 1 DAY
            )
        ) AS full_date
    """)

    df = df.select(
        F.date_format("full_date", "yyyyMMdd")
            .cast("int").alias("date_key"),

        F.col("full_date"),
        F.dayofmonth("full_date").alias("day"),
        F.date_format("full_date", "EEEE").alias("day_name"),
        F.dayofweek("full_date").alias("day_of_week"),
        F.weekofyear("full_date").alias("week_of_year"),
        F.month("full_date").alias("month"),
        F.date_format("full_date", "MMMM").alias("month_name"),
        F.quarter("full_date").alias("quarter"),
        F.year("full_date").alias("year"),

        F.dayofweek("full_date")
            .isin(1, 7).alias("is_weekend")
    )

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .save(target_path)
    )

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS
        {CATALOG_NAME}.{SCHEMA_NAME}.dim_date
        USING DELTA
        LOCATION '{target_path}'
    """)

    print("dim_date completed successfully")