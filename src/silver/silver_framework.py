
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from silver_config import (
    BRONZE_BASE_PATH,
    SILVER_BASE_PATH,
    SILVER_CHECKPOINT_PATH
)


def process_batch(spark, batch_df, batch_id, table_name, config):

    primary_key = config["primary_key"]
    order_column = config["order_column"]

    if batch_df.isEmpty():
        return

    silver_path = f"{SILVER_BASE_PATH}/{table_name}"

    window = (
        Window
        .partitionBy(primary_key)
        .orderBy(F.col(order_column).desc())
    )

    batch_df = (
        batch_df
        .withColumn("_row_num", F.row_number().over(window))
        .filter(F.col("_row_num") == 1)
        .drop("_row_num")
    )

    # batch_df = (
    #     batch_df
    #     .withColumn(
    #         "is_deleted",
    #         F.when(
    #             F.upper(F.col("Op")) == "D",
    #             F.lit(True)
    #         ).otherwise(F.lit(False))
    #     )
    #     .drop("Op")
    # )

    if "Op" in batch_df.columns:
        batch_df = batch_df.withColumn(
            "is_deleted",
            F.when(
                F.upper(F.col("Op")) == "D",
                F.lit(True)
            ).otherwise(F.lit(False))
        ).drop("Op")
    else:
        batch_df = batch_df.withColumn(
            "is_deleted",
            F.lit(False)
        )

    silver_table = DeltaTable.forPath(spark, silver_path)

    (
        silver_table.alias("target")
        .merge(
            batch_df.alias("source"),
            f"target.{primary_key} = source.{primary_key}"
        )
        .whenMatchedUpdateAll(
            condition=f"source.{order_column} > target.{order_column}"
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

    print(f"Processed {table_name}, batch: {batch_id}")


def ingest_table(spark, table_name, config):

    print(f"Starting Silver ingestion: {table_name}")

    bronze_path = f"{BRONZE_BASE_PATH}/{table_name}"
    silver_checkpoint = f"{SILVER_CHECKPOINT_PATH}/{table_name}"

    source_df = (
        spark.readStream
        .format("delta")
        .load(bronze_path)
    )

    query = (
        source_df.writeStream
        .foreachBatch(
            lambda batch_df, batch_id:
            process_batch(
                spark,
                batch_df,
                batch_id,
                table_name,
                config
            )
        )
        .option("checkpointLocation", silver_checkpoint)
        .trigger(availableNow=True)
        .start()
    )

    return query
