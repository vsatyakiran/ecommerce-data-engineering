from pyspark.sql import functions as F
from pyspark.sql.window import Window

from gold_config import GOLD_BASE_PATH


UNKNOWN_KEY = "UNKNOWN"


def resolve_dimension_key(
    spark,
    fact_df,
    fact_primary_key,
    fact_business_key,
    fact_timestamp,
    dimension_name,
    dimension_business_key,
    dimension_surrogate_key,
    output_key,
    output_status
):

    dimension_df = (
        spark.read
        .format("delta")
        .load(f"{GOLD_BASE_PATH}/{dimension_name}")
        .filter(F.col(dimension_business_key).isNotNull())
        .select(
            F.col(dimension_business_key).alias("_dim_id"),
            F.col(dimension_surrogate_key).alias("_dim_key"),
            F.col("effective_from").alias("_dim_from"),
            F.col("effective_to").alias("_dim_to")
        )
    )

    # Identify the earliest available dimension version.

    earliest_window = (
        Window
        .partitionBy("_dim_id")
        .orderBy("_dim_from", "_dim_key")
    )

    earliest_df = (
        dimension_df
        .withColumn(
            "_row_num",
            F.row_number().over(earliest_window)
        )
        .filter(F.col("_row_num") == 1)
        .select(
            F.col("_dim_id").alias("_earliest_id"),
            F.col("_dim_key").alias("_earliest_key"),
            F.col("_dim_from").alias("_earliest_from")
        )
    )

    # Resolve the historical dimension version.

    joined = (
        fact_df.alias("f")
        .join(
            dimension_df.alias("d"),
            (
                F.col(f"f.{fact_business_key}") ==
                F.col("d._dim_id")
            ) &
            (
                F.col(f"f.{fact_timestamp}") >=
                F.col("d._dim_from")
            ) &
            (
                F.col("d._dim_to").isNull() |
                (
                    F.col(f"f.{fact_timestamp}") <
                    F.col("d._dim_to")
                )
            ),
            "left"
        )
        .select("f.*", "d._dim_key")
    )

    # Reject overlapping SCD versions.

    duplicates = (
        joined
        .groupBy(fact_primary_key)
        .count()
        .filter(F.col("count") > 1)
    )

    if not duplicates.isEmpty():

        raise ValueError(
            f"Multiple matches or duplicate fact records "
            f"while resolving {dimension_name}"
        )

    # Attach earliest available version for fallback.

    joined = joined.join(
        earliest_df,
        F.col(fact_business_key) == F.col("_earliest_id"),
        "left"
    )

    fallback_condition = (
        F.col("_earliest_key").isNotNull() &
        (
            F.col(fact_timestamp) <
            F.col("_earliest_from")
        )
    )

    # Assign surrogate key and lookup status.

    result = (
        joined
        .withColumn(
            output_key,
            F.when(
                F.col("_dim_key").isNotNull(),
                F.col("_dim_key")
            ).when(
                fallback_condition,
                F.col("_earliest_key")
            ).otherwise(F.lit(UNKNOWN_KEY))
        )
        .withColumn(
            output_status,
            F.when(
                F.col("_dim_key").isNotNull(),
                F.lit("MATCHED")
            ).when(
                F.col(fact_timestamp).isNull(),
                F.lit("INVALID_TIMESTAMP")
            ).when(
                fallback_condition,
                F.lit("EARLIEST_FALLBACK")
            ).when(
                F.col("_earliest_key").isNotNull(),
                F.lit("VALIDITY_GAP")
            ).otherwise(F.lit("UNKNOWN"))
        )
        .drop(
            "_dim_key",
            "_earliest_id",
            "_earliest_key",
            "_earliest_from"
        )
    )

    return result