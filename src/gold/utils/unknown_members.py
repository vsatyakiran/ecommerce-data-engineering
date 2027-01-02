from delta.tables import DeltaTable
from pyspark.sql import functions as F

from gold_config import GOLD_BASE_PATH


UNKNOWN_KEY = "UNKNOWN"


def ensure_unknown_member(spark, dimension_name, key_column):

    target_path = f"{GOLD_BASE_PATH}/{dimension_name}"

    target = DeltaTable.forPath(spark, target_path)

    schema = target.toDF().schema

    defaults = {
        key_column: F.lit(UNKNOWN_KEY),
        "is_current": F.lit(True),
        "is_deleted": F.lit(False),
        "effective_from": F.lit("1900-01-01").cast("timestamp"),
        "_last_processed_version": F.lit(-1)
    }

    unknown_df = spark.range(1).select(*[
        defaults.get(field.name, F.lit(None))
        .cast(field.dataType)
        .alias(field.name)
        for field in schema.fields
    ])

    (
        target.alias("t")
        .merge(
            unknown_df.alias("s"),
            f"t.{key_column} = s.{key_column}"
        )
        .whenNotMatchedInsertAll()
        .execute()
    )


def build_unknown_members(spark):

    ensure_unknown_member(
        spark, "dim_customer", "customer_key"
    )

    ensure_unknown_member(
        spark, "dim_address", "address_key"
    )
    ensure_unknown_member(spark, "dim_product", "product_key")
    ensure_unknown_member(spark, "dim_category", "category_key")
    print("Unknown dimension members ensured successfully")