import sys
import os
from importlib import import_module
from pyspark.sql import SparkSession

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

TASK_CONFIG = {
    "dim_date": (
        "dimensions.dim_date", "build_dim_date"
    ),
    "dim_customer": (
        "dimensions.dim_customer", "build_dim_customer"
    ),
    "dim_product": (
        "dimensions.dim_product", "build_dim_product"
    ),
    "dim_category": (
        "dimensions.dim_category", "build_dim_category"
    ),
    "dim_address": (
        "dimensions.dim_address", "build_dim_address"
    ),
    "dim_payment_method": (
        "dimensions.dim_payment_method",
        "build_dim_payment_method"
    ),
    "ensure_unknown_members": (
        "utils.unknown_members", "build_unknown_members"
    ),
    "fact_orders": (
        "facts.fact_orders", "build_fact_orders"
    ),
    "fact_order_items": (
        "facts.fact_order_items", "build_fact_order_items"
    ),
    "fact_payments": (
        "facts.fact_payments", "build_fact_payments"
    ),
    "fact_inventory": (
        "facts.fact_inventory", "build_fact_inventory"
    ),
    "fact_product_price_history": (
        "facts.fact_product_price_history",
        "build_fact_product_price_history"
    )
}


def main():

    if len(sys.argv) != 2:
        raise ValueError("Exactly one Gold task name is required")

    task_name = sys.argv[1]

    if task_name not in TASK_CONFIG:
        raise ValueError(f"Invalid Gold task: {task_name}")

    spark = SparkSession.builder.getOrCreate()

    module_name, function_name = TASK_CONFIG[task_name]

    module = import_module(module_name)
    build_function = getattr(module, function_name)

    print(f"Starting Gold task: {task_name}")

    build_function(spark)

    print(f"Completed Gold task: {task_name}")


if __name__ == "__main__":
    main()