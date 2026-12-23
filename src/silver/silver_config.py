BRONZE_BASE_PATH = "s3://satya-ecommerc-db/bronze-layer"

SILVER_BASE_PATH = "s3://satya-ecommerc-db/silver-layer"

SILVER_METADATA_PATH = "s3://satya-ecommerc-db/silver-metadata"

SILVER_CHECKPOINT_PATH = f"{SILVER_METADATA_PATH}/checkpoints"

TABLE_CONFIG = {
    "customers": {
        "primary_key": "customer_id",
        "order_column": "updated_at"
    },
    "addresses": {
        "primary_key": "address_id",
        "order_column": "updated_at"
    },
    "categories": {
        "primary_key": "category_id",
        "order_column": "updated_at"
    },
    "products": {
        "primary_key": "product_id",
        "order_column": "updated_at"
    },
    "inventory": {
        "primary_key": "inventory_id",
        "order_column": "updated_at"
    },
    "orders": {
        "primary_key": "order_id",
        "order_column": "updated_at"
    },
    "order_items": {
        "primary_key": "order_item_id",
        "order_column": "updated_at"
    },
    "payments": {
        "primary_key": "payment_id",
        "order_column": "updated_at"
    },
    "product_price_history": {
        "primary_key": "price_history_id",
        "order_column": "created_at"
    },
    "payment_transactions": {
        "primary_key": "transaction_id",
        "order_column": "transaction_date"
    }
}