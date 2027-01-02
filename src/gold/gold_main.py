import sys
import os

sys.path.insert(0, os.path.abspath("."))

from dimensions.dim_date import build_dim_date
from dimensions.dim_customer import build_dim_customer
from dimensions.dim_product import build_dim_product
from dimensions.dim_category import build_dim_category
from dimensions.dim_address import build_dim_address
from dimensions.dim_payment_method import build_dim_payment_method


from utils.unknown_members import build_unknown_members


from facts.fact_orders import build_fact_orders
from facts.fact_order_items import build_fact_order_items
from facts.fact_payments import build_fact_payments
from facts.fact_inventory import build_fact_inventory
from facts.fact_product_price_history import build_fact_product_price_history




build_dim_date(spark)
build_dim_customer(spark)
build_dim_product(spark)
build_dim_category(spark)
build_dim_address(spark)
build_dim_payment_method(spark)

build_unknown_members(spark)

build_fact_orders(spark)
build_fact_order_items(spark)
build_fact_payments(spark)
build_fact_inventory(spark)

build_fact_product_price_history(spark)

