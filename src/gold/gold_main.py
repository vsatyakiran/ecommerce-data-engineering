import sys
import os

sys.path.insert(0, os.path.abspath("."))

from dimensions.dim_date import build_dim_date
from dimensions.dim_customer import build_dim_customer
from dimensions.dim_product import build_dim_product
from dimensions.dim_category import build_dim_category
from dimensions.dim_address import build_dim_address

build_dim_date(spark)
build_dim_customer(spark)
build_dim_product(spark)
build_dim_category(spark)
build_dim_address(spark)