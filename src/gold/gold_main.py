import sys
import os

sys.path.insert(0, os.path.abspath("."))

from dimensions.dim_date import build_dim_date

build_dim_date(spark)