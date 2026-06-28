import sys
import os

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.config import SILVER_PATH, GOLD_PATH
from spark.spark_session import get_spark_session
from pyspark.sql.functions import sum, round, desc
from utils.logger import logger

# Create Spark Session
spark = get_spark_session("Gold_Transform")

logger.info("Reading Silver Layer")

# Read Silver Layer
df = spark.read.format("delta").load(
    f"{SILVER_PATH}/sales"
)

print("\nSilver Data:")
df.show(5)

# =====================================
# Revenue by Product
# =====================================

revenue_by_product = (
    df.groupBy(
        "product_id",
        "product_name"
    )
    .agg(
        round(
            sum("revenue"),
            2
        ).alias("total_revenue")
    )
)

# =====================================
# Revenue by Category
# =====================================

revenue_by_category = (
    df.groupBy(
        "category"
    )
    .agg(
        round(
            sum("revenue"),
            2
        ).alias("total_revenue")
    )
)

# =====================================
# Top Customers
# =====================================

top_customers = (
    df.groupBy(
        "customer_id",
        "customer_name"
    )
    .agg(
        round(
            sum("revenue"),
            2
        ).alias("total_revenue")
    )
    .orderBy(
        desc("total_revenue")
    )
)

# =====================================
# Top Products
# =====================================

top_products = (
    revenue_by_product
    .orderBy(
        desc("total_revenue")
    )
)

print("\nRevenue By Product")
revenue_by_product.show(10)

print("\nRevenue By Category")
revenue_by_category.show()

print("\nTop Customers")
top_customers.show(10)

print("\nTop Products")
top_products.show(10)

# =====================================
# WRITE GOLD TABLES
# =====================================

logger.info("Writing Gold Layer")

(
    revenue_by_product.write
    .format("delta")
    .mode("overwrite")
    .save(f"{GOLD_PATH}/revenue_by_product")
)

(
    revenue_by_category.write
    .format("delta")
    .mode("overwrite")
    .save(f"{GOLD_PATH}/revenue_by_category")
)

(
    top_customers.write
    .format("delta")
    .mode("overwrite")
    .save(f"{GOLD_PATH}/top_customers")
)

(
    top_products.write
    .format("delta")
    .mode("overwrite")
    .save(f"{GOLD_PATH}/top_products")
)

logger.info("Gold Layer Created Successfully")

print("\nGold Layer Created Successfully")

spark.stop()