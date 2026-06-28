import sys
import os

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.config import BRONZE_PATH, SILVER_PATH
from spark.spark_session import get_spark_session
from pyspark.sql.functions import col, round
from utils.logger import logger

# Create Spark Session
spark = get_spark_session("Silver_Transform")

logger.info("Reading Bronze Layer")

# ============================
# READ BRONZE TABLES
# ============================

orders_df = spark.read.format("delta").load(
    f"{BRONZE_PATH}/orders"
)

customers_df = spark.read.format("delta").load(
    f"{BRONZE_PATH}/customers"
)

products_df = spark.read.format("delta").load(
    f"{BRONZE_PATH}/products"
)

print("\nOrders Data")
orders_df.show(5)

print("\nCustomers Data")
customers_df.show(5)

print("\nProducts Data")
products_df.show(5)

# ============================
# DATA QUALITY CHECKS
# ============================

logger.info("Running Data Quality Checks")

df_clean = orders_df.dropDuplicates()

df_clean = df_clean.filter(
    col("customer_id").isNotNull()
)

df_clean = df_clean.filter(
    col("product_id").isNotNull()
)

df_clean = df_clean.filter(
    col("quantity") > 0
)

# ============================
# JOINS
# ============================

logger.info("Joining Customers")

df_clean = (
    df_clean.join(
        customers_df,
        on="customer_id",
        how="inner"
    )
)

logger.info("Joining Products")

df_clean = (
    df_clean.join(
        products_df,
        on="product_id",
        how="inner"
    )
)

# ============================
# BUSINESS LOGIC
# ============================


df_clean = df_clean.withColumn(
    "revenue",
    round(col("quantity") * col("price"), 2)
)

# ============================
# METRICS
# ============================

raw_count = orders_df.count()
clean_count = df_clean.count()
rejected_count = raw_count - clean_count

print(f"\nRaw Records: {raw_count}")
print(f"Clean Records: {clean_count}")
print(f"Rejected Records: {rejected_count}")

logger.info(f"Raw Records: {raw_count}")
logger.info(f"Clean Records: {clean_count}")
logger.info(f"Rejected Records: {rejected_count}")

print("\nSilver Data")
df_clean.show(10)

# ============================
# WRITE SILVER
# ============================

logger.info("Writing Silver Layer")

(
    df_clean.write
    .format("delta")
    .mode("overwrite")
    .save(f"{SILVER_PATH}/sales")
)

logger.info("Silver Layer Created Successfully")

print("\nSilver Layer Created Successfully")

spark.stop()