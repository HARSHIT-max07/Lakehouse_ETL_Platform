import sys
import os

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.config import RAW_PATH, BRONZE_PATH
from spark.spark_session import get_spark_session
from utils.logger import logger
from pyspark.sql.functions import col

# Create Spark Session
spark = get_spark_session("Bronze_Loader")

logger.info("Starting Bronze Layer Job")

datasets = [
    "customers",
    "products",
    "orders"
]

for dataset in datasets:

    logger.info(f"Reading {dataset}.csv")

    df = (
        spark.read
        .option("header", True)
        .csv(f"{RAW_PATH}/{dataset}.csv")
    )

    # Explicit Schema Handling
    if dataset == "customers":

        df = (
            df.withColumn(
                "customer_id",
                col("customer_id").cast("int")
            )
        )

    elif dataset == "products":

        df = (
            df.withColumn(
                "product_id",
                col("product_id").cast("int")
            )
            .withColumn(
                "price",
                col("price").cast("double")
            )
        )

    elif dataset == "orders":

        df = (
            df.withColumn(
                "order_id",
                col("order_id").cast("int")
            )
            .withColumn(
                "customer_id",
                col("customer_id").cast("int")
            )
            .withColumn(
                "product_id",
                col("product_id").cast("int")
            )
            .withColumn(
                "quantity",
                col("quantity").cast("int")
            )
        )

    count = df.count()

    logger.info(f"{dataset} Records Loaded: {count}")

    print(f"\n{dataset.upper()} DATA")
    df.show(5)

    logger.info(f"Writing Bronze Layer for {dataset}")

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .save(f"{BRONZE_PATH}/{dataset}")
    )

    logger.info(f"{dataset} Bronze Layer Created Successfully")

print("\nBronze Layer Created Successfully")

logger.info("Bronze Layer Completed Successfully")

spark.stop()