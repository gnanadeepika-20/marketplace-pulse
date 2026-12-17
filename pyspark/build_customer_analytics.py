
import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Configure Python workers
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

PROJECT_ROOT = Path(__file__).resolve().parent.parent

ORDERS_PATH = PROJECT_ROOT / "data" / "silver" / "orders" / "orders.parquet"
CUSTOMERS_PATH = PROJECT_ROOT / "data" / "raw" / "olist_customers_dataset.csv"
PAYMENTS_PATH = PROJECT_ROOT / "data" / "raw" / "olist_order_payments_dataset.csv"

OUTPUT_DIR = PROJECT_ROOT / "data" / "gold"
OUTPUT_FILE = OUTPUT_DIR / "customer_analytics.csv"

spark = (
    SparkSession.builder
    .appName("MarketplacePulse-Gold-CustomerAnalytics")
    .master("local[*]")
    .config("spark.pyspark.python", sys.executable)
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    # 1. Read datasets
    orders = spark.read.parquet(str(ORDERS_PATH))

    customers = (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .csv(str(CUSTOMERS_PATH))
    )

    payments = (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .csv(str(PAYMENTS_PATH))
    )

    # 2. Select required columns
    orders = orders.select(
        "order_id",
        "customer_id",
        "order_status"
    )

    customers = customers.select(
    "customer_id",
    "customer_unique_id"
)

    payments = payments.select(
        "order_id",
        F.col("payment_value").cast("double").alias("payment_value")
    )

    # 3. Aggregate payments to one row per order
    payment_per_order = (
        payments
        .groupBy("order_id")
        .agg(
            F.sum("payment_value").alias("order_payment_value")
        )
    )

    # 4. Join orders with customer records
    customer_orders = orders.join(
        customers,
        on="customer_id",
        how="left"
    )

    # 5. Join aggregated payments
    customer_orders = customer_orders.join(
        payment_per_order,
        on="order_id",
        how="left"
    )

    # 6. Handle missing values
    customer_orders = customer_orders.withColumn(
        "order_payment_value",
        F.coalesce(
            F.col("order_payment_value"),
            F.lit(0.0)
        )
    )

    # 7. Aggregate at actual customer level
    customer_metrics = (
        customer_orders
        .groupBy("customer_unique_id")
        .agg(
            F.countDistinct("order_id").alias("total_orders"),

            F.round(
                F.sum("order_payment_value"), 2
            ).alias("total_payment_value"),

            F.countDistinct(
                F.when(
                    F.col("order_status") == "canceled",
                    F.col("order_id")
                )
            ).alias("cancelled_orders"),

            F.countDistinct(
                F.when(
                    F.col("order_status") == "unavailable",
                    F.col("order_id")
                )
            ).alias("unavailable_orders"),

        )
    )

    # 8. Calculate average order value
    customer_metrics = customer_metrics.withColumn(
        "average_order_value",
        F.round(
            F.col("total_payment_value") /
            F.col("total_orders"),
            2
        )
    )

    # 9. Classify customers by purchase frequency
    customer_metrics = customer_metrics.withColumn(
        "customer_segment",
        F.when(
            F.col("total_orders") >= 3,
            "REPEAT_CUSTOMER"
        ).when(
            F.col("total_orders") == 2,
            "RETURNING_CUSTOMER"
        ).otherwise(
            "ONE_TIME_CUSTOMER"
        )
    )

    # 10. Display results
    print("\nCUSTOMER PURCHASE ANALYTICS")
    print("---------------------------")

    print("Unique customers:", customer_metrics.count())

    customer_metrics.orderBy(
        F.desc("total_payment_value")
    ).show(10, truncate=False)

    print("\nCUSTOMER SEGMENTS")

    customer_metrics.groupBy(
        "customer_segment"
    ).count().show()

    # 11. Export CSV
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    customer_metrics.toPandas().to_csv(
        OUTPUT_FILE,
        index=False
    )

    print("Saved successfully:", OUTPUT_FILE)

finally:
    spark.stop()
