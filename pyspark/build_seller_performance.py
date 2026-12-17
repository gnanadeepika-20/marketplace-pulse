
import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Configure Python workers
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

# Project paths
PROJECT_ROOT = Path(__file__).resolve().parent.parent

ORDERS_PATH = (
    PROJECT_ROOT / "data" / "silver" / "orders" / "orders.parquet"
)

ITEMS_PATH = (
    PROJECT_ROOT / "data" / "raw" / "olist_order_items_dataset.csv"
)

OUTPUT_DIR = PROJECT_ROOT / "data" / "gold"
OUTPUT_FILE = OUTPUT_DIR / "seller_performance.csv"

spark = (
    SparkSession.builder
    .appName("MarketplacePulse-Gold-SellerPerformance")
    .master("local[*]")
    .config("spark.pyspark.python", sys.executable)
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    # 1. Read Silver orders
    orders = spark.read.parquet(str(ORDERS_PATH))

    # 2. Read raw order items
    items = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .csv(str(ITEMS_PATH))
    )

    # 3. Select required columns
    orders = orders.select(
        "order_id",
        "delivery_performance"
    )

    items = items.select(
        "order_id",
        "seller_id"
    )

    # 4. Join orders with order items
    joined = items.join(
        orders,
        on="order_id",
        how="inner"
    )

    # 5. Aggregate at seller level
    seller_metrics = (
        joined
        .groupBy("seller_id")
        .agg(
            F.countDistinct("order_id").alias("total_orders"),

            F.countDistinct(
                F.when(
                    F.col("delivery_performance").isin(
                        "LATE",
                        "ON_TIME_OR_EARLY",
                        "MISSING_DELIVERY_DATE"
                    ),
                    F.col("order_id")
                )
            ).alias("delivered_orders"),

            F.countDistinct(
                F.when(
                    F.col("delivery_performance") == "LATE",
                    F.col("order_id")
                )
            ).alias("late_orders"),

            F.countDistinct(
                F.when(
                    F.col("delivery_performance") == "ON_TIME_OR_EARLY",
                    F.col("order_id")
                )
            ).alias("on_time_orders"),

            F.countDistinct(
                F.when(
                    F.col("delivery_performance") == "MISSING_DELIVERY_DATE",
                    F.col("order_id")
                )
            ).alias("missing_delivery_date_orders")
        )
    )

    # 6. Calculate late delivery percentage
    seller_metrics = seller_metrics.withColumn(
        "late_rate_pct",
        F.when(
            (F.col("on_time_orders") + F.col("late_orders")) > 0,
            F.round(
                F.col("late_orders") * 100.0 /
                (F.col("on_time_orders") + F.col("late_orders")),
                2
            )
        ).otherwise(None)
    )

    # 7. Display results
    print("\nSELLER DELIVERY PERFORMANCE")
    print("---------------------------")

    print("Number of sellers:", seller_metrics.count())

    seller_metrics.orderBy(
        F.desc("late_rate_pct")
    ).show(10, truncate=False)

    # 8. Save CSV for BigQuery upload
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    seller_metrics.toPandas().to_csv(
        OUTPUT_FILE,
        index=False
    )

    print("Saved successfully:", OUTPUT_FILE)

finally:
    spark.stop()
