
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

CUSTOMERS_PATH = (
    PROJECT_ROOT / "data" / "raw" / "olist_customers_dataset.csv"
)

OUTPUT_DIR = PROJECT_ROOT / "data" / "gold"
OUTPUT_FILE = OUTPUT_DIR / "regional_performance.csv"

spark = (
    SparkSession.builder
    .appName("MarketplacePulse-Gold-RegionalPerformance")
    .master("local[*]")
    .config("spark.pyspark.python", sys.executable)
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    # 1. Read Silver orders
    orders = spark.read.parquet(str(ORDERS_PATH))

    # 2. Read customer data
    customers = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .csv(str(CUSTOMERS_PATH))
    )

    # 3. Select required columns
    orders = orders.select(
        "order_id",
        "customer_id",
        "delivery_performance"
    )

    customers = customers.select(
        "customer_id",
        "customer_state"
    )

    # 4. Join orders with customers
    joined = orders.join(
        customers,
        on="customer_id",
        how="left"
    )

    # 5. Handle missing state values
    joined = joined.withColumn(
        "customer_state",
        F.coalesce(
            F.col("customer_state"),
            F.lit("UNKNOWN")
        )
    )

    # 6. Aggregate delivery metrics by state
    regional_metrics = (
        joined
        .groupBy("customer_state")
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
                    F.col("delivery_performance") == "NOT_DELIVERED",
                    F.col("order_id")
                )
            ).alias("not_delivered_orders"),

            F.countDistinct(
                F.when(
                    F.col("delivery_performance") == "MISSING_DELIVERY_DATE",
                    F.col("order_id")
                )
            ).alias("missing_delivery_date_orders")
        )
    )

    # 7. Calculate late delivery percentage
    regional_metrics = regional_metrics.withColumn(
        "late_rate_pct",
        F.when(
            (F.col("late_orders") + F.col("on_time_orders")) > 0,
            F.round(
                F.col("late_orders") * 100.0 /
                (F.col("late_orders") + F.col("on_time_orders")),
                2
            )
        ).otherwise(None)
    )

    # 8. Display results
    print("\nREGIONAL DELIVERY PERFORMANCE")
    print("-----------------------------")

    print("Number of states:", regional_metrics.count())

    regional_metrics.orderBy(
        F.desc("late_rate_pct")
    ).show(30, truncate=False)

    # 9. Save Gold CSV
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    regional_metrics.toPandas().to_csv(
        OUTPUT_FILE,
        index=False
    )

    print("Saved successfully:", OUTPUT_FILE)

finally:
    spark.stop()

