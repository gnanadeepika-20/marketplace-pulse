
import os
import sys
import shutil
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    to_timestamp,
    to_date,
    datediff,
    when
)

# --------------------------------------------------
# 1. CONFIGURATION
# --------------------------------------------------

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

PROJECT_ROOT = Path(__file__).resolve().parents[1]

ORDERS_PATH = PROJECT_ROOT / "data" / "raw" / "olist_orders_dataset.csv"
SILVER_PATH = PROJECT_ROOT / "data" / "silver" / "orders"
OUTPUT_FILE = SILVER_PATH / "orders.parquet"

# --------------------------------------------------
# 2. CREATE SPARK SESSION
# --------------------------------------------------

spark = (
    SparkSession.builder
    .appName("MarketplacePulse-Silver-Orders")
    .master("local[*]")
    .config("spark.pyspark.python", sys.executable)
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:

    # --------------------------------------------------
    # 3. READ BRONZE SOURCE DATA
    # --------------------------------------------------

    orders_df = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .csv(str(ORDERS_PATH))
    )

    # --------------------------------------------------
    # 4. CONVERT STRING COLUMNS INTO TIMESTAMPS
    # --------------------------------------------------

    timestamp_columns = [
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date"
    ]

    for column_name in timestamp_columns:
        orders_df = orders_df.withColumn(
            column_name,
            to_timestamp(col(column_name), "yyyy-MM-dd HH:mm:ss")
        )

    # --------------------------------------------------
    # 5. CALCULATE DELIVERY DELAY
    # --------------------------------------------------

    orders_df = orders_df.withColumn(
        "delivery_delay_days",
        datediff(
            to_date(col("order_delivered_customer_date")),
            to_date(col("order_estimated_delivery_date"))
        )
    )

    # --------------------------------------------------
    # 6. DELIVERY PERFORMANCE CLASSIFICATION
    # --------------------------------------------------

    orders_df = orders_df.withColumn(
        "delivery_performance",
        when(
            col("order_status") != "delivered",
            "NOT_DELIVERED"
        )
        .when(
            col("order_delivered_customer_date").isNull(),
            "MISSING_DELIVERY_DATE"
        )
        .when(
            col("order_estimated_delivery_date").isNull(),
            "MISSING_ESTIMATED_DATE"
        )
        .when(
            col("delivery_delay_days") > 0,
            "LATE"
        )
        .otherwise("ON_TIME_OR_EARLY")
    )

    # --------------------------------------------------
    # 7. DATA QUALITY VALIDATION
    # --------------------------------------------------

    orders_df = orders_df.withColumn(
        "data_quality_flag",
        when(
            (col("order_status") == "delivered") &
            col("order_delivered_customer_date").isNull(),
            "MISSING_DELIVERY_DATE"
        )
        .otherwise("VALID")
    )

    # --------------------------------------------------
    # 8. DISPLAY DATA QUALITY METRICS
    # --------------------------------------------------

    print("\nTOTAL ORDERS:", orders_df.count())

    print("\nDELIVERY PERFORMANCE:")
    orders_df.groupBy("delivery_performance").count().show()

    print("\nDATA QUALITY FLAGS:")
    orders_df.groupBy("data_quality_flag").count().show()

    print("\nTRANSFORMED SCHEMA:")
    orders_df.printSchema()

    print("\nSAMPLE TRANSFORMED RECORDS:")

    orders_df.select(
        "order_id",
        "order_status",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
        "delivery_delay_days",
        "delivery_performance",
        "data_quality_flag"
    ).show(10, truncate=False)

    # --------------------------------------------------
    # 9. SAVE SILVER DATA AS PARQUET
    # --------------------------------------------------

    SILVER_PATH.mkdir(parents=True, exist_ok=True)

    # Remove previous output to prevent stale files
    if OUTPUT_FILE.exists():
        OUTPUT_FILE.unlink()

    # Convert Spark DataFrame to Pandas
    orders_pandas = orders_df.toPandas()

    # Convert Pandas DataFrame to PyArrow table
    table = pa.Table.from_pandas(
        orders_pandas,
        preserve_index=False
    )

    # Write Parquet with microsecond timestamp precision
    pq.write_table(
        table,
        OUTPUT_FILE,
        coerce_timestamps="us",
        allow_truncated_timestamps=True
    )

    print("\nSilver data saved successfully!")
    print("Output location:", OUTPUT_FILE)
    print("Total saved records:", len(orders_pandas))

finally:
    spark.stop()

