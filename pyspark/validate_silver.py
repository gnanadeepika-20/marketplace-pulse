
import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SILVER_PATH = PROJECT_ROOT / "data" / "silver" / "orders" / "orders.parquet"

spark = (
    SparkSession.builder
    .appName("ValidateSilver")
    .master("local[*]")
    .config("spark.pyspark.python", sys.executable)
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    # Read the persisted Parquet data
    df = spark.read.parquet(str(SILVER_PATH))

    print("SILVER DATA VALIDATION")
    print("-----------------------------")

    print("Total rows:", df.count())
    print("Unique order IDs:", df.select("order_id").distinct().count())

    print("\nSchema:")
    df.printSchema()

    print("\nDelivery performance:")
    df.groupBy("delivery_performance").count().show()

    print("\nData quality:")
    df.groupBy("data_quality_flag").count().show()

finally:
    spark.stop()
