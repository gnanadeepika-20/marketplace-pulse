
import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, input_file_name

# Configure Python for Spark workers
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

# Project paths
PROJECT_ROOT = Path(__file__).resolve().parents[1]
ORDERS_PATH = PROJECT_ROOT / "data" / "raw" / "olist_orders_dataset.csv"

# Create Spark session
spark = (
    SparkSession.builder
    .appName("MarketplacePulse-Orders-Ingestion")
    .master("local[*]")
    .config("spark.pyspark.python", sys.executable)
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    # Read raw CSV data
    orders_df = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .option("mode", "PERMISSIVE")
        .csv(str(ORDERS_PATH))
    )

    # Add ingestion metadata
    orders_df = (
        orders_df
        .withColumn("_source_file", input_file_name())
        .withColumn("_ingested_at", current_timestamp())
    )

    print("ORDERS DATASET")
    print("---------------------------")

    print("Total rows:", orders_df.count())

    print("\nSchema:")
    orders_df.printSchema()

    print("\nFirst 5 records:")
    orders_df.show(5, truncate=False)

finally:
    spark.stop()
