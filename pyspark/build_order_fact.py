
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# --------------------------------------------------
# 1. SPARK SESSION
# --------------------------------------------------

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

spark = (
    SparkSession.builder
    .appName("MarketplacePulse_OrderFact")
    .config("spark.pyspark.python", sys.executable)
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


# --------------------------------------------------
# 2. PROJECT PATHS
# --------------------------------------------------
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

RAW_DIR = os.path.join(BASE_DIR, "data", "raw")
SILVER_DIR = os.path.join(BASE_DIR, "data", "silver", "orders", "orders.parquet")
GOLD_DIR = os.path.join(BASE_DIR, "data", "gold")

OUTPUT_FILE = os.path.join(GOLD_DIR, "order_fact.csv")


# --------------------------------------------------
# 3. READ SOURCE DATA
# --------------------------------------------------

orders = spark.read.parquet(SILVER_DIR)

items = (
    spark.read.option("header", True)
    .option("inferSchema", False)
    .csv(os.path.join(RAW_DIR, "olist_order_items_dataset.csv"))
)

customers = (
    spark.read.option("header", True)
    .option("inferSchema", False)
    .csv(os.path.join(RAW_DIR, "olist_customers_dataset.csv"))
)

products = (
    spark.read.option("header", True)
    .option("inferSchema", False)
    .csv(os.path.join(RAW_DIR, "olist_products_dataset.csv"))
)

sellers = (
    spark.read.option("header", True)
    .option("inferSchema", False)
    .csv(os.path.join(RAW_DIR, "olist_sellers_dataset.csv"))
)

payments = (
    spark.read.option("header", True)
    .option("inferSchema", False)
    .csv(os.path.join(RAW_DIR, "olist_order_payments_dataset.csv"))
)


# --------------------------------------------------
# 4. SELECT REQUIRED COLUMNS
# --------------------------------------------------

orders = orders.select(
    "order_id",
    "customer_id",
    "order_status",
    "order_purchase_timestamp",
    "order_delivered_customer_date",
    "order_estimated_delivery_date",
    "delivery_delay_days",
    "delivery_performance",
    "data_quality_flag"
)

items = items.select(
    "order_id",
    "order_item_id",
    "product_id",
    "seller_id",
    F.col("price").cast("double").alias("item_price"),
    F.col("freight_value").cast("double").alias("freight_value")
)

customers = customers.select(
    "customer_id",
    "customer_unique_id",
    "customer_state"
)

products = products.select(
    "product_id",
    "product_category_name"
)

sellers = sellers.select(
    "seller_id",
    F.col("seller_state").alias("seller_state")
)




# --------------------------------------------------
# 6. JOIN TABLES
# --------------------------------------------------

fact = (
    items
    .join(orders, "order_id", "left")
    .join(customers, "customer_id", "left")
    .join(products, "product_id", "left")
    .join(sellers, "seller_id", "left")
    
)


# --------------------------------------------------
# 7. HANDLE MISSING VALUES
# --------------------------------------------------



fact = fact.withColumn(
    "total_item_value",
    F.round(F.col("item_price") + F.col("freight_value"), 2)
)


# --------------------------------------------------
# 8. DATA VALIDATION
# --------------------------------------------------

print("\nORDER FACT VALIDATION")
print("---------------------")

print("Total fact rows:", fact.count())

print(
    "Unique order-item combinations:",
    fact.select("order_id", "order_item_id").distinct().count()
)

duplicate_count = (
    fact.groupBy("order_id", "order_item_id")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

print("Duplicate order-item combinations:", duplicate_count)

print("\nMissing order IDs:", fact.filter(F.col("order_id").isNull()).count())
print("Missing product IDs:", fact.filter(F.col("product_id").isNull()).count())
print("Missing seller IDs:", fact.filter(F.col("seller_id").isNull()).count())

print("\nOrder status distribution:")
fact.groupBy("order_status").count().orderBy("order_status").show()


# --------------------------------------------------
# 9. SAVE GOLD FACT TABLE
# --------------------------------------------------

os.makedirs(GOLD_DIR, exist_ok=True)

fact_pd = fact.toPandas()
fact_pd.to_csv(OUTPUT_FILE, index=False)

print("\nSaved successfully:", OUTPUT_FILE)

spark.stop()
