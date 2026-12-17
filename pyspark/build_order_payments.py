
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
    .appName("MarketplacePulse_OrderPayments")
    .config("spark.pyspark.python", sys.executable)
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


# --------------------------------------------------
# 2. PROJECT PATHS
# --------------------------------------------------
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

RAW_DIR = os.path.join(BASE_DIR, "data", "raw")
GOLD_DIR = os.path.join(BASE_DIR, "data", "gold")

INPUT_FILE = os.path.join(
    RAW_DIR,
    "olist_order_payments_dataset.csv"
)

OUTPUT_FILE = os.path.join(
    GOLD_DIR,
    "order_payments.csv"
)


# --------------------------------------------------
# 3. READ PAYMENT DATA
# --------------------------------------------------

payments = (
    spark.read
    .option("header", True)
    .option("inferSchema", False)
    .csv(INPUT_FILE)
)


# --------------------------------------------------
# 4. DATA TYPE CONVERSION
# --------------------------------------------------

payments = (
    payments
    .withColumn(
        "payment_sequential",
        F.col("payment_sequential").cast("integer")
    )
    .withColumn(
        "payment_installments",
        F.col("payment_installments").cast("integer")
    )
    .withColumn(
        "payment_value",
        F.col("payment_value").cast("double")
    )
)


# --------------------------------------------------
# 5. AGGREGATE PAYMENTS BY ORDER
# --------------------------------------------------

order_payments = (
    payments
    .groupBy("order_id")
    .agg(
        F.round(
            F.sum("payment_value"), 2
        ).alias("total_payment_value"),

        F.count("*").alias("payment_transaction_count"),

        F.countDistinct("payment_type").alias(
            "payment_method_count"
        ),

        F.concat_ws(
            ", ",
            F.sort_array(
                F.collect_set("payment_type")
            )
        ).alias("payment_methods"),

        F.max("payment_installments").alias(
            "max_installments"
        )
    )
)


# --------------------------------------------------
# 6. DATA VALIDATION
# --------------------------------------------------

print("\nORDER PAYMENT VALIDATION")
print("------------------------")

total_rows = order_payments.count()

unique_orders = (
    order_payments
    .select("order_id")
    .distinct()
    .count()
)

duplicate_orders = (
    order_payments
    .groupBy("order_id")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

print("Total payment summary rows:", total_rows)
print("Unique orders:", unique_orders)
print("Duplicate orders:", duplicate_orders)

print(
    "Missing order IDs:",
    order_payments.filter(F.col("order_id").isNull()).count()
)

print(
    "Missing payment values:",
    order_payments.filter(
        F.col("total_payment_value").isNull()
    ).count()
)

print("\nSample records:")
order_payments.orderBy(
    F.desc("total_payment_value")
).show(10, truncate=False)


# --------------------------------------------------
# 7. SAVE GOLD TABLE
# --------------------------------------------------

os.makedirs(GOLD_DIR, exist_ok=True)

order_payments_pd = order_payments.toPandas()

order_payments_pd.to_csv(
    OUTPUT_FILE,
    index=False
)

print("\nSaved successfully:", OUTPUT_FILE)

spark.stop()
