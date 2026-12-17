
import os
import sys

from pyspark.sql import SparkSession

# Tell Spark to use the active virtual environment's Python
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

print("Python executable:", sys.executable)

# Create Spark session
spark = (
    SparkSession.builder
    .appName("MarketplacePulse")
    .master("local[*]")
    .config("spark.pyspark.python", sys.executable)
    .config("spark.pyspark.driver.python", sys.executable)
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("Spark Version:", spark.version)
print("Spark Session Created Successfully!")

data = [
    (1, "Laptop", 50000),
    (2, "Mobile", 25000),
    (3, "Headphones", 3000)
]

columns = ["product_id", "product_name", "price"]

df = spark.createDataFrame(data, columns)

df.show()
df.printSchema()

spark.stop()
