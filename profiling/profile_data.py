
from pathlib import Path
import pandas as pd

DATA_DIR = Path("data/raw")

files = {
    "orders": "olist_orders_dataset.csv",
    "customers": "olist_customers_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "products": "olist_products_dataset.csv",
    "payments": "olist_order_payments_dataset.csv",
    "reviews": "olist_order_reviews_dataset.csv",
    "sellers": "olist_sellers_dataset.csv"
}

for table_name, filename in files.items():

    file_path = DATA_DIR / filename

    df = pd.read_csv(file_path)

    print("\n" + "=" * 50)
    print("TABLE:", table_name.upper())
    print("=" * 50)

    print("Rows:", df.shape[0])
    print("Columns:", df.shape[1])

    print("\nColumn names:")
    print(df.columns.tolist())

    print("\nMissing values:")
    print(df.isnull().sum())

    print("\nDuplicate rows:")
    print(df.duplicated().sum())

    print("\nSample records:")
    print(df.head(3))
