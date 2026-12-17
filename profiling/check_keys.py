
from pathlib import Path
import pandas as pd

DATA_DIR = Path("data/raw")

checks = {
    "orders": {
        "file": "olist_orders_dataset.csv",
        "keys": ["order_id"]
    },
    "customers": {
        "file": "olist_customers_dataset.csv",
        "keys": ["customer_id"]
    },
    "order_items": {
        "file": "olist_order_items_dataset.csv",
        "keys": ["order_id", "order_item_id"]
    },
    "products": {
        "file": "olist_products_dataset.csv",
        "keys": ["product_id"]
    },
    "payments": {
        "file": "olist_order_payments_dataset.csv",
        "keys": ["order_id", "payment_sequential"]
    },
    "reviews": {
        "file": "olist_order_reviews_dataset.csv",
        "keys": ["review_id"]
    },
    "sellers": {
        "file": "olist_sellers_dataset.csv",
        "keys": ["seller_id"]
    }
}

for table, config in checks.items():

    df = pd.read_csv(DATA_DIR / config["file"])
    keys = config["keys"]

    duplicate_count = df.duplicated(subset=keys).sum()
    unique_count = df[keys].drop_duplicates().shape[0]

    print(f"\nTABLE: {table.upper()}")
    print("Total rows:", len(df))
    print("Unique key combinations:", unique_count)
    print("Duplicate key combinations:", duplicate_count)

    if duplicate_count == 0:
        print("RESULT: PASS")
    else:
        print("RESULT: INVESTIGATE")
