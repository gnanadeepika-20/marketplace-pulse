import pandas as pd
from pathlib import Path

df = pd.read_csv(Path("data/raw/olist_order_reviews_dataset.csv"))

print("Total rows:", len(df))
print("Unique review IDs:", df["review_id"].nunique())
print("Unique order IDs:", df["order_id"].nunique())

# Find rows with repeated review IDs
duplicates = df[df.duplicated("review_id", keep=False)]

print("\nRepeated review IDs:")
print(duplicates.sort_values("review_id").head(20).to_string(index=False))

# Check whether repeated review IDs have identical records
print("\nExact duplicate rows:", df.duplicated().sum())

# Check whether an order has multiple review records
order_review_counts = df.groupby("order_id").size()

print("\nOrders with multiple reviews:",
      (order_review_counts > 1).sum())

print("\nMaximum reviews per order:",
      order_review_counts.max())