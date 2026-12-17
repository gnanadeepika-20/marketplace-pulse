
import pandas as pd
from pathlib import Path

df = pd.read_csv(
    Path("data/raw/olist_orders_dataset.csv")
)

print("Order status distribution:")
print(df["order_status"].value_counts(dropna=False))

print("\nMissing delivery dates by order status:")
print(
    df.groupby("order_status")[
        "order_delivered_customer_date"
    ].apply(lambda x: x.isnull().sum())
)

print("\nMissing approval dates by order status:")
print(
    df.groupby("order_status")[
        "order_approved_at"
    ].apply(lambda x: x.isnull().sum())
)
