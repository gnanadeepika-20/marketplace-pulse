import pandas as pd

df = pd.read_csv("data/raw/olist_orders_dataset.csv")

# Convert delivery timestamp to datetime
df["order_delivered_customer_date"] = pd.to_datetime(
    df["order_delivered_customer_date"],
    errors="coerce"
)

# Find delivered orders without delivery timestamps
problem_orders = df[
    (df["order_status"] == "delivered") &
    (df["order_delivered_customer_date"].isna())
]

print("Delivered orders with missing delivery dates:")
print(problem_orders.to_string(index=False))

print("\nCount:", len(problem_orders))