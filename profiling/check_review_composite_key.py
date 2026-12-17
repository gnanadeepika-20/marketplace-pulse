import pandas as pd

df = pd.read_csv("data/raw/olist_order_reviews_dataset.csv")

key_columns = ["review_id", "order_id"]

unique_combinations = df[key_columns].drop_duplicates().shape[0]

print("Total rows:", len(df))
print("Unique review_id + order_id combinations:", unique_combinations)
print("Duplicate combinations:", len(df) - unique_combinations)

if unique_combinations == len(df):
    print("RESULT: PASS - Composite key is unique")
else:
    print("RESULT: INVESTIGATE - Composite key is not unique")