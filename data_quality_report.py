import pandas as pd

RAW_DIR = "downloaded_raw_files"
FILES = {
    "orders": "raw_orders.csv",
    "customers": "raw_customers.csv",
    "restaurants": "raw_restaurants.csv",
    "order_items": "raw_order_items.csv",
}

rows = []
for name, file in FILES.items():
    df = pd.read_csv(f"{RAW_DIR}/{file}", dtype=str)
    total = len(df)
    nulls = int(df.isna().sum().sum())
    rows.append({
        "dataset": name,
        "total_rows": total,
        "duplicate_rows": int(df.duplicated().sum()),
        "null_cells": nulls,
        "null_percentage": round(nulls / (total * df.shape[1]) * 100, 2),
        "rows_after_cleaning": None,   
    })

report = pd.DataFrame(rows)
report.to_csv("data_quality_report.csv", index=False)
print(report)

import pandas as pd

REPORT = "data_quality_report.csv"

# From your clean_transform.py run
CLEANED_COUNTS = {
    "orders": 7308,
    "customers": 1000,
    "restaurants": 80,
    "order_items": 18520,
}

# Set this after Task 5 (row count of the final joined dataset).
# Leave as None until then.
# JOINED_ROWS = None
JOINED_ROWS = 18019

report = pd.read_csv(REPORT)

# Remove any earlier joined row, so re-running never creates duplicates
report = report[report["dataset"] != "final_joined_dataset"].copy()

# Fill rows_after_cleaning for the four raw datasets
report["rows_after_cleaning"] = report["dataset"].map(CLEANED_COUNTS)

# Add the joined dataset line only when we have the number
if JOINED_ROWS is not None:
    report.loc[len(report)] = ["final_joined_dataset", None, None, None, None, JOINED_ROWS]
for col in ["total_rows", "duplicate_rows", "null_cells", "rows_after_cleaning"]:
    report[col] = report[col].astype("Int64")
report.to_csv(REPORT, index=False)
print(report.to_string(index=False))




import boto3
from dotenv import load_dotenv

load_dotenv()

BUCKET = "food-delivery-aws-data-pipeline"
FILE = "data_quality_report.csv"
KEY = "reports/data_quality_report.csv"

s3 = boto3.client("s3")
s3.upload_file(FILE, BUCKET, KEY)

size = s3.head_object(Bucket=BUCKET, Key=KEY)["ContentLength"]
print(f"Uploaded {FILE} -> s3://{BUCKET}/{KEY} ({size} bytes)")