import os
os.environ["JAVA_HOME"] = r"C:\Program Files\Eclipse Adoptium\jdk-17.0.21.10002-hotspot"

import boto3
import pandas as pd
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

load_dotenv()

spark = (SparkSession.builder
         .appName("food-delivery-curated")
         .master("local[*]")
         .getOrCreate())

OUT_DIR = "curated_data"
os.makedirs(OUT_DIR, exist_ok=True)

joined = spark.read.parquet("processed_data")

# Revenue and order counts exclude cancelled orders (Task 4, item 7)
d = joined.filter(~F.col("is_cancelled"))

# 1. Daily order summary
daily = (d.groupBy("order_date")
          .agg(F.countDistinct("order_id").alias("total_orders"),
               F.round(F.sum("order_total"), 2).alias("total_revenue"))
          .orderBy("order_date"))

# 2. Top 10 restaurants by revenue
top_restaurants = (d.groupBy("restaurant_id", "restaurant_name", "cuisine_type")
                    .agg(F.countDistinct("order_id").alias("total_orders"),
                         F.round(F.sum("order_total"), 2).alias("total_revenue"))
                    .orderBy(F.desc("total_revenue"))
                    .limit(10))

# 3. Top 10 customers by spending
top_customers = (d.groupBy("customer_id", "customer_name")
                  .agg(F.round(F.sum("order_total"), 2).alias("total_spending"))
                  .orderBy(F.desc("total_spending"))
                  .limit(10))

# 4. Monthly city-wise revenue (restaurant's city)
monthly_city = (d.groupBy("order_year", "order_month", "restaurant_city")
                 .agg(F.countDistinct("order_id").alias("total_orders"),
                      F.round(F.sum("order_total"), 2).alias("total_revenue"))
                 .orderBy("order_year", "order_month", F.desc("total_revenue")))

tables = {
    "daily_order_summary": daily,
    "top_10_restaurants": top_restaurants,
    "top_10_customers": top_customers,
    "monthly_city_revenue": monthly_city,
}

# ---------- schema check + preview ----------
for name, df in tables.items():
    print(f"\n===== {name}: {df.count()} rows =====")
    df.printSchema()
    df.show(10, truncate=False)

# ---------- accuracy checks ----------
total_rev = d.agg(F.sum("order_total")).first()[0]
total_orders = d.select("order_id").distinct().count()

daily_rev = daily.agg(F.sum("total_revenue")).first()[0]
daily_orders = daily.agg(F.sum("total_orders")).first()[0]
city_rev = monthly_city.agg(F.sum("total_revenue")).first()[0]

print("\n--- Accuracy checks ---")
print(f"Total revenue (non-cancelled):   {total_rev:.2f}")
print(f"Sum of daily revenue:            {daily_rev:.2f} | match: {abs(total_rev - daily_rev) < 1}")
print(f"Sum of monthly city revenue:     {city_rev:.2f} | match: {abs(total_rev - city_rev) < 1}")
print(f"Distinct delivered orders:       {total_orders} | sum of daily orders: {daily_orders} | match: {total_orders == daily_orders}")

# independent check of the #1 restaurant and #1 customer
best_r = top_restaurants.first()
chk_r = d.filter(F.col("restaurant_id") == best_r["restaurant_id"]).agg(F.sum("order_total")).first()[0]
print(f"Top restaurant {best_r['restaurant_id']}: table={best_r['total_revenue']:.2f} | recomputed={chk_r:.2f}")

best_c = top_customers.first()
chk_c = d.filter(F.col("customer_id") == best_c["customer_id"]).agg(F.sum("order_total")).first()[0]
print(f"Top customer {best_c['customer_id']}: table={best_c['total_spending']:.2f} | recomputed={chk_c:.2f}")

# ---------- save as CSV (tables are small, so one file each) ----------
for name, df in tables.items():
    pdf = pd.DataFrame([r.asDict() for r in df.collect()])
    pdf.to_csv(f"{OUT_DIR}/{name}.csv", index=False)
    print(f"Saved {OUT_DIR}/{name}.csv ({len(pdf)} rows)")

import os

import boto3
from dotenv import load_dotenv

load_dotenv()

BUCKET = "food-delivery-aws-data-pipeline"
LOCAL_DIR = "curated_data"

s3 = boto3.client("s3")

for file_name in sorted(os.listdir(LOCAL_DIR)):
    if not file_name.endswith(".csv"):
        continue
    local_path = os.path.join(LOCAL_DIR, file_name)
    key = f"curated/{file_name}"
    s3.upload_file(local_path, BUCKET, key)
    s3_size = s3.head_object(Bucket=BUCKET, Key=key)["ContentLength"]
    local_size = os.path.getsize(local_path)
    print(f"{key}: local={local_size}, s3={s3_size}, match={local_size == s3_size}")