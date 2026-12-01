import os
os.environ["JAVA_HOME"] = r"C:\Program Files\Eclipse Adoptium\jdk-17.0.21.10002-hotspot"

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = (SparkSession.builder
         .appName("food-delivery-clean")
         .master("local[*]")
         .getOrCreate())

spark.conf.set("spark.sql.ansi.enabled", "false")

RAW_DIR = "downloaded_raw_files"

orders = spark.read.csv(f"{RAW_DIR}/raw_orders.csv", header=True)
customers = spark.read.csv(f"{RAW_DIR}/raw_customers.csv", header=True)
restaurants = spark.read.csv(f"{RAW_DIR}/raw_restaurants.csv", header=True)
order_items = spark.read.csv(f"{RAW_DIR}/raw_order_items.csv", header=True)

orders_d = orders.dropDuplicates()
customers_d = customers.dropDuplicates()
restaurants_d = restaurants.dropDuplicates()
items_d = order_items.dropDuplicates()

orders_n = orders_d.dropna(subset=["order_id", "customer_id", "order_date"])

customers_n = customers_d.fillna({"city": "Unknown", "customer_name": "Unknown"})

restaurants_n = restaurants_d.fillna({"cuisine_type": "Unknown"})

w = Window.partitionBy("order_id")
items_n = (items_d
           .withColumn("delivery_fee",
                       F.coalesce(F.col("delivery_fee"), F.max("delivery_fee").over(w)))
           .fillna({"delivery_fee": "0", "item_name": "Unknown"}))

orders_t = orders_n.withColumn(
    "order_date",
    F.coalesce(
        F.to_date("order_date", "yyyy-MM-dd"),
        F.to_date("order_date", "dd/MM/yyyy"),
        F.to_date("order_date", "dd-MMM-yyyy"),
    ),
).dropna(subset=["order_date"])

items_t = (items_n
           .withColumn("quantity", F.col("quantity").cast("int"))
           .withColumn("item_price", F.col("item_price").cast("double"))
           .withColumn("delivery_fee", F.col("delivery_fee").cast("double")))

items_c = items_t.filter(
    F.col("order_id").isNotNull()
    & (F.col("quantity") > 0)
    & F.col("item_price").isNotNull()
    & (F.col("item_price") > 0)
)

orders_c = orders_t.withColumn("is_cancelled", F.col("order_status") == "Cancelled")
customers_c = customers_n
restaurants_c = restaurants_n

print("\n--- Row counts ---")
for name, steps in [
    ("orders", [orders, orders_d, orders_n, orders_t, orders_c]),
    ("customers", [customers, customers_d, customers_n, customers_c]),
    ("restaurants", [restaurants, restaurants_d, restaurants_n, restaurants_c]),
    ("order_items", [order_items, items_d, items_n, items_t, items_c]),
]:
    print(name, "->", " -> ".join(str(s.count()) for s in steps))

print("\nCancelled orders:", orders_c.filter("is_cancelled").count())
orders_c.printSchema()
items_c.printSchema()

customers_j = (customers_c
               .withColumnRenamed("city", "customer_city")
               .withColumnRenamed("state", "customer_state"))
restaurants_j = restaurants_c.withColumnRenamed("city", "restaurant_city")

w_items = Window.partitionBy("order_id")
items_j = (items_c
           .withColumn("item_total", F.col("quantity") * F.col("item_price"))
           .withColumn("item_count", F.count("item_id").over(w_items)))

joined = (orders_c
          .join(customers_j, "customer_id", "inner")
          .join(restaurants_j, "restaurant_id", "inner")
          .join(items_j, "order_id", "inner"))

joined = (joined
          .withColumn("order_total", F.col("item_total") + F.col("delivery_fee") / F.col("item_count"))
          .withColumn("order_year", F.year("order_date"))
          .withColumn("order_month", F.month("order_date")))

joined.printSchema()
joined.show(5, truncate=False)

joined_rows = joined.count()

expected = items_j.join(orders_c.select("order_id"), "order_id", "inner").count()
print(f"\nJoined rows: {joined_rows} | items with a matching order: {expected} | equal: {joined_rows == expected}")

rev = joined.filter(~F.col("is_cancelled"))
sum_order_total = rev.agg(F.sum("order_total")).first()[0]
sum_items = rev.agg(F.sum("item_total")).first()[0]
sum_fees = (rev.select("order_id", "delivery_fee").distinct()
            .agg(F.sum("delivery_fee")).first()[0])
print(f"sum(order_total) = {sum_order_total:.2f}")
print(f"sum(item_total) + one fee per order = {sum_items + sum_fees:.2f}")


PROCESSED_DIR = "processed_data"

(joined
 .write
 .mode("overwrite")
 .partitionBy("order_year", "order_month")
 .parquet(PROCESSED_DIR))

print("Parquet written to", PROCESSED_DIR)

check = spark.read.parquet(PROCESSED_DIR)
print("Rows read back:", check.count(), "| equal to joined:", check.count() == joined_rows)
check.groupBy("order_year").count().orderBy("order_year").show()


import os

import boto3
from dotenv import load_dotenv

load_dotenv()

BUCKET = "food-delivery-aws-data-pipeline"
LOCAL_DIR = "processed_data"
S3_PREFIX = "processed"

s3 = boto3.client("s3")

uploaded = 0
for root, dirs, files in os.walk(LOCAL_DIR):
    for file_name in files:
        if file_name.endswith(".crc"):
            continue
        local_path = os.path.join(root, file_name)
        relative = os.path.relpath(local_path, LOCAL_DIR).replace("\\", "/")
        key = f"{S3_PREFIX}/{relative}"
        s3.upload_file(local_path, BUCKET, key)
        uploaded += 1
        print(f"Uploaded {local_path} -> s3://{BUCKET}/{key}")

print(f"\nDone. {uploaded} files uploaded.")

paginator = s3.get_paginator("list_objects_v2")
count = 0
for page in paginator.paginate(Bucket=BUCKET, Prefix=f"{S3_PREFIX}/"):
    for obj in page.get("Contents", []):
        if obj["Key"].endswith(".parquet"):
            count += 1
print(f"Parquet files in s3://{BUCKET}/{S3_PREFIX}/: {count}")