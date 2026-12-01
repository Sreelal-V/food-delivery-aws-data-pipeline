import csv
import io
import boto3

s3 = boto3.client("s3")

REQUIRED_COLUMNS = {
    "orders.csv": ["order_id","customer_id","restaurant_id","order_date","order_status"],
    "customers.csv": ["customer_id", "customer_name", "city", "state"],
    "restaurants.csv": ["restaurant_id","restaurant_name","cuisine_type","city"],
    "order_items.csv": ["order_id","item_id","item_name","quantity","item_price","delivery_fee"],
}

def reject_file(bucket_name, file_key, file_name, reason):
  print(f"INVALID | File: {file_name} | Reason: {reason}")
  s3.copy_object(
      Bucket=bucket_name,
      CopySource={"Bucket": bucket_name, "Key": file_key},
      Key=f"rejected/{file_name}",
  )
  s3.delete_object(Bucket=bucket_name, Key=file_key)

def lambda_handler(event, context):
  record = event["Records"][0]["s3"]
  bucket_name = record["bucket"]["name"]
  file_key = record["object"]["key"]
  file_size = record["object"]["size"]

  if not file_key.startswith("raw/") or file_key.endswith("/"):
    return {"statusCode": 200}

  file_name = file_key.split("/")[-1]

  if not file_name.endswith(".csv"):
    reject_file(bucket_name, file_key, file_name, "File does not end with .csv")
    return {"statusCode": 200}

  if file_size == 0:
    reject_file(bucket_name, file_key, file_name, "File is empty")
    return {"statusCode": 200}

  if file_name not in REQUIRED_COLUMNS:
    reject_file(bucket_name, file_key, file_name, "Unexpected file name")
    return {"statusCode": 200}

  obj = s3.get_object(Bucket=bucket_name, Key=file_key)
  first_line = obj["Body"].iter_lines().__next__().decode("utf-8-sig")
  found_columns = [
      c.strip() for c in next(csv.reader(io.StringIO(first_line)), [])
  ]

  missing = [
      c for c in REQUIRED_COLUMNS[file_name] if c not in found_columns
  ]
  if missing:
    reject_file(
        bucket_name, file_key, file_name, f"Missing required columns: {missing}"
    )
    return {"statusCode": 200}

  print(f"VALID | File: {file_name} passed all checks")
  return {"statusCode": 200}