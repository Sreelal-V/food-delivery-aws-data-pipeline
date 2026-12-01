import os
import boto3
from dotenv import load_dotenv

load_dotenv()

ACCESS_KEY = os.getenv('AWS_ACCESS_KEY_ID')
SECRET_KEY = os.getenv('AWS_SECRET_ACCESS_KEY')
REGION = os.getenv('AWS_DEFAULT_REGION')

os.environ["AWS_ACCESS_KEY_ID"] = ACCESS_KEY
os.environ["AWS_SECRET_ACCESS_KEY"] = SECRET_KEY
os.environ["AWS_DEFAULT_REGION"] = REGION

s3 = boto3.client("s3")
bucket_name = "food-delivery-aws-data-pipeline"
csv_files = [
    "orders.csv",
    "customers.csv",
    "restaurants.csv",
    "order_items.csv",
]

for file in csv_files:
  s3_path = f"raw/{file}"
  local_path = f"downloaded_raw_files/raw_{file}"
  s3.download_file(bucket_name, s3_path, local_path)
  print(f"Downloaded {s3_path} to {local_path}")