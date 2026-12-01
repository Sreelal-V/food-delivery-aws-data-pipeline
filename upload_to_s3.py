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
local_dir = "csv_files"

csv_files = [
    "orders.csv",
    "customers.csv",
    "restaurants.csv",
    "order_items.csv",
    "empty_file.txt",
    "wrong_info.csv",
]

for file_name in csv_files:
    local_path = os.path.join(local_dir, file_name)
    s3_path = f"raw/{file_name}"
    s3.upload_file(local_path, bucket_name, s3_path)
    print(f"Uploaded {local_path} -> {s3_path}")