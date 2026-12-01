import os

import pandas as pd
import pymysql
from dotenv import load_dotenv

load_dotenv()

connection = pymysql.connect(
    host=os.getenv("RDS_ENDPOINT"),
    user=os.getenv("DB_USER"),
    password=os.getenv("PASSWORD"),
    database=os.getenv("DATABASE"),
)
cursor = connection.cursor()

TABLES = [
    "daily_order_summary",
    "top_10_restaurants",
    "top_10_customers",
    "monthly_city_revenue",
]

for table in TABLES:
    df = pd.read_csv(f"curated_data/{table}.csv")
    cols = ", ".join(df.columns)
    placeholders = ", ".join(["%s"] * len(df.columns))
    sql = f"INSERT INTO {table} ({cols}) VALUES ({placeholders})"

    cursor.execute(f"TRUNCATE TABLE {table}")
    cursor.executemany(sql, df.values.tolist())
    connection.commit()

    cursor.execute(f"SELECT COUNT(*) FROM {table}")
    print(f"{table}: loaded {len(df)} rows, table now has {cursor.fetchone()[0]}")

cursor.close()
connection.close()