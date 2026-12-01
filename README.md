# food-delivery-aws-data-pipeline

**End-to-End Food Delivery Analytics Pipeline on AWS**

Tools used: Amazon S3, AWS Lambda, CloudWatch, PySpark, Pandas, Boto3, Amazon RDS MySQL, SQL, Python

## Problem statement

A food delivery company receives daily CSV files with customer details, restaurant information, orders and order items. The raw data has duplicate records, missing values, inconsistent date formats and invalid numbers. The business team needs reliable reports on daily orders, revenue, popular restaurants, customer spending and city-wise sales.

This project builds an end-to-end data pipeline on AWS. Raw files are stored in Amazon S3 and validated by an AWS Lambda function. The data is then cleaned and joined with PySpark, stored in a layered S3 data lake (raw, processed, curated, rejected and reports), and the final summary tables are loaded into Amazon RDS MySQL for SQL reporting.

## Architecture

![Architecture diagram](architecture_diagram.png)

The pipeline works in this order:

1. `generate_data.py` creates four CSV files: orders, customers, restaurants and order items. They contain duplicates, nulls, mixed date formats and invalid values on purpose.
2. `upload_to_s3.py` uploads the files to the `raw/` folder of the S3 bucket `food-delivery-aws-data-pipeline` using Boto3.
3. Every upload to `raw/` triggers the Lambda function `food-delivery-file-validator`. Valid files stay in `raw/`. Invalid files are moved to `rejected/`. The result of each check is logged in CloudWatch.
4. `download_from_s3.py` downloads the valid files from `raw/`.
5. `clean_transform.py` cleans the data with PySpark, joins the four datasets, and saves the result as Parquet partitioned by year and month in `processed/`.
6. `curated_tables.py` creates four summary tables from the processed data and uploads them to `curated/`.
7. `data_quality_report.py` creates the data quality report and uploads it to `reports/`.
8. `load_to_rds.py` loads the curated tables into Amazon RDS MySQL, and SQL queries are run on them in MySQL Workbench.

## Implementation steps

**Task 1: S3 bucket.** Created the bucket `food-delivery-aws-data-pipeline` in us-east-1 with the folders `raw/`, `processed/`, `curated/`, `rejected/` and `reports/`. The folders were created before adding the Lambda trigger, so the folder placeholders could not trigger it.

**Task 2: Upload raw data.** Uploaded the four CSV files to `raw/` with Boto3. Two invalid test files were uploaded as well to test the Lambda. The Lambda and its trigger were set up first, so the uploads were logged in CloudWatch straight away.

**Task 3: Download raw data.** Downloaded the four valid files from `raw/` into the `downloaded_raw_files` folder with Boto3.

**Task 4: Clean the data.** The files are read as text first, so bad values like `abc` in the price column are not hidden. The cleaning steps were:

- Removed duplicate rows from all four datasets.
- Handled null values (see the null-handling decisions below).
- Converted `order_date` into a proper date. It came in three formats: `yyyy-MM-dd`, `dd/MM/yyyy` and `dd-MMM-yyyy`.
- Converted quantity to integer, and item price and delivery fee to decimal numbers.
- Removed invalid records: quantity of zero or less, negative prices, and prices that are not numbers.
- Cancelled orders were kept in the data with an `is_cancelled` flag and are left out of every revenue calculation.

Row counts after cleaning: orders 7,687 to 7,308, customers 1,020 to 1,000, restaurants 84 to 80, and order items 19,042 to 18,520. The number of duplicates found by Spark matched the number found by Pandas, which confirmed the result.

**Task 5: Join and transform.** Joined orders with customers, restaurants and order items using inner joins. Added the columns `item_total`, `order_total`, `order_year` and `order_month`. The final dataset has 18,019 rows, which equals the number of cleaned order items that have a matching order, so no rows were duplicated by the joins.

The delivery fee is repeated on every item row of an order. Adding it to every row would count it several times for an order with several items. To avoid this, the fee is divided by the number of items in the order, so the total for an order includes the fee exactly once. This was checked by comparing the sums, which matched.

**Task 6: Store the processed data.** Saved the joined data as Parquet, partitioned by `order_year` and `order_month`, and uploaded it to `processed/` with Boto3 keeping the folder structure. The result is 36 Parquet files, one for each month from 2023 to 2025.

**Task 7: Curated tables.** Created four tables with PySpark and uploaded them to `curated/`: the daily order summary, the top 10 restaurants, the top 10 customers and the monthly city-wise revenue. Revenue and order counts include delivered orders only. City-wise revenue uses the restaurant's city, because that is where the sale happened. The schemas were checked, and the totals of the daily, monthly and city tables all equal the total revenue of 8,001,710.00.

**Task 8: Data quality report.** Created `data_quality_report.csv` with Pandas. For each raw dataset it shows the total rows, duplicate rows, null cells, null percentage and rows remaining after cleaning, plus the row count of the final joined dataset (18,019). The report was uploaded to `reports/`.

**Task 9: Amazon RDS MySQL.** Created the RDS instance `food-delivery-db` (MySQL, db.t4g.micro) and the database `food_delivery_db`. Created one table for each curated dataset and loaded them with Pandas and pymysql. The row counts in RDS (1,090, 10, 10 and 288) match the CSV files. The host, user, password and database name are read from a `.env` file, so no credentials are in the code. The security group only allows port 3306 from my own IP address.

**Task 10: SQL reporting.** Wrote eight queries on the RDS database. They answer: monthly revenue, top five restaurants, top ten customers, the date with the most orders, revenue by city, average order value per month, restaurants with the highest average order value, and revenue by cuisine. The queries and their outputs are saved in `sql/reporting_queries.sql` and in the screenshots.

**Task 11: Lambda file validation.** The Lambda function runs whenever a file is uploaded to `raw/`. It checks that the file has a `.csv` extension, is not empty, has one of the four expected file names, and contains all the required columns. It logs VALID or INVALID with the reason in CloudWatch, and moves invalid files to `rejected/`.

## Null-handling decisions

- **orders, order_id:** row dropped, because an order without an ID cannot be identified or joined to its items.
- **orders, customer_id:** row dropped, because the spending cannot be assigned to a customer.
- **orders, order_date:** row dropped, because the order cannot be placed in a day, month or year without a date.
- **customers, city:** filled with `Unknown`, so the customer and their orders are kept.
- **customers, customer_name:** filled with `Unknown`, because the name is not used in any calculation.
- **restaurants, cuisine_type:** filled with `Unknown`, so the restaurant's revenue is still counted.
- **order_items, item_name:** filled with `Unknown`, because the name does not affect revenue.
- **order_items, delivery_fee:** taken from the other rows of the same order, because the fee is the same for every item in an order. If it cannot be found, it is set to 0.

## Testing procedure

The Lambda function and the `raw/` trigger were created before any file was uploaded. Then the four real CSV files and two invalid files were uploaded.

- The four real files were logged as VALID in CloudWatch and stayed in `raw/`.
- `empty_file.txt` was logged as INVALID because it is not a `.csv` file, and was moved to `rejected/`.
- `wrong_info.csv` was logged as INVALID because the file name is not one of the expected names, and was moved to `rejected/`.

Finally, `raw/` contained only the four real files and `rejected/` contained the two invalid files.

## Challenges faced

- **Files stayed in `raw/` and CloudWatch showed no logs.** I had forgotten to add the S3 trigger to the Lambda function, so nothing told it about the new files. I found it by checking the trigger list and the invocation count, which was zero. After adding the trigger, it worked.
- **Spark did not start reliably with Java 24.** I installed Java 17 next to it and pointed `JAVA_HOME` to Java 17 in the script.
- **Invalid prices stopped the cleaning job.** Spark 4 raises an error when `abc` is converted to a number. I switched off strict mode so the value becomes null, and then removed those rows.
- **The delivery fee was counted too many times.** The fee repeats on every item row, so I divided it by the number of items in the order and checked that the totals matched.
- **The first Lambda code had missing cases.** It did not decode file names with special characters and had no error handling. I rewrote it to handle both.
- **Small typos.** A wrong folder name, a wrong bucket name and a block of code pasted twice caused errors. I fixed them and kept names in variables.
- **RDS created with Easy create.** The instance was not publicly accessible, used the default security group and had no database. I changed the public access setting, added a rule for my IP on port 3306, and created `food_delivery_db` in MySQL Workbench.
- **Connection error 2003 in MySQL Workbench.** My IP address had changed, so I updated the security group rule with my current IP.

## Screenshots

All screenshots are in the `Project-Screenshot` folder.
