CREATE DATABASE  food_delivery_db;
USE food_delivery_db;

CREATE TABLE daily_order_summary (
    order_date DATE PRIMARY KEY,
    total_orders INT,
    total_revenue DECIMAL(12,2)
);

CREATE TABLE top_10_restaurants (
    restaurant_id VARCHAR(10) PRIMARY KEY,
    restaurant_name VARCHAR(100),
    cuisine_type VARCHAR(50),
    total_orders INT,
    total_revenue DECIMAL(12,2)
);

CREATE TABLE top_10_customers (
    customer_id VARCHAR(10) PRIMARY KEY,
    customer_name VARCHAR(100),
    total_spending DECIMAL(12,2)
);

CREATE TABLE  monthly_city_revenue (
    order_year INT,
    order_month INT,
    restaurant_city VARCHAR(50),
    total_orders INT,
    total_revenue DECIMAL(12,2),
    PRIMARY KEY (order_year, order_month, restaurant_city)
);
