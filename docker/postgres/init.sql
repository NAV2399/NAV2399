-- E-Commerce Data Warehouse Schema
-- This script initializes the PostgreSQL database with the required schema

-- Create databases
CREATE DATABASE IF NOT EXISTS airflow;
CREATE DATABASE IF NOT EXISTS ecommerce_dw;

-- Connect to the data warehouse database
\c ecommerce_dw;

-- Create schemas for data organization
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS warehouse;
CREATE SCHEMA IF NOT EXISTS analytics;

-- Raw data tables (landing zone)
CREATE TABLE IF NOT EXISTS raw.web_events (
    event_id VARCHAR(255) PRIMARY KEY,
    user_id VARCHAR(255),
    session_id VARCHAR(255),
    event_type VARCHAR(100),
    page_url TEXT,
    referrer_url TEXT,
    user_agent TEXT,
    ip_address INET,
    timestamp TIMESTAMP,
    properties JSONB,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS raw.transactions (
    transaction_id VARCHAR(255) PRIMARY KEY,
    user_id VARCHAR(255),
    order_id VARCHAR(255),
    product_id VARCHAR(255),
    quantity INTEGER,
    price DECIMAL(10,2),
    discount DECIMAL(10,2),
    tax DECIMAL(10,2),
    total_amount DECIMAL(10,2),
    payment_method VARCHAR(50),
    status VARCHAR(50),
    transaction_date TIMESTAMP,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS raw.products (
    product_id VARCHAR(255) PRIMARY KEY,
    name VARCHAR(500),
    description TEXT,
    category VARCHAR(200),
    subcategory VARCHAR(200),
    brand VARCHAR(200),
    price DECIMAL(10,2),
    cost DECIMAL(10,2),
    inventory_count INTEGER,
    weight DECIMAL(8,2),
    dimensions JSONB,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS raw.customers (
    customer_id VARCHAR(255) PRIMARY KEY,
    email VARCHAR(255) UNIQUE,
    first_name VARCHAR(100),
    last_name VARCHAR(100),
    phone VARCHAR(20),
    date_of_birth DATE,
    gender VARCHAR(10),
    address JSONB,
    registration_date TIMESTAMP,
    last_login TIMESTAMP,
    customer_segment VARCHAR(50),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Staging tables (cleaned and validated data)
CREATE TABLE IF NOT EXISTS staging.dim_customers (
    customer_key SERIAL PRIMARY KEY,
    customer_id VARCHAR(255) UNIQUE,
    email VARCHAR(255),
    full_name VARCHAR(200),
    phone VARCHAR(20),
    age INTEGER,
    gender VARCHAR(10),
    city VARCHAR(100),
    state VARCHAR(100),
    country VARCHAR(100),
    postal_code VARCHAR(20),
    customer_segment VARCHAR(50),
    registration_date DATE,
    is_active BOOLEAN,
    effective_date DATE,
    expiry_date DATE,
    is_current BOOLEAN DEFAULT TRUE
);

CREATE TABLE IF NOT EXISTS staging.dim_products (
    product_key SERIAL PRIMARY KEY,
    product_id VARCHAR(255) UNIQUE,
    product_name VARCHAR(500),
    description TEXT,
    category VARCHAR(200),
    subcategory VARCHAR(200),
    brand VARCHAR(200),
    current_price DECIMAL(10,2),
    cost DECIMAL(10,2),
    margin_percent DECIMAL(5,2),
    weight DECIMAL(8,2),
    is_active BOOLEAN,
    effective_date DATE,
    expiry_date DATE,
    is_current BOOLEAN DEFAULT TRUE
);

CREATE TABLE IF NOT EXISTS staging.dim_date (
    date_key INTEGER PRIMARY KEY,
    full_date DATE,
    day_of_week INTEGER,
    day_name VARCHAR(10),
    day_of_month INTEGER,
    day_of_year INTEGER,
    week_of_year INTEGER,
    month_number INTEGER,
    month_name VARCHAR(10),
    quarter INTEGER,
    year INTEGER,
    is_weekend BOOLEAN,
    is_holiday BOOLEAN,
    season VARCHAR(10)
);

CREATE TABLE IF NOT EXISTS staging.fact_transactions (
    transaction_key SERIAL PRIMARY KEY,
    transaction_id VARCHAR(255),
    customer_key INTEGER,
    product_key INTEGER,
    date_key INTEGER,
    quantity INTEGER,
    unit_price DECIMAL(10,2),
    discount_amount DECIMAL(10,2),
    tax_amount DECIMAL(10,2),
    total_amount DECIMAL(10,2),
    payment_method VARCHAR(50),
    transaction_status VARCHAR(50),
    FOREIGN KEY (customer_key) REFERENCES staging.dim_customers(customer_key),
    FOREIGN KEY (product_key) REFERENCES staging.dim_products(product_key),
    FOREIGN KEY (date_key) REFERENCES staging.dim_date(date_key)
);

CREATE TABLE IF NOT EXISTS staging.fact_web_events (
    event_key SERIAL PRIMARY KEY,
    event_id VARCHAR(255),
    customer_key INTEGER,
    date_key INTEGER,
    time_key INTEGER,
    session_id VARCHAR(255),
    event_type VARCHAR(100),
    page_category VARCHAR(100),
    referrer_type VARCHAR(100),
    device_type VARCHAR(50),
    browser VARCHAR(50),
    operating_system VARCHAR(50),
    duration_seconds INTEGER,
    FOREIGN KEY (customer_key) REFERENCES staging.dim_customers(customer_key),
    FOREIGN KEY (date_key) REFERENCES staging.dim_date(date_key)
);

-- Warehouse tables (final dimensional model)
CREATE TABLE IF NOT EXISTS warehouse.dim_customers AS SELECT * FROM staging.dim_customers WHERE 1=0;
CREATE TABLE IF NOT EXISTS warehouse.dim_products AS SELECT * FROM staging.dim_products WHERE 1=0;
CREATE TABLE IF NOT EXISTS warehouse.dim_date AS SELECT * FROM staging.dim_date WHERE 1=0;
CREATE TABLE IF NOT EXISTS warehouse.fact_transactions AS SELECT * FROM staging.fact_transactions WHERE 1=0;
CREATE TABLE IF NOT EXISTS warehouse.fact_web_events AS SELECT * FROM staging.fact_web_events WHERE 1=0;

-- Analytics tables (aggregated data for reporting)
CREATE TABLE IF NOT EXISTS analytics.daily_sales_summary (
    date_key INTEGER,
    total_transactions INTEGER,
    total_revenue DECIMAL(12,2),
    total_customers INTEGER,
    average_order_value DECIMAL(10,2),
    top_category VARCHAR(200),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (date_key)
);

CREATE TABLE IF NOT EXISTS analytics.customer_metrics (
    customer_key INTEGER,
    total_orders INTEGER,
    total_spent DECIMAL(12,2),
    average_order_value DECIMAL(10,2),
    days_since_last_order INTEGER,
    favorite_category VARCHAR(200),
    customer_lifetime_value DECIMAL(12,2),
    churn_probability DECIMAL(5,4),
    last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (customer_key)
);

CREATE TABLE IF NOT EXISTS analytics.product_performance (
    product_key INTEGER,
    total_sold INTEGER,
    total_revenue DECIMAL(12,2),
    avg_rating DECIMAL(3,2),
    inventory_turnover DECIMAL(8,2),
    profit_margin DECIMAL(5,2),
    days_since_last_sale INTEGER,
    reorder_point INTEGER,
    last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (product_key)
);

-- Create indexes for better performance
CREATE INDEX IF NOT EXISTS idx_raw_web_events_timestamp ON raw.web_events(timestamp);
CREATE INDEX IF NOT EXISTS idx_raw_web_events_user_id ON raw.web_events(user_id);
CREATE INDEX IF NOT EXISTS idx_raw_transactions_date ON raw.transactions(transaction_date);
CREATE INDEX IF NOT EXISTS idx_raw_transactions_user_id ON raw.transactions(user_id);
CREATE INDEX IF NOT EXISTS idx_staging_fact_transactions_date ON staging.fact_transactions(date_key);
CREATE INDEX IF NOT EXISTS idx_staging_fact_transactions_customer ON staging.fact_transactions(customer_key);
CREATE INDEX IF NOT EXISTS idx_staging_fact_transactions_product ON staging.fact_transactions(product_key);

-- Create views for common queries
CREATE OR REPLACE VIEW analytics.sales_by_month AS
SELECT 
    d.year,
    d.month_name,
    COUNT(*) as total_transactions,
    SUM(f.total_amount) as total_revenue,
    AVG(f.total_amount) as avg_order_value,
    COUNT(DISTINCT f.customer_key) as unique_customers
FROM warehouse.fact_transactions f
JOIN warehouse.dim_date d ON f.date_key = d.date_key
GROUP BY d.year, d.month_number, d.month_name
ORDER BY d.year, d.month_number;

CREATE OR REPLACE VIEW analytics.top_products AS
SELECT 
    p.product_name,
    p.category,
    p.brand,
    SUM(f.quantity) as total_sold,
    SUM(f.total_amount) as total_revenue,
    AVG(f.unit_price) as avg_price
FROM warehouse.fact_transactions f
JOIN warehouse.dim_products p ON f.product_key = p.product_key
GROUP BY p.product_key, p.product_name, p.category, p.brand
ORDER BY total_revenue DESC;

-- Grant permissions
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA raw TO postgres;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA staging TO postgres;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA warehouse TO postgres;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA analytics TO postgres;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA staging TO postgres;

-- Insert sample date dimension data
INSERT INTO staging.dim_date (date_key, full_date, day_of_week, day_name, day_of_month, day_of_year, week_of_year, month_number, month_name, quarter, year, is_weekend, is_holiday, season)
SELECT 
    CAST(TO_CHAR(date_series, 'YYYYMMDD') AS INTEGER) as date_key,
    date_series as full_date,
    EXTRACT(DOW FROM date_series) as day_of_week,
    TO_CHAR(date_series, 'Day') as day_name,
    EXTRACT(DAY FROM date_series) as day_of_month,
    EXTRACT(DOY FROM date_series) as day_of_year,
    EXTRACT(WEEK FROM date_series) as week_of_year,
    EXTRACT(MONTH FROM date_series) as month_number,
    TO_CHAR(date_series, 'Month') as month_name,
    EXTRACT(QUARTER FROM date_series) as quarter,
    EXTRACT(YEAR FROM date_series) as year,
    CASE WHEN EXTRACT(DOW FROM date_series) IN (0, 6) THEN TRUE ELSE FALSE END as is_weekend,
    FALSE as is_holiday,
    CASE 
        WHEN EXTRACT(MONTH FROM date_series) IN (12, 1, 2) THEN 'Winter'
        WHEN EXTRACT(MONTH FROM date_series) IN (3, 4, 5) THEN 'Spring'
        WHEN EXTRACT(MONTH FROM date_series) IN (6, 7, 8) THEN 'Summer'
        ELSE 'Fall'
    END as season
FROM generate_series('2023-01-01'::date, '2025-12-31'::date, '1 day'::interval) date_series
ON CONFLICT (date_key) DO NOTHING;