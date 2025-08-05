#!/usr/bin/env python3
"""
ETL Pipeline for E-Commerce Data Transformation
Transforms raw data into staging and warehouse tables.
"""

import logging
from datetime import datetime, timedelta
from typing import Dict, List, Optional
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class ECommerceETLPipeline:
    """ETL pipeline for e-commerce data transformation."""
    
    def __init__(self, app_name: str = "ECommerceETL"):
        """Initialize Spark session and configurations."""
        self.spark = SparkSession.builder \
            .appName(app_name) \
            .config("spark.sql.adaptive.enabled", "true") \
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
            .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
            .getOrCreate()
        
        self.spark.sparkContext.setLogLevel("WARN")
        logger.info("ETL Pipeline initialized")
        
        # Database configuration
        self.postgres_properties = {
            "user": "postgres",
            "password": "postgres",
            "driver": "org.postgresql.Driver"
        }
        self.postgres_url = "jdbc:postgresql://localhost:5432/ecommerce_dw"
    
    def load_raw_data(self, table_name: str):
        """Load raw data from PostgreSQL."""
        return self.spark.read \
            .jdbc(self.postgres_url, table_name, properties=self.postgres_properties)
    
    def save_to_staging(self, df, table_name: str, mode: str = "overwrite"):
        """Save transformed data to staging tables."""
        df.write \
            .jdbc(self.postgres_url, f"staging.{table_name}", mode, self.postgres_properties)
        logger.info(f"Saved {df.count()} records to staging.{table_name}")
    
    def save_to_warehouse(self, df, table_name: str, mode: str = "overwrite"):
        """Save final data to warehouse tables."""
        df.write \
            .jdbc(self.postgres_url, f"warehouse.{table_name}", mode, self.postgres_properties)
        logger.info(f"Saved {df.count()} records to warehouse.{table_name}")
    
    def transform_customers(self):
        """Transform raw customer data to dimensional model."""
        logger.info("Transforming customer data...")
        
        raw_customers = self.load_raw_data("raw.customers")
        
        # Clean and transform customer data
        dim_customers = raw_customers \
            .withColumn("address_parsed", from_json(col("address"), 
                       StructType([
                           StructField("street", StringType(), True),
                           StructField("city", StringType(), True),
                           StructField("state", StringType(), True),
                           StructField("country", StringType(), True),
                           StructField("postal_code", StringType(), True)
                       ]))) \
            .withColumn("age", 
                       floor(datediff(current_date(), col("date_of_birth")) / 365.25)) \
            .withColumn("full_name", 
                       concat_ws(" ", col("first_name"), col("last_name"))) \
            .withColumn("is_active", 
                       when(col("last_login") >= date_sub(current_date(), 90), True)
                       .otherwise(False)) \
            .withColumn("effective_date", current_date()) \
            .withColumn("expiry_date", lit("2999-12-31").cast("date")) \
            .withColumn("is_current", lit(True)) \
            .select(
                col("customer_id"),
                col("email"),
                col("full_name"),
                col("phone"),
                col("age"),
                col("gender"),
                col("address_parsed.city").alias("city"),
                col("address_parsed.state").alias("state"),
                col("address_parsed.country").alias("country"),
                col("address_parsed.postal_code").alias("postal_code"),
                col("customer_segment"),
                to_date(col("registration_date")).alias("registration_date"),
                col("is_active"),
                col("effective_date"),
                col("expiry_date"),
                col("is_current")
            )
        
        # Save to staging
        self.save_to_staging(dim_customers, "dim_customers")
        
        return dim_customers
    
    def transform_products(self):
        """Transform raw product data to dimensional model."""
        logger.info("Transforming product data...")
        
        raw_products = self.load_raw_data("raw.products")
        
        # Clean and transform product data
        dim_products = raw_products \
            .withColumn("margin_percent", 
                       round(((col("price") - col("cost")) / col("price")) * 100, 2)) \
            .withColumn("is_active", 
                       when(col("inventory_count") > 0, True).otherwise(False)) \
            .withColumn("effective_date", current_date()) \
            .withColumn("expiry_date", lit("2999-12-31").cast("date")) \
            .withColumn("is_current", lit(True)) \
            .select(
                col("product_id"),
                col("name").alias("product_name"),
                col("description"),
                col("category"),
                col("subcategory"),
                col("brand"),
                col("price").alias("current_price"),
                col("cost"),
                col("margin_percent"),
                col("weight"),
                col("is_active"),
                col("effective_date"),
                col("expiry_date"),
                col("is_current")
            )
        
        # Save to staging
        self.save_to_staging(dim_products, "dim_products")
        
        return dim_products
    
    def transform_transactions(self):
        """Transform raw transaction data to fact table."""
        logger.info("Transforming transaction data...")
        
        # Load raw data and dimensions
        raw_transactions = self.load_raw_data("raw.transactions")
        dim_customers = self.load_raw_data("staging.dim_customers")
        dim_products = self.load_raw_data("staging.dim_products")
        dim_date = self.load_raw_data("staging.dim_date")
        
        # Create date key for transactions
        transactions_with_date_key = raw_transactions \
            .withColumn("transaction_date_only", to_date(col("transaction_date"))) \
            .withColumn("date_key", 
                       date_format(col("transaction_date_only"), "yyyyMMdd").cast("int"))
        
        # Join with dimension tables to get surrogate keys
        fact_transactions = transactions_with_date_key \
            .join(dim_customers.select("customer_id", "customer_key"), 
                  transactions_with_date_key.user_id == dim_customers.customer_id, "left") \
            .join(dim_products.select("product_id", "product_key"), 
                  "product_id", "left") \
            .join(dim_date.select("date_key"), "date_key", "left") \
            .filter(col("status") == "completed") \
            .select(
                col("transaction_id"),
                coalesce(col("customer_key"), lit(-1)).alias("customer_key"),
                coalesce(col("product_key"), lit(-1)).alias("product_key"),
                col("date_key"),
                col("quantity"),
                col("price").alias("unit_price"),
                col("discount").alias("discount_amount"),
                col("tax").alias("tax_amount"),
                col("total_amount"),
                col("payment_method"),
                col("status").alias("transaction_status")
            )
        
        # Save to staging
        self.save_to_staging(fact_transactions, "fact_transactions")
        
        return fact_transactions
    
    def transform_web_events(self):
        """Transform raw web events to fact table."""
        logger.info("Transforming web events data...")
        
        # Load raw data and dimensions
        raw_events = self.load_raw_data("raw.web_events")
        dim_customers = self.load_raw_data("staging.dim_customers")
        dim_date = self.load_raw_data("staging.dim_date")
        
        # Parse properties and extract device info
        events_parsed = raw_events \
            .withColumn("properties_parsed", from_json(col("properties"), 
                       MapType(StringType(), StringType()))) \
            .withColumn("event_date", to_date(col("timestamp"))) \
            .withColumn("date_key", 
                       date_format(col("event_date"), "yyyyMMdd").cast("int")) \
            .withColumn("time_key", 
                       hour(col("timestamp")) * 100 + minute(col("timestamp")))
        
        # Extract page category from URL
        events_with_category = events_parsed \
            .withColumn("page_category", 
                       when(col("page_url").contains("/product/"), "Product")
                       .when(col("page_url").contains("/category/"), "Category")
                       .when(col("page_url").contains("/cart"), "Cart")
                       .when(col("page_url").contains("/checkout"), "Checkout")
                       .when(col("page_url").contains("/search"), "Search")
                       .otherwise("Other"))
        
        # Extract referrer type
        events_with_referrer = events_with_category \
            .withColumn("referrer_type",
                       when(col("referrer_url").isNull(), "Direct")
                       .when(col("referrer_url").contains("google"), "Search Engine")
                       .when(col("referrer_url").contains("facebook"), "Social Media")
                       .when(col("referrer_url").contains("email"), "Email")
                       .otherwise("Other Website"))
        
        # Extract device info from user agent
        events_with_device = events_with_referrer \
            .withColumn("device_type",
                       when(col("user_agent").contains("Mobile"), "Mobile")
                       .when(col("user_agent").contains("Tablet"), "Tablet")
                       .otherwise("Desktop")) \
            .withColumn("browser",
                       when(col("user_agent").contains("Chrome"), "Chrome")
                       .when(col("user_agent").contains("Firefox"), "Firefox")
                       .when(col("user_agent").contains("Safari"), "Safari")
                       .when(col("user_agent").contains("Edge"), "Edge")
                       .otherwise("Other")) \
            .withColumn("operating_system",
                       when(col("user_agent").contains("Windows"), "Windows")
                       .when(col("user_agent").contains("Mac"), "macOS")
                       .when(col("user_agent").contains("Linux"), "Linux")
                       .when(col("user_agent").contains("Android"), "Android")
                       .when(col("user_agent").contains("iOS"), "iOS")
                       .otherwise("Other"))
        
        # Join with dimension tables
        fact_web_events = events_with_device \
            .join(dim_customers.select("customer_id", "customer_key"), 
                  events_with_device.user_id == dim_customers.customer_id, "left") \
            .join(dim_date.select("date_key"), "date_key", "left") \
            .select(
                col("event_id"),
                coalesce(col("customer_key"), lit(-1)).alias("customer_key"),
                col("date_key"),
                col("time_key"),
                col("session_id"),
                col("event_type"),
                col("page_category"),
                col("referrer_type"),
                col("device_type"),
                col("browser"),
                col("operating_system"),
                lit(0).alias("duration_seconds")  # Placeholder for session duration calculation
            )
        
        # Save to staging
        self.save_to_staging(fact_web_events, "fact_web_events")
        
        return fact_web_events
    
    def calculate_session_durations(self):
        """Calculate session durations for web events."""
        logger.info("Calculating session durations...")
        
        # Load web events
        web_events = self.load_raw_data("raw.web_events")
        
        # Calculate session durations
        window_spec = Window.partitionBy("session_id").orderBy("timestamp")
        
        session_durations = web_events \
            .withColumn("next_timestamp", lead("timestamp").over(window_spec)) \
            .withColumn("duration_seconds", 
                       when(col("next_timestamp").isNotNull(),
                            (unix_timestamp("next_timestamp") - unix_timestamp("timestamp")))
                       .otherwise(0)) \
            .select("event_id", "duration_seconds")
        
        # Update staging table with durations
        # Note: In a real implementation, you'd use MERGE or UPDATE statements
        logger.info("Session durations calculated (update logic would be implemented here)")
        
        return session_durations
    
    def create_aggregated_tables(self):
        """Create aggregated analytics tables."""
        logger.info("Creating aggregated analytics tables...")
        
        # Load fact tables
        fact_transactions = self.load_raw_data("staging.fact_transactions")
        fact_web_events = self.load_raw_data("staging.fact_web_events")
        dim_date = self.load_raw_data("staging.dim_date")
        dim_customers = self.load_raw_data("staging.dim_customers")
        dim_products = self.load_raw_data("staging.dim_products")
        
        # Daily sales summary
        daily_sales = fact_transactions \
            .join(dim_date, "date_key") \
            .join(dim_products, "product_key") \
            .groupBy("date_key") \
            .agg(
                count("*").alias("total_transactions"),
                sum("total_amount").alias("total_revenue"),
                countDistinct("customer_key").alias("total_customers"),
                avg("total_amount").alias("average_order_value")
            ) \
            .withColumn("created_at", current_timestamp())
        
        # Get top category for each day
        daily_category = fact_transactions \
            .join(dim_products, "product_key") \
            .groupBy("date_key", "category") \
            .agg(sum("total_amount").alias("category_revenue")) \
            .withColumn("rank", row_number().over(
                Window.partitionBy("date_key").orderBy(desc("category_revenue")))) \
            .filter(col("rank") == 1) \
            .select("date_key", col("category").alias("top_category"))
        
        # Combine daily sales with top category
        daily_sales_final = daily_sales \
            .join(daily_category, "date_key", "left") \
            .select(
                col("date_key"),
                col("total_transactions"),
                round(col("total_revenue"), 2).alias("total_revenue"),
                col("total_customers"),
                round(col("average_order_value"), 2).alias("average_order_value"),
                col("top_category"),
                col("created_at")
            )
        
        # Save daily sales summary
        daily_sales_final.write \
            .jdbc(self.postgres_url, "analytics.daily_sales_summary", 
                  "overwrite", self.postgres_properties)
        
        # Customer metrics
        customer_metrics = fact_transactions \
            .groupBy("customer_key") \
            .agg(
                count("*").alias("total_orders"),
                sum("total_amount").alias("total_spent"),
                avg("total_amount").alias("average_order_value"),
                max("date_key").alias("last_order_date_key")
            ) \
            .join(dim_date.select("date_key", "full_date"), 
                  col("last_order_date_key") == dim_date.date_key, "left") \
            .withColumn("days_since_last_order", 
                       datediff(current_date(), col("full_date"))) \
            .withColumn("last_updated", current_timestamp())
        
        # Get favorite category for each customer
        customer_category = fact_transactions \
            .join(dim_products, "product_key") \
            .groupBy("customer_key", "category") \
            .agg(sum("total_amount").alias("category_spent")) \
            .withColumn("rank", row_number().over(
                Window.partitionBy("customer_key").orderBy(desc("category_spent")))) \
            .filter(col("rank") == 1) \
            .select("customer_key", col("category").alias("favorite_category"))
        
        # Combine customer metrics
        customer_metrics_final = customer_metrics \
            .join(customer_category, "customer_key", "left") \
            .withColumn("customer_lifetime_value", col("total_spent")) \
            .withColumn("churn_probability", 
                       when(col("days_since_last_order") > 180, 0.8)
                       .when(col("days_since_last_order") > 90, 0.5)
                       .when(col("days_since_last_order") > 30, 0.2)
                       .otherwise(0.1)) \
            .select(
                col("customer_key"),
                col("total_orders"),
                round(col("total_spent"), 2).alias("total_spent"),
                round(col("average_order_value"), 2).alias("average_order_value"),
                col("days_since_last_order"),
                col("favorite_category"),
                round(col("customer_lifetime_value"), 2).alias("customer_lifetime_value"),
                col("churn_probability"),
                col("last_updated")
            )
        
        # Save customer metrics
        customer_metrics_final.write \
            .jdbc(self.postgres_url, "analytics.customer_metrics", 
                  "overwrite", self.postgres_properties)
        
        # Product performance
        product_performance = fact_transactions \
            .groupBy("product_key") \
            .agg(
                sum("quantity").alias("total_sold"),
                sum("total_amount").alias("total_revenue"),
                avg("unit_price").alias("avg_price"),
                max("date_key").alias("last_sale_date_key")
            ) \
            .join(dim_date.select("date_key", "full_date"), 
                  col("last_sale_date_key") == dim_date.date_key, "left") \
            .join(dim_products.select("product_key", "current_price", "cost"), "product_key") \
            .withColumn("days_since_last_sale", 
                       datediff(current_date(), col("full_date"))) \
            .withColumn("profit_margin", 
                       round(((col("current_price") - col("cost")) / col("current_price")) * 100, 2)) \
            .withColumn("inventory_turnover", 
                       round(col("total_sold") / 30.0, 2))  # Simplified calculation \
            .withColumn("reorder_point", 
                       when(col("days_since_last_sale") > 30, col("total_sold") / 10)
                       .otherwise(col("total_sold") / 5)) \
            .withColumn("last_updated", current_timestamp()) \
            .select(
                col("product_key"),
                col("total_sold"),
                round(col("total_revenue"), 2).alias("total_revenue"),
                lit(4.5).alias("avg_rating"),  # Placeholder
                col("inventory_turnover"),
                col("profit_margin"),
                col("days_since_last_sale"),
                col("reorder_point").cast("int"),
                col("last_updated")
            )
        
        # Save product performance
        product_performance.write \
            .jdbc(self.postgres_url, "analytics.product_performance", 
                  "overwrite", self.postgres_properties)
        
        logger.info("Aggregated analytics tables created")
    
    def promote_to_warehouse(self):
        """Promote staging data to warehouse tables."""
        logger.info("Promoting staging data to warehouse...")
        
        # List of tables to promote
        tables = ["dim_customers", "dim_products", "dim_date", 
                 "fact_transactions", "fact_web_events"]
        
        for table in tables:
            try:
                staging_data = self.load_raw_data(f"staging.{table}")
                self.save_to_warehouse(staging_data, table)
                logger.info(f"Promoted {table} to warehouse")
            except Exception as e:
                logger.error(f"Failed to promote {table}: {e}")
    
    def run_full_etl(self):
        """Run the complete ETL pipeline."""
        logger.info("Starting full ETL pipeline...")
        
        try:
            # Extract and Transform
            self.transform_customers()
            self.transform_products()
            self.transform_transactions()
            self.transform_web_events()
            
            # Calculate derived metrics
            self.calculate_session_durations()
            
            # Create aggregated tables
            self.create_aggregated_tables()
            
            # Promote to warehouse
            self.promote_to_warehouse()
            
            logger.info("ETL pipeline completed successfully")
            
        except Exception as e:
            logger.error(f"ETL pipeline failed: {e}")
            raise
    
    def stop(self):
        """Stop Spark session."""
        if self.spark:
            self.spark.stop()
            logger.info("ETL Pipeline stopped")

def main():
    """Main function to run ETL pipeline."""
    import argparse
    
    parser = argparse.ArgumentParser(description='E-Commerce ETL Pipeline')
    parser.add_argument('--step', 
                       choices=['customers', 'products', 'transactions', 'events', 
                               'aggregates', 'promote', 'full'],
                       default='full', help='ETL step to run')
    
    args = parser.parse_args()
    
    etl = ECommerceETLPipeline()
    
    try:
        if args.step == 'customers':
            etl.transform_customers()
        elif args.step == 'products':
            etl.transform_products()
        elif args.step == 'transactions':
            etl.transform_transactions()
        elif args.step == 'events':
            etl.transform_web_events()
        elif args.step == 'aggregates':
            etl.create_aggregated_tables()
        elif args.step == 'promote':
            etl.promote_to_warehouse()
        elif args.step == 'full':
            etl.run_full_etl()
    
    except Exception as e:
        logger.error(f"ETL execution failed: {e}")
    finally:
        etl.stop()

if __name__ == "__main__":
    main()