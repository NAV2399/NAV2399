#!/usr/bin/env python3
"""
Spark Batch Processing for E-Commerce Historical Analytics
Processes batch data for deep analytics and machine learning features.
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window
import logging

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class ECommerceBatchProcessor:
    """Batch processor for e-commerce historical data analysis."""
    
    def __init__(self, app_name: str = "ECommerceBatchProcessor"):
        """Initialize Spark session for batch processing."""
        self.spark = SparkSession.builder \
            .appName(app_name) \
            .config("spark.sql.adaptive.enabled", "true") \
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
            .config("spark.sql.adaptive.skewJoin.enabled", "true") \
            .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
            .config("spark.sql.execution.arrow.pyspark.enabled", "true") \
            .getOrCreate()
        
        self.spark.sparkContext.setLogLevel("WARN")
        logger.info("Spark session initialized for batch processing")
        
        # Database configuration
        self.postgres_properties = {
            "user": "postgres",
            "password": "postgres",
            "driver": "org.postgresql.Driver"
        }
        self.postgres_url = "jdbc:postgresql://localhost:5432/ecommerce_dw"
    
    def load_data(self, table_name: str):
        """Load data from PostgreSQL."""
        return self.spark.read \
            .jdbc(self.postgres_url, table_name, properties=self.postgres_properties)
    
    def save_data(self, df, table_name: str, mode: str = "overwrite"):
        """Save data to PostgreSQL."""
        df.write \
            .jdbc(self.postgres_url, table_name, mode, self.postgres_properties)
    
    def customer_segmentation(self):
        """Perform customer segmentation analysis."""
        logger.info("Starting customer segmentation analysis...")
        
        # Load data
        customers = self.load_data("raw.customers")
        transactions = self.load_data("raw.transactions")
        
        # Calculate customer metrics
        customer_metrics = transactions \
            .filter(col("status") == "completed") \
            .groupBy("user_id") \
            .agg(
                count("*").alias("total_orders"),
                sum("total_amount").alias("total_spent"),
                avg("total_amount").alias("avg_order_value"),
                min("transaction_date").alias("first_purchase"),
                max("transaction_date").alias("last_purchase"),
                countDistinct("product_id").alias("unique_products")
            ) \
            .withColumn(
                "days_since_first_purchase",
                datediff(current_date(), col("first_purchase"))
            ) \
            .withColumn(
                "days_since_last_purchase",
                datediff(current_date(), col("last_purchase"))
            ) \
            .withColumn(
                "purchase_frequency",
                col("total_orders") / (col("days_since_first_purchase") + 1)
            )
        
        # RFM Analysis (Recency, Frequency, Monetary)
        rfm_analysis = customer_metrics \
            .withColumn(
                "recency_score",
                when(col("days_since_last_purchase") <= 30, 5)
                .when(col("days_since_last_purchase") <= 60, 4)
                .when(col("days_since_last_purchase") <= 90, 3)
                .when(col("days_since_last_purchase") <= 180, 2)
                .otherwise(1)
            ) \
            .withColumn(
                "frequency_score",
                when(col("total_orders") >= 20, 5)
                .when(col("total_orders") >= 15, 4)
                .when(col("total_orders") >= 10, 3)
                .when(col("total_orders") >= 5, 2)
                .otherwise(1)
            ) \
            .withColumn(
                "monetary_score",
                when(col("total_spent") >= 2000, 5)
                .when(col("total_spent") >= 1000, 4)
                .when(col("total_spent") >= 500, 3)
                .when(col("total_spent") >= 200, 2)
                .otherwise(1)
            ) \
            .withColumn(
                "rfm_score",
                concat(col("recency_score"), col("frequency_score"), col("monetary_score"))
            ) \
            .withColumn(
                "customer_segment",
                when(col("rfm_score").isin("555", "554", "544", "545", "454", "455", "445"), "Champions")
                .when(col("rfm_score").isin("543", "444", "435", "355", "354", "345", "344", "335"), "Loyal Customers")
                .when(col("rfm_score").isin("512", "511", "422", "421", "412", "411", "311"), "Potential Loyalists")
                .when(col("rfm_score").isin("155", "154", "144", "214", "215", "115", "114"), "New Customers")
                .when(col("rfm_score").isin("155", "254", "245", "253", "252", "243", "242"), "Promising")
                .when(col("rfm_score").isin("331", "321", "231", "241", "251"), "Need Attention")
                .when(col("rfm_score").isin("155", "132", "231", "241", "251"), "About to Sleep")
                .when(col("rfm_score").isin("155", "142", "231", "241", "251"), "At Risk")
                .when(col("rfm_score").isin("155", "111", "112", "121", "131", "141", "151"), "Cannot Lose Them")
                .otherwise("Lost")
            )
        
        # Join with customer data
        customer_segmentation = customers \
            .join(rfm_analysis, customers.customer_id == rfm_analysis.user_id, "left") \
            .select(
                customers.customer_id,
                customers.email,
                concat(customers.first_name, lit(" "), customers.last_name).alias("full_name"),
                customers.customer_segment.alias("original_segment"),
                coalesce(rfm_analysis.customer_segment, lit("Inactive")).alias("rfm_segment"),
                coalesce(rfm_analysis.total_orders, lit(0)).alias("total_orders"),
                coalesce(rfm_analysis.total_spent, lit(0.0)).alias("total_spent"),
                coalesce(rfm_analysis.avg_order_value, lit(0.0)).alias("avg_order_value"),
                rfm_analysis.days_since_last_purchase,
                rfm_analysis.rfm_score
            )
        
        # Save results
        self.save_data(customer_segmentation, "analytics.customer_segmentation")
        logger.info("Customer segmentation analysis completed")
        
        # Show summary
        customer_segmentation.groupBy("rfm_segment").count().show()
        
        return customer_segmentation
    
    def product_recommendation(self):
        """Generate product recommendations using collaborative filtering."""
        logger.info("Starting product recommendation analysis...")
        
        # Load data
        transactions = self.load_data("raw.transactions") \
            .filter(col("status") == "completed")
        products = self.load_data("raw.products")
        
        # Market basket analysis - find frequently bought together items
        user_products = transactions \
            .groupBy("user_id") \
            .agg(collect_set("product_id").alias("products"))
        
        # Create product pairs
        product_pairs = user_products \
            .select(
                explode(col("products")).alias("product_a")
            ) \
            .crossJoin(
                user_products.select(
                    explode(col("products")).alias("product_b")
                )
            ) \
            .filter(col("product_a") != col("product_b")) \
            .groupBy("product_a", "product_b") \
            .count() \
            .filter(col("count") >= 5)  # At least 5 co-occurrences
        
        # Calculate support and confidence
        product_support = transactions \
            .groupBy("product_id") \
            .agg(countDistinct("user_id").alias("support"))
        
        recommendations = product_pairs \
            .join(product_support.alias("support_a"), 
                  col("product_a") == col("support_a.product_id")) \
            .join(product_support.alias("support_b"), 
                  col("product_b") == col("support_b.product_id")) \
            .withColumn("confidence", col("count") / col("support_a.support")) \
            .withColumn("lift", col("confidence") / (col("support_b.support") / 
                       transactions.select(countDistinct("user_id")).collect()[0][0])) \
            .filter(col("confidence") >= 0.1) \
            .filter(col("lift") >= 1.1) \
            .select(
                col("product_a").alias("source_product"),
                col("product_b").alias("recommended_product"),
                col("count").alias("co_occurrences"),
                round(col("confidence"), 3).alias("confidence"),
                round(col("lift"), 3).alias("lift")
            ) \
            .orderBy(col("confidence").desc())
        
        # Join with product names
        recommendations_with_names = recommendations \
            .join(products.alias("p1"), 
                  col("source_product") == col("p1.product_id")) \
            .join(products.alias("p2"), 
                  col("recommended_product") == col("p2.product_id")) \
            .select(
                col("source_product"),
                col("p1.name").alias("source_product_name"),
                col("p1.category").alias("source_category"),
                col("recommended_product"),
                col("p2.name").alias("recommended_product_name"),
                col("p2.category").alias("recommended_category"),
                col("co_occurrences"),
                col("confidence"),
                col("lift")
            )
        
        # Save results
        self.save_data(recommendations_with_names, "analytics.product_recommendations")
        logger.info("Product recommendation analysis completed")
        
        # Show top recommendations
        recommendations_with_names.limit(20).show(truncate=False)
        
        return recommendations_with_names
    
    def sales_forecasting_features(self):
        """Generate features for sales forecasting."""
        logger.info("Starting sales forecasting feature generation...")
        
        # Load data
        transactions = self.load_data("raw.transactions") \
            .filter(col("status") == "completed")
        products = self.load_data("raw.products")
        
        # Daily sales aggregation
        daily_sales = transactions \
            .withColumn("date", to_date(col("transaction_date"))) \
            .groupBy("date", "product_id") \
            .agg(
                sum("quantity").alias("units_sold"),
                sum("total_amount").alias("revenue"),
                count("*").alias("transaction_count"),
                countDistinct("user_id").alias("unique_customers")
            )
        
        # Add time-based features
        sales_features = daily_sales \
            .withColumn("year", year(col("date"))) \
            .withColumn("month", month(col("date"))) \
            .withColumn("day_of_month", dayofmonth(col("date"))) \
            .withColumn("day_of_week", dayofweek(col("date"))) \
            .withColumn("day_of_year", dayofyear(col("date"))) \
            .withColumn("week_of_year", weekofyear(col("date"))) \
            .withColumn("quarter", quarter(col("date"))) \
            .withColumn("is_weekend", 
                       when(col("day_of_week").isin(1, 7), 1).otherwise(0))
        
        # Add lag features (previous day, week, month)
        window_spec = Window.partitionBy("product_id").orderBy("date")
        
        sales_with_lags = sales_features \
            .withColumn("units_sold_lag_1", lag("units_sold", 1).over(window_spec)) \
            .withColumn("units_sold_lag_7", lag("units_sold", 7).over(window_spec)) \
            .withColumn("units_sold_lag_30", lag("units_sold", 30).over(window_spec)) \
            .withColumn("revenue_lag_1", lag("revenue", 1).over(window_spec)) \
            .withColumn("revenue_lag_7", lag("revenue", 7).over(window_spec)) \
            .withColumn("revenue_lag_30", lag("revenue", 30).over(window_spec))
        
        # Add moving averages
        sales_with_ma = sales_with_lags \
            .withColumn("units_sold_ma_7", 
                       avg("units_sold").over(window_spec.rowsBetween(-6, 0))) \
            .withColumn("units_sold_ma_30", 
                       avg("units_sold").over(window_spec.rowsBetween(-29, 0))) \
            .withColumn("revenue_ma_7", 
                       avg("revenue").over(window_spec.rowsBetween(-6, 0))) \
            .withColumn("revenue_ma_30", 
                       avg("revenue").over(window_spec.rowsBetween(-29, 0)))
        
        # Join with product information
        final_features = sales_with_ma \
            .join(products, "product_id") \
            .select(
                col("date"),
                col("product_id"),
                col("name").alias("product_name"),
                col("category"),
                col("subcategory"),
                col("brand"),
                col("price"),
                col("units_sold"),
                col("revenue"),
                col("transaction_count"),
                col("unique_customers"),
                col("year"), col("month"), col("day_of_month"),
                col("day_of_week"), col("day_of_year"), col("week_of_year"),
                col("quarter"), col("is_weekend"),
                col("units_sold_lag_1"), col("units_sold_lag_7"), col("units_sold_lag_30"),
                col("revenue_lag_1"), col("revenue_lag_7"), col("revenue_lag_30"),
                round(col("units_sold_ma_7"), 2).alias("units_sold_ma_7"),
                round(col("units_sold_ma_30"), 2).alias("units_sold_ma_30"),
                round(col("revenue_ma_7"), 2).alias("revenue_ma_7"),
                round(col("revenue_ma_30"), 2).alias("revenue_ma_30")
            )
        
        # Save results
        self.save_data(final_features, "analytics.sales_forecasting_features")
        logger.info("Sales forecasting features generated")
        
        return final_features
    
    def cohort_analysis(self):
        """Perform customer cohort analysis."""
        logger.info("Starting cohort analysis...")
        
        # Load data
        transactions = self.load_data("raw.transactions") \
            .filter(col("status") == "completed")
        
        # Define customer cohorts based on first purchase month
        customer_cohorts = transactions \
            .groupBy("user_id") \
            .agg(min("transaction_date").alias("first_purchase_date")) \
            .withColumn("cohort_month", 
                       date_format(col("first_purchase_date"), "yyyy-MM"))
        
        # Calculate monthly activity
        monthly_activity = transactions \
            .withColumn("transaction_month", 
                       date_format(col("transaction_date"), "yyyy-MM")) \
            .join(customer_cohorts, "user_id") \
            .withColumn("months_since_first_purchase",
                       months_between(
                           to_date(col("transaction_month"), "yyyy-MM"),
                           to_date(col("cohort_month"), "yyyy-MM")
                       ))
        
        # Calculate cohort sizes and retention
        cohort_data = monthly_activity \
            .groupBy("cohort_month", "months_since_first_purchase") \
            .agg(
                countDistinct("user_id").alias("customers"),
                sum("total_amount").alias("revenue"),
                count("*").alias("transactions")
            )
        
        # Calculate cohort sizes (month 0)
        cohort_sizes = cohort_data \
            .filter(col("months_since_first_purchase") == 0) \
            .select(
                col("cohort_month"),
                col("customers").alias("cohort_size")
            )
        
        # Calculate retention rates
        cohort_retention = cohort_data \
            .join(cohort_sizes, "cohort_month") \
            .withColumn("retention_rate", 
                       round(col("customers") / col("cohort_size"), 4)) \
            .withColumn("revenue_per_customer", 
                       round(col("revenue") / col("customers"), 2)) \
            .select(
                col("cohort_month"),
                col("months_since_first_purchase").alias("period"),
                col("cohort_size"),
                col("customers"),
                col("retention_rate"),
                col("revenue"),
                col("revenue_per_customer"),
                col("transactions")
            ) \
            .orderBy("cohort_month", "period")
        
        # Save results
        self.save_data(cohort_retention, "analytics.cohort_analysis")
        logger.info("Cohort analysis completed")
        
        # Show sample results
        cohort_retention.filter(col("period") <= 12).show()
        
        return cohort_retention
    
    def stop(self):
        """Stop Spark session."""
        if self.spark:
            self.spark.stop()
            logger.info("Spark session stopped")

def main():
    """Main function to run batch processor."""
    import argparse
    
    parser = argparse.ArgumentParser(description='E-Commerce Spark Batch Processor')
    parser.add_argument('--analysis', 
                       choices=['segmentation', 'recommendations', 'forecasting', 'cohort', 'all'],
                       default='all', help='Type of analysis to run')
    
    args = parser.parse_args()
    
    processor = ECommerceBatchProcessor()
    
    try:
        if args.analysis == 'segmentation' or args.analysis == 'all':
            processor.customer_segmentation()
        
        if args.analysis == 'recommendations' or args.analysis == 'all':
            processor.product_recommendation()
        
        if args.analysis == 'forecasting' or args.analysis == 'all':
            processor.sales_forecasting_features()
        
        if args.analysis == 'cohort' or args.analysis == 'all':
            processor.cohort_analysis()
    
    except Exception as e:
        logger.error(f"Batch processor error: {e}")
    finally:
        processor.stop()

if __name__ == "__main__":
    main()