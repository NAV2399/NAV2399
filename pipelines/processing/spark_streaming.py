#!/usr/bin/env python3
"""
Spark Structured Streaming for E-Commerce Real-time Analytics
Processes streaming data from Kafka and performs real-time analytics.
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import logging

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class ECommerceStreamProcessor:
    """Real-time stream processor for e-commerce data."""
    
    def __init__(self, app_name: str = "ECommerceStreamProcessor"):
        """Initialize Spark session for streaming."""
        self.spark = SparkSession.builder \
            .appName(app_name) \
            .config("spark.sql.adaptive.enabled", "true") \
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
            .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
            .config("spark.sql.streaming.checkpointLocation", "/tmp/spark-checkpoints") \
            .getOrCreate()
        
        self.spark.sparkContext.setLogLevel("WARN")
        logger.info("Spark session initialized for streaming")
        
        # Kafka configuration
        self.kafka_servers = "localhost:9092"
        self.kafka_options = {
            "kafka.bootstrap.servers": self.kafka_servers,
            "subscribe": "ecommerce.web.events,ecommerce.transactions",
            "startingOffsets": "latest",
            "failOnDataLoss": "false"
        }
        
        # Define schemas
        self.web_event_schema = StructType([
            StructField("event_id", StringType(), True),
            StructField("user_id", StringType(), True),
            StructField("session_id", StringType(), True),
            StructField("event_type", StringType(), True),
            StructField("page_url", StringType(), True),
            StructField("referrer_url", StringType(), True),
            StructField("user_agent", StringType(), True),
            StructField("ip_address", StringType(), True),
            StructField("timestamp", TimestampType(), True),
            StructField("properties", MapType(StringType(), StringType()), True),
            StructField("_timestamp", StringType(), True),
            StructField("_source", StringType(), True)
        ])
        
        self.transaction_schema = StructType([
            StructField("transaction_id", StringType(), True),
            StructField("user_id", StringType(), True),
            StructField("order_id", StringType(), True),
            StructField("product_id", StringType(), True),
            StructField("quantity", IntegerType(), True),
            StructField("price", DoubleType(), True),
            StructField("discount", DoubleType(), True),
            StructField("tax", DoubleType(), True),
            StructField("total_amount", DoubleType(), True),
            StructField("payment_method", StringType(), True),
            StructField("status", StringType(), True),
            StructField("transaction_date", TimestampType(), True),
            StructField("_timestamp", StringType(), True),
            StructField("_source", StringType(), True)
        ])
    
    def read_kafka_stream(self):
        """Read streaming data from Kafka."""
        return self.spark \
            .readStream \
            .format("kafka") \
            .options(**self.kafka_options) \
            .load()
    
    def process_web_events(self, kafka_df):
        """Process web events stream."""
        # Parse JSON and filter web events
        web_events = kafka_df \
            .filter(col("topic") == "ecommerce.web.events") \
            .select(
                from_json(col("value").cast("string"), self.web_event_schema).alias("data")
            ) \
            .select("data.*") \
            .withColumn("processing_time", current_timestamp())
        
        return web_events
    
    def process_transactions(self, kafka_df):
        """Process transaction stream."""
        # Parse JSON and filter transactions
        transactions = kafka_df \
            .filter(col("topic") == "ecommerce.transactions") \
            .select(
                from_json(col("value").cast("string"), self.transaction_schema).alias("data")
            ) \
            .select("data.*") \
            .withColumn("processing_time", current_timestamp())
        
        return transactions
    
    def real_time_analytics(self):
        """Perform real-time analytics on streaming data."""
        logger.info("Starting real-time analytics...")
        
        # Read Kafka stream
        kafka_df = self.read_kafka_stream()
        
        # Process web events
        web_events = self.process_web_events(kafka_df)
        
        # Process transactions
        transactions = self.process_transactions(kafka_df)
        
        # Real-time metrics for web events
        web_metrics = web_events \
            .withWatermark("timestamp", "10 minutes") \
            .groupBy(
                window(col("timestamp"), "1 minute"),
                col("event_type")
            ) \
            .agg(
                count("*").alias("event_count"),
                countDistinct("user_id").alias("unique_users"),
                countDistinct("session_id").alias("unique_sessions")
            ) \
            .select(
                col("window.start").alias("window_start"),
                col("window.end").alias("window_end"),
                col("event_type"),
                col("event_count"),
                col("unique_users"),
                col("unique_sessions")
            )
        
        # Real-time metrics for transactions
        transaction_metrics = transactions \
            .filter(col("status") == "completed") \
            .withWatermark("transaction_date", "10 minutes") \
            .groupBy(
                window(col("transaction_date"), "1 minute")
            ) \
            .agg(
                count("*").alias("transaction_count"),
                sum("total_amount").alias("total_revenue"),
                avg("total_amount").alias("avg_order_value"),
                countDistinct("user_id").alias("unique_customers")
            ) \
            .select(
                col("window.start").alias("window_start"),
                col("window.end").alias("window_end"),
                col("transaction_count"),
                round(col("total_revenue"), 2).alias("total_revenue"),
                round(col("avg_order_value"), 2).alias("avg_order_value"),
                col("unique_customers")
            )
        
        # Start streaming queries
        web_query = web_metrics.writeStream \
            .outputMode("append") \
            .format("console") \
            .option("truncate", False) \
            .trigger(processingTime="30 seconds") \
            .start()
        
        transaction_query = transaction_metrics.writeStream \
            .outputMode("append") \
            .format("console") \
            .option("truncate", False) \
            .trigger(processingTime="30 seconds") \
            .start()
        
        # Wait for termination
        try:
            web_query.awaitTermination()
            transaction_query.awaitTermination()
        except KeyboardInterrupt:
            logger.info("Stopping streaming queries...")
            web_query.stop()
            transaction_query.stop()
    
    def fraud_detection(self):
        """Real-time fraud detection on transactions."""
        logger.info("Starting fraud detection...")
        
        kafka_df = self.read_kafka_stream()
        transactions = self.process_transactions(kafka_df)
        
        # Fraud detection rules
        fraud_alerts = transactions \
            .withWatermark("transaction_date", "5 minutes") \
            .groupBy(
                col("user_id"),
                window(col("transaction_date"), "5 minutes")
            ) \
            .agg(
                count("*").alias("transaction_count"),
                sum("total_amount").alias("total_spent"),
                max("total_amount").alias("max_transaction")
            ) \
            .filter(
                (col("transaction_count") > 10) |  # More than 10 transactions in 5 minutes
                (col("total_spent") > 5000) |      # More than $5000 spent in 5 minutes
                (col("max_transaction") > 2000)    # Single transaction over $2000
            ) \
            .select(
                col("user_id"),
                col("window.start").alias("window_start"),
                col("window.end").alias("window_end"),
                col("transaction_count"),
                col("total_spent"),
                col("max_transaction"),
                lit("FRAUD_ALERT").alias("alert_type"),
                current_timestamp().alias("alert_time")
            )
        
        # Output fraud alerts
        fraud_query = fraud_alerts.writeStream \
            .outputMode("append") \
            .format("console") \
            .option("truncate", False) \
            .trigger(processingTime="10 seconds") \
            .start()
        
        try:
            fraud_query.awaitTermination()
        except KeyboardInterrupt:
            logger.info("Stopping fraud detection...")
            fraud_query.stop()
    
    def customer_journey_analysis(self):
        """Real-time customer journey analysis."""
        logger.info("Starting customer journey analysis...")
        
        kafka_df = self.read_kafka_stream()
        web_events = self.process_web_events(kafka_df)
        
        # Track customer journey
        journey_analysis = web_events \
            .withWatermark("timestamp", "30 minutes") \
            .groupBy(
                col("user_id"),
                col("session_id"),
                window(col("timestamp"), "30 minutes")
            ) \
            .agg(
                collect_list(
                    struct(
                        col("timestamp"),
                        col("event_type"),
                        col("page_url")
                    )
                ).alias("events"),
                count("*").alias("total_events"),
                first("timestamp").alias("session_start"),
                last("timestamp").alias("session_end")
            ) \
            .withColumn(
                "session_duration",
                (unix_timestamp("session_end") - unix_timestamp("session_start")) / 60
            ) \
            .select(
                col("user_id"),
                col("session_id"),
                col("window.start").alias("window_start"),
                col("total_events"),
                round(col("session_duration"), 2).alias("session_duration_minutes"),
                col("events")
            )
        
        # Output journey analysis
        journey_query = journey_analysis.writeStream \
            .outputMode("append") \
            .format("console") \
            .option("truncate", False) \
            .trigger(processingTime="60 seconds") \
            .start()
        
        try:
            journey_query.awaitTermination()
        except KeyboardInterrupt:
            logger.info("Stopping customer journey analysis...")
            journey_query.stop()
    
    def write_to_postgres(self, df, table_name: str, mode: str = "append"):
        """Write streaming data to PostgreSQL."""
        postgres_properties = {
            "user": "postgres",
            "password": "postgres",
            "driver": "org.postgresql.Driver"
        }
        
        postgres_url = "jdbc:postgresql://localhost:5432/ecommerce_dw"
        
        return df.writeStream \
            .foreachBatch(
                lambda batch_df, batch_id: batch_df.write
                .jdbc(postgres_url, table_name, mode, postgres_properties)
            ) \
            .outputMode("append") \
            .trigger(processingTime="60 seconds") \
            .start()
    
    def stop(self):
        """Stop Spark session."""
        if self.spark:
            self.spark.stop()
            logger.info("Spark session stopped")

def main():
    """Main function to run streaming processor."""
    import argparse
    
    parser = argparse.ArgumentParser(description='E-Commerce Spark Streaming Processor')
    parser.add_argument('--mode', choices=['analytics', 'fraud', 'journey'], 
                       default='analytics', help='Processing mode')
    parser.add_argument('--kafka-servers', default='localhost:9092',
                       help='Kafka bootstrap servers')
    
    args = parser.parse_args()
    
    processor = ECommerceStreamProcessor()
    
    try:
        if args.mode == 'analytics':
            processor.real_time_analytics()
        elif args.mode == 'fraud':
            processor.fraud_detection()
        elif args.mode == 'journey':
            processor.customer_journey_analysis()
    
    except Exception as e:
        logger.error(f"Streaming processor error: {e}")
    finally:
        processor.stop()

if __name__ == "__main__":
    main()