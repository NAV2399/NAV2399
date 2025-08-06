#!/usr/bin/env python3
"""
Kafka Consumer for E-Commerce Data Ingestion
Consumes data streams from Kafka and stores them in the data lake.
"""

import json
import logging
from datetime import datetime
from typing import Dict, Any, List
from kafka import KafkaConsumer
from kafka.errors import KafkaError
import psycopg2
from minio import Minio
from minio.error import S3Error
import pandas as pd
import io

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class ECommerceKafkaConsumer:
    """Kafka consumer for e-commerce data ingestion."""
    
    def __init__(self, bootstrap_servers: str = 'localhost:9092'):
        """Initialize the Kafka consumer."""
        self.bootstrap_servers = bootstrap_servers
        self.consumer = None
        
        # Database connection
        self.db_config = {
            'host': 'localhost',
            'port': 5432,
            'database': 'ecommerce_dw',
            'user': 'postgres',
            'password': 'postgres'
        }
        
        # MinIO connection
        self.minio_client = Minio(
            'localhost:9000',
            access_key='minioadmin',
            secret_key='minioadmin',
            secure=False
        )
        
        # Ensure bucket exists
        self._ensure_bucket_exists('raw-data')
        
        # Topics to consume
        self.topics = [
            'ecommerce.web.events',
            'ecommerce.transactions',
            'ecommerce.products.updates',
            'ecommerce.customers.updates'
        ]
    
    def _ensure_bucket_exists(self, bucket_name: str):
        """Ensure MinIO bucket exists."""
        try:
            if not self.minio_client.bucket_exists(bucket_name):
                self.minio_client.make_bucket(bucket_name)
                logger.info(f"Created bucket: {bucket_name}")
        except S3Error as e:
            logger.error(f"Error creating bucket {bucket_name}: {e}")
    
    def _setup_consumer(self, group_id: str = 'ecommerce-consumer-group'):
        """Setup Kafka consumer with configuration."""
        try:
            self.consumer = KafkaConsumer(
                *self.topics,
                bootstrap_servers=[self.bootstrap_servers],
                group_id=group_id,
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                key_deserializer=lambda k: k.decode('utf-8') if k else None,
                auto_offset_reset='earliest',
                enable_auto_commit=True,
                auto_commit_interval_ms=1000,
                session_timeout_ms=30000,
                heartbeat_interval_ms=10000
            )
            logger.info(f"Kafka consumer initialized for topics: {self.topics}")
        except Exception as e:
            logger.error(f"Failed to initialize Kafka consumer: {e}")
            raise
    
    def _get_db_connection(self):
        """Get database connection."""
        try:
            return psycopg2.connect(**self.db_config)
        except Exception as e:
            logger.error(f"Database connection failed: {e}")
            raise
    
    def _store_to_postgres(self, data: Dict[str, Any], table_name: str):
        """Store data to PostgreSQL raw tables."""
        try:
            conn = self._get_db_connection()
            cursor = conn.cursor()
            
            # Prepare data based on table
            if table_name == 'raw.web_events':
                query = """
                INSERT INTO raw.web_events (
                    event_id, user_id, session_id, event_type, page_url, 
                    referrer_url, user_agent, ip_address, timestamp, properties
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (event_id) DO NOTHING
                """
                values = (
                    data['event_id'], data['user_id'], data['session_id'],
                    data['event_type'], data['page_url'], data.get('referrer_url'),
                    data['user_agent'], data['ip_address'], data['timestamp'],
                    json.dumps(data['properties'])
                )
            
            elif table_name == 'raw.transactions':
                query = """
                INSERT INTO raw.transactions (
                    transaction_id, user_id, order_id, product_id, quantity,
                    price, discount, tax, total_amount, payment_method, status, transaction_date
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (transaction_id) DO NOTHING
                """
                values = (
                    data['transaction_id'], data['user_id'], data['order_id'],
                    data['product_id'], data['quantity'], data['price'],
                    data['discount'], data['tax'], data['total_amount'],
                    data['payment_method'], data['status'], data['transaction_date']
                )
            
            elif table_name == 'raw.products':
                query = """
                INSERT INTO raw.products (
                    product_id, name, description, category, subcategory,
                    brand, price, cost, inventory_count, weight, dimensions
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (product_id) DO UPDATE SET
                    name = EXCLUDED.name,
                    description = EXCLUDED.description,
                    price = EXCLUDED.price,
                    cost = EXCLUDED.cost,
                    inventory_count = EXCLUDED.inventory_count,
                    updated_at = CURRENT_TIMESTAMP
                """
                values = (
                    data['product_id'], data['name'], data['description'],
                    data['category'], data['subcategory'], data['brand'],
                    data['price'], data['cost'], data['inventory_count'],
                    data['weight'], json.dumps(data['dimensions'])
                )
            
            elif table_name == 'raw.customers':
                query = """
                INSERT INTO raw.customers (
                    customer_id, email, first_name, last_name, phone,
                    date_of_birth, gender, address, registration_date,
                    last_login, customer_segment
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (customer_id) DO UPDATE SET
                    email = EXCLUDED.email,
                    first_name = EXCLUDED.first_name,
                    last_name = EXCLUDED.last_name,
                    phone = EXCLUDED.phone,
                    last_login = EXCLUDED.last_login,
                    customer_segment = EXCLUDED.customer_segment,
                    updated_at = CURRENT_TIMESTAMP
                """
                values = (
                    data['customer_id'], data['email'], data['first_name'],
                    data['last_name'], data['phone'], data['date_of_birth'],
                    data['gender'], json.dumps(data['address']),
                    data['registration_date'], data['last_login'], data['customer_segment']
                )
            
            cursor.execute(query, values)
            conn.commit()
            cursor.close()
            conn.close()
            
        except Exception as e:
            logger.error(f"Error storing data to {table_name}: {e}")
            if conn:
                conn.rollback()
                conn.close()
    
    def _store_to_minio(self, data: Dict[str, Any], topic: str):
        """Store data to MinIO data lake."""
        try:
            # Create object key with timestamp and topic
            timestamp = datetime.utcnow().strftime('%Y/%m/%d/%H')
            object_key = f"{topic}/{timestamp}/{data.get('event_id', data.get('transaction_id', data.get('product_id', data.get('customer_id'))))}.json"
            
            # Convert data to JSON bytes
            data_bytes = json.dumps(data, default=str).encode('utf-8')
            data_stream = io.BytesIO(data_bytes)
            
            # Upload to MinIO
            self.minio_client.put_object(
                'raw-data',
                object_key,
                data_stream,
                length=len(data_bytes),
                content_type='application/json'
            )
            
            logger.debug(f"Stored data to MinIO: {object_key}")
            
        except S3Error as e:
            logger.error(f"Error storing data to MinIO: {e}")
    
    def consume_messages(self, store_postgres: bool = True, store_minio: bool = True):
        """Consume messages from Kafka topics."""
        self._setup_consumer()
        
        logger.info("Starting message consumption...")
        messages_processed = 0
        
        try:
            for message in self.consumer:
                try:
                    topic = message.topic
                    key = message.key
                    value = message.value
                    
                    logger.debug(f"Received message from {topic}: {key}")
                    
                    # Store to PostgreSQL
                    if store_postgres:
                        if topic == 'ecommerce.web.events':
                            self._store_to_postgres(value, 'raw.web_events')
                        elif topic == 'ecommerce.transactions':
                            self._store_to_postgres(value, 'raw.transactions')
                        elif topic == 'ecommerce.products.updates':
                            self._store_to_postgres(value, 'raw.products')
                        elif topic == 'ecommerce.customers.updates':
                            self._store_to_postgres(value, 'raw.customers')
                    
                    # Store to MinIO
                    if store_minio:
                        self._store_to_minio(value, topic.replace('.', '_'))
                    
                    messages_processed += 1
                    
                    if messages_processed % 100 == 0:
                        logger.info(f"Processed {messages_processed} messages")
                
                except Exception as e:
                    logger.error(f"Error processing message: {e}")
                    continue
        
        except KeyboardInterrupt:
            logger.info("Consumer interrupted by user")
        except Exception as e:
            logger.error(f"Consumer error: {e}")
        finally:
            if self.consumer:
                self.consumer.close()
                logger.info(f"Consumer closed. Total messages processed: {messages_processed}")
    
    def consume_batch(self, max_messages: int = 1000, timeout_ms: int = 10000):
        """Consume a batch of messages."""
        self._setup_consumer()
        
        logger.info(f"Starting batch consumption (max: {max_messages} messages)")
        messages_processed = 0
        
        try:
            message_batch = self.consumer.poll(timeout_ms=timeout_ms, max_records=max_messages)
            
            for topic_partition, messages in message_batch.items():
                for message in messages:
                    try:
                        topic = message.topic
                        value = message.value
                        
                        # Store to PostgreSQL
                        if topic == 'ecommerce.web.events':
                            self._store_to_postgres(value, 'raw.web_events')
                        elif topic == 'ecommerce.transactions':
                            self._store_to_postgres(value, 'raw.transactions')
                        elif topic == 'ecommerce.products.updates':
                            self._store_to_postgres(value, 'raw.products')
                        elif topic == 'ecommerce.customers.updates':
                            self._store_to_postgres(value, 'raw.customers')
                        
                        # Store to MinIO
                        self._store_to_minio(value, topic.replace('.', '_'))
                        
                        messages_processed += 1
                    
                    except Exception as e:
                        logger.error(f"Error processing message: {e}")
                        continue
            
            # Commit offsets
            self.consumer.commit()
            
        except Exception as e:
            logger.error(f"Batch consumption error: {e}")
        finally:
            if self.consumer:
                self.consumer.close()
                logger.info(f"Batch consumption completed. Messages processed: {messages_processed}")

def main():
    """Main function to run the consumer."""
    import argparse
    
    parser = argparse.ArgumentParser(description='E-Commerce Kafka Consumer')
    parser.add_argument('--mode', choices=['stream', 'batch'], default='stream',
                       help='Consumer mode')
    parser.add_argument('--bootstrap-servers', default='localhost:9092',
                       help='Kafka bootstrap servers')
    parser.add_argument('--group-id', default='ecommerce-consumer-group',
                       help='Consumer group ID')
    parser.add_argument('--max-messages', type=int, default=1000,
                       help='Maximum messages to consume in batch mode')
    parser.add_argument('--timeout', type=int, default=10000,
                       help='Timeout in milliseconds for batch mode')
    parser.add_argument('--no-postgres', action='store_true',
                       help='Skip storing to PostgreSQL')
    parser.add_argument('--no-minio', action='store_true',
                       help='Skip storing to MinIO')
    
    args = parser.parse_args()
    
    # Initialize consumer
    consumer = ECommerceKafkaConsumer(args.bootstrap_servers)
    
    try:
        if args.mode == 'stream':
            consumer.consume_messages(
                store_postgres=not args.no_postgres,
                store_minio=not args.no_minio
            )
        else:
            consumer.consume_batch(
                max_messages=args.max_messages,
                timeout_ms=args.timeout
            )
    
    except Exception as e:
        logger.error(f"Consumer failed: {e}")

if __name__ == "__main__":
    main()