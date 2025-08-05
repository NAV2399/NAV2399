#!/usr/bin/env python3
"""
Kafka Producer for E-Commerce Data Streaming
Produces real-time data streams to Kafka topics.
"""

import json
import time
import logging
from datetime import datetime, timedelta
from typing import Dict, Any, List
from kafka import KafkaProducer
from kafka.errors import KafkaError
import sys
import os

# Add the scripts directory to the path to import data_generator
sys.path.append('/workspace/scripts')
from data_generator import ECommerceDataGenerator

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class ECommerceKafkaProducer:
    """Kafka producer for e-commerce data streams."""
    
    def __init__(self, bootstrap_servers: str = 'localhost:9092'):
        """Initialize the Kafka producer."""
        self.bootstrap_servers = bootstrap_servers
        self.producer = None
        self.data_generator = ECommerceDataGenerator()
        
        # Kafka topics
        self.topics = {
            'web_events': 'ecommerce.web.events',
            'transactions': 'ecommerce.transactions',
            'product_updates': 'ecommerce.products.updates',
            'customer_updates': 'ecommerce.customers.updates'
        }
        
        self._setup_producer()
    
    def _setup_producer(self):
        """Setup Kafka producer with configuration."""
        try:
            self.producer = KafkaProducer(
                bootstrap_servers=[self.bootstrap_servers],
                value_serializer=lambda v: json.dumps(v, default=str).encode('utf-8'),
                key_serializer=lambda k: k.encode('utf-8') if k else None,
                acks='all',  # Wait for all replicas to acknowledge
                retries=3,
                batch_size=16384,
                linger_ms=10,  # Wait up to 10ms to batch messages
                buffer_memory=33554432,  # 32MB buffer
                compression_type='gzip'
            )
            logger.info(f"Kafka producer initialized with servers: {self.bootstrap_servers}")
        except Exception as e:
            logger.error(f"Failed to initialize Kafka producer: {e}")
            raise
    
    def send_message(self, topic: str, message: Dict[str, Any], key: str = None) -> bool:
        """Send a message to Kafka topic."""
        try:
            # Add metadata
            message['_timestamp'] = datetime.utcnow().isoformat()
            message['_source'] = 'kafka_producer'
            
            # Send message
            future = self.producer.send(topic, value=message, key=key)
            
            # Wait for confirmation (optional - makes it synchronous)
            record_metadata = future.get(timeout=10)
            
            logger.debug(f"Message sent to {record_metadata.topic} "
                        f"partition {record_metadata.partition} "
                        f"offset {record_metadata.offset}")
            return True
            
        except KafkaError as e:
            logger.error(f"Failed to send message to {topic}: {e}")
            return False
        except Exception as e:
            logger.error(f"Unexpected error sending message: {e}")
            return False
    
    def stream_web_events(self, events_per_second: int = 10, duration_minutes: int = 60):
        """Stream web events to Kafka."""
        logger.info(f"Starting web events stream: {events_per_second} events/sec for {duration_minutes} minutes")
        
        end_time = datetime.now() + timedelta(minutes=duration_minutes)
        events_sent = 0
        
        while datetime.now() < end_time:
            try:
                # Generate batch of events
                events = self.data_generator.generate_web_events(events_per_second)
                
                for event in events:
                    key = event['user_id']  # Partition by user_id for consistent ordering
                    success = self.send_message(self.topics['web_events'], event, key)
                    
                    if success:
                        events_sent += 1
                    
                    # Small delay to control rate
                    time.sleep(1.0 / events_per_second)
                
                if events_sent % 100 == 0:
                    logger.info(f"Sent {events_sent} web events")
                    
            except KeyboardInterrupt:
                logger.info("Stopping web events stream...")
                break
            except Exception as e:
                logger.error(f"Error in web events stream: {e}")
                time.sleep(1)
        
        logger.info(f"Web events stream completed. Total events sent: {events_sent}")
    
    def stream_transactions(self, transactions_per_minute: int = 30, duration_minutes: int = 60):
        """Stream transaction data to Kafka."""
        logger.info(f"Starting transactions stream: {transactions_per_minute} transactions/min for {duration_minutes} minutes")
        
        end_time = datetime.now() + timedelta(minutes=duration_minutes)
        transactions_sent = 0
        
        while datetime.now() < end_time:
            try:
                # Generate transactions
                num_transactions = max(1, transactions_per_minute // 60)  # Per second
                transactions = self.data_generator.generate_transactions(num_transactions)
                
                for transaction in transactions:
                    key = transaction['user_id']
                    success = self.send_message(self.topics['transactions'], transaction, key)
                    
                    if success:
                        transactions_sent += 1
                
                # Wait for next batch
                time.sleep(60.0 / transactions_per_minute)
                
                if transactions_sent % 50 == 0:
                    logger.info(f"Sent {transactions_sent} transactions")
                    
            except KeyboardInterrupt:
                logger.info("Stopping transactions stream...")
                break
            except Exception as e:
                logger.error(f"Error in transactions stream: {e}")
                time.sleep(1)
        
        logger.info(f"Transactions stream completed. Total transactions sent: {transactions_sent}")
    
    def send_batch_data(self, data_type: str, batch_size: int = 1000):
        """Send batch data to Kafka topics."""
        logger.info(f"Sending batch {data_type} data (batch size: {batch_size})")
        
        if data_type == 'customers':
            data = self.data_generator.customers[:batch_size]
            topic = self.topics['customer_updates']
            key_field = 'customer_id'
        elif data_type == 'products':
            data = self.data_generator.products[:batch_size]
            topic = self.topics['product_updates']
            key_field = 'product_id'
        else:
            logger.error(f"Unknown data type: {data_type}")
            return
        
        sent_count = 0
        for record in data:
            key = record[key_field]
            success = self.send_message(topic, record, key)
            
            if success:
                sent_count += 1
            
            if sent_count % 100 == 0:
                logger.info(f"Sent {sent_count}/{len(data)} {data_type} records")
        
        logger.info(f"Batch {data_type} data completed. Total records sent: {sent_count}")
    
    def create_topics(self):
        """Create Kafka topics if they don't exist."""
        from kafka.admin import KafkaAdminClient, NewTopic
        
        try:
            admin_client = KafkaAdminClient(
                bootstrap_servers=[self.bootstrap_servers],
                client_id='topic_creator'
            )
            
            topics_to_create = []
            for topic_name in self.topics.values():
                topics_to_create.append(
                    NewTopic(
                        name=topic_name,
                        num_partitions=3,
                        replication_factor=1
                    )
                )
            
            # Create topics
            admin_client.create_topics(topics_to_create, validate_only=False)
            logger.info(f"Created topics: {list(self.topics.values())}")
            
        except Exception as e:
            logger.warning(f"Error creating topics (they might already exist): {e}")
    
    def close(self):
        """Close the Kafka producer."""
        if self.producer:
            self.producer.flush()  # Ensure all messages are sent
            self.producer.close()
            logger.info("Kafka producer closed")

def main():
    """Main function to run the producer."""
    import argparse
    
    parser = argparse.ArgumentParser(description='E-Commerce Kafka Producer')
    parser.add_argument('--mode', choices=['stream', 'batch', 'both'], default='both',
                       help='Producer mode')
    parser.add_argument('--bootstrap-servers', default='localhost:9092',
                       help='Kafka bootstrap servers')
    parser.add_argument('--events-per-second', type=int, default=10,
                       help='Web events per second')
    parser.add_argument('--transactions-per-minute', type=int, default=30,
                       help='Transactions per minute')
    parser.add_argument('--duration', type=int, default=60,
                       help='Stream duration in minutes')
    parser.add_argument('--create-topics', action='store_true',
                       help='Create Kafka topics before producing')
    
    args = parser.parse_args()
    
    # Initialize producer
    producer = ECommerceKafkaProducer(args.bootstrap_servers)
    
    try:
        # Create topics if requested
        if args.create_topics:
            producer.create_topics()
            time.sleep(2)  # Wait for topics to be created
        
        if args.mode in ['batch', 'both']:
            # Send batch data
            producer.send_batch_data('customers', 1000)
            producer.send_batch_data('products', 500)
        
        if args.mode in ['stream', 'both']:
            # Start streaming (this will run concurrently)
            import threading
            
            # Start web events stream in a separate thread
            web_events_thread = threading.Thread(
                target=producer.stream_web_events,
                args=(args.events_per_second, args.duration)
            )
            
            # Start transactions stream in a separate thread
            transactions_thread = threading.Thread(
                target=producer.stream_transactions,
                args=(args.transactions_per_minute, args.duration)
            )
            
            web_events_thread.start()
            transactions_thread.start()
            
            # Wait for both threads to complete
            web_events_thread.join()
            transactions_thread.join()
    
    except KeyboardInterrupt:
        logger.info("Producer interrupted by user")
    except Exception as e:
        logger.error(f"Producer error: {e}")
    finally:
        producer.close()

if __name__ == "__main__":
    main()