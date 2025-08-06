#!/usr/bin/env python3
"""
E-Commerce Streaming Pipeline DAG
Manages real-time data streaming and processing workflows.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.dummy import DummyOperator
from airflow.sensors.base import BaseSensorOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.dates import days_ago
from airflow.utils.task_group import TaskGroup
from airflow.utils.state import State
import subprocess
import time
import logging
import psutil
import os
import signal

# Default arguments for the DAG
default_args = {
    'owner': 'data-engineering-team',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=2),
    'execution_timeout': timedelta(hours=24),  # Long running streaming jobs
}

# Create the DAG
dag = DAG(
    'ecommerce_streaming_pipeline',
    default_args=default_args,
    description='E-Commerce Real-time Data Streaming Pipeline',
    schedule_interval=None,  # Manually triggered or event-driven
    catchup=False,
    max_active_runs=1,
    tags=['ecommerce', 'streaming', 'realtime'],
)

class KafkaHealthSensor(BaseSensorOperator):
    """Custom sensor to check Kafka cluster health."""
    
    def __init__(self, kafka_servers='localhost:9092', **kwargs):
        super().__init__(**kwargs)
        self.kafka_servers = kafka_servers
    
    def poke(self, context):
        """Check if Kafka is healthy."""
        try:
            from kafka import KafkaProducer
            from kafka.errors import KafkaError
            
            producer = KafkaProducer(
                bootstrap_servers=[self.kafka_servers],
                value_serializer=lambda v: str(v).encode('utf-8'),
                request_timeout_ms=5000,
                api_version=(0, 10, 1)
            )
            
            # Try to get metadata
            metadata = producer.list_topics(timeout=5)
            producer.close()
            
            self.log.info(f"Kafka is healthy. Available topics: {list(metadata.topics)}")
            return True
            
        except Exception as e:
            self.log.warning(f"Kafka health check failed: {e}")
            return False

def check_streaming_prerequisites(**context):
    """Check if all prerequisites for streaming are met."""
    logger = logging.getLogger(__name__)
    
    # Check if required services are running
    services_status = {}
    
    # Check Kafka
    try:
        from kafka import KafkaConsumer
        consumer = KafkaConsumer(bootstrap_servers=['localhost:9092'])
        consumer.close()
        services_status['kafka'] = True
        logger.info("Kafka is running")
    except Exception as e:
        services_status['kafka'] = False
        logger.error(f"Kafka check failed: {e}")
    
    # Check PostgreSQL
    try:
        postgres_hook = PostgresHook(postgres_conn_id='postgres_default')
        postgres_hook.get_first("SELECT 1")
        services_status['postgres'] = True
        logger.info("PostgreSQL is running")
    except Exception as e:
        services_status['postgres'] = False
        logger.error(f"PostgreSQL check failed: {e}")
    
    # Check Spark (optional for streaming)
    try:
        result = subprocess.run(['spark-submit', '--version'], 
                              capture_output=True, text=True, timeout=10)
        services_status['spark'] = result.returncode == 0
        logger.info("Spark is available")
    except Exception as e:
        services_status['spark'] = False
        logger.warning(f"Spark check failed: {e}")
    
    # Require Kafka and PostgreSQL
    if not services_status['kafka']:
        raise RuntimeError("Kafka is not available")
    
    if not services_status['postgres']:
        raise RuntimeError("PostgreSQL is not available")
    
    return services_status

def start_kafka_producer(**context):
    """Start Kafka producer for data streaming."""
    logger = logging.getLogger(__name__)
    
    try:
        # Start Kafka producer in background
        producer_cmd = [
            'python', '/opt/airflow/pipelines/ingestion/kafka_producer.py',
            '--mode', 'stream',
            '--events-per-second', '5',
            '--transactions-per-minute', '20',
            '--duration', '1440',  # 24 hours
            '--create-topics'
        ]
        
        # Start producer process
        process = subprocess.Popen(
            producer_cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True
        )
        
        # Store process ID for later termination
        context['task_instance'].xcom_push(key='producer_pid', value=process.pid)
        
        # Wait a bit to ensure it starts properly
        time.sleep(10)
        
        # Check if process is still running
        if process.poll() is None:
            logger.info(f"Kafka producer started with PID: {process.pid}")
            return f"Producer started with PID: {process.pid}"
        else:
            stdout, stderr = process.communicate()
            raise RuntimeError(f"Producer failed to start: {stderr}")
    
    except Exception as e:
        logger.error(f"Failed to start Kafka producer: {e}")
        raise

def start_kafka_consumer(**context):
    """Start Kafka consumer for data ingestion."""
    logger = logging.getLogger(__name__)
    
    try:
        # Start Kafka consumer in background
        consumer_cmd = [
            'python', '/opt/airflow/pipelines/ingestion/kafka_consumer.py',
            '--mode', 'stream'
        ]
        
        # Start consumer process
        process = subprocess.Popen(
            consumer_cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True
        )
        
        # Store process ID for later termination
        context['task_instance'].xcom_push(key='consumer_pid', value=process.pid)
        
        # Wait a bit to ensure it starts properly
        time.sleep(10)
        
        # Check if process is still running
        if process.poll() is None:
            logger.info(f"Kafka consumer started with PID: {process.pid}")
            return f"Consumer started with PID: {process.pid}"
        else:
            stdout, stderr = process.communicate()
            raise RuntimeError(f"Consumer failed to start: {stderr}")
    
    except Exception as e:
        logger.error(f"Failed to start Kafka consumer: {e}")
        raise

def start_spark_streaming(**context):
    """Start Spark streaming job."""
    logger = logging.getLogger(__name__)
    
    try:
        # Start Spark streaming job
        streaming_cmd = [
            'python', '/opt/airflow/pipelines/processing/spark_streaming.py',
            '--mode', 'analytics'
        ]
        
        # Start streaming process
        process = subprocess.Popen(
            streaming_cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True
        )
        
        # Store process ID for later termination
        context['task_instance'].xcom_push(key='streaming_pid', value=process.pid)
        
        # Wait a bit to ensure it starts properly
        time.sleep(15)
        
        # Check if process is still running
        if process.poll() is None:
            logger.info(f"Spark streaming started with PID: {process.pid}")
            return f"Streaming started with PID: {process.pid}"
        else:
            stdout, stderr = process.communicate()
            raise RuntimeError(f"Streaming failed to start: {stderr}")
    
    except Exception as e:
        logger.error(f"Failed to start Spark streaming: {e}")
        raise

def monitor_streaming_health(**context):
    """Monitor the health of streaming components."""
    logger = logging.getLogger(__name__)
    
    # Get PIDs from previous tasks
    producer_pid = context['task_instance'].xcom_pull(task_ids='start_kafka_producer', key='producer_pid')
    consumer_pid = context['task_instance'].xcom_pull(task_ids='start_kafka_consumer', key='consumer_pid')
    streaming_pid = context['task_instance'].xcom_pull(task_ids='start_spark_streaming', key='streaming_pid')
    
    health_status = {}
    
    # Check if processes are still running
    for name, pid in [('producer', producer_pid), ('consumer', consumer_pid), ('streaming', streaming_pid)]:
        if pid:
            try:
                process = psutil.Process(pid)
                if process.is_running():
                    health_status[name] = {
                        'status': 'running',
                        'cpu_percent': process.cpu_percent(),
                        'memory_percent': process.memory_percent(),
                        'create_time': process.create_time()
                    }
                else:
                    health_status[name] = {'status': 'stopped'}
            except psutil.NoSuchProcess:
                health_status[name] = {'status': 'not_found'}
        else:
            health_status[name] = {'status': 'no_pid'}
    
    # Check data flow
    postgres_hook = PostgresHook(postgres_conn_id='postgres_default')
    
    # Check recent data ingestion
    recent_transactions = postgres_hook.get_first("""
        SELECT COUNT(*) FROM raw.transactions 
        WHERE created_at >= NOW() - INTERVAL '5 minutes'
    """)[0]
    
    recent_events = postgres_hook.get_first("""
        SELECT COUNT(*) FROM raw.web_events 
        WHERE created_at >= NOW() - INTERVAL '5 minutes'
    """)[0]
    
    health_status['data_flow'] = {
        'recent_transactions': recent_transactions,
        'recent_events': recent_events,
        'last_check': datetime.now().isoformat()
    }
    
    logger.info(f"Streaming health status: {health_status}")
    
    # Alert if any component is not healthy
    failed_components = []
    for component, status in health_status.items():
        if component != 'data_flow' and status.get('status') != 'running':
            failed_components.append(component)
    
    if failed_components:
        logger.warning(f"Failed streaming components: {failed_components}")
    
    if recent_transactions == 0 and recent_events == 0:
        logger.warning("No recent data flow detected")
    
    return health_status

def stop_streaming_components(**context):
    """Stop all streaming components gracefully."""
    logger = logging.getLogger(__name__)
    
    # Get PIDs from XCom
    producer_pid = context['task_instance'].xcom_pull(task_ids='start_kafka_producer', key='producer_pid')
    consumer_pid = context['task_instance'].xcom_pull(task_ids='start_kafka_consumer', key='consumer_pid')
    streaming_pid = context['task_instance'].xcom_pull(task_ids='start_spark_streaming', key='streaming_pid')
    
    stopped_processes = []
    
    for name, pid in [('producer', producer_pid), ('consumer', consumer_pid), ('streaming', streaming_pid)]:
        if pid:
            try:
                process = psutil.Process(pid)
                if process.is_running():
                    # Try graceful termination first
                    process.terminate()
                    try:
                        process.wait(timeout=30)
                        stopped_processes.append(f"{name} (PID: {pid}) - graceful")
                    except psutil.TimeoutExpired:
                        # Force kill if graceful termination fails
                        process.kill()
                        stopped_processes.append(f"{name} (PID: {pid}) - forced")
                else:
                    stopped_processes.append(f"{name} (PID: {pid}) - already stopped")
            except psutil.NoSuchProcess:
                stopped_processes.append(f"{name} (PID: {pid}) - not found")
    
    logger.info(f"Stopped processes: {stopped_processes}")
    return stopped_processes

def generate_streaming_report(**context):
    """Generate streaming pipeline report."""
    logger = logging.getLogger(__name__)
    
    postgres_hook = PostgresHook(postgres_conn_id='postgres_default')
    
    # Get streaming statistics
    stats_query = """
    SELECT 
        'transactions' as data_type,
        COUNT(*) as total_records,
        COUNT(*) FILTER (WHERE created_at >= NOW() - INTERVAL '1 hour') as last_hour,
        COUNT(*) FILTER (WHERE created_at >= NOW() - INTERVAL '1 day') as last_day,
        MIN(created_at) as first_record,
        MAX(created_at) as last_record
    FROM raw.transactions
    
    UNION ALL
    
    SELECT 
        'web_events' as data_type,
        COUNT(*) as total_records,
        COUNT(*) FILTER (WHERE created_at >= NOW() - INTERVAL '1 hour') as last_hour,
        COUNT(*) FILTER (WHERE created_at >= NOW() - INTERVAL '1 day') as last_day,
        MIN(created_at) as first_record,
        MAX(created_at) as last_record
    FROM raw.web_events
    """
    
    stats = postgres_hook.get_records(stats_query)
    
    report = {
        'timestamp': datetime.now().isoformat(),
        'statistics': {
            row[0]: {
                'total_records': row[1],
                'last_hour': row[2],
                'last_day': row[3],
                'first_record': row[4].isoformat() if row[4] else None,
                'last_record': row[5].isoformat() if row[5] else None
            }
            for row in stats
        }
    }
    
    logger.info(f"Streaming report generated: {report}")
    return report

# Define tasks
start_task = DummyOperator(
    task_id='start_streaming_pipeline',
    dag=dag,
)

# Prerequisites check
kafka_health_sensor = KafkaHealthSensor(
    task_id='check_kafka_health',
    poke_interval=30,
    timeout=300,
    dag=dag,
)

prerequisites_task = PythonOperator(
    task_id='check_streaming_prerequisites',
    python_callable=check_streaming_prerequisites,
    dag=dag,
)

# Streaming components startup
with TaskGroup("streaming_startup", dag=dag) as startup_group:
    start_producer_task = PythonOperator(
        task_id='start_kafka_producer',
        python_callable=start_kafka_producer,
        dag=dag,
    )
    
    start_consumer_task = PythonOperator(
        task_id='start_kafka_consumer',
        python_callable=start_kafka_consumer,
        dag=dag,
    )
    
    start_streaming_task = PythonOperator(
        task_id='start_spark_streaming',
        python_callable=start_spark_streaming,
        dag=dag,
    )
    
    # Start producer first, then consumer and streaming in parallel
    start_producer_task >> [start_consumer_task, start_streaming_task]

# Monitoring task (runs periodically)
monitor_task = PythonOperator(
    task_id='monitor_streaming_health',
    python_callable=monitor_streaming_health,
    dag=dag,
)

# Shutdown tasks
with TaskGroup("streaming_shutdown", dag=dag) as shutdown_group:
    stop_components_task = PythonOperator(
        task_id='stop_streaming_components',
        python_callable=stop_streaming_components,
        dag=dag,
    )
    
    generate_report_task = PythonOperator(
        task_id='generate_streaming_report',
        python_callable=generate_streaming_report,
        dag=dag,
    )
    
    stop_components_task >> generate_report_task

end_task = DummyOperator(
    task_id='end_streaming_pipeline',
    dag=dag,
)

# Define task dependencies
start_task >> kafka_health_sensor >> prerequisites_task >> startup_group
startup_group >> monitor_task >> shutdown_group >> end_task

# Add failure handling
def handle_streaming_failure(context):
    """Handle streaming pipeline failure."""
    logger = logging.getLogger(__name__)
    
    task_instance = context['task_instance']
    dag_run = context['dag_run']
    
    # Try to stop any running streaming components
    try:
        stop_streaming_components(context)
    except Exception as e:
        logger.error(f"Failed to stop streaming components during failure handling: {e}")
    
    error_message = f"""
    E-Commerce Streaming Pipeline Failed
    
    DAG: {dag_run.dag_id}
    Execution Date: {dag_run.execution_date}
    Failed Task: {task_instance.task_id}
    
    Streaming components have been stopped.
    Please check the logs and restart the pipeline.
    """
    
    logger.error(error_message)
    print(error_message)

# Set failure callbacks for critical tasks
start_producer_task.on_failure_callback = handle_streaming_failure
start_consumer_task.on_failure_callback = handle_streaming_failure
start_streaming_task.on_failure_callback = handle_streaming_failure