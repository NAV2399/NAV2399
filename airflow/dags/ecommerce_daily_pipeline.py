#!/usr/bin/env python3
"""
Daily E-Commerce Data Pipeline DAG
Orchestrates the complete daily data processing workflow.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.dummy import DummyOperator
from airflow.sensors.filesystem import FileSensor
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.dates import days_ago
from airflow.utils.task_group import TaskGroup
import sys
import os

# Add project paths
sys.path.append('/opt/airflow/pipelines')

# Default arguments for the DAG
default_args = {
    'owner': 'data-engineering-team',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(hours=2),
}

# Create the DAG
dag = DAG(
    'ecommerce_daily_pipeline',
    default_args=default_args,
    description='Daily E-Commerce Data Processing Pipeline',
    schedule_interval='0 2 * * *',  # Run daily at 2 AM
    catchup=False,
    max_active_runs=1,
    tags=['ecommerce', 'daily', 'etl'],
)

def check_data_availability(**context):
    """Check if required data is available for processing."""
    import logging
    from datetime import datetime, timedelta
    
    logger = logging.getLogger(__name__)
    execution_date = context['execution_date']
    
    # Check if we have data from the previous day
    postgres_hook = PostgresHook(postgres_conn_id='postgres_default')
    
    # Check for recent transactions
    transaction_query = """
    SELECT COUNT(*) as count
    FROM raw.transactions 
    WHERE DATE(transaction_date) = %s
    """
    
    # Check for recent web events
    events_query = """
    SELECT COUNT(*) as count
    FROM raw.web_events 
    WHERE DATE(timestamp) = %s
    """
    
    target_date = (execution_date - timedelta(days=1)).date()
    
    transaction_count = postgres_hook.get_first(transaction_query, parameters=[target_date])[0]
    events_count = postgres_hook.get_first(events_query, parameters=[target_date])[0]
    
    logger.info(f"Found {transaction_count} transactions and {events_count} events for {target_date}")
    
    # Minimum thresholds
    if transaction_count < 10:
        raise ValueError(f"Insufficient transaction data: {transaction_count} < 10")
    
    if events_count < 100:
        raise ValueError(f"Insufficient event data: {events_count} < 100")
    
    return {"transaction_count": transaction_count, "events_count": events_count}

def generate_sample_data(**context):
    """Generate sample data if needed."""
    import subprocess
    import logging
    
    logger = logging.getLogger(__name__)
    
    try:
        # Run data generator
        result = subprocess.run([
            'python', '/opt/airflow/pipelines/../scripts/data_generator.py'
        ], capture_output=True, text=True, timeout=300)
        
        if result.returncode != 0:
            logger.error(f"Data generation failed: {result.stderr}")
            raise RuntimeError(f"Data generation failed: {result.stderr}")
        
        logger.info(f"Data generation completed: {result.stdout}")
        return result.stdout
    
    except subprocess.TimeoutExpired:
        raise RuntimeError("Data generation timed out")

def run_etl_pipeline(**context):
    """Run the ETL pipeline."""
    import subprocess
    import logging
    
    logger = logging.getLogger(__name__)
    
    try:
        # Run ETL pipeline
        result = subprocess.run([
            'python', '/opt/airflow/pipelines/transformation/etl_pipeline.py',
            '--step', 'full'
        ], capture_output=True, text=True, timeout=3600)
        
        if result.returncode != 0:
            logger.error(f"ETL pipeline failed: {result.stderr}")
            raise RuntimeError(f"ETL pipeline failed: {result.stderr}")
        
        logger.info(f"ETL pipeline completed: {result.stdout}")
        return result.stdout
    
    except subprocess.TimeoutExpired:
        raise RuntimeError("ETL pipeline timed out")

def run_batch_analytics(**context):
    """Run batch analytics processing."""
    import subprocess
    import logging
    
    logger = logging.getLogger(__name__)
    
    try:
        # Run batch analytics
        result = subprocess.run([
            'python', '/opt/airflow/pipelines/processing/spark_batch.py',
            '--analysis', 'all'
        ], capture_output=True, text=True, timeout=1800)
        
        if result.returncode != 0:
            logger.error(f"Batch analytics failed: {result.stderr}")
            raise RuntimeError(f"Batch analytics failed: {result.stderr}")
        
        logger.info(f"Batch analytics completed: {result.stdout}")
        return result.stdout
    
    except subprocess.TimeoutExpired:
        raise RuntimeError("Batch analytics timed out")

def run_data_quality_checks(**context):
    """Run data quality monitoring."""
    import subprocess
    import logging
    
    logger = logging.getLogger(__name__)
    
    try:
        # Run data quality checks
        result = subprocess.run([
            'python', '/opt/airflow/pipelines/quality/data_quality.py',
            '--tables', 'raw.customers', 'raw.products', 'raw.transactions', 'raw.web_events',
            '--alert-threshold', '0.85'
        ], capture_output=True, text=True, timeout=900)
        
        if result.returncode != 0:
            logger.error(f"Data quality checks failed: {result.stderr}")
            raise RuntimeError(f"Data quality checks failed: {result.stderr}")
        
        logger.info(f"Data quality checks completed: {result.stdout}")
        return result.stdout
    
    except subprocess.TimeoutExpired:
        raise RuntimeError("Data quality checks timed out")

def update_metrics_dashboard(**context):
    """Update metrics for dashboard."""
    import logging
    
    logger = logging.getLogger(__name__)
    postgres_hook = PostgresHook(postgres_conn_id='postgres_default')
    
    # Update daily metrics summary
    update_query = """
    INSERT INTO analytics.pipeline_runs (
        run_date,
        pipeline_name,
        status,
        execution_time,
        records_processed,
        created_at
    ) VALUES (
        %s, 
        'daily_pipeline', 
        'completed', 
        EXTRACT(EPOCH FROM (NOW() - %s)),
        (SELECT COUNT(*) FROM raw.transactions WHERE DATE(transaction_date) = %s),
        NOW()
    )
    """
    
    execution_date = context['execution_date']
    target_date = (execution_date - timedelta(days=1)).date()
    
    # Create table if not exists
    create_table_query = """
    CREATE TABLE IF NOT EXISTS analytics.pipeline_runs (
        id SERIAL PRIMARY KEY,
        run_date DATE,
        pipeline_name VARCHAR(100),
        status VARCHAR(50),
        execution_time INTEGER,
        records_processed INTEGER,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    )
    """
    
    postgres_hook.run(create_table_query)
    postgres_hook.run(update_query, parameters=[target_date, execution_date, target_date])
    
    logger.info(f"Updated pipeline metrics for {target_date}")

def send_completion_notification(**context):
    """Send completion notification."""
    import logging
    
    logger = logging.getLogger(__name__)
    execution_date = context['execution_date']
    
    # In a real implementation, you would send email/Slack notifications
    message = f"""
    Daily E-Commerce Pipeline Completed Successfully
    
    Execution Date: {execution_date}
    Duration: {context.get('task_instance').duration}
    
    All tasks completed successfully:
    ✅ Data availability check
    ✅ ETL pipeline
    ✅ Batch analytics
    ✅ Data quality checks
    ✅ Metrics update
    """
    
    logger.info(message)
    print(message)

# Define tasks
start_task = DummyOperator(
    task_id='start_pipeline',
    dag=dag,
)

# Data validation task group
with TaskGroup("data_validation", dag=dag) as data_validation_group:
    check_data_task = PythonOperator(
        task_id='check_data_availability',
        python_callable=check_data_availability,
        dag=dag,
    )
    
    generate_data_task = PythonOperator(
        task_id='generate_sample_data',
        python_callable=generate_sample_data,
        dag=dag,
    )
    
    check_data_task >> generate_data_task

# ETL task group
with TaskGroup("etl_processing", dag=dag) as etl_group:
    # Database cleanup
    cleanup_staging = PostgresOperator(
        task_id='cleanup_staging_tables',
        postgres_conn_id='postgres_default',
        sql="""
        TRUNCATE TABLE staging.dim_customers, staging.dim_products, 
                       staging.fact_transactions, staging.fact_web_events;
        """,
        dag=dag,
    )
    
    # Run ETL
    etl_task = PythonOperator(
        task_id='run_etl_pipeline',
        python_callable=run_etl_pipeline,
        dag=dag,
    )
    
    # Data validation after ETL
    validate_etl = PostgresOperator(
        task_id='validate_etl_results',
        postgres_conn_id='postgres_default',
        sql="""
        DO $$
        DECLARE
            customer_count INTEGER;
            product_count INTEGER;
            transaction_count INTEGER;
        BEGIN
            SELECT COUNT(*) INTO customer_count FROM staging.dim_customers;
            SELECT COUNT(*) INTO product_count FROM staging.dim_products;
            SELECT COUNT(*) INTO transaction_count FROM staging.fact_transactions;
            
            IF customer_count = 0 THEN
                RAISE EXCEPTION 'No customers in staging table';
            END IF;
            
            IF product_count = 0 THEN
                RAISE EXCEPTION 'No products in staging table';
            END IF;
            
            IF transaction_count = 0 THEN
                RAISE EXCEPTION 'No transactions in staging table';
            END IF;
            
            RAISE NOTICE 'ETL validation passed: % customers, % products, % transactions', 
                         customer_count, product_count, transaction_count;
        END $$;
        """,
        dag=dag,
    )
    
    cleanup_staging >> etl_task >> validate_etl

# Analytics task group
with TaskGroup("analytics_processing", dag=dag) as analytics_group:
    batch_analytics_task = PythonOperator(
        task_id='run_batch_analytics',
        python_callable=run_batch_analytics,
        dag=dag,
    )
    
    # Update analytics views
    update_views = PostgresOperator(
        task_id='update_analytics_views',
        postgres_conn_id='postgres_default',
        sql="""
        REFRESH MATERIALIZED VIEW IF EXISTS analytics.sales_by_month;
        REFRESH MATERIALIZED VIEW IF EXISTS analytics.top_products;
        """,
        dag=dag,
    )
    
    batch_analytics_task >> update_views

# Quality assurance task group
with TaskGroup("quality_assurance", dag=dag) as qa_group:
    quality_checks_task = PythonOperator(
        task_id='run_data_quality_checks',
        python_callable=run_data_quality_checks,
        dag=dag,
    )
    
    # Archive old data (optional cleanup)
    archive_old_data = PostgresOperator(
        task_id='archive_old_data',
        postgres_conn_id='postgres_default',
        sql="""
        -- Archive data older than 2 years
        DELETE FROM raw.web_events 
        WHERE timestamp < NOW() - INTERVAL '2 years';
        
        -- Update statistics
        ANALYZE raw.transactions;
        ANALYZE raw.web_events;
        ANALYZE raw.customers;
        ANALYZE raw.products;
        """,
        dag=dag,
    )
    
    quality_checks_task >> archive_old_data

# Finalization tasks
update_metrics_task = PythonOperator(
    task_id='update_metrics_dashboard',
    python_callable=update_metrics_dashboard,
    dag=dag,
)

notification_task = PythonOperator(
    task_id='send_completion_notification',
    python_callable=send_completion_notification,
    dag=dag,
)

end_task = DummyOperator(
    task_id='end_pipeline',
    dag=dag,
)

# Define task dependencies
start_task >> data_validation_group >> etl_group
etl_group >> [analytics_group, qa_group]
[analytics_group, qa_group] >> update_metrics_task >> notification_task >> end_task

# Add failure handling
def handle_pipeline_failure(context):
    """Handle pipeline failure."""
    import logging
    
    logger = logging.getLogger(__name__)
    
    task_instance = context['task_instance']
    dag_run = context['dag_run']
    
    error_message = f"""
    E-Commerce Daily Pipeline Failed
    
    DAG: {dag_run.dag_id}
    Execution Date: {dag_run.execution_date}
    Failed Task: {task_instance.task_id}
    Error: {task_instance.log.error}
    
    Please check the logs and restart the pipeline.
    """
    
    logger.error(error_message)
    
    # In a real implementation, send alerts via email/Slack
    print(error_message)

# Set failure callback for critical tasks
etl_task.on_failure_callback = handle_pipeline_failure
batch_analytics_task.on_failure_callback = handle_pipeline_failure
quality_checks_task.on_failure_callback = handle_pipeline_failure