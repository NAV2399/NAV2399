#!/usr/bin/env python3
"""
Data Quality Monitoring for E-Commerce Platform
Implements comprehensive data quality checks and monitoring.
"""

import logging
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Tuple
import pandas as pd
import great_expectations as ge
from great_expectations.core import ExpectationSuite
from great_expectations.dataset import PandasDataset
import psycopg2
from sqlalchemy import create_engine
import json
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class DataQualityMonitor:
    """Comprehensive data quality monitoring system."""
    
    def __init__(self):
        """Initialize data quality monitor."""
        # Database configuration
        self.db_config = {
            'host': 'localhost',
            'port': 5432,
            'database': 'ecommerce_dw',
            'user': 'postgres',
            'password': 'postgres'
        }
        
        # Create SQLAlchemy engine
        self.engine = create_engine(
            f"postgresql://{self.db_config['user']}:{self.db_config['password']}@"
            f"{self.db_config['host']}:{self.db_config['port']}/{self.db_config['database']}"
        )
        
        # Quality thresholds
        self.thresholds = {
            'completeness': 0.95,  # 95% completeness required
            'uniqueness': 0.99,    # 99% uniqueness required
            'validity': 0.98,      # 98% validity required
            'consistency': 0.97,   # 97% consistency required
            'timeliness': 24       # Data should be within 24 hours
        }
        
        # Initialize Great Expectations
        self.ge_context = None
        self._setup_great_expectations()
    
    def _setup_great_expectations(self):
        """Setup Great Expectations context."""
        try:
            import great_expectations as ge
            self.ge_context = ge.get_context()
            logger.info("Great Expectations context initialized")
        except Exception as e:
            logger.warning(f"Great Expectations setup failed: {e}")
    
    def get_data(self, query: str) -> pd.DataFrame:
        """Execute query and return DataFrame."""
        return pd.read_sql(query, self.engine)
    
    def check_completeness(self, table_name: str, columns: List[str]) -> Dict[str, float]:
        """Check data completeness for specified columns."""
        logger.info(f"Checking completeness for {table_name}")
        
        completeness_results = {}
        
        for column in columns:
            query = f"""
            SELECT 
                COUNT(*) as total_rows,
                COUNT({column}) as non_null_rows,
                ROUND(COUNT({column})::numeric / COUNT(*)::numeric, 4) as completeness_ratio
            FROM {table_name}
            """
            
            result = self.get_data(query)
            completeness_ratio = result.iloc[0]['completeness_ratio']
            completeness_results[column] = float(completeness_ratio)
            
            # Log warning if below threshold
            if completeness_ratio < self.thresholds['completeness']:
                logger.warning(f"Completeness issue in {table_name}.{column}: {completeness_ratio:.2%}")
        
        return completeness_results
    
    def check_uniqueness(self, table_name: str, columns: List[str]) -> Dict[str, float]:
        """Check data uniqueness for specified columns."""
        logger.info(f"Checking uniqueness for {table_name}")
        
        uniqueness_results = {}
        
        for column in columns:
            query = f"""
            SELECT 
                COUNT(*) as total_rows,
                COUNT(DISTINCT {column}) as unique_rows,
                ROUND(COUNT(DISTINCT {column})::numeric / COUNT(*)::numeric, 4) as uniqueness_ratio
            FROM {table_name}
            WHERE {column} IS NOT NULL
            """
            
            result = self.get_data(query)
            uniqueness_ratio = result.iloc[0]['uniqueness_ratio']
            uniqueness_results[column] = float(uniqueness_ratio)
            
            # Log warning if below threshold
            if uniqueness_ratio < self.thresholds['uniqueness']:
                logger.warning(f"Uniqueness issue in {table_name}.{column}: {uniqueness_ratio:.2%}")
        
        return uniqueness_results
    
    def check_validity(self, table_name: str, validation_rules: Dict[str, str]) -> Dict[str, float]:
        """Check data validity based on business rules."""
        logger.info(f"Checking validity for {table_name}")
        
        validity_results = {}
        
        for rule_name, rule_condition in validation_rules.items():
            query = f"""
            SELECT 
                COUNT(*) as total_rows,
                COUNT(CASE WHEN {rule_condition} THEN 1 END) as valid_rows,
                ROUND(COUNT(CASE WHEN {rule_condition} THEN 1 END)::numeric / COUNT(*)::numeric, 4) as validity_ratio
            FROM {table_name}
            """
            
            result = self.get_data(query)
            validity_ratio = result.iloc[0]['validity_ratio']
            validity_results[rule_name] = float(validity_ratio)
            
            # Log warning if below threshold
            if validity_ratio < self.thresholds['validity']:
                logger.warning(f"Validity issue in {table_name} for rule '{rule_name}': {validity_ratio:.2%}")
        
        return validity_results
    
    def check_consistency(self, consistency_checks: List[Dict]) -> Dict[str, bool]:
        """Check data consistency across tables."""
        logger.info("Checking data consistency across tables")
        
        consistency_results = {}
        
        for check in consistency_checks:
            check_name = check['name']
            query = check['query']
            expected_result = check.get('expected_result', 0)
            
            result = self.get_data(query)
            actual_result = result.iloc[0][0] if len(result) > 0 else None
            
            is_consistent = actual_result == expected_result
            consistency_results[check_name] = is_consistent
            
            if not is_consistent:
                logger.warning(f"Consistency issue: {check_name} - Expected: {expected_result}, Actual: {actual_result}")
        
        return consistency_results
    
    def check_timeliness(self, table_name: str, timestamp_column: str) -> Dict[str, float]:
        """Check data timeliness."""
        logger.info(f"Checking timeliness for {table_name}")
        
        query = f"""
        SELECT 
            COUNT(*) as total_rows,
            COUNT(CASE WHEN {timestamp_column} >= NOW() - INTERVAL '{self.thresholds["timeliness"]} hours' THEN 1 END) as recent_rows,
            ROUND(COUNT(CASE WHEN {timestamp_column} >= NOW() - INTERVAL '{self.thresholds["timeliness"]} hours' THEN 1 END)::numeric / COUNT(*)::numeric, 4) as timeliness_ratio,
            MAX({timestamp_column}) as latest_timestamp,
            EXTRACT(EPOCH FROM (NOW() - MAX({timestamp_column})))/3600 as hours_since_latest
        FROM {table_name}
        WHERE {timestamp_column} IS NOT NULL
        """
        
        result = self.get_data(query)
        timeliness_ratio = result.iloc[0]['timeliness_ratio']
        hours_since_latest = result.iloc[0]['hours_since_latest']
        
        timeliness_results = {
            'timeliness_ratio': float(timeliness_ratio),
            'hours_since_latest': float(hours_since_latest)
        }
        
        if hours_since_latest > self.thresholds['timeliness']:
            logger.warning(f"Timeliness issue in {table_name}: {hours_since_latest:.1f} hours since latest data")
        
        return timeliness_results
    
    def check_data_drift(self, table_name: str, columns: List[str], days_back: int = 7) -> Dict[str, Dict]:
        """Check for data drift by comparing recent data with historical data."""
        logger.info(f"Checking data drift for {table_name}")
        
        drift_results = {}
        
        for column in columns:
            # Get recent data statistics
            recent_query = f"""
            SELECT 
                AVG({column}) as mean_value,
                STDDEV({column}) as std_value,
                MIN({column}) as min_value,
                MAX({column}) as max_value,
                COUNT(*) as row_count
            FROM {table_name}
            WHERE created_at >= NOW() - INTERVAL '{days_back} days'
            AND {column} IS NOT NULL
            """
            
            # Get historical data statistics (previous period)
            historical_query = f"""
            SELECT 
                AVG({column}) as mean_value,
                STDDEV({column}) as std_value,
                MIN({column}) as min_value,
                MAX({column}) as max_value,
                COUNT(*) as row_count
            FROM {table_name}
            WHERE created_at >= NOW() - INTERVAL '{days_back * 2} days'
            AND created_at < NOW() - INTERVAL '{days_back} days'
            AND {column} IS NOT NULL
            """
            
            try:
                recent_stats = self.get_data(recent_query).iloc[0]
                historical_stats = self.get_data(historical_query).iloc[0]
                
                # Calculate drift metrics
                mean_drift = abs(recent_stats['mean_value'] - historical_stats['mean_value']) / historical_stats['mean_value'] if historical_stats['mean_value'] != 0 else 0
                std_drift = abs(recent_stats['std_value'] - historical_stats['std_value']) / historical_stats['std_value'] if historical_stats['std_value'] != 0 else 0
                
                drift_results[column] = {
                    'mean_drift_percent': float(mean_drift * 100),
                    'std_drift_percent': float(std_drift * 100),
                    'recent_mean': float(recent_stats['mean_value']),
                    'historical_mean': float(historical_stats['mean_value']),
                    'recent_std': float(recent_stats['std_value']),
                    'historical_std': float(historical_stats['std_value'])
                }
                
                # Log significant drift
                if mean_drift > 0.1:  # 10% drift threshold
                    logger.warning(f"Significant data drift detected in {table_name}.{column}: {mean_drift:.1%} mean change")
            
            except Exception as e:
                logger.error(f"Error checking drift for {column}: {e}")
                drift_results[column] = {'error': str(e)}
        
        return drift_results
    
    def run_great_expectations_suite(self, table_name: str, suite_name: str) -> Dict:
        """Run Great Expectations validation suite."""
        if not self.ge_context:
            logger.warning("Great Expectations not available")
            return {}
        
        try:
            # Load data as Great Expectations dataset
            query = f"SELECT * FROM {table_name} LIMIT 10000"  # Sample for performance
            df = self.get_data(query)
            ge_df = ge.from_pandas(df)
            
            # Create expectations based on table
            if 'customers' in table_name:
                self._create_customer_expectations(ge_df)
            elif 'products' in table_name:
                self._create_product_expectations(ge_df)
            elif 'transactions' in table_name:
                self._create_transaction_expectations(ge_df)
            
            # Validate expectations
            validation_result = ge_df.validate()
            
            return {
                'success': validation_result.success,
                'statistics': validation_result.statistics,
                'results': [
                    {
                        'expectation_type': result.expectation_config.expectation_type,
                        'success': result.success,
                        'result': result.result
                    }
                    for result in validation_result.results
                ]
            }
        
        except Exception as e:
            logger.error(f"Great Expectations validation failed: {e}")
            return {'error': str(e)}
    
    def _create_customer_expectations(self, ge_df):
        """Create expectations for customer data."""
        ge_df.expect_column_to_exist('customer_id')
        ge_df.expect_column_values_to_be_unique('customer_id')
        ge_df.expect_column_values_to_not_be_null('customer_id')
        ge_df.expect_column_values_to_not_be_null('email')
        ge_df.expect_column_values_to_match_regex('email', r'^[^@]+@[^@]+\.[^@]+$')
        ge_df.expect_column_values_to_be_in_set('gender', ['Male', 'Female', 'Other'])
    
    def _create_product_expectations(self, ge_df):
        """Create expectations for product data."""
        ge_df.expect_column_to_exist('product_id')
        ge_df.expect_column_values_to_be_unique('product_id')
        ge_df.expect_column_values_to_not_be_null('product_id')
        ge_df.expect_column_values_to_be_between('price', min_value=0, max_value=10000)
        ge_df.expect_column_values_to_be_between('cost', min_value=0, max_value=5000)
    
    def _create_transaction_expectations(self, ge_df):
        """Create expectations for transaction data."""
        ge_df.expect_column_to_exist('transaction_id')
        ge_df.expect_column_values_to_be_unique('transaction_id')
        ge_df.expect_column_values_to_not_be_null('transaction_id')
        ge_df.expect_column_values_to_be_between('total_amount', min_value=0, max_value=50000)
        ge_df.expect_column_values_to_be_in_set('status', ['completed', 'pending', 'failed', 'refunded'])
    
    def generate_quality_report(self, tables_to_check: List[str]) -> Dict:
        """Generate comprehensive data quality report."""
        logger.info("Generating comprehensive data quality report")
        
        quality_report = {
            'timestamp': datetime.now().isoformat(),
            'tables': {}
        }
        
        for table in tables_to_check:
            logger.info(f"Checking quality for table: {table}")
            table_report = {}
            
            try:
                # Define checks based on table type
                if 'customers' in table:
                    completeness_cols = ['customer_id', 'email', 'first_name', 'last_name']
                    uniqueness_cols = ['customer_id', 'email']
                    validity_rules = {
                        'valid_email': "email ~ '^[^@]+@[^@]+\\.[^@]+$'",
                        'valid_age': "EXTRACT(YEAR FROM AGE(date_of_birth)) BETWEEN 13 AND 120"
                    }
                    timestamp_col = 'created_at'
                    drift_cols = []
                
                elif 'products' in table:
                    completeness_cols = ['product_id', 'name', 'category', 'price']
                    uniqueness_cols = ['product_id']
                    validity_rules = {
                        'positive_price': 'price > 0',
                        'positive_cost': 'cost > 0',
                        'price_greater_than_cost': 'price >= cost'
                    }
                    timestamp_col = 'created_at'
                    drift_cols = ['price', 'cost']
                
                elif 'transactions' in table:
                    completeness_cols = ['transaction_id', 'user_id', 'product_id', 'total_amount']
                    uniqueness_cols = ['transaction_id']
                    validity_rules = {
                        'positive_amount': 'total_amount > 0',
                        'positive_quantity': 'quantity > 0',
                        'valid_status': "status IN ('completed', 'pending', 'failed', 'refunded')"
                    }
                    timestamp_col = 'transaction_date'
                    drift_cols = ['total_amount', 'quantity']
                
                elif 'web_events' in table:
                    completeness_cols = ['event_id', 'user_id', 'event_type', 'timestamp']
                    uniqueness_cols = ['event_id']
                    validity_rules = {
                        'valid_event_type': "event_type IN ('page_view', 'product_view', 'add_to_cart', 'purchase')"
                    }
                    timestamp_col = 'timestamp'
                    drift_cols = []
                
                else:
                    # Default checks
                    completeness_cols = []
                    uniqueness_cols = []
                    validity_rules = {}
                    timestamp_col = 'created_at'
                    drift_cols = []
                
                # Run quality checks
                if completeness_cols:
                    table_report['completeness'] = self.check_completeness(table, completeness_cols)
                
                if uniqueness_cols:
                    table_report['uniqueness'] = self.check_uniqueness(table, uniqueness_cols)
                
                if validity_rules:
                    table_report['validity'] = self.check_validity(table, validity_rules)
                
                # Check timeliness if timestamp column exists
                try:
                    table_report['timeliness'] = self.check_timeliness(table, timestamp_col)
                except Exception as e:
                    logger.warning(f"Timeliness check failed for {table}: {e}")
                
                # Check data drift for numerical columns
                if drift_cols:
                    table_report['drift'] = self.check_data_drift(table, drift_cols)
                
                # Run Great Expectations if available
                ge_results = self.run_great_expectations_suite(table, f"{table}_suite")
                if ge_results:
                    table_report['great_expectations'] = ge_results
                
                # Calculate overall quality score
                table_report['quality_score'] = self._calculate_quality_score(table_report)
            
            except Exception as e:
                logger.error(f"Error checking quality for {table}: {e}")
                table_report['error'] = str(e)
            
            quality_report['tables'][table] = table_report
        
        # Add consistency checks across tables
        consistency_checks = [
            {
                'name': 'customer_transaction_consistency',
                'query': """
                SELECT COUNT(*) FROM raw.transactions t 
                LEFT JOIN raw.customers c ON t.user_id = c.customer_id 
                WHERE c.customer_id IS NULL
                """,
                'expected_result': 0
            },
            {
                'name': 'product_transaction_consistency',
                'query': """
                SELECT COUNT(*) FROM raw.transactions t 
                LEFT JOIN raw.products p ON t.product_id = p.product_id 
                WHERE p.product_id IS NULL
                """,
                'expected_result': 0
            }
        ]
        
        quality_report['consistency'] = self.check_consistency(consistency_checks)
        
        # Calculate overall system quality score
        quality_report['overall_quality_score'] = self._calculate_overall_quality_score(quality_report)
        
        return quality_report
    
    def _calculate_quality_score(self, table_report: Dict) -> float:
        """Calculate quality score for a table."""
        scores = []
        
        # Completeness score
        if 'completeness' in table_report:
            avg_completeness = sum(table_report['completeness'].values()) / len(table_report['completeness'])
            scores.append(avg_completeness)
        
        # Uniqueness score
        if 'uniqueness' in table_report:
            avg_uniqueness = sum(table_report['uniqueness'].values()) / len(table_report['uniqueness'])
            scores.append(avg_uniqueness)
        
        # Validity score
        if 'validity' in table_report:
            avg_validity = sum(table_report['validity'].values()) / len(table_report['validity'])
            scores.append(avg_validity)
        
        # Timeliness score
        if 'timeliness' in table_report:
            timeliness_score = 1.0 if table_report['timeliness']['hours_since_latest'] <= self.thresholds['timeliness'] else 0.5
            scores.append(timeliness_score)
        
        return sum(scores) / len(scores) if scores else 0.0
    
    def _calculate_overall_quality_score(self, quality_report: Dict) -> float:
        """Calculate overall system quality score."""
        table_scores = []
        
        for table_name, table_report in quality_report['tables'].items():
            if 'quality_score' in table_report:
                table_scores.append(table_report['quality_score'])
        
        return sum(table_scores) / len(table_scores) if table_scores else 0.0
    
    def save_quality_report(self, quality_report: Dict, file_path: str = None):
        """Save quality report to file and database."""
        if not file_path:
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            file_path = f'/workspace/data/quality_report_{timestamp}.json'
        
        # Save to file
        with open(file_path, 'w') as f:
            json.dump(quality_report, f, indent=2, default=str)
        
        logger.info(f"Quality report saved to {file_path}")
        
        # Save summary to database
        try:
            summary_data = {
                'report_timestamp': quality_report['timestamp'],
                'overall_quality_score': quality_report['overall_quality_score'],
                'table_count': len(quality_report['tables']),
                'report_path': file_path
            }
            
            # Insert into quality_reports table (create if not exists)
            create_table_query = """
            CREATE TABLE IF NOT EXISTS analytics.quality_reports (
                id SERIAL PRIMARY KEY,
                report_timestamp TIMESTAMP,
                overall_quality_score DECIMAL(5,4),
                table_count INTEGER,
                report_path TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
            """
            
            insert_query = """
            INSERT INTO analytics.quality_reports 
            (report_timestamp, overall_quality_score, table_count, report_path)
            VALUES (%(report_timestamp)s, %(overall_quality_score)s, %(table_count)s, %(report_path)s)
            """
            
            with self.engine.connect() as conn:
                conn.execute(create_table_query)
                conn.execute(insert_query, summary_data)
                conn.commit()
            
            logger.info("Quality report summary saved to database")
        
        except Exception as e:
            logger.error(f"Failed to save quality report to database: {e}")
    
    def send_quality_alert(self, quality_report: Dict, alert_threshold: float = 0.9):
        """Send alert if quality score is below threshold."""
        overall_score = quality_report['overall_quality_score']
        
        if overall_score < alert_threshold:
            logger.warning(f"Data quality alert: Overall score {overall_score:.2%} below threshold {alert_threshold:.2%}")
            
            # In a real implementation, you would send email/Slack notifications
            # For now, just log the alert
            alert_message = f"""
            DATA QUALITY ALERT
            
            Overall Quality Score: {overall_score:.2%}
            Threshold: {alert_threshold:.2%}
            Timestamp: {quality_report['timestamp']}
            
            Issues detected in the following areas:
            """
            
            for table_name, table_report in quality_report['tables'].items():
                if 'quality_score' in table_report and table_report['quality_score'] < alert_threshold:
                    alert_message += f"\n- {table_name}: {table_report['quality_score']:.2%}"
            
            logger.warning(alert_message)

def main():
    """Main function to run data quality monitoring."""
    import argparse
    
    parser = argparse.ArgumentParser(description='E-Commerce Data Quality Monitor')
    parser.add_argument('--tables', nargs='+', 
                       default=['raw.customers', 'raw.products', 'raw.transactions', 'raw.web_events'],
                       help='Tables to check')
    parser.add_argument('--output', help='Output file path for quality report')
    parser.add_argument('--alert-threshold', type=float, default=0.9,
                       help='Quality score threshold for alerts')
    
    args = parser.parse_args()
    
    # Initialize monitor
    monitor = DataQualityMonitor()
    
    try:
        # Generate quality report
        quality_report = monitor.generate_quality_report(args.tables)
        
        # Save report
        monitor.save_quality_report(quality_report, args.output)
        
        # Check for alerts
        monitor.send_quality_alert(quality_report, args.alert_threshold)
        
        # Print summary
        print(f"\nData Quality Report Summary:")
        print(f"Overall Quality Score: {quality_report['overall_quality_score']:.2%}")
        print(f"Tables Checked: {len(quality_report['tables'])}")
        
        for table_name, table_report in quality_report['tables'].items():
            if 'quality_score' in table_report:
                print(f"  {table_name}: {table_report['quality_score']:.2%}")
    
    except Exception as e:
        logger.error(f"Data quality monitoring failed: {e}")

if __name__ == "__main__":
    main()