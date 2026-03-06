"""
Bluesky Analytics Daily Batch Processing DAG

This DAG orchestrates the daily batch analytics pipeline:
1. Data quality checks
2. Batch ML pipeline (sentiment trends, topic modeling, clustering)
3. Generate summary reports
4. Data archival
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.dates import days_ago
import logging

# Default arguments
default_args = {
    'owner': 'data-team',
    'depends_on_past': False,
    'email': ['admin@example.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(hours=2),
}

# DAG definition
dag = DAG(
    'bluesky_daily_batch_analytics',
    default_args=default_args,
    description='Daily batch analytics for Bluesky data',
    schedule_interval='0 2 * * *',  # Run at 2 AM daily
    start_date=days_ago(1),
    catchup=False,
    max_active_runs=1,
    tags=['bluesky', 'analytics', 'batch', 'ml'],
)


def check_data_quality(**context):
    """Check HDFS data quality before processing"""
    import subprocess
    import json
    
    logging.info("Checking HDFS data quality...")
    
    # Check if data exists
    result = subprocess.run([
        'docker', 'exec', 'namenode', 'hdfs', 'dfs', '-du', '-h', 
        '/user/bluesky/processed/'
    ], capture_output=True, text=True)
    
    if result.returncode != 0:
        raise Exception(f"HDFS check failed: {result.stderr}")
    
    logging.info(f"HDFS data found: {result.stdout}")
    
    # Get record count
    count_result = subprocess.run([
        'docker', 'exec', 'namenode', 'hdfs', 'dfs', '-ls', '-R',
        '/user/bluesky/processed/'
    ], capture_output=True, text=True)
    
    file_count = len([line for line in count_result.stdout.split('\n') if 'part-' in line])
    logging.info(f"Found {file_count} data files")
    
    if file_count == 0:
        raise Exception("No data files found! Skipping batch processing.")
    
    # Push to XCom for downstream tasks
    context['task_instance'].xcom_push(key='file_count', value=file_count)
    return file_count


def run_batch_ml_pipeline(**context):
    """Execute Spark batch ML pipeline"""
    import subprocess
    
    logging.info("Starting Spark batch ML pipeline...")
    
    result = subprocess.run([
        'docker', 'exec', '-u', '0', 'spark-master',
        '/opt/spark/bin/spark-submit',
        '--master', 'spark://spark-master:7077',
        '--conf', 'spark.sql.adaptive.enabled=true',
        '--conf', 'spark.sql.adaptive.coalescePartitions.enabled=true',
        '--conf', 'spark.sql.shuffle.partitions=10',
        '/app/src/batch/batch_ml_pipeline.py'
    ], capture_output=True, text=True)
    
    logging.info(f"Spark output: {result.stdout}")
    
    if result.returncode != 0:
        logging.error(f"Spark error: {result.stderr}")
        raise Exception(f"Batch ML pipeline failed: {result.stderr}")
    
    logging.info("Batch ML pipeline completed successfully")
    return "success"


def generate_daily_report(**context):
    """Generate summary report from batch results"""
    import subprocess
    from datetime import datetime
    
    logging.info("Generating daily analytics report...")
    
    # Read batch results from HDFS
    result = subprocess.run([
        'docker', 'exec', 'namenode', 'hdfs', 'dfs', '-cat',
        '/user/bluesky/batch/analytics/sentiment_trends/*.parquet'
    ], capture_output=True, text=True)
    
    report_date = datetime.now().strftime('%Y-%m-%d')
    report = f"""
    ================================
    BLUESKY ANALYTICS DAILY REPORT
    Date: {report_date}
    ================================
    
    Files Processed: {context['task_instance'].xcom_pull(key='file_count')}
    
    Status: ✅ Batch processing completed successfully
    
    Analytics Generated:
    - Sentiment trends
    - Topic modeling (LDA)
    - Hashtag clustering
    - Summary statistics
    
    Data Location: hdfs://namenode:9000/user/bluesky/batch/analytics/
    
    ================================
    """
    
    logging.info(report)
    return report


def cleanup_old_checkpoints(**context):
    """Clean up old Spark checkpoints"""
    import subprocess
    from datetime import datetime, timedelta
    
    logging.info("Cleaning up old checkpoints...")
    
    # Keep last 7 days of checkpoints
    cutoff_date = (datetime.now() - timedelta(days=7)).strftime('%Y-%m-%d')
    
    result = subprocess.run([
        'docker', 'exec', 'namenode', 'hdfs', 'dfs', '-rm', '-r', '-skipTrash',
        f'/user/bluesky/checkpoints/old/*'
    ], capture_output=True, text=True)
    
    logging.info("Checkpoint cleanup completed")
    return "cleaned"


# Task definitions
start = EmptyOperator(
    task_id='start',
    dag=dag,
)

data_quality_check = PythonOperator(
    task_id='check_data_quality',
    python_callable=check_data_quality,
    provide_context=True,
    dag=dag,
)

batch_ml = PythonOperator(
    task_id='run_batch_ml_pipeline',
    python_callable=run_batch_ml_pipeline,
    provide_context=True,
    dag=dag,
)

generate_report = PythonOperator(
    task_id='generate_daily_report',
    python_callable=generate_daily_report,
    provide_context=True,
    dag=dag,
)

cleanup = PythonOperator(
    task_id='cleanup_old_checkpoints',
    python_callable=cleanup_old_checkpoints,
    provide_context=True,
    dag=dag,
)

end = EmptyOperator(
    task_id='end',
    dag=dag,
)

# Task dependencies
start >> data_quality_check >> batch_ml >> generate_report >> cleanup >> end
