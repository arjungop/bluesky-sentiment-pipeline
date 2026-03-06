"""
Bluesky Analytics Hourly Monitoring DAG

This DAG runs every hour to:
1. Monitor system health
2. Check data ingestion rates
3. Alert on anomalies
4. Optimize partitions
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago
import logging

default_args = {
    'owner': 'data-team',
    'depends_on_past': False,
    'email_on_failure': True,
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}

dag = DAG(
    'bluesky_hourly_monitoring',
    default_args=default_args,
    description='Hourly system health monitoring',
    schedule_interval='0 * * * *',  # Every hour
    start_date=days_ago(1),
    catchup=False,
    tags=['bluesky', 'monitoring', 'health'],
)


def check_producer_health(**context):
    """Check if Bluesky producer is running"""
    import subprocess
    
    result = subprocess.run(
        ['ps', 'aux'],
        capture_output=True,
        text=True
    )
    
    if 'bluesky_producer.py' in result.stdout:
        logging.info("✅ Producer is running")
        return "healthy"
    else:
        logging.error("❌ Producer is NOT running!")
        raise Exception("Bluesky producer is down!")


def check_kafka_health(**context):
    """Check Kafka topic and consumer lag"""
    import subprocess
    
    # Check Kafka brokers
    result = subprocess.run([
        'docker', 'exec', 'kafka1', 'kafka-broker-api-versions',
        '--bootstrap-server', 'localhost:9092'
    ], capture_output=True, text=True, timeout=10)
    
    if result.returncode == 0:
        logging.info("✅ Kafka is healthy")
    else:
        raise Exception("Kafka is unhealthy!")
    
    # Check topic
    topic_result = subprocess.run([
        'docker', 'exec', 'kafka1', 'kafka-topics',
        '--list', '--bootstrap-server', 'localhost:9092'
    ], capture_output=True, text=True)
    
    if 'bluesky-stream' in topic_result.stdout:
        logging.info("✅ Topic 'bluesky-stream' exists")
    else:
        logging.warning("⚠️ Topic 'bluesky-stream' not found")
    
    return "healthy"


def check_spark_health(**context):
    """Check Spark cluster health"""
    import subprocess
    
    result = subprocess.run([
        'docker', 'exec', 'spark-master', 'curl', '-s',
        'http://localhost:8080/json/'
    ], capture_output=True, text=True)
    
    if 'spark' in result.stdout.lower():
        logging.info("✅ Spark cluster is healthy")
        return "healthy"
    else:
        raise Exception("Spark cluster is unhealthy!")


def check_hdfs_health(**context):
    """Check HDFS health and disk usage"""
    import subprocess
    
    # Check HDFS
    result = subprocess.run([
        'docker', 'exec', 'namenode', 'hdfs', 'dfsadmin', '-report'
    ], capture_output=True, text=True)
    
    if 'Live datanodes' in result.stdout:
        logging.info("✅ HDFS is healthy")
    else:
        raise Exception("HDFS is unhealthy!")
    
    # Check disk usage
    du_result = subprocess.run([
        'docker', 'exec', 'namenode', 'hdfs', 'dfs', '-du', '-h', '-s',
        '/user/bluesky/'
    ], capture_output=True, text=True)
    
    logging.info(f"HDFS Usage: {du_result.stdout}")
    return "healthy"


def check_metrics(**context):
    """Check Prometheus metrics for anomalies"""
    import subprocess
    
    try:
        result = subprocess.run([
            'curl', '-s', 'http://localhost:8000/metrics'
        ], capture_output=True, text=True, timeout=5)
        
        if 'posts_received_total' in result.stdout:
            # Extract metrics
            for line in result.stdout.split('\n'):
                if line.startswith('posts_received_total'):
                    logging.info(f"Metrics: {line}")
            logging.info("✅ Metrics endpoint is healthy")
            return "healthy"
        else:
            logging.warning("⚠️ Metrics endpoint returned unexpected data")
            return "degraded"
    except Exception as e:
        logging.warning(f"⚠️ Could not reach metrics endpoint: {e}")
        return "degraded"


def optimize_hdfs_partitions(**context):
    """Check and optimize HDFS partitions if needed"""
    import subprocess
    from datetime import datetime, timedelta
    
    # Get list of partitions
    result = subprocess.run([
        'docker', 'exec', 'namenode', 'hdfs', 'dfs', '-ls',
        '/user/bluesky/processed/'
    ], capture_output=True, text=True)
    
    partition_count = len([l for l in result.stdout.split('\n') if 'date=' in l])
    logging.info(f"Found {partition_count} date partitions")
    
    # If too many small partitions, we could trigger compaction
    # (This is a placeholder - actual compaction would use Spark)
    if partition_count > 100:
        logging.warning(f"⚠️ High partition count: {partition_count}. Consider compaction.")
    
    return partition_count


# Tasks
check_producer = PythonOperator(
    task_id='check_producer_health',
    python_callable=check_producer_health,
    dag=dag,
)

check_kafka = PythonOperator(
    task_id='check_kafka_health',
    python_callable=check_kafka_health,
    dag=dag,
)

check_spark = PythonOperator(
    task_id='check_spark_health',
    python_callable=check_spark_health,
    dag=dag,
)

check_hdfs = PythonOperator(
    task_id='check_hdfs_health',
    python_callable=check_hdfs_health,
    dag=dag,
)

check_prom = PythonOperator(
    task_id='check_metrics',
    python_callable=check_metrics,
    dag=dag,
)

optimize = PythonOperator(
    task_id='optimize_hdfs_partitions',
    python_callable=optimize_hdfs_partitions,
    dag=dag,
)

# All checks run in parallel, then optimization
[check_producer, check_kafka, check_spark, check_hdfs, check_prom] >> optimize
