"""
DataNexus AI - Enterprise Pipeline Orchestration DAG (AWS MWAA Equivalent)
Schedule: Scheduled micro-batch orchestration with retries, lineage tracking, and failure alerting.
Task Sequence:
  ingest_streaming_events
            ↓
  consume_to_bronze_lake
            ↓
  medallion_etl_processing
            ↓
  ml_anomaly_detection
            ↓
  warehouse_upsert_loader
            ↓
  audit_and_quality_check
"""
import sys
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

# Setup paths
PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

# Optional Airflow import guard (allows DAG validation both inside Airflow and via standalone test runners)
try:
    from airflow import DAG
    from airflow.operators.python import PythonOperator
    from airflow.operators.empty import EmptyOperator
    AIRFLOW_AVAILABLE = True
except ImportError:
    AIRFLOW_AVAILABLE = False

# Import DataNexus modules
from src.ingestion.producer import DataNexusProducer
from src.ingestion.consumer import BronzeStreamConsumer
from src.processing.etl_pipeline import MedallionETLPipeline
from src.storage.warehouse_loader import DataWarehouseLoader
from src.ml.anomaly_detector import TransactionAnomalyDetector
from src.storage.lake_client import DataLakeClient

# ==========================================
# FAILURE & SUCCESS CALLBACKS
# ==========================================
def on_task_failure(context):
    task_id = context.get('task_instance').task_id if context else "unknown_task"
    print(f"🚨 [AIRFLOW ALERT] Task '{task_id}' failed. Triggering recovery protocol.")

def on_task_success(context):
    task_id = context.get('task_instance').task_id if context else "unknown_task"
    print(f"✅ [AIRFLOW AUDIT] Task '{task_id}' completed successfully.")

# ==========================================
# TASK IMPLEMENTATION FUNCTIONS
# ==========================================
def task_ingest_streaming(**context):
    print(">>> [Task 1/6] Ingesting streaming events to Kafka...")
    producer = DataNexusProducer()
    metrics = producer.produce_batch(count=50, anomaly_ratio=0.10)
    producer.close()
    print(f"Kafka Ingestion Metrics: {metrics}")
    return metrics

def task_consume_to_bronze(**context):
    print(">>> [Task 2/6] Consuming Kafka streams into Bronze Data Lake...")
    consumer = BronzeStreamConsumer()
    res = consumer.consume_and_persist(max_records=100)
    print(f"Bronze Ingestion Summary: {res}")
    return res

def task_medallion_etl(**context):
    print(">>> [Task 3/6] Running Medallion ETL (Bronze -> Silver -> Gold)...")
    etl = MedallionETLPipeline()
    summary = etl.run_full_pipeline()
    print(f"Medallion Summary: {summary}")
    return summary

def task_ml_anomaly_detection(**context):
    print(">>> [Task 4/6] Running Isolation Forest ML Anomaly Detection...")
    detector = TransactionAnomalyDetector()
    results = detector.run()
    print(f"Anomaly Detection Flagged: {results.get('anomalies_detected', 0)} outliers")
    return results

def task_warehouse_upsert(**context):
    print(">>> [Task 5/6] Idempotently loading facts into PostgreSQL Warehouse...")
    loader = DataWarehouseLoader()
    res = loader.load_fact_transactions()
    metrics = loader.get_warehouse_metrics()
    print(f"Warehouse Load Metrics: {metrics}")
    return {"load": res, "metrics": metrics}

def task_audit_and_quality(**context):
    print(">>> [Task 6/6] Auditing Lakehouse and Data Quality bounds...")
    lake = DataLakeClient()
    summary = lake.get_lake_summary()
    print(f"Data Lake Audit Summary: {summary}")
    return summary

# ==========================================
# DAG CONFIGURATION & DEPENDENCY GRAPH
# ==========================================
default_args = {
    'owner': 'datanexus_de',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(seconds=30),
    'on_failure_callback': on_task_failure
}

if AIRFLOW_AVAILABLE:
    with DAG(
        dag_id='datanexus_enterprise_pipeline',
        default_args=default_args,
        description='End-to-End Streaming Lakehouse & ML Orchestration (AWS MWAA Simulation)',
        schedule_interval='*/15 * * * *', # Micro-batch every 15 minutes
        start_date=datetime(2026, 1, 1),
        catchup=False,
        max_active_runs=1,
        tags=['datanexus', 'lakehouse', 'streaming', 'ml', 'production']
    ) as dag:

        start_node = EmptyOperator(task_id='pipeline_start')

        t1_ingest = PythonOperator(
            task_id='ingest_streaming_events',
            python_callable=task_ingest_streaming
        )

        t2_consume = PythonOperator(
            task_id='consume_to_bronze_lake',
            python_callable=task_consume_to_bronze
        )

        t3_etl = PythonOperator(
            task_id='medallion_etl_processing',
            python_callable=task_medallion_etl
        )

        t4_ml = PythonOperator(
            task_id='ml_anomaly_detection',
            python_callable=task_ml_anomaly_detection
        )

        t5_dw = PythonOperator(
            task_id='warehouse_upsert_loader',
            python_callable=task_warehouse_upsert
        )

        t6_audit = PythonOperator(
            task_id='audit_and_quality_check',
            python_callable=task_audit_and_quality
        )

        end_node = EmptyOperator(task_id='pipeline_complete')

        # Dependency Graph
        start_node >> t1_ingest >> t2_consume >> t3_etl >> t4_ml >> t5_dw >> t6_audit >> end_node

# ==========================================
# STANDALONE EXECUTION RUNNER
# ==========================================
def run_dag_locally():
    """Executes the full DAG sequence locally for testing and verification."""
    print("=" * 60)
    print(">>> EXECUTING AIRFLOW DAG LOCALLY (TEST RUNNER)")
    print("=" * 60)
    t1 = task_ingest_streaming()
    t2 = task_consume_to_bronze()
    t3 = task_medallion_etl()
    t4 = task_ml_anomaly_detection()
    t5 = task_warehouse_upsert()
    t6 = task_audit_and_quality()
    print("=" * 60)
    print(">>> AIRFLOW DAG LOCAL EXECUTION FINISHED: ALL TASKS SUCCESS")
    print("=" * 60)
    return {"t1": t1, "t2": t2, "t3": t3, "t4": t4, "t5": t5, "t6": t6}

if __name__ == "__main__":
    run_dag_locally()
