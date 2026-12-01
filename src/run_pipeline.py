"""
DataNexus AI - End-to-End Data Engineering Pipeline Orchestrator
Executes the full enterprise data cycle and logs actual measured run telemetry.
"""
import os
import sys
import time
import json
import logging
from datetime import datetime, timezone
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
sys.path.append(str(BASE_DIR))

from src.ingestion.producer import DataNexusProducer
from src.ingestion.consumer import BronzeStreamConsumer
from src.processing.etl_pipeline import MedallionETLPipeline
from src.storage.warehouse_loader import DataWarehouseLoader
from src.storage.lake_client import DataLakeClient
from src.ml.anomaly_detector import TransactionAnomalyDetector

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("PipelineOrchestrator")

RUNS_FILE = BASE_DIR / "data" / "pipeline_runs.json"

def log_execution_run(run_data: dict):
    """Appends actual run telemetry to data/pipeline_runs.json."""
    try:
        runs = []
        if RUNS_FILE.exists():
            with open(RUNS_FILE, "r") as f:
                runs = json.load(f)
        
        runs.append(run_data)
        # Keep last 50 runs
        if len(runs) > 50:
            runs = runs[-50:]
            
        with open(RUNS_FILE, "w") as f:
            json.dump(runs, f, indent=2)
    except Exception as e:
        logger.error(f"Failed to log execution run: {e}")

def run_pipeline(event_count: int = 100, anomaly_ratio: float = 0.08):
    start_time = time.time()
    logger.info("=" * 60)
    logger.info(">>> STARTING DATANEXUS AI END-TO-END DE PIPELINE")
    logger.info("=" * 60)

    # Determine run ID upfront so failures are also audited
    existing_count = 3
    if RUNS_FILE.exists():
        try:
            with open(RUNS_FILE, "r") as f:
                existing_count = len(json.load(f))
        except Exception:
            pass
    run_id = f"RUN-{existing_count + 1:03d}"

    try:
        # 1. STREAMING INGESTION (Kafka Producer)
        t0 = time.time()
        logger.info("\n[STEP 1/5] Generating and publishing streaming events to Kafka...")
        producer = DataNexusProducer()
        try:
            prod_metrics = producer.produce_batch(count=event_count, anomaly_ratio=anomaly_ratio)
        finally:
            producer.close()
        producer_time = round(time.time() - t0, 3)

        # 2. BRONZE INGESTION (Kafka Consumer)
        t1 = time.time()
        logger.info("\n[STEP 2/5] Consuming streaming events into Bronze Data Lake...")
        consumer = BronzeStreamConsumer()
        cons_metrics = consumer.consume_and_persist(max_records=event_count * 2)
        consumer_time = round(time.time() - t1, 3)

        # 3. MEDALLION ETL (Bronze -> Silver -> Gold)
        t2 = time.time()
        logger.info("\n[STEP 3/5] Executing Medallion transformations and data quality rules...")
        etl = MedallionETLPipeline()
        etl_summary = etl.run_full_pipeline()
        etl_time = round(time.time() - t2, 3)

        # 4. ML ANOMALY DETECTION (Isolation Forest on Silver)
        t3 = time.time()
        logger.info("\n[STEP 4/5] Running Unsupervised Anomaly Detection on Silver transactions...")
        detector = TransactionAnomalyDetector()
        ml_results = detector.run()
        ml_time = round(time.time() - t3, 3)

        # 5. WAREHOUSE LOADING (PostgreSQL Star Schema)
        t4 = time.time()
        logger.info("\n[STEP 5/5] Idempotently loading Silver facts into PostgreSQL Warehouse...")
        loader = DataWarehouseLoader()
        dw_load_result = loader.load_fact_transactions()
        dw_metrics = loader.get_warehouse_metrics()
        dw_time = round(time.time() - t4, 3)

        elapsed = round(time.time() - start_time, 2)
        lake = DataLakeClient()
        lake_summary = lake.get_lake_summary()

        # Log telemetry
        run_log = {
            "run_id": run_id,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "status": "SUCCESS",
            "duration_seconds": elapsed,
            "event_count": event_count,
            "producer_time_seconds": producer_time,
            "consumer_time_seconds": consumer_time,
            "throughput_msgs_sec": round((event_count * 2) / max(elapsed, 0.001), 1),
            "failed_deliveries": prod_metrics.get("errors", 0),
            "valid_records": etl_summary["dq_report"]["silver_clean_records"],
            "invalid_records": etl_summary["dq_report"]["quarantined_records"],
            "duplicates_removed": etl_summary["dq_report"]["duplicates_removed"],
            "quarantined_records": etl_summary["dq_report"]["quarantined_records"]
        }
        log_execution_run(run_log)
    except Exception as exc:
        elapsed = round(time.time() - start_time, 2)
        log_execution_run({
            "run_id": run_id,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "status": "FAILED",
            "duration_seconds": elapsed,
            "event_count": event_count,
            "error": str(exc)[:200]
        })
        raise

    logger.info("\n" + "=" * 60)
    logger.info(f">>> PIPELINE EXECUTION {run_id} COMPLETED IN {elapsed} SECONDS")
    logger.info("=" * 60)
    
    report = {
        "run_id": run_id,
        "execution_time_seconds": elapsed,
        "streaming": {
            "produced": prod_metrics,
            "consumed": cons_metrics
        },
        "timing_breakdown": {
            "producer_sec": producer_time,
            "consumer_sec": consumer_time,
            "etl_sec": etl_time,
            "ml_sec": ml_time,
            "dw_sec": dw_time
        },
        "medallion_etl": etl_summary,
        "machine_learning_anomalies": ml_results,
        "warehouse": {
            "load_result": dw_load_result,
            "current_state": dw_metrics
        },
        "lakehouse_footprint": lake_summary
    }
    return report

if __name__ == "__main__":
    count = int(sys.argv[1]) if len(sys.argv) > 1 else 100
    report = run_pipeline(event_count=count)
    print("\n--- Summary Report ---")
    print(json.dumps(report, indent=2, default=str))
