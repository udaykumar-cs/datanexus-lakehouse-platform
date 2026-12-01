"""
DataNexus AI - Phase 10 Reliability & Performance Benchmark Suite
Tests failure injection (Kafka down, Postgres down, corrupt Parquet, invalid API payloads,
Airflow retry config & callback), verifies clean recovery with zero data loss,
and measures real latency, throughput, memory, and disk telemetry.
"""
import os
import sys
import time
import shutil
import subprocess
from pathlib import Path
import pandas as pd
import requests
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

load_dotenv(BASE_DIR / ".env", override=True)

from src.storage.db_client import get_connection, test_db_health
from src.storage.lake_client import DataLakeClient
from src.ingestion.kafka_client import test_kafka_health
from src.ingestion.producer import DataNexusProducer
from src.ingestion.consumer import BronzeStreamConsumer
from src.processing.etl_pipeline import MedallionETLPipeline
from src.rag.lakehouse_rag import LakehouseRAGEngine

API_URL = os.getenv("DATANEXUS_API_URL", "http://127.0.0.1:8000")


def _get_admin_headers() -> dict:
    pwd = (os.getenv("DEMO_ADMIN_PASSWORD") or "").strip()
    assert pwd, "DEMO_ADMIN_PASSWORD required in .env"
    r = requests.post(f"{API_URL}/api/v1/auth/token", data={"username": "admin", "password": pwd}, timeout=5)
    assert r.status_code == 200, f"Admin login failed: {r.status_code}"
    return {"Authorization": f"Bearer {r.json()['access_token']}"}


def _get_dw_counts() -> dict:
    conn = get_connection()
    cur = conn.cursor()
    try:
        cur.execute("SELECT COUNT(*) FROM fact_transactions;")
        tx = cur.fetchone()[0]
        cur.execute("SELECT COUNT(*) FROM anomaly_alerts;")
        alerts = cur.fetchone()[0]
        return {"fact_transactions": tx, "anomaly_alerts": alerts}
    finally:
        cur.close()
        conn.close()


def test_invalid_api_requests(headers: dict):
    print("\n--- 1. Invalid API Request Validation ---")
    cases = [
        ("POST", "/api/v1/pipeline/trigger", {"event_count": 9999, "anomaly_ratio": 0.1}, 422),
        ("POST", "/api/v1/pipeline/trigger", {"event_count": 20, "anomaly_ratio": 2.5}, 422),
        ("POST", "/api/v1/rag/query", {"question": "hi"}, 422),
        ("GET", "/api/v1/anomalies?limit=500", None, 422),
        ("POST", "/api/v1/anomalies/notanint/resolve", None, 422),
        ("POST", "/api/v1/anomalies/999999/resolve", None, 404),
    ]
    for method, path, body, expected in cases:
        r = requests.request(method, f"{API_URL}{path}", json=body, headers=headers, timeout=5)
        assert r.status_code == expected, f"{method} {path} expected {expected}, got {r.status_code}"
    print(f"✓ All {len(cases)} invalid/out-of-bounds API requests rejected cleanly (422/404).")


def test_corrupt_parquet_recovery():
    print("\n--- 2. Corrupt Parquet Recovery ---")
    lake = DataLakeClient()
    probe_dir = BASE_DIR / "data" / "temp" / "corrupt_probe"
    probe_dir.mkdir(parents=True, exist_ok=True)
    corrupt_file = probe_dir / "corrupt_probe.parquet"
    corrupt_file.write_bytes(b"NOT_A_VALID_PARQUET_HEADER_OR_FOOTER")

    try:
        df = lake.read_parquet("temp", "corrupt_probe")
        assert df.empty, "Expected empty DataFrame fallback for corrupt Parquet file"
        gold_res = MedallionETLPipeline().process_silver_to_gold(pd.DataFrame())
        assert gold_res["product_performance_mart"].empty
        print("✓ Corrupt Parquet read returned empty DataFrame safely; ETL skipped cleanly without crash.")
    finally:
        shutil.rmtree(probe_dir, ignore_errors=True)


def test_kafka_outage_and_recovery():
    print("\n--- 3. Kafka Unavailability & Recovery ---")
    subprocess.run(["docker", "stop", "datanexus_kafka"], check=True, capture_output=True)
    try:
        kh = test_kafka_health()
        assert kh["status"] == "ERROR", f"Expected ERROR when Kafka stopped, got {kh}"
        api_h = requests.get(f"{API_URL}/api/v1/health", timeout=5).json()
        assert api_h["status"] == "DEGRADED"
        assert api_h["services"]["kafka_broker"]["status"] == "ERROR"
        try:
            DataNexusProducer()
            assert False, "Expected Kafka producer initialization failure while broker is down"
        except Exception:
            pass
        print("✓ Verified DEGRADED API health & clean producer error handling during Kafka outage.")
    finally:
        subprocess.run(["docker", "start", "datanexus_kafka"], check=True, capture_output=True)

    # Wait for Kafka recovery (KRaft JVM takes ~10-25s after container start)
    for _ in range(30):
        if test_kafka_health().get("status") == "HEALTHY":
            break
        time.sleep(1.5)
    assert test_kafka_health().get("status") == "HEALTHY", "Kafka failed to recover!"
    print("✓ Kafka recovered to HEALTHY cleanly.")


def test_postgres_outage_and_recovery(headers: dict):
    print("\n--- 4. PostgreSQL Unavailability & Recovery ---")
    subprocess.run(["docker", "stop", "datanexus_postgres"], check=True, capture_output=True)
    try:
        dh = test_db_health()
        assert dh["status"] == "ERROR", f"Expected ERROR when Postgres stopped, got {dh}"
        api_h = requests.get(f"{API_URL}/api/v1/health", timeout=5).json()
        assert api_h["status"] == "DEGRADED"
        assert api_h["services"]["postgresql_dw"]["status"] == "ERROR"

        wh_r = requests.get(f"{API_URL}/api/v1/warehouse/metrics", headers=headers, timeout=5)
        assert wh_r.status_code == 500
        detail = wh_r.json().get("detail", "")
        assert "Internal error" in detail and "5433" not in detail and "psycopg2" not in detail
        print("✓ Verified DEGRADED API health & sanitized 500 (no stack/credential leak) during Postgres outage.")
    finally:
        subprocess.run(["docker", "start", "datanexus_postgres"], check=True, capture_output=True)

    # Wait for Postgres recovery
    for _ in range(20):
        if test_db_health().get("status") == "HEALTHY":
            break
        time.sleep(1.5)
    assert test_db_health().get("status") == "HEALTHY", "PostgreSQL failed to recover!"
    print("✓ PostgreSQL recovered to HEALTHY cleanly.")


def test_airflow_retry_and_failure_policy():
    print("\n--- 5. Airflow Retry Policy & Failure Callback ---")
    sys.path.insert(0, str(BASE_DIR))
    from dags.datanexus_pipeline_dag import default_args, on_task_failure
    assert default_args["retries"] >= 2
    assert default_args["retry_delay"].total_seconds() == 30
    assert callable(default_args["on_failure_callback"])
    on_task_failure(None)

    # Verify container Airflow DAG config & health post DB/Kafka recovery
    res = subprocess.run(
        ["docker", "exec", "datanexus_airflow", "python3", "/opt/airflow/src/run_airflow_e2e.py"],
        capture_output=True, text=True, timeout=90
    )
    out = res.stdout + res.stderr
    assert "AIRFLOW_DAG_E2E_FINISHED_SUCCESS" in out or "state=success" in out, f"Airflow recovery run failed:\n{out}"
    print("✓ Airflow retry policy (retries=2, 30s delay), failure callback, and post-outage DAG recovery verified.")


def measure_performance_benchmarks(headers: dict):
    print("\n--- 6. Live Performance & Resource Benchmarks ---")
    timings = {}

    # 1. API latencies
    for label, method, path, payload in [
        ("API GET /health", "GET", "/api/v1/health", None),
        ("API GET /warehouse/metrics", "GET", "/api/v1/warehouse/metrics", None),
        ("API GET /anomalies", "GET", "/api/v1/anomalies", None),
        ("API POST /rag/query", "POST", "/api/v1/rag/query", {"question": "Top product revenue and anomalies"}),
    ]:
        t0 = time.perf_counter()
        r = requests.request(method, f"{API_URL}{path}", json=payload, headers=headers, timeout=15)
        assert r.status_code == 200, f"{path} failed: {r.status_code}"
        timings[label] = round((time.perf_counter() - t0) * 1000, 1)

    # 2. Kafka producer throughput (50 tx + 50 cs = 100 events)
    t0 = time.perf_counter()
    prod = DataNexusProducer()
    try:
        prod.produce_batch(count=50, anomaly_ratio=0.10)
    finally:
        prod.close()
    prod_s = max(time.perf_counter() - t0, 0.001)
    kafka_rate = round(100 / prod_s, 1)

    # 3. Consumer + Medallion ETL duration
    t0 = time.perf_counter()
    BronzeStreamConsumer().consume_and_persist(max_records=100)
    cons_s = round(time.perf_counter() - t0, 3)

    t0 = time.perf_counter()
    MedallionETLPipeline().run_full_pipeline()
    etl_s = round(time.perf_counter() - t0, 3)

    # 4. Local RAG latency
    t0 = time.perf_counter()
    rag = LakehouseRAGEngine()
    rag.query("Summarize customer lifetime spend")
    rag_ms = round((time.perf_counter() - t0) * 1000, 1)

    # 5. Airflow DAG duration
    t0 = time.perf_counter()
    af_res = subprocess.run(
        ["docker", "exec", "datanexus_airflow", "python3", "/opt/airflow/src/run_airflow_e2e.py"],
        capture_output=True, text=True, timeout=90
    )
    assert "AIRFLOW_DAG_E2E_FINISHED_SUCCESS" in (af_res.stdout + af_res.stderr)
    airflow_s = round(time.perf_counter() - t0, 2)

    # 6. Docker stats & disk footprint
    stats = subprocess.run(
        ["docker", "stats", "--no-stream", "--format", "{{.Name}}: {{.MemUsage}} ({{.MemPerc}})", "datanexus_airflow", "datanexus_kafka", "datanexus_postgres"],
        capture_output=True, text=True
    ).stdout.strip()

    total_bytes = sum(f.stat().st_size for f in BASE_DIR.rglob("*") if f.is_file() and "__pycache__" not in str(f))
    proj_mb = round(total_bytes / (1024 ** 2), 2)
    _, _, free_b = shutil.disk_usage("D:\\")
    free_gb = round(free_b / (1024 ** 3), 2)

    for k, v in timings.items():
        print(f"  • {k:28s}: {v} ms")
    print(f"  • Kafka Producer (100 msgs)    : {kafka_rate} msgs/sec ({round(prod_s, 3)}s)")
    print(f"  • Kafka Consumer Batch         : {cons_s}s")
    print(f"  • Medallion ETL (B->S->G)      : {etl_s}s")
    print(f"  • RAG Init + Query Latency     : {rag_ms} ms")
    print(f"  • Airflow Full 8-Task DAG      : {airflow_s}s")
    print(f"  • Project Disk Footprint       : {proj_mb} MB (Limit: < 5000 MB)")
    print(f"  • Drive D: Free Space          : {free_gb} GB")
    print("  • Docker Memory Usage:\n    " + stats.replace("\n", "\n    "))


if __name__ == "__main__":
    print("=" * 65)
    print("DataNexus AI - Phase 10 Reliability & Performance Suite")
    print("=" * 65)
    headers = _get_admin_headers()
    baseline = _get_dw_counts()
    print(f"Pre-test DW baseline: {baseline}")

    test_invalid_api_requests(headers)
    test_corrupt_parquet_recovery()
    test_kafka_outage_and_recovery()
    test_postgres_outage_and_recovery(headers)
    test_airflow_retry_and_failure_policy()

    post_recovery = _get_dw_counts()
    assert post_recovery["fact_transactions"] >= baseline["fact_transactions"], "Data loss detected in fact_transactions!"
    assert post_recovery["anomaly_alerts"] >= baseline["anomaly_alerts"], "Data loss detected in anomaly_alerts!"
    print(f"\n✅ Zero data loss verified post-recovery: {baseline} -> {post_recovery}")

    measure_performance_benchmarks(headers)
    print("\n🎉 ALL RELIABILITY & PERFORMANCE TESTS PASSED!")
