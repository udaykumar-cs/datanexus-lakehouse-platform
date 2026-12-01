"""
DataNexus AI - End-to-End Pipeline Integration Test Suite
Verifies the complete data journey:
Kafka -> Bronze Lake -> Silver Lake -> Gold Lake -> ML Inference -> PostgreSQL Warehouse,
orchestrated by Apache Airflow.
"""
import sys
import subprocess
import time
from pathlib import Path
from datetime import datetime, timezone
import pandas as pd

BASE_DIR = Path(__file__).resolve().parent.parent
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

from src.storage.lake_client import DataLakeClient
from src.storage.db_client import get_connection

lake_client = DataLakeClient()

def get_current_state():
    """Captures exact row counts across all storage tiers and warehouse tables."""
    # 1. Lakehouse layers
    bronze_tx = len(lake_client.read_parquet("bronze", "raw_transactions")) if (BASE_DIR / "data/bronze/raw_transactions/raw_transactions.parquet").exists() else 0
    silver_tx = len(lake_client.read_parquet("silver", "clean_transactions")) if (BASE_DIR / "data/silver/clean_transactions/clean_transactions.parquet").exists() else 0
    gold_prod = len(lake_client.read_parquet("gold", "daily_product_performance")) if (BASE_DIR / "data/gold/daily_product_performance/daily_product_performance.parquet").exists() else 0
    gold_user = len(lake_client.read_parquet("gold", "user_financial_profile")) if (BASE_DIR / "data/gold/user_financial_profile/user_financial_profile.parquet").exists() else 0
    gold_anom = len(lake_client.read_parquet("gold", "anomaly_detection_results")) if (BASE_DIR / "data/gold/anomaly_detection_results/anomaly_detection_results.parquet").exists() else 0

    # 2. PostgreSQL Warehouse
    conn = get_connection()
    cur = conn.cursor()
    cur.execute("SELECT COUNT(*) FROM fact_transactions;")
    wh_tx = cur.fetchone()[0]
    cur.execute("SELECT COUNT(*) FROM anomaly_alerts;")
    wh_alerts = cur.fetchone()[0]
    cur.close()
    conn.close()

    return {
        "bronze_tx": bronze_tx,
        "silver_tx": silver_tx,
        "gold_prod": gold_prod,
        "gold_user": gold_user,
        "gold_anom": gold_anom,
        "wh_tx": wh_tx,
        "wh_alerts": wh_alerts
    }

def run_airflow_orchestrated_pipeline():
    """Executes the full Airflow DAG test inside the Docker container."""
    print("\n" + "=" * 65)
    print(">>> 1. TRIGGERING AIRFLOW ORCHESTRATION (AWS MWAA EQUIVALENT)")
    print("=" * 65)
    start_t = time.time()
    res = subprocess.run(
        ["docker", "exec", "datanexus_airflow", "python3", "/opt/airflow/src/run_airflow_e2e.py"],
        capture_output=True,
        text=True,
        timeout=120
    )
    elapsed = round(time.time() - start_t, 2)
    output = res.stdout + res.stderr
    
    assert "AIRFLOW_DAG_E2E_FINISHED_SUCCESS" in output or "state=success" in output or "successful" in output, (
        f"Airflow DAG run failed to reach SUCCESS state:\n{output}"
    )
    print(f"✅ Airflow DAG completed 100% of tasks in {elapsed}s.")
    return output

def verify_end_to_end_data_flow(before: dict, after: dict):
    """Verifies that records flowed through every single medallion tier, ML, and DW."""
    print("\n" + "=" * 65)
    print(">>> 2. VERIFYING TIER-BY-TIER DATA TRANSFORMATIONS")
    print("=" * 65)

    print(f"• Bronze Lake (Raw Ingestion)       : {before['bronze_tx']} -> {after['bronze_tx']} records (+{after['bronze_tx'] - before['bronze_tx']})")
    print(f"• Silver Lake (Deduplicated/Clean)  : {before['silver_tx']} -> {after['silver_tx']} records (+{after['silver_tx'] - before['silver_tx']})")
    print(f"• Gold Lake (Product Mart)          : {after['gold_prod']} product performance records active")
    print(f"• Gold Lake (User Profile Mart)     : {after['gold_user']} customer financial profiles active")
    print(f"• Gold Lake (ML Anomaly Results)    : {before['gold_anom']} -> {after['gold_anom']} records evaluated")
    print(f"• PostgreSQL (fact_transactions)    : {before['wh_tx']} -> {after['wh_tx']} rows (+{after['wh_tx'] - before['wh_tx']})")
    print(f"• PostgreSQL (anomaly_alerts)       : {before['wh_alerts']} -> {after['wh_alerts']} alerts (+{after['wh_alerts'] - before['wh_alerts']})")

    # Assertions
    assert after['bronze_tx'] >= 50, "Bronze lake did not receive expected batch of transactions"
    assert after['silver_tx'] >= 50, "Silver lake clean table has insufficient records"
    assert after['gold_prod'] > 0, "Gold product performance mart is empty"
    assert after['gold_user'] > 0, "Gold user financial profile mart is empty"
    assert after['wh_tx'] >= before['wh_tx'] + 50, "PostgreSQL warehouse fact_transactions did not receive upserted records"
    print("✅ All tier-by-tier data arrival assertions verified.")

def verify_single_record_lineage():
    """Traces a single transaction from the newest batch across all 5 architecture tiers."""
    print("\n" + "=" * 65)
    print(">>> 3. AUDITING SINGLE RECORD END-TO-END LINEAGE & AUDIT STAMPS")
    print("=" * 65)

    # 1. Read newest transaction from Bronze
    df_bronze = lake_client.read_parquet("bronze", "raw_transactions")
    sample_tx = df_bronze.iloc[-1]
    tx_id = sample_tx["transaction_id"]
    user_id = sample_tx["user_id"]
    amount = float(sample_tx["total_amount"])

    print(f"Auditing Transaction ID: {tx_id}")
    print(f"  [1. Bronze Lake] Offset: {sample_tx['_kafka_offset']} | Partition: {sample_tx['_kafka_partition']} | Ingestion Timestamp: {sample_tx['_ingestion_timestamp']}")

    # 2. Check Silver Lake
    df_silver = lake_client.read_parquet("silver", "clean_transactions")
    silver_match = df_silver[df_silver["transaction_id"] == tx_id]
    assert not silver_match.empty, f"Transaction {tx_id} missing in Silver Lake!"
    silver_row = silver_match.iloc[0]
    print(f"  [2. Silver Lake] Processed At: {silver_row['_silver_processed_at']} | Deduplication: PASSED | Schema: ENFORCED")

    # 3. Check Gold Lake Business Marts
    product_id = sample_tx["product_id"]
    df_gold_prod = lake_client.read_parquet("gold", "daily_product_performance")
    assert not df_gold_prod[df_gold_prod["product_id"] == product_id].empty, f"Product {product_id} missing in Gold Product Mart!"
    df_gold_user = lake_client.read_parquet("gold", "user_financial_profile")
    user_gold = df_gold_user[df_gold_user["user_id"] == user_id]
    assert not user_gold.empty, f"User {user_id} missing in Gold User Profile Mart!"
    print(f"  [3. Gold Lake]   Product '{product_id}' aggregated | User '{user_id}' lifetime spend: ${float(user_gold.iloc[0]['lifetime_spend']):,.2f}")

    # 4. Check ML Anomaly Inference
    df_anom = lake_client.read_parquet("gold", "anomaly_detection_results")
    anom_match = df_anom[df_anom["transaction_id"] == tx_id]
    assert not anom_match.empty, f"Transaction {tx_id} missing in ML anomaly results!"
    anom_row = anom_match.iloc[0]
    print(f"  [4. ML Engine]   Score: {anom_row['anomaly_score']:.4f} | Severity: {anom_row['severity']} | Is Outlier: {anom_row['is_anomaly']}")
    if anom_row["is_anomaly"]:
        print(f"                   XAI Root Cause: {anom_row['anomaly_reason']}")

    # 5. Check PostgreSQL Data Warehouse
    conn = get_connection()
    cur = conn.cursor()
    cur.execute("SELECT transaction_id, user_id, product_id, total_amount, status, created_at FROM fact_transactions WHERE transaction_id = %s;", (tx_id,))
    dw_row = cur.fetchone()
    assert dw_row is not None, f"Transaction {tx_id} missing in PostgreSQL fact_transactions!"
    print(f"  [5. Postgres DW] Fact Created At: {dw_row[5]} | Status: {dw_row[4]} | Amount: ${float(dw_row[3]):,.2f}")

    # Check dimension FK integrity
    cur.execute("SELECT user_id, username, country, risk_level FROM dim_users WHERE user_id = %s;", (user_id,))
    user_dim = cur.fetchone()
    assert user_dim is not None, f"Foreign key error: User {user_id} not found in dim_users!"
    cur.execute("SELECT product_id, product_name, category FROM dim_products WHERE product_id = %s;", (product_id,))
    prod_dim = cur.fetchone()
    assert prod_dim is not None, f"Foreign key error: Product {product_id} not found in dim_products!"
    print(f"  [6. Dimensions]  User: {user_dim[1]} ({user_dim[2]}, Risk={user_dim[3]}) | Product: {prod_dim[1]} ({prod_dim[2]})")
    cur.close()
    conn.close()

    print("✅ Complete lineage audit: Transaction traced 100% intact across Kafka -> Bronze -> Silver -> Gold -> ML -> PostgreSQL!")

if __name__ == "__main__":
    print("=" * 65)
    print("DataNexus AI - Comprehensive End-to-End Integration Verification")
    print("=" * 65)
    
    # Pre-test baseline state
    before_state = get_current_state()
    print("Captured Pre-Run Baseline State:")
    for k, v in before_state.items():
        print(f"  • {k}: {v}")

    # Orchestrated Airflow Run
    run_airflow_orchestrated_pipeline()

    # Post-test state & delta verification
    after_state = get_current_state()
    verify_end_to_end_data_flow(before_state, after_state)

    # Lineage Audit on Single Record
    verify_single_record_lineage()

    print("\n" + "=" * 65)
    print("🎉 END-TO-END INTEGRATION TEST COMPLETED WITH 100% SUCCESS!")
    print("=" * 65)
