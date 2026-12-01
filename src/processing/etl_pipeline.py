"""
DataNexus AI - Medallion Architecture ETL Pipeline
Bronze (Raw) -> Silver (Cleaned/Validated/Enriched) -> Gold (Aggregated Business Marts)
Implements:
- Deduplication & Idempotent Transformation
- Data Quality Validation & Quarantine Rules
- Derived Analytical Metrics
- Snappy-compressed Parquet Storage
"""
import os
import sys
import logging
from datetime import datetime, timezone
from pathlib import Path
import pandas as pd
import numpy as np

sys.path.append(str(Path(__file__).resolve().parent.parent.parent))

from src.storage.lake_client import DataLakeClient

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("MedallionETL")

class MedallionETLPipeline:
    def __init__(self):
        self.lake = DataLakeClient()
        self.dq_report = {
            "total_raw": 0,
            "duplicates_removed": 0,
            "null_keys_flagged": 0,
            "quarantined_records": 0,
            "silver_clean_records": 0,
            "gold_mart_records": 0
        }

    # ==========================================
    # BRONZE -> SILVER: Cleansing & Quality
    # ==========================================
    def process_bronze_to_silver(self) -> pd.DataFrame:
        logger.info("Starting Bronze -> Silver Transformation...")
        df_raw = self.lake.read_parquet(layer="bronze", table_name="raw_transactions")
        if df_raw.empty:
            logger.warning("Bronze raw_transactions dataset is empty or unreadable; skipping Bronze -> Silver.")
            return pd.DataFrame()
        self.dq_report["total_raw"] = len(df_raw)

        # 1. Deduplication on business key: transaction_id
        initial_len = len(df_raw)
        df_clean = df_raw.drop_duplicates(subset=["transaction_id"], keep="last").copy()
        self.dq_report["duplicates_removed"] = initial_len - len(df_clean)

        # 2. Data Quality Checks (Null primary keys, negative amounts)
        null_mask = df_clean["transaction_id"].isna() | df_clean["user_id"].isna() | df_clean["product_id"].isna()
        invalid_amount_mask = (df_clean["total_amount"] < 0) | (df_clean["quantity"] <= 0)
        
        quarantine_mask = null_mask | invalid_amount_mask
        self.dq_report["quarantined_records"] = int(quarantine_mask.sum())
        
        if quarantine_mask.any():
            df_quarantine = df_clean[quarantine_mask].copy()
            df_quarantine["quarantine_reason"] = "NULL_KEYS_OR_INVALID_VALUES"
            self.lake.write_parquet(df_quarantine, layer="silver", table_name="quarantined_transactions")
            logger.warning(f"Quarantined {len(df_quarantine)} malformed records to silver/quarantined_transactions")

        # Keep only valid records for Silver
        df_silver = df_clean[~quarantine_mask].copy()

        # 3. Type Casting & Feature Enrichment
        df_silver["event_timestamp"] = pd.to_datetime(df_silver["event_timestamp"], utc=True)
        df_silver["transaction_date"] = df_silver["event_timestamp"].dt.strftime("%Y-%m-%d")
        df_silver["hour_of_day"] = df_silver["event_timestamp"].dt.hour
        df_silver["is_high_value"] = df_silver["total_amount"] > 1000.0
        df_silver["_silver_processed_at"] = datetime.now(timezone.utc).isoformat()

        self.dq_report["silver_clean_records"] = len(df_silver)

        # Write to Silver Layer
        self.lake.write_parquet(df_silver, layer="silver", table_name="clean_transactions")
        logger.info(f"Bronze -> Silver complete: {len(df_silver)} clean records persisted.")
        return df_silver

    # ==========================================
    # SILVER -> GOLD: Business Analytical Marts
    # ==========================================
    def process_silver_to_gold(self, df_silver: pd.DataFrame = None) -> dict:
        logger.info("Starting Silver -> Gold Transformation...")
        if df_silver is None:
            df_silver = self.lake.read_parquet(layer="silver", table_name="clean_transactions")
        if df_silver.empty:
            logger.warning("Silver clean_transactions dataset is empty; skipping Silver -> Gold aggregation.")
            return {
                "product_performance_mart": pd.DataFrame(),
                "user_profile_mart": pd.DataFrame(),
                "metrics": self.dq_report,
            }

        # Analytical Mart 1: Daily Revenue & Order Volume by Product
        gold_product_daily = df_silver[df_silver["status"] == "SUCCESS"].groupby(
            ["transaction_date", "product_id"]
        ).agg(
            total_orders=("transaction_id", "count"),
            total_units_sold=("quantity", "sum"),
            total_revenue=("total_amount", "sum"),
            avg_order_value=("total_amount", "mean"),
            min_order_value=("total_amount", "min"),
            max_order_value=("total_amount", "max")
        ).reset_index()
        
        gold_product_daily["avg_order_value"] = gold_product_daily["avg_order_value"].round(2)
        gold_product_daily["_gold_created_at"] = datetime.now(timezone.utc).isoformat()

        # Analytical Mart 2: User Behavioral & Spending Profile
        gold_user_profile = df_silver.groupby("user_id").agg(
            lifetime_transactions=("transaction_id", "count"),
            successful_transactions=("status", lambda s: (s == "SUCCESS").sum()),
            failed_transactions=("status", lambda s: (s == "FAILED").sum()),
            lifetime_spend=("total_amount", lambda a: a[df_silver.loc[a.index, "status"] == "SUCCESS"].sum()),
            high_value_order_count=("is_high_value", "sum")
        ).reset_index()

        gold_user_profile["lifetime_spend"] = gold_user_profile["lifetime_spend"].round(2)
        gold_user_profile["_gold_created_at"] = datetime.now(timezone.utc).isoformat()

        # Persist Gold Marts
        self.lake.write_parquet(gold_product_daily, layer="gold", table_name="daily_product_performance")
        self.lake.write_parquet(gold_user_profile, layer="gold", table_name="user_financial_profile")

        self.dq_report["gold_mart_records"] = len(gold_product_daily) + len(gold_user_profile)
        logger.info("Silver -> Gold complete: Business analytical marts successfully written.")
        
        return {
            "product_performance_mart": gold_product_daily,
            "user_profile_mart": gold_user_profile,
            "metrics": self.dq_report
        }

    def run_full_pipeline(self):
        """Runs the complete Medallion pipeline end-to-end."""
        df_silver = self.process_bronze_to_silver()
        gold_results = self.process_silver_to_gold(df_silver)
        return {
            "dq_report": self.dq_report,
            "gold_summary": {
                "daily_products_rows": len(gold_results["product_performance_mart"]),
                "user_profiles_rows": len(gold_results["user_profile_mart"])
            }
        }

if __name__ == "__main__":
    pipeline = MedallionETLPipeline()
    summary = pipeline.run_full_pipeline()
    print("\n--- Medallion ETL Execution Summary ---")
    for k, v in summary.items():
        print(f"{k}: {v}")
    
    lake = DataLakeClient()
    print("\n--- Lakehouse Storage Footprint ---")
    print(lake.get_lake_summary())
