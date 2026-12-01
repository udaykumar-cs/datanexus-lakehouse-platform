"""
DataNexus AI - Machine Learning Anomaly Detection Engine (AWS SageMaker Equivalent)
Features:
- Feature Engineering on Silver Transactions (User Baselines, Deviation Multipliers)
- Unsupervised Isolation Forest Outlier Detection
- Explainable AI: Root-Cause Generation (Why was it flagged?)
- Dual Persistence: PostgreSQL anomaly_alerts table & Gold Data Lake
"""
import os
import sys
import logging
from datetime import datetime, timezone
from pathlib import Path
import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest
from psycopg2.extras import execute_batch

sys.path.append(str(Path(__file__).resolve().parent.parent.parent))

from src.storage.db_client import get_connection
from src.storage.lake_client import DataLakeClient

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("AnomalyDetector")

class TransactionAnomalyDetector:
    def __init__(self, contamination: float = 0.08):
        self.lake = DataLakeClient()
        self.contamination = contamination
        self.model = IsolationForest(
            contamination=self.contamination,
            random_state=42,
            n_estimators=100,
            n_jobs=-1
        )
        self.feature_columns = [
            "total_amount",
            "quantity",
            "unit_price",
            "amount_to_user_avg_ratio",
            "quantity_to_user_avg_ratio"
        ]

    def engineer_features(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Derives behavioral baseline features for anomaly detection.
        Calculates deviation ratios against historical customer profiles.
        """
        df_feat = df.copy()

        # Compute user baseline statistics
        user_baselines = df_feat.groupby("user_id").agg(
            user_mean_amount=("total_amount", "mean"),
            user_mean_qty=("quantity", "mean")
        ).reset_index()

        df_feat = df_feat.merge(user_baselines, on="user_id", how="left")

        # Global population fallbacks for cold-start users
        global_mean_amount = df_feat["total_amount"].mean() or 100.0
        global_mean_qty = df_feat["quantity"].mean() or 1.0

        df_feat["user_mean_amount"] = df_feat["user_mean_amount"].fillna(global_mean_amount)
        df_feat["user_mean_qty"] = df_feat["user_mean_qty"].fillna(global_mean_qty)

        # Deviation multipliers (Current value vs User average)
        df_feat["amount_to_user_avg_ratio"] = (
            df_feat["total_amount"] / np.maximum(df_feat["user_mean_amount"], 1.0)
        ).round(2)

        df_feat["quantity_to_user_avg_ratio"] = (
            df_feat["quantity"] / np.maximum(df_feat["user_mean_qty"], 1.0)
        ).round(2)

        return df_feat

    def _generate_reason(self, row: pd.Series) -> tuple[str, str]:
        """
        Generates human-readable root-cause explanations and severity.
        """
        reasons = []
        severity = "MEDIUM"

        if row["quantity"] >= 50:
            reasons.append(f"Bulk purchase spike: {int(row['quantity'])} units ({row['quantity_to_user_avg_ratio']}x user baseline)")
            severity = "HIGH"
        elif row["amount_to_user_avg_ratio"] >= 3.0:
            reasons.append(f"High-value anomaly: ${row['total_amount']:.2f} ({row['amount_to_user_avg_ratio']}x user baseline)")
            severity = "HIGH"

        if row["total_amount"] > 5000:
            reasons.append(f"Exceeds high-risk amount threshold (${row['total_amount']:.2f})")
            severity = "HIGH"

        if not reasons:
            reasons.append("Multi-dimensional feature vector outlier detected by Isolation Forest")

        return "; ".join(reasons), severity

    def detect_anomalies(self, df_silver: pd.DataFrame = None) -> pd.DataFrame:
        """
        Fits Isolation Forest on Silver dataset and flags anomalies with explainability.
        """
        logger.info("Executing Anomaly Detection inference on Silver transactions...")
        if df_silver is None:
            df_silver = self.lake.read_parquet(layer="silver", table_name="clean_transactions")

        if len(df_silver) < 5:
            logger.warning("Insufficient data points (< 5) to run Isolation Forest.")
            return pd.DataFrame()

        # 1. Feature Engineering
        df_featured = self.engineer_features(df_silver)
        X = df_featured[self.feature_columns].values

        # 2. Fit and Predict (-1 for outlier, 1 for inlier)
        predictions = self.model.fit_predict(X)
        scores = self.model.decision_function(X) # lower score = more abnormal

        df_featured["is_anomaly"] = predictions == -1
        # Normalize score into 0.0 (normal) to 1.0 (extreme anomaly)
        df_featured["anomaly_score"] = np.clip(1.0 - (scores - scores.min()) / (scores.max() - scores.min() + 1e-6), 0.0, 1.0).round(4)

        # 3. Explainability attribution
        reasons_and_severities = [
            self._generate_reason(row) if row["is_anomaly"] else ("", "NORMAL")
            for _, row in df_featured.iterrows()
        ]
        df_featured["anomaly_reason"] = [r[0] for r in reasons_and_severities]
        df_featured["severity"] = [r[1] for r in reasons_and_severities]
        df_featured["_analyzed_at"] = datetime.now(timezone.utc).isoformat()

        anomalies_only = df_featured[df_featured["is_anomaly"]].copy()
        logger.info(f"Anomaly Detection complete: Flagged {len(anomalies_only)} anomalies out of {len(df_featured)} transactions.")

        # 4. Save results to Gold Data Lake
        self.lake.write_parquet(df_featured, layer="gold", table_name="anomaly_detection_results")
        return df_featured

    def persist_alerts_to_warehouse(self, df_anomalies: pd.DataFrame) -> int:
        """
        Inserts detected anomalies into PostgreSQL anomaly_alerts table.
        """
        if df_anomalies.empty or not df_anomalies["is_anomaly"].any():
            logger.info("No anomalies to write to warehouse.")
            return 0

        flagged = df_anomalies[df_anomalies["is_anomaly"]].copy()
        conn = get_connection()
        cursor = None
        try:
            cursor = conn.cursor()
            records = [
                (
                    row["transaction_id"],
                    float(row["anomaly_score"]),
                    row["anomaly_reason"],
                    row["severity"],
                    row["_analyzed_at"],
                    "PENDING_REVIEW"
                )
                for _, row in flagged.iterrows()
            ]

            # Avoid duplicate alerts for the same transaction
            sql_alert = """
                INSERT INTO anomaly_alerts (
                    transaction_id, anomaly_score, anomaly_reason, severity, detected_at, status
                )
                SELECT %s, %s, %s, %s, %s, %s
                WHERE NOT EXISTS (
                    SELECT 1 FROM anomaly_alerts WHERE transaction_id = %s
                );
            """
            # Format query parameters: 6 for insert + 1 for WHERE NOT EXISTS
            formatted_records = [
                (r[0], r[1], r[2], r[3], r[4], r[5], r[0]) for r in records
            ]

            execute_batch(cursor, sql_alert, formatted_records, page_size=100)
            conn.commit()
            logger.info(f"Persisted {len(records)} anomaly alerts to PostgreSQL anomaly_alerts table.")
            return len(records)
        except Exception as e:
            conn.rollback()
            logger.error(f"Failed to persist anomaly alerts: {e}")
            raise
        finally:
            if cursor is not None:
                cursor.close()
            conn.close()

    def run(self) -> dict:
        """Executes feature engineering, detection, and alert persistence."""
        df_results = self.detect_anomalies()
        persisted_count = self.persist_alerts_to_warehouse(df_results)
        
        anomalies = df_results[df_results["is_anomaly"]] if not df_results.empty else pd.DataFrame()
        return {
            "total_transactions_analyzed": len(df_results),
            "anomalies_detected": len(anomalies),
            "alerts_persisted": persisted_count,
            "high_severity_count": int((anomalies["severity"] == "HIGH").sum()) if not anomalies.empty else 0,
            "sample_alerts": anomalies[["transaction_id", "total_amount", "anomaly_score", "anomaly_reason"]].head(3).to_dict(orient="records") if not anomalies.empty else []
        }

if __name__ == "__main__":
    detector = TransactionAnomalyDetector()
    results = detector.run()
    print("\n--- Anomaly Detector Execution Results ---")
    import json
    print(json.dumps(results, indent=2, default=str))
