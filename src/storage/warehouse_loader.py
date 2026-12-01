"""
DataNexus AI - Data Warehouse Loader (AWS RDS / Redshift Equivalent)
Features:
- Idempotent loading from Silver/Gold Data Lake into PostgreSQL
- ON CONFLICT (upsert) resolution
- Dimension auto-synchronization for Foreign Key referential integrity
- Bulk execution via psycopg2.extras.execute_batch
"""
import os
import sys
import logging
from pathlib import Path
import pandas as pd
import psycopg2
from psycopg2.extras import execute_batch

sys.path.append(str(Path(__file__).resolve().parent.parent.parent))

from src.storage.db_client import get_connection
from src.storage.lake_client import DataLakeClient

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("WarehouseLoader")

class DataWarehouseLoader:
    def __init__(self):
        self.lake = DataLakeClient()

    def sync_dimensions_from_silver(self, df_silver: pd.DataFrame, conn):
        """
        Ensures all users and products referenced in stream events exist in Dimension tables
        (Prevents Foreign Key Constraint Violations - Data Engineering Best Practice).
        """
        cursor = conn.cursor()
        
        # 1. Sync dim_users
        unique_users = df_silver[["user_id", "country"]].drop_duplicates()
        user_records = [
            (row["user_id"], f"user_{row['user_id'].lower()}", f"{row['user_id'].lower()}@example.com", row["country"])
            for _, row in unique_users.iterrows()
        ]
        sql_users = """
            INSERT INTO dim_users (user_id, username, email, country)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (user_id) DO NOTHING;
        """
        execute_batch(cursor, sql_users, user_records)

        # 2. Sync dim_products
        unique_prods = df_silver[["product_id", "unit_price"]].drop_duplicates()
        prod_records = [
            (row["product_id"], f"Product {row['product_id']}", "General", float(row["unit_price"]))
            for _, row in unique_prods.iterrows()
        ]
        sql_prods = """
            INSERT INTO dim_products (product_id, product_name, category, unit_price)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (product_id) 
            DO UPDATE SET unit_price = EXCLUDED.unit_price;
        """
        execute_batch(cursor, sql_prods, prod_records)
        cursor.close()
        logger.info(f"Synchronized dimensions: {len(user_records)} users, {len(prod_records)} products.")

    def load_fact_transactions(self) -> dict:
        """
        Loads cleaned Silver transactions into fact_transactions table idempotently.
        """
        logger.info("Loading Silver transactions into fact_transactions...")
        df_silver = self.lake.read_parquet(layer="silver", table_name="clean_transactions")
        if df_silver.empty:
            logger.warning("Silver clean_transactions dataset is empty; skipping warehouse load.")
            return {"status": "SKIPPED", "loaded_transactions": 0}
        
        conn = get_connection()
        cursor = None
        try:
            # First, guarantee dimension integrity
            self.sync_dimensions_from_silver(df_silver, conn)

            cursor = conn.cursor()
            records = [
                (
                    row["transaction_id"],
                    row["user_id"],
                    row["product_id"],
                    int(row["quantity"]),
                    float(row["total_amount"]),
                    row["payment_method"],
                    row["status"],
                    row["ip_address"],
                    row["event_timestamp"]
                )
                for _, row in df_silver.iterrows()
            ]

            # Idempotent Upsert SQL
            sql_fact = """
                INSERT INTO fact_transactions (
                    transaction_id, user_id, product_id, quantity,
                    total_amount, payment_method, status, ip_address, transaction_time
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (transaction_id) 
                DO UPDATE SET 
                    status = EXCLUDED.status,
                    total_amount = EXCLUDED.total_amount;
            """
            
            execute_batch(cursor, sql_fact, records, page_size=200)
            conn.commit()

            logger.info(f"Successfully loaded {len(records)} transactions into fact_transactions.")
            return {"status": "SUCCESS", "loaded_transactions": len(records)}

        except Exception as e:
            conn.rollback()
            logger.error(f"Failed to load fact transactions: {e}")
            raise
        finally:
            if cursor is not None:
                cursor.close()
            conn.close()

    def get_warehouse_metrics(self) -> dict:
        """Queries analytical warehouse summary."""
        conn = get_connection()
        cursor = None
        try:
            cursor = conn.cursor()
            cursor.execute("SELECT COUNT(*) FROM fact_transactions;")
            total_tx = cursor.fetchone()[0]

            cursor.execute("SELECT COUNT(*) FROM dim_users;")
            total_users = cursor.fetchone()[0]

            cursor.execute("SELECT COUNT(*) FROM dim_products;")
            total_prods = cursor.fetchone()[0]

            cursor.execute("""
                SELECT status, COUNT(*), SUM(total_amount) 
                FROM fact_transactions 
                GROUP BY status;
            """)
            breakdown = cursor.fetchall()

            return {
                "total_transactions": total_tx,
                "total_users": total_users,
                "total_products": total_prods,
                "status_breakdown": breakdown
            }
        finally:
            if cursor is not None:
                cursor.close()
            conn.close()

if __name__ == "__main__":
    loader = DataWarehouseLoader()
    result = loader.load_fact_transactions()
    metrics = loader.get_warehouse_metrics()
    print("\n--- Warehouse Loader Results ---")
    print("Load Result:", result)
    print("Warehouse Metrics:", metrics)
