"""
DataNexus AI - Data Warehouse Client (PostgreSQL / AWS RDS Equivalent)
Handles secure connections, table validation, and query execution.
"""
import os
from pathlib import Path
import psycopg2
from psycopg2.extras import RealDictCursor
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent.parent
load_dotenv(BASE_DIR / ".env")

def get_connection():
    """Establishes connection to the PostgreSQL data warehouse."""
    pg_password = (os.getenv("POSTGRES_PASSWORD") or "").strip()
    if not pg_password:
        raise RuntimeError("POSTGRES_PASSWORD must be configured in environment variables.")
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", 5432)),
        dbname=os.getenv("POSTGRES_DB", "datanexus_dw"),
        user=os.getenv("POSTGRES_USER", "postgres"),
        password=pg_password,
        connect_timeout=3
    )

def test_db_health():
    """Tests connection and verifies the Star Schema tables."""
    conn = None
    cursor = None
    try:
        conn = get_connection()
        cursor = conn.cursor(cursor_factory=RealDictCursor)
        cursor.execute("SELECT table_name FROM information_schema.tables WHERE table_schema = 'public';")
        tables = [row["table_name"] for row in cursor.fetchall()]
        
        cursor.execute("SELECT COUNT(*) AS count FROM dim_users;")
        user_count = cursor.fetchone()["count"]
        
        cursor.execute("SELECT COUNT(*) AS count FROM dim_products;")
        prod_count = cursor.fetchone()["count"]
        
        return {
            "status": "HEALTHY",
            "tables": tables,
            "dim_users_count": user_count,
            "dim_products_count": prod_count
        }
    except Exception as e:
        return {
            "status": "ERROR",
            "message": str(e)
        }
    finally:
        if cursor is not None:
            cursor.close()
        if conn is not None:
            conn.close()

if __name__ == "__main__":
    result = test_db_health()
    print("Database Health Check Result:", result)
