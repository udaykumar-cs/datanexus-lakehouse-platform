"""
DataNexus AI - Enterprise REST API & Security Gateway
Architecture Mapping: AWS API Gateway + AWS Cognito + AWS IAM Policies
FastAPI application with OpenAPI docs, JWT bearer authentication, and RBAC authorization.
"""
import os
import sys
import logging
from pathlib import Path
from datetime import datetime, timezone
from typing import Optional, List, Dict, Any
import pandas as pd
from fastapi import FastAPI, Depends, HTTPException, status, Query, Body
from fastapi.middleware.cors import CORSMiddleware
from fastapi.security import OAuth2PasswordRequestForm
from pydantic import BaseModel, Field

BASE_DIR = Path(__file__).resolve().parent.parent.parent
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

from src.api.auth import (
    authenticate_user, create_access_token, get_current_user, require_roles,
    TokenResponse, UserProfile, USERS_DB, ACCESS_TOKEN_EXPIRE_MINUTES
)
from src.storage.db_client import get_connection, test_db_health
from src.storage.lake_client import DataLakeClient
from src.ingestion.kafka_client import test_kafka_health
from src.run_pipeline import run_pipeline
from src.rag.lakehouse_rag import LakehouseRAGEngine

# ==========================================
# FASTAPI APPLICATION SETUP
# ==========================================
app = FastAPI(
    title="DataNexus AI — Enterprise Lakehouse & Streaming API",
    description="""
    **Enterprise Data Platform & Intelligence Engine REST API**
    *Simulating AWS API Gateway, AWS Cognito, and AWS IAM at ₹0 cost.*
    
    ### Architectural Roles:
    * **`admin`**: Full platform control (`read:*`, `write:pipeline`, `write:alerts`) — *AWS IAM AdministratorAccess*
    * **`analyst`**: Data Lake, Warehouse, Anomaly triage & RAG analytics (`read:analytics`, `rag:query`) — *AWS IAM DataScientistPolicy*
    * **`viewer`**: Basic system telemetry & health metrics — *AWS IAM ReadOnlyAccess*
    """,
    version="1.0.0",
    docs_url="/docs",
    redoc_url="/redoc"
)

logger = logging.getLogger("DataNexusAPI")

_default_origins = "http://localhost:8501,http://127.0.0.1:8501,http://localhost:8000,http://127.0.0.1:8000"
ALLOWED_ORIGINS = [
    o.strip() for o in os.getenv("CORS_ALLOW_ORIGINS", _default_origins).split(",") if o.strip()
]

app.add_middleware(
    CORSMiddleware,
    allow_origins=ALLOWED_ORIGINS,
    allow_credentials=True,
    allow_methods=["GET", "POST"],
    allow_headers=["Authorization", "Content-Type"],
)

lake_client = DataLakeClient()

# ==========================================
# PYDANTIC REQUEST / RESPONSE MODELS
# ==========================================
class PipelineTriggerRequest(BaseModel):
    event_count: int = Field(default=50, ge=10, le=200, description="Volume of streaming transactions to generate")
    anomaly_ratio: float = Field(default=0.10, ge=0.0, le=0.30, description="Synthetic anomaly injection ratio")

class RAGQueryRequest(BaseModel):
    question: str = Field(..., min_length=3, description="Natural language question for Lakehouse RAG")

# ==========================================
# PUBLIC ENDPOINTS
# ==========================================
@app.get("/", tags=["System Information"])
def root():
    return {
        "platform": "DataNexus AI",
        "version": "1.0.0",
        "architecture": "Zero-Cost Cloud Architecture (Local AWS Simulation)",
        "docs_url": "/docs",
        "endpoints": {
            "auth_token": "/api/v1/auth/token",
            "health": "/api/v1/health",
            "lakehouse": "/api/v1/lakehouse/summary",
            "warehouse": "/api/v1/warehouse/metrics",
            "anomalies": "/api/v1/anomalies",
            "rag": "/api/v1/rag/query",
            "aws_mapping": "/api/v1/aws-mapping"
        }
    }

@app.get("/api/v1/health", tags=["System Telemetry"])
def get_system_health():
    """Public health check reporting state of all infrastructure layers."""
    kafka = test_kafka_health()
    db = test_db_health()
    lake = lake_client.get_lake_summary()
    return {
        "status": "HEALTHY" if kafka.get("status") == "HEALTHY" and db.get("status") == "HEALTHY" else "DEGRADED",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "services": {
            "kafka_broker": {"status": kafka.get("status"), "topic_count": len(kafka.get("topics", []))},
            "postgresql_dw": {"status": db.get("status"), "table_count": len(db.get("tables", []))},
            "medallion_lake": {"status": "ACTIVE", "total_size_mb": lake.get("total_lake_size_mb")}
        }
    }

# ==========================================
# AUTHENTICATION & IAM (AWS COGNITO)
# ==========================================
@app.post("/api/v1/auth/token", response_model=TokenResponse, tags=["Authentication & IAM"])
def login_for_access_token(form_data: OAuth2PasswordRequestForm = Depends()):
    """
    Authenticate configured role account and issue an OAuth2 Bearer JWT access token.
    Account password hashes and signing keys are provisioned via environment variables.
    """
    user = authenticate_user(form_data.username, form_data.password)
    if not user:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Incorrect username or password.",
            headers={"WWW-Authenticate": "Bearer"},
        )
    
    token = create_access_token(data={"sub": user["username"], "role": user["role"]})
    iam_mapping = {
        "admin": "AWS ManagedPolicy: AdministratorAccess",
        "analyst": "AWS ManagedPolicy: DataScientist / AthenaFullAccess",
        "viewer": "AWS ManagedPolicy: CloudWatchReadOnlyAccess"
    }
    return TokenResponse(
        access_token=token,
        token_type="bearer",
        expires_in_minutes=ACCESS_TOKEN_EXPIRE_MINUTES,
        user_id=user["username"],
        role=user["role"],
        aws_iam_equivalent=iam_mapping.get(user["role"], "AWS ManagedPolicy: ViewOnly")
    )

@app.get("/api/v1/auth/me", response_model=UserProfile, tags=["Authentication & IAM"])
def read_current_user_profile(current_user: dict = Depends(get_current_user)):
    """Returns caller profile and permitted action scope based on verified JWT."""
    return UserProfile(
        username=current_user["username"],
        role=current_user["role"],
        is_active=current_user["is_active"],
        allowed_actions=current_user["allowed_actions"]
    )

# ==========================================
# LAKEHOUSE ENDPOINTS (AWS S3 & GLUE)
# ==========================================
@app.get("/api/v1/lakehouse/summary", tags=["Medallion Lakehouse"])
def get_lakehouse_summary(current_user: dict = Depends(require_roles(["viewer", "analyst", "admin"]))):
    """Inspects Medallion storage tiers (Bronze, Silver, Gold). Requires Viewer, Analyst, or Admin."""
    return {
        "requester": current_user["username"],
        "role": current_user["role"],
        "storage_summary": lake_client.get_lake_summary()
    }

@app.get("/api/v1/lakehouse/gold/products", tags=["Medallion Lakehouse"])
def get_gold_product_mart(current_user: dict = Depends(require_roles(["analyst", "admin"]))):
    """Retrieves Gold layer daily product performance mart. Requires Analyst or Admin."""
    try:
        df = lake_client.read_parquet("gold", "daily_product_performance")
        return {
            "tier": "gold",
            "table": "daily_product_performance",
            "row_count": len(df),
            "records": df.to_dict(orient="records")
        }
    except FileNotFoundError:
        raise HTTPException(status_code=404, detail="Gold product performance dataset not found.")
    except Exception:
        logger.exception("Failed to read Gold product performance mart")
        raise HTTPException(status_code=500, detail="Internal error reading Gold product performance dataset.")

@app.get("/api/v1/lakehouse/gold/customers", tags=["Medallion Lakehouse"])
def get_gold_customer_profiles(current_user: dict = Depends(require_roles(["analyst", "admin"]))):
    """Retrieves Gold layer customer financial profiles. Requires Analyst or Admin."""
    try:
        df = lake_client.read_parquet("gold", "user_financial_profile")
        return {
            "tier": "gold",
            "table": "user_financial_profile",
            "row_count": len(df),
            "records": df.to_dict(orient="records")
        }
    except FileNotFoundError:
        raise HTTPException(status_code=404, detail="Gold customer profile dataset not found.")
    except Exception:
        logger.exception("Failed to read Gold customer profiles mart")
        raise HTTPException(status_code=500, detail="Internal error reading Gold customer profile dataset.")

# ==========================================
# WAREHOUSE ENDPOINTS (AWS RDS)
# ==========================================
@app.get("/api/v1/warehouse/metrics", tags=["Data Warehouse"])
def get_warehouse_metrics(current_user: dict = Depends(require_roles(["analyst", "admin"]))):
    """Queries PostgreSQL Data Warehouse Star Schema. Requires Analyst or Admin."""
    conn = None
    try:
        conn = get_connection()
        df_facts = pd.read_sql("SELECT COUNT(*) AS total_tx, SUM(total_amount) AS total_val, AVG(total_amount) AS avg_val FROM fact_transactions;", conn)
        df_users = pd.read_sql("SELECT COUNT(*) AS total_users FROM dim_users;", conn)
        df_status = pd.read_sql("SELECT status, COUNT(*) AS count, SUM(total_amount) AS amount FROM fact_transactions GROUP BY status;", conn)

        total_tx = int(df_facts.iloc[0]["total_tx"])
        total_val = float(df_facts.iloc[0]["total_val"] or 0.0)
        avg_val = float(df_facts.iloc[0]["avg_val"] or 0.0)
        total_users = int(df_users.iloc[0]["total_users"])

        return {
            "total_transactions": total_tx,
            "total_transaction_value": round(total_val, 2),
            "average_ticket_value": round(avg_val, 2),
            "unique_customer_dimensions": total_users,
            "status_distribution": df_status.to_dict(orient="records")
        }
    except Exception:
        logger.exception("Failed to query PostgreSQL warehouse metrics")
        raise HTTPException(status_code=500, detail="Internal error querying warehouse metrics.")
    finally:
        if conn is not None:
            conn.close()

# ==========================================
# ML & ANOMALY DETECTION (AWS SAGEMAKER)
# ==========================================
@app.get("/api/v1/anomalies", tags=["Machine Learning & Fraud"])
def get_anomaly_alerts(
    limit: int = Query(default=20, ge=1, le=100),
    status_filter: Optional[str] = Query(default=None),
    current_user: dict = Depends(require_roles(["analyst", "admin"]))
):
    """Retrieves flagged anomaly alerts with Explainable AI root causes. Requires Analyst or Admin."""
    conn = None
    try:
        conn = get_connection()
        query = "SELECT * FROM anomaly_alerts"
        params = []
        if status_filter:
            query += " WHERE status = %s"
            params.append(status_filter)
        query += " ORDER BY detected_at DESC LIMIT %s;"
        params.append(limit)
        
        df = pd.read_sql(query, conn, params=params)
        return {
            "count": len(df),
            "alerts": df.to_dict(orient="records")
        }
    except Exception:
        logger.exception("Failed to query anomaly alerts")
        raise HTTPException(status_code=500, detail="Internal error querying anomaly alerts.")
    finally:
        if conn is not None:
            conn.close()

@app.post("/api/v1/anomalies/{alert_id}/resolve", tags=["Machine Learning & Fraud"])
def resolve_anomaly_alert(alert_id: int, current_user: dict = Depends(require_roles(["admin"]))):
    """Marks an anomaly alert as RESOLVED. Strict permission: Requires Admin."""
    conn = None
    try:
        conn = get_connection()
        cur = conn.cursor()
        cur.execute("UPDATE anomaly_alerts SET status = 'RESOLVED' WHERE alert_id = %s RETURNING alert_id;", (alert_id,))
        updated = cur.fetchone()
        conn.commit()
        cur.close()

        if not updated:
            raise HTTPException(status_code=404, detail=f"Alert ID {alert_id} not found.")

        return {
            "status": "SUCCESS",
            "message": f"Alert {alert_id} resolved by admin user '{current_user['username']}'."
        }
    except HTTPException:
        raise
    except Exception:
        if conn is not None:
            conn.rollback()
        logger.exception("Failed to resolve anomaly alert %s", alert_id)
        raise HTTPException(status_code=500, detail="Internal error updating anomaly alert.")
    finally:
        if conn is not None:
            conn.close()

# ==========================================
# ORCHESTRATION & PIPELINE (AWS MWAA)
# ==========================================
@app.post("/api/v1/pipeline/trigger", tags=["Pipeline Orchestration"])
def trigger_pipeline_batch(
    payload: PipelineTriggerRequest = Body(...),
    current_user: dict = Depends(require_roles(["admin"]))
):
    """Triggers end-to-end streaming ingestion, Medallion ETL, ML, and warehouse loading. Strict: Requires Admin."""
    try:
        res = run_pipeline(event_count=payload.event_count, anomaly_ratio=payload.anomaly_ratio)
        return {
            "status": "SUCCESS",
            "triggered_by": current_user["username"],
            "execution_summary": res
        }
    except Exception:
        logger.exception("Pipeline batch trigger failed")
        raise HTTPException(status_code=500, detail="Internal error during pipeline execution.")

# ==========================================
# GENERATIVE AI & RAG (AWS BEDROCK)
# ==========================================
@app.post("/api/v1/rag/query", tags=["Generative AI & Lakehouse RAG"])
def query_lakehouse_rag(
    payload: RAGQueryRequest = Body(...),
    current_user: dict = Depends(require_roles(["analyst", "admin"]))
):
    """Queries the Lakehouse RAG Engine using natural language. Requires Analyst or Admin."""
    try:
        rag = LakehouseRAGEngine()
        ans = rag.query(payload.question)
        return {
            "question": payload.question,
            "requester": current_user["username"],
            "response": ans
        }
    except Exception:
        logger.exception("RAG query failed")
        raise HTTPException(status_code=500, detail="Internal error processing Lakehouse RAG query.")

# ==========================================
# AWS MAPPING ENDPOINT
# ==========================================
@app.get("/api/v1/aws-mapping", tags=["Cloud Architecture"])
def get_aws_architecture_mapping():
    """Detailed service-by-service comparison and migration pathway to AWS production."""
    return {
        "architecture_philosophy": "Zero-Cost Local First, Wire-Compatible AWS Transition",
        "mappings": [
            {
                "local_component": "FastAPI + OAuth2 Bearer Tokens",
                "aws_service": "Amazon API Gateway + AWS Cognito User Pools",
                "purpose": "REST API routing, token validation, rate-limiting, and RBAC authentication."
            },
            {
                "local_component": "Apache Kafka (KRaft mode, Port 9092)",
                "aws_service": "Amazon Managed Streaming for Apache Kafka (Amazon MSK)",
                "purpose": "High-throughput real-time distributed transaction & clickstream event ingestion."
            },
            {
                "local_component": "Snappy Parquet Data Lake (Bronze/Silver/Gold)",
                "aws_service": "Amazon S3 + AWS Glue Data Catalog",
                "purpose": "Tiered columnar lakehouse storage with schema evolution and deduplication."
            },
            {
                "local_component": "PySpark / PyArrow ETL Pipeline",
                "aws_service": "AWS Glue ETL Jobs / Amazon EMR Serverless",
                "purpose": "Distributed batch transformation, data quality quarantine, and analytical aggregations."
            },
            {
                "local_component": "Scikit-Learn Isolation Forest (XAI Explainability)",
                "aws_service": "Amazon SageMaker Serverless Inference",
                "purpose": "Unsupervised real-time anomaly detection with feature deviation root causes."
            },
            {
                "local_component": "PostgreSQL 15 Star Schema (Port 5433)",
                "aws_service": "Amazon RDS for PostgreSQL / Amazon Redshift Serverless",
                "purpose": "Business intelligence data warehouse serving dimension tables and fact transactions."
            },
            {
                "local_component": "Apache Airflow (Port 8080)",
                "aws_service": "Amazon Managed Workflows for Apache Airflow (Amazon MWAA)",
                "purpose": "Scheduled DAG orchestration, retry policies, and lineage audit logging."
            },
            {
                "local_component": "Lakehouse RAG Engine (TF-IDF Vector Index)",
                "aws_service": "Amazon Bedrock (Claude 3.5 Sonnet) + Knowledge Bases for Bedrock",
                "purpose": "Natural language intelligence over lakehouse marts and warehouse metadata."
            }
        ]
    }
