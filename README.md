# DataNexus AI
### Enterprise Streaming, Lakehouse, ML & RAG Intelligence Platform (`v1.0.0`)

**DataNexus AI** is an end-to-end **Data Engineering & Intelligence Platform** engineered to simulate a production AWS lakehouse architecture completely locally with **₹0 cloud spend** and **strict resource protection (< 5 GB disk ceiling)**.

---

## System Architecture

```mermaid
flowchart LR
    GEN["Event Generator (Pydantic v2)"] -->|"Keyed by user_id"| KAFKA["Apache Kafka 3.7.0 (KRaft)"]
    GEN -->|"Malformed Events"| DLQ["DLQ Topic"]
    KAFKA -->|"Manual Offset Commit + Lineage"| BRONZE["Bronze Lake (Snappy Parquet)"]
    BRONZE -->|"Deduplication + Quality Gate"| SILVER["Silver Lake (Snappy Parquet)"]
    SILVER -->|"Null/Invalid Rows"| QUAR["Quarantine Parquet"]
    SILVER -->|"Aggregations"| GOLD["Gold Business Marts"]
    SILVER -->|"Isolation Forest + XAI"| ML["ML Anomaly Engine"]
    GOLD --> DW["PostgreSQL 15 Star Schema (5433)"]
    ML -->|"Anomaly Alerts"| DW
    GOLD --> RAG["Grounded Lakehouse RAG"]
    DW --> RAG
    AF["Apache Airflow 2.8.3 (8080)"] -->|"Orchestrates 8-Task DAG"| KAFKA
    AF --> SILVER
    AF --> ML
    AF --> DW
    API["FastAPI Gateway (8000, JWT + RBAC)"] --> DW
    API --> RAG
    API --> AF
    UI["Streamlit Operations Console (8501)"] -->|"OAuth2 Bearer JWT"| API
```

---

## Architecture & AWS Cloud Mapping

| Layer | Local Zero-Cost Implementation | AWS Production Equivalent |
| :--- | :--- | :--- |
| **Event Streaming** | Apache Kafka 3.7.0 (KRaft mode, dual listeners `9092` / `29092`) | Amazon MSK |
| **Data Lakehouse** | Medallion Tiers (Bronze / Silver / Gold) in Snappy Parquet (`PyArrow`) | Amazon S3 + AWS Lake Formation |
| **Batch ETL** | Pandas + PyArrow ETL (`MedallionETLPipeline`) with quarantine & atomic writes | AWS Glue / Amazon EMR Serverless |
| **Data Warehouse** | PostgreSQL 15 Alpine Star Schema (`dim_users`, `dim_products`, `fact_transactions`, `anomaly_alerts`) | Amazon RDS / Amazon Redshift |
| **Orchestration** | Apache Airflow 2.8.3 (`LocalExecutor`, 8-task DAG, Port `8080`) | Amazon MWAA |
| **Machine Learning** | Scikit-learn `IsolationForest` with Explainable AI (XAI) root-cause attribution | Amazon SageMaker |
| **Generative AI & RAG** | Grounded TF-IDF Vector Index + Semantic Ranker over Gold Marts & DW | Amazon Bedrock + OpenSearch Serverless |
| **API & Security** | FastAPI + OAuth2 Bearer JWT (`HS256`) + Bcrypt + 3-Tier RBAC (`admin`, `analyst`, `viewer`) | API Gateway + AWS Cognito + IAM |
| **Operations UI** | Streamlit Dashboard integrated with FastAPI Gateway (Port `8501`) | App Runner / ECS + CloudWatch |

Full migration guide and architectural trade-offs: [AWS Architecture Mapping](docs/AWS_ARCHITECTURE_MAPPING.md) · [Interview Playbook](docs/INTERVIEW_GUIDE.md) · [Release Checklist](docs/RELEASE_CHECKLIST.md)

---

## Setup Instructions (Windows CMD)

### 1. Install Python Dependencies
```cmd
pip install -r requirements.txt
```

### 2. Configure Environment Secrets (`.env`)
Copy the template and configure strong secrets locally (never commit `.env`):
```cmd
copy .env.example .env
```
Populate `.env` with:
- `POSTGRES_PASSWORD`: Strong database password.
- `JWT_SECRET_KEY`: Random >= 32-character secret (`python -c "import secrets; print(secrets.token_hex(32))"`).
- `AUTH_ADMIN_HASH`, `AUTH_ANALYST_HASH`, `AUTH_VIEWER_HASH`: Bcrypt hashes generated locally via `passlib`.
- Optional local test/demo passwords (`DEMO_ADMIN_PASSWORD`, `DEMO_ANALYST_PASSWORD`, `DEMO_VIEWER_PASSWORD`).

### 3. Start Core Infrastructure (Kafka, PostgreSQL, Airflow)
```cmd
docker compose up -d
```
Endpoints initialized:
- **Apache Kafka Broker**: `localhost:9092` (`kafka:29092` inside Docker network)
- **PostgreSQL Warehouse**: `localhost:5433` (`datanexus_dw` & `airflow_db`)
- **Apache Airflow UI**: `http://localhost:8080`

### 4. Start FastAPI Security Gateway (Port `8000`)
```cmd
uvicorn src.api.main:app --host 127.0.0.1 --port 8000
```
- **Interactive Swagger Docs**: `http://localhost:8000/docs`

### 5. Start Streamlit Operations Dashboard (Port `8501`)
```cmd
streamlit run src/dashboard/app.py --server.port 8501 --server.headless false
```
Open `http://localhost:8501`. Authenticate in the **Identity & RBAC** sidebar panel using your provisioned credentials or `.env` local role switcher to test `admin`, `analyst`, and `viewer` RBAC enforcement live.

---

## Automated Verification & Test Suites

Run all test suites from the project root (`D:\DataNexus AI`):

```cmd
python tests/test_e2e_integration.py
python tests/test_api_security.py
python tests/test_rag_engine.py
python tests/test_airflow_orchestration.py
python tests/test_reliability_and_performance.py
```

| Test Suite | Scope Verified |
| :--- | :--- |
| `test_e2e_integration.py` | Full Airflow-orchestrated run + single-record lineage from Kafka offset through Bronze, Silver, Gold, ML, and PostgreSQL Star Schema |
| `test_api_security.py` | Fail-closed `JWT_SECRET_KEY`, expired/malformed/`alg=none`/tampered JWT rejection (`401`), strict CORS, and 27 Role × Endpoint RBAC checks |
| `test_rag_engine.py` | Semantic TF-IDF indexing across Gold marts + DW and domain/fallback retrieval verification |
| `test_airflow_orchestration.py` | Airflow container health, zero DAG import errors, 8-task dependency graph, and end-to-end execution |
| `test_reliability_and_performance.py` | Invalid API inputs (`422`/`404`), corrupt Parquet recovery, Kafka/Postgres outages + recovery, zero data loss, and latency/memory/disk benchmarks |

---

## Project Structure

```text
DataNexus AI/
├── config/                  # Platform & AWS mapping YAML configuration
├── dags/                    # Apache Airflow DAG definition
├── data/                    # Git-ignored local Parquet Lakehouse & run telemetry
├── docker/                  # Custom slim Airflow Dockerfile & Star Schema init SQL
├── docs/                    # Architecture mapping, Interview Guide & Release Checklist
├── scripts/                 # PowerShell service launch, teardown & disk guard scripts
├── src/
│   ├── api/                 # FastAPI REST endpoints & OAuth2 JWT + RBAC
│   ├── dashboard/           # Streamlit console & FastAPI JWT client
│   ├── ingestion/           # Pydantic schemas, generator, Kafka producer (DLQ) & consumer
│   ├── ml/                  # Isolation Forest anomaly detection & XAI attribution
│   ├── processing/          # Bronze -> Silver -> Gold Medallion ETL
│   ├── rag/                 # Grounded Lakehouse RAG Engine
│   └── storage/             # Atomic Parquet lake client & idempotent DW upsert loader
├── tests/                   # End-to-end, security, RAG, Airflow & reliability suites
├── docker-compose.yml
├── requirements.txt
└── .env.example
```
