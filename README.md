<div align="center">

# ⚡ DataNexus AI
### Enterprise Streaming, Medallion Lakehouse, ML & Grounded RAG Platform

[![Release](https://img.shields.io/badge/Release-v1.0.0-0ea5e9?style=for-the-badge)](https://github.com/udaykumar-cs/datanexus-lakehouse-platform/releases)
[![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?style=for-the-badge&logo=python&logoColor=white)](requirements.txt)
[![Kafka](https://img.shields.io/badge/Apache%20Kafka-3.7.0%20KRaft-231F20?style=for-the-badge&logo=apachekafka&logoColor=white)](docker-compose.yml)
[![Airflow](https://img.shields.io/badge/Apache%20Airflow-2.8.3-017CEE?style=for-the-badge&logo=apacheairflow&logoColor=white)](dags/datanexus_pipeline_dag.py)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15%20Star%20Schema-4169E1?style=for-the-badge&logo=postgresql&logoColor=white)](docker/init-db/01-init.sql)
[![FastAPI](https://img.shields.io/badge/FastAPI-OAuth2%20JWT%20%2B%20RBAC-009688?style=for-the-badge&logo=fastapi&logoColor=white)](src/api/main.py)
[![Architecture](https://img.shields.io/badge/Architecture-AWS%20Compatible-10b981?style=for-the-badge)](docs/AWS_ARCHITECTURE_MAPPING.md)

*Real-time event streaming, Bronze/Silver/Gold Parquet storage, explainable ML anomaly detection, and grounded RAG intelligence.*

[Architecture](#-system-architecture) · [Highlights](#-engineering-highlights) · [AWS Mapping](#-aws-cloud-architecture-mapping) · [RBAC Matrix](#-api-security--rbac-matrix) · [Benchmarks](#-verified-performance--reliability) · [Quickstart](#-quickstart-windows-cmd) · [Tests](#-automated-test-suites)

</div>

---

## 🧭 System Architecture

```mermaid
flowchart TB
    subgraph INGEST["1. Streaming Ingestion"]
        GEN["Event Generator<br/>(Pydantic v2 Schemas)"] -->|"Keyed by user_id (FIFO)"| KAFKA["Apache Kafka 3.7.0<br/>(KRaft Mode · 9092 / 29092)"]
        GEN -.->|"Malformed Payloads"| DLQ["Dead-Letter Queue<br/>(datanexus.events.dlq)"]
    end

    subgraph LAKE["2. Medallion Data Lakehouse (Snappy Parquet)"]
        KAFKA -->|"Manual Offset Commit<br/>+ Lineage Stamp"| BRONZE["🥉 Bronze Lake<br/>Raw Transactions & Clickstream"]
        BRONZE -->|"Deduplication + Quality Gate"| SILVER["🥈 Silver Lake<br/>Clean Transactions"]
        SILVER -.->|"Schema / Value Violations"| QUAR["Quarantined Records"]
        SILVER -->|"Analytical Aggregations"| GOLD["🥇 Gold Lake<br/>Product & User Marts"]
    end

    subgraph INTEL["3. ML, Warehouse & Grounded RAG"]
        SILVER -->|"Behavioral Ratios +<br/>Isolation Forest (XAI)"| ML["🚨 ML Anomaly Engine"]
        GOLD --> DW["🏢 PostgreSQL 15 DW<br/>Star Schema (Port 5433)"]
        ML -->|"Anomaly Alerts"| DW
        GOLD --> RAG["🤖 Grounded Lakehouse RAG<br/>TF-IDF + Cosine Ranker"]
        DW --> RAG
    end

    subgraph ORCH["4. Orchestration, Security & UI"]
        AF["⚙️ Apache Airflow 2.8.3<br/>8-Task DAG (Port 8080)"] -->|"Orchestrates E2E"| KAFKA
        AF --> SILVER
        AF --> ML
        AF --> DW
        API["🔐 FastAPI Security Gateway<br/>OAuth2 JWT + RBAC (Port 8000)"] --> DW
        API --> RAG
        API --> AF
        UI["📊 Streamlit Operations Console<br/>Live Telemetry + RAG + RBAC UI (Port 8501)"] <-->|"Bearer JWT"| API
    end
```

---

## 🚀 Engineering Highlights

| Pillar | What Was Engineered |
| :--- | :--- |
| **Streaming Reliability** | Kafka 3.7.0 in **KRaft mode** (no ZooKeeper), keyed partitioning by `user_id`, idempotent producer (`acks="all"`), Pydantic v2 validation, Dead-Letter Queue (`datanexus.events.dlq`), and manual consumer offset commits (`enable_auto_commit=False`). |
| **Medallion Lakehouse** | Tiered Snappy-compressed Parquet storage (`bronze/` → `silver/` → `gold/`) with atomic writes (`.parquet.tmp` + `os.replace()`), `transaction_id` deduplication, quarantine routing, and corrupt-file fallback recovery. |
| **Star Schema Warehouse** | PostgreSQL 15 (`dim_users`, `dim_products`, `fact_transactions`, `anomaly_alerts`) with pre-load dimension synchronization and idempotent `ON CONFLICT` upserts preventing FK violations and duplicate revenue on retries. |
| **Explainable ML Fraud Engine** | Unsupervised `IsolationForest` scoring per-user spend/quantity deviation multipliers (`amount_to_user_avg_ratio`, `quantity_to_user_avg_ratio`) paired with plain-English **XAI root-cause explanations**. |
| **Grounded Lakehouse RAG** | Offline TF-IDF semantic indexer producing evidence-grounded deterministic responses using ranked retrieval results from Gold Parquet marts and PostgreSQL aggregates. |
| **Zero-Trust API & UI** | FastAPI REST gateway enforcing bcrypt password verification, fail-closed `JWT_SECRET_KEY` (>= 32 chars), HS256 JWT expiration checks, restricted CORS, sanitized `500` errors, and **3-tier RBAC** integrated directly into Streamlit. |
| **Airflow Orchestration** | Containerized Airflow 2.8.3 (`LocalExecutor`, shared `airflow_db`) running the 8-task `datanexus_enterprise_pipeline` DAG with `retries=2`, `30s` retry delay, and failure alert callbacks. |

---

## ☁️ AWS Cloud Architecture Mapping

> **Note:** AWS services are documented as production migration targets. The current implementation runs locally using open-source technologies and compatible abstractions.

Every local module uses protocol-compatible abstractions designed for clean cloud migration:

| Layer | Local Zero-Cost Implementation | AWS Production Equivalent | Migration Guide |
| :--- | :--- | :--- | :--- |
| **Streaming** | Apache Kafka 3.7.0 (KRaft) | **Amazon MSK** | Switch bootstrap servers + enable IAM auth |
| **Data Lake** | Snappy Parquet (`DataLakeClient`) | **Amazon S3 + AWS Lake Formation** | Point lake URIs to `s3://` via `boto3` |
| **ETL Processing** | Pandas + PyArrow Medallion ETL | **AWS Glue ETL / EMR Serverless** | Package ETL as Glue Python/PySpark job |
| **Data Warehouse** | PostgreSQL 15 Star Schema | **Amazon RDS / Redshift Serverless** | Update `POSTGRES_HOST` + SSL config |
| **Orchestration** | Apache Airflow 2.8.3 (`8080`) | **Amazon MWAA** | Sync `dags/` and `src/` to MWAA S3 bucket |
| **ML Inference** | Scikit-learn `IsolationForest` + XAI | **Amazon SageMaker** | Deploy model artifact to Serverless Endpoint |
| **GenAI & RAG** | Grounded TF-IDF + Cosine RAG | **Amazon Bedrock + OpenSearch** | Connect S3 Gold prefixes to Bedrock KB |
| **API & Auth** | FastAPI + OAuth2 JWT + RBAC (`8000`) | **API Gateway + Cognito + IAM** | Swap local token validation for Cognito JWKS |
| **Console & Metrics** | Streamlit + `psutil` + Run Logs (`8501`) | **App Runner / ECS + CloudWatch** | Containerize UI + emit `PutMetricData` |

> Deep-dive documentation: **[AWS Architecture Mapping](docs/AWS_ARCHITECTURE_MAPPING.md)** · **[Interview Playbook](docs/INTERVIEW_GUIDE.md)** · **[v1.0.0 Release Checklist](docs/RELEASE_CHECKLIST.md)**

---

## 🔐 API Security & RBAC Matrix

All protected FastAPI routes enforce OAuth2 Bearer JWT authentication and least-privilege IAM-equivalent roles (`viewer`, `analyst`, `admin`):

| Method & Endpoint | Unauth / Bad JWT | `viewer` | `analyst` | `admin` |
| :--- | :---: | :---: | :---: | :---: |
| `GET /api/v1/auth/me` | `401` | `200` | `200` | `200` |
| `GET /api/v1/lakehouse/summary` | `401` | `200` | `200` | `200` |
| `GET /api/v1/lakehouse/gold/products` | `401` | `403` | `200` | `200` |
| `GET /api/v1/lakehouse/gold/customers` | `401` | `403` | `200` | `200` |
| `GET /api/v1/warehouse/metrics` | `401` | `403` | `200` | `200` |
| `GET /api/v1/anomalies` | `401` | `403` | `200` | `200` |
| `POST /api/v1/rag/query` | `401` | `403` | `200` | `200` |
| `POST /api/v1/anomalies/{id}/resolve` | `401` | `403` | `403` | `200` / `404` |
| `POST /api/v1/pipeline/trigger` | `401` | `403` | `403` | `200` |

---

## 📈 Verified Performance & Reliability

Measured across live services on Windows (`tests/test_reliability_and_performance.py`):

| Metric | Measured Result |
| :--- | :--- |
| **API Latency** (`/health`, `/anomalies`, `/rag/query`, `/warehouse/metrics`) | `99.1 ms` · `28.8 ms` · `140.2 ms` · `444.4 ms` |
| **Kafka Producer Throughput** (100 mixed events) | `240.8 msgs/sec` (`0.415s`) |
| **Kafka Consumer + Medallion ETL** (Bronze → Silver → Gold) | `0.269s` + `0.088s` |
| **Airflow Full 8-Task DAG Run** | `6.94s` |
| **RAG Index + Semantic Query** | `406.8 ms` |
| **Workspace Disk Footprint** | `0.33 MB` (Hard cap: `< 5,000 MB`) |
| **Outage Recovery** (Kafka & PostgreSQL stop/start) | `DEGRADED` detection in `1.5–3s`, **0 data loss** post-recovery |

---

## 🛠️ Quickstart (Windows CMD)

### 1. Install Python Dependencies
```cmd
pip install -r requirements.txt
```

### 2. Provision `.env` Secrets
```cmd
copy .env.example .env
```
Update `.env` with strong local values (never commit `.env`):
- `POSTGRES_PASSWORD`: Strong database password.
- `JWT_SECRET_KEY`: Generate >= 32 characters via `python -c "import secrets; print(secrets.token_hex(32))"`.
- `AUTH_ADMIN_HASH`, `AUTH_ANALYST_HASH`, `AUTH_VIEWER_HASH`: Bcrypt password hashes generated locally via `passlib`.
- Optional local test/demo credentials: `DEMO_ADMIN_PASSWORD`, `DEMO_ANALYST_PASSWORD`, `DEMO_VIEWER_PASSWORD`.

### 3. Start Core Services (Kafka, PostgreSQL, Airflow)
```cmd
docker compose up -d
```
* **Kafka Broker**: `localhost:9092` (`kafka:29092` inside Docker network)
* **PostgreSQL Warehouse**: `localhost:5433` (`datanexus_dw` & `airflow_db`)
* **Apache Airflow UI**: `http://localhost:8080`

### 4. Start FastAPI Gateway & Streamlit Console
Open two terminals in the project root:
```cmd
:: Terminal 1 — FastAPI Security Gateway (Swagger UI: http://localhost:8000/docs)
uvicorn src.api.main:app --host 127.0.0.1 --port 8000
```
```cmd
:: Terminal 2 — Streamlit Operations Console (Dashboard: http://localhost:8501)
streamlit run src/dashboard/app.py --server.port 8501 --server.headless false
```
Open `http://localhost:8501` and use the **Identity & RBAC** sidebar panel to authenticate and switch roles live.

---

## 🧪 Automated Test Suites

Run all five verification suites sequentially from the project root:

```cmd
python tests/test_e2e_integration.py
python tests/test_api_security.py
python tests/test_rag_engine.py
python tests/test_airflow_orchestration.py
python tests/test_reliability_and_performance.py
```

<details>
<summary><strong>Click to view detailed test coverage per suite</strong></summary>

| Test Suite | Coverage Verified |
| :--- | :--- |
| `test_e2e_integration.py` | Full Airflow-orchestrated DAG run + single-transaction lineage audit across Kafka offset → Bronze → Silver → Gold → ML → PostgreSQL Star Schema (`dim_users`, `dim_products`, `fact_transactions`). |
| `test_api_security.py` | Fail-closed `JWT_SECRET_KEY` enforcement, expired/malformed/`alg=none`/tampered JWT rejection (`401`), strict CORS check, and all 27 Role × Endpoint RBAC assertions. |
| `test_rag_engine.py` | TF-IDF indexing across Gold analytical marts + PostgreSQL aggregates, domain intent routing, citation accuracy, and out-of-domain fallback handling. |
| `test_airflow_orchestration.py` | Container health, zero DAG import errors, 8-task dependency chain validation, and full container-internal DAG test run. |
| `test_reliability_and_performance.py` | Invalid API request checks (`422`/`404`), corrupt Parquet recovery, live Kafka & PostgreSQL outages + automatic recovery with zero data loss, Airflow retry/callback verification, and live latency/resource benchmarks. |

</details>

---

## 📁 Project Structure

```text
datanexus-lakehouse-platform/
├── config/                          # Platform & AWS service mapping YAML configs
├── dags/                            # Apache Airflow 8-task DAG definition
├── data/                            # Git-ignored local Parquet Lakehouse & run telemetry
├── docker/                          # Custom slim Airflow Dockerfile & Star Schema DDL
├── docs/
│   ├── AWS_ARCHITECTURE_MAPPING.md  # Local-to-AWS migration guide & design rationale
│   ├── INTERVIEW_GUIDE.md           # Technical interview defense & 5-min demo script
│   └── RELEASE_CHECKLIST.md         # v1.0.0 security, quality & verification checklist
├── scripts/                         # PowerShell startup, teardown & disk-guard scripts
├── src/
│   ├── api/                         # FastAPI gateway, OAuth2 JWT & RBAC dependencies
│   ├── dashboard/                   # Streamlit operations console & FastAPI client
│   ├── ingestion/                   # Pydantic schemas, generator, Kafka producer/consumer
│   ├── ml/                          # Isolation Forest anomaly detection & XAI
│   ├── processing/                  # Medallion Bronze -> Silver -> Gold ETL
│   ├── rag/                         # Grounded Lakehouse RAG engine
│   └── storage/                     # Atomic Parquet lake client & DW upsert loader
├── tests/                           # 5 automated end-to-end, security & chaos suites
├── docker-compose.yml               # Resource-capped Kafka, PostgreSQL & Airflow stack
├── requirements.txt                 # Verified Python dependencies
└── .env.example                     # Safe environment variable template
```
