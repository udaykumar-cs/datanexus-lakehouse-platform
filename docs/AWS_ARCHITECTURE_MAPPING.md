# DataNexus AI — Architecture, Technical Explanations & AWS Mapping

## 1. Executive Summary
**DataNexus AI** is an end-to-end **Streaming, Medallion Lakehouse, Data Warehouse, ML Anomaly Detection, and RAG Intelligence Platform** designed to run completely locally at **₹0 cloud cost** while maintaining wire-compatible abstractions for AWS production migration.

Every infrastructure layer is optimized for a 16 GB workstation and guarded under a strict **< 5 GB total project storage budget** (currently consuming **< 0.5 GB**, preserving **184+ GB free** on Drive `D:`).

---

## 2. End-to-End Data Architecture

```mermaid
flowchart TD
    A["Event Generator (Pydantic Validation)"] -->|Keyed by user_id| B["Apache Kafka 3.7.0 (KRaft Mode)"]
    A -->|Schema Violations| DLQ["Dead Letter Queue (datanexus.events.dlq)"]
    B -->|Micro-Batch Consumer + Lineage Stamp| C["Bronze Lake (Snappy Parquet)"]
    C -->|Deduplication + Quality Gate| D["Silver Lake (Snappy Parquet)"]
    D -->|Schema Failures| Q["Quarantine Parquet"]
    D -->|Analytical Aggregations| E["Gold Lake Business Marts"]
    D -->|Feature Engineering + Isolation Forest| F["ML Anomaly Engine (XAI)"]
    E --> G["PostgreSQL 15 Star Schema (Port 5433)"]
    F -->|Operational Alerts| G
    E --> H["Lakehouse RAG Engine (TF-IDF + Cosine)"]
    G --> H
    I["Apache Airflow 2.8.3 (Port 8080)"] -->|Orchestrates 8-Task DAG| B
    I -->|Triggers| D
    I -->|Triggers| F
    I -->|Triggers| G
    J["FastAPI Security Gateway (Port 8000, JWT + RBAC)"] --> G
    J --> H
    J --> I
    K["Streamlit Operations Console (Port 8501)"] -->|OAuth2 Bearer JWT| J
```

---

## 3. Complete Local-to-AWS Production Mapping

> **Important Clarification:** AWS services are documented as production migration targets. The current implementation runs locally using open-source technologies and compatible abstractions.

| Layer | Local Zero-Cost Implementation | AWS Production Equivalent | What Changes During AWS Migration | Credentials & Config Needed |
| :--- | :--- | :--- | :--- | :--- |
| **API & Identity** | **FastAPI** + **OAuth2 JWT (HS256)** + **Bcrypt** + 3-tier RBAC (`admin`, `analyst`, `viewer`) | **Amazon API Gateway** + **AWS Cognito** + **AWS IAM** | Replace local `USERS_DB` and HMAC token signing with Cognito JWKS validation and API Gateway authorizers. | Cognito User Pool ID, App Client ID, IAM Role ARNs. |
| **Event Streaming** | **Apache Kafka 3.7.0** (KRaft mode, dual listeners `9092`/`29092`, 2h/100MB retention) | **Amazon MSK** (or Amazon Kinesis Data Streams) | Update `KAFKA_BOOTSTRAP_SERVERS` to MSK TLS broker endpoints and enable `SASL_SSL` (`AWS_MSK_IAM`). | VPC Subnet IDs, MSK Cluster ARN, IAM `kafka-cluster:*` policy. |
| **Data Lake Storage** | **Snappy-Compressed Parquet** (`bronze/`, `silver/`, `gold/`) via `DataLakeClient` | **Amazon S3** + **AWS Lake Formation** | Swap local root paths inside `DataLakeClient` to `s3://datanexus-lake/...` URIs using `boto3` / `s3fs`. | `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` (or IAM Role), `S3_BUCKET_NAME`, KMS Key ID. |
| **ETL Processing** | **PyArrow + Pandas Medallion ETL** (deduplication, quarantine, analytical marts) | **AWS Glue ETL Jobs** / **Amazon EMR Serverless** | Package `MedallionETLPipeline` as an AWS Glue Python Shell or PySpark job triggered by S3/EventBridge. | Glue IAM Service Role, S3 temp/script bucket. |
| **Orchestration** | **Apache Airflow 2.8.3** (`LocalExecutor`, shared `airflow_db` in PostgreSQL, Port 8080) | **Amazon MWAA** (Managed Workflows for Apache Airflow) | Upload `dags/datanexus_pipeline_dag.py` and `src/` bundle to the MWAA S3 DAG bucket. | MWAA Execution Role, VPC security groups, S3 DAG URI. |
| **Data Warehouse** | **PostgreSQL 15 Alpine** (Star Schema: `dim_users`, `dim_products`, `fact_transactions`, `anomaly_alerts`, Port 5433) | **Amazon RDS for PostgreSQL** / **Amazon Redshift Serverless** | Update `POSTGRES_HOST`, `POSTGRES_PORT`, and SSL mode in `.env`; zero SQL schema rewrites needed for RDS. | RDS Endpoint, Secrets Manager DB credentials, VPC peering. |
| **ML Inference** | **Scikit-learn `IsolationForest`** + behavioral ratios + Explainable AI (XAI) root-cause generator | **Amazon SageMaker** (Serverless Inference / Processing) | Export serialized model to S3 and invoke a SageMaker endpoint (`boto3.client('sagemaker-runtime')`). | SageMaker Execution Role, Endpoint Name. |
| **Generative AI & RAG** | **`LakehouseRAGEngine`**: TF-IDF Vector Index + Cosine Similarity Ranker + Grounded Citation Synthesis | **Amazon Bedrock** + **Knowledge Bases for Amazon Bedrock** (**OpenSearch Serverless**) | Sync Gold Lake S3 prefixes to Bedrock Knowledge Base and replace local synthesizer with `bedrock-agent-runtime` (`RetrieveAndGenerate`). | `bedrock:InvokeModel` IAM permission, Knowledge Base ID, Model ARN. |
| **UI & Telemetry** | **Streamlit Operations Console** (`psutil` host stats, `pg_stat_activity`, execution JSON logs) | **ECS Fargate / App Runner** + **Amazon CloudWatch** | Containerize Streamlit behind ALB/Cognito and push metrics via CloudWatch `PutMetricData`. | ECS Task Role, CloudWatch Log Group. |

---

## 4. Technical Design Decisions & Engineering Guarantees

### A. Streaming Reliability & Dead-Letter Queue (`src/ingestion/`)
- **Partition Ordering**: Transactions are keyed by `user_id` (`key=user_id.encode('utf-8')`), ensuring all events for the same customer land on the same Kafka partition in strict FIFO order.
- **Idempotent Producer**: Configured with `acks='all'`, `retries=3`, and `enable_idempotence=True` to avoid duplicate writes during transient broker retries.
- **Schema Enforcement & DLQ**: Pydantic v2 schemas validate payloads prior to ingestion; malformed records are automatically routed to `datanexus.events.dlq` instead of crashing the stream.
- **Manual Offset Commits**: `BronzeStreamConsumer` sets `enable_auto_commit=False` and commits offsets *only after* Snappy Parquet persistence succeeds (at-least-once delivery guarantee).

### B. Medallion Data Lakehouse & Data Quality (`src/processing/`, `src/storage/`)
- **Bronze Tier**: Immutable raw records enriched with audit lineage metadata (`_kafka_topic`, `_kafka_partition`, `_kafka_offset`, `_ingestion_timestamp`).
- **Silver Tier**: Enforces deduplication on `transaction_id`, filters null primary keys or negative amounts into `silver/quarantined_transactions.parquet`, and casts types cleanly.
- **Gold Tier**: Materializes curated business marts (`daily_product_performance` and `user_financial_profile`) plus ML output (`anomaly_detection_results`).
- **Atomic File Writes**: `DataLakeClient.write_parquet` writes to a `.parquet.tmp` file first and atomically swaps via `os.replace()` to prevent partial/corrupt reads during concurrent dashboard refreshes.

### C. Star Schema Data Warehouse (`docker/init-db/01-init.sql`, `src/storage/warehouse_loader.py`)
- **Referential Integrity First**: Before loading facts into `fact_transactions`, the loader auto-synchronizes `dim_users` and `dim_products` (`ON CONFLICT DO NOTHING`) so late-arriving users or products never trigger foreign-key failures.
- **Idempotent Fact Loading**: Uses PostgreSQL `INSERT ... ON CONFLICT (transaction_id) DO UPDATE`, allowing safe Airflow task retries without duplicate revenue counting.

### D. Explainable ML Anomaly Detection (`src/ml/anomaly_detector.py`)
- **Why Unsupervised Isolation Forest**: Fraud labels are rarely available in real time; `IsolationForest` detects multivariate outliers across transaction amount, quantity, and dynamic per-user baseline ratios (`amount_to_user_avg_ratio`, `quantity_to_user_avg_ratio`).
- **Explainable AI (XAI)**: Every flagged alert includes a human-readable attribution string (e.g., *"Bulk purchase spike: 171 units (2.19x user baseline); Exceeds high-risk amount threshold"*) stored alongside normalized anomaly scores in both PostgreSQL `anomaly_alerts` and Gold Parquet.

### E. Enterprise Security & Gateway Integration (`src/api/`, `src/dashboard/api_client.py`)
- Streamlit operations (pipeline triggers, anomaly resolution, RAG intelligence queries) are routed through FastAPI (`http://127.0.0.1:8000`) using **OAuth2 Bearer JWT tokens**.
- FastAPI enforces least-privilege RBAC across `viewer`, `analyst`, and `admin`, returning HTTP `401` for missing/tampered tokens and HTTP `403` for insufficient role privileges.

### F. Infrastructure Optimization & Resource Guards
- **KRaft Mode Kafka**: Eliminated ZooKeeper, cutting ~1.5 GB RAM and ~500 MB disk.
- **Port Isolation**: Containerized PostgreSQL maps to host port `5433` to avoid conflicting with native Windows PostgreSQL on `5432`.
- **Dual Kafka Listeners**: Broker advertises `PLAINTEXT://localhost:9092` for host scripts/API and `PLAINTEXT_INTERNAL://kafka:29092` for containerized Airflow tasks inside `datanexus_network`.
- **Container Memory & Log Rotation**: All containers use `json-file` log rotation (`max-size: 10m`, `max-file: 2`); Airflow concurrency is tuned (`WORKERS=1`, `MAX_ACTIVE_TASKS_PER_DAG=1`, `2048M` limit) to run reliably on 16 GB RAM.
