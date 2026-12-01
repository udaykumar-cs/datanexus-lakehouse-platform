# DataNexus AI — Interview Defense & Live Demo Playbook

This guide prepares you to confidently **present, demonstrate, and defend every architectural decision** in **DataNexus AI** during a Data Engineer / Analytics Engineer / AI Data Platform technical interview.

---

## 1. The 90-Second Executive Pitch

> *"DataNexus AI is an end-to-end streaming Lakehouse and AI intelligence platform I built to simulate a production AWS data architecture completely locally at ₹0 cloud cost and under a strict 5 GB storage ceiling.*
>
> *Real-time e-commerce transactions and clickstream events are validated with Pydantic and published to Apache Kafka in KRaft mode, partitioned by `user_id` for per-customer ordering, with malformed payloads routed to a Dead-Letter Queue. An Apache Airflow DAG orchestrates micro-batch consumption into a three-tier Snappy Parquet Medallion Lakehouse — Bronze stamps Kafka offset lineage, Silver deduplicates and quarantines bad records, and Gold materializes daily product and customer marts.*
>
> *On top of Silver data, an unsupervised Isolation Forest model detects spend and quantity anomalies against each user's historical baseline and produces human-readable Explainable AI root causes. Curated facts and alerts upsert idempotently into a PostgreSQL Star Schema, while a grounded RAG engine indexes Gold Parquet marts and warehouse metrics for natural language querying. Finally, everything is secured behind a FastAPI OAuth2 JWT + RBAC gateway integrated directly into a Streamlit operations dashboard."*

---

## 2. Live 5-Minute Interview Demo Script

Follow this exact flow during a screen-share demo:

### Step 1: Show the Live Dashboard & Pipeline Topology (`http://localhost:8501`)
1. Point to the **Infrastructure Telemetry** sidebar:
   - **FastAPI Gateway** (`localhost:8000/docs`), **Kafka Broker** (KRaft), **PostgreSQL DW** (active connections + query latency), **Airflow MWAA** (`localhost:8080`), and **Host CPU/RAM** — all measured live, zero fake data.
2. Walk through **Tab 1 (`Pipeline & KPIs`)**:
   - Show the responsive lineage flow (`Kafka -> Bronze -> Silver -> Gold -> [ML Engine | Business Marts] -> PostgreSQL -> Dashboard`).
   - Show **Data Quality Indicators** (`Valid`, `Invalid`, `Duplicates Removed`, `Quarantined`) and the **Pipeline Execution History** table loaded from `data/pipeline_runs.json`.

### Step 2: Demonstrate Live FastAPI Security & RBAC (`Identity & RBAC` Sidebar)
1. Switch **Switch IAM Demo Role** to **`viewer`** and click **Apply Role**.
2. Click **Run Live Pipeline Batch** -> Immediately shows **`HTTP 403 • Access denied: Role 'viewer' lacks required permissions`** directly from FastAPI!
3. Go to **Tab 5 (`AI Assistant & Lakehouse RAG`)** and click **Top Fraud Anomalies** -> Shows **`HTTP 403`** because `viewer` cannot access analytical RAG data.
4. Switch role to **`analyst`** and click **Apply Role** -> Now **Ask Lakehouse Intelligence** returns **`200 OK`** with grounded Gold Parquet citations, while **Run Live Pipeline Batch** or **Mark Resolved** still returns **`HTTP 403`**!
5. Switch back to **`admin`** -> Run a live 60-event batch via FastAPI (`POST /api/v1/pipeline/trigger`), watch KPIs and execution history update immediately, and resolve an alert in **Tab 4 (`ML Anomaly Detection`)**.

### Step 3: Show Airflow Orchestration (`http://localhost:8080`) & Swagger Docs (`http://localhost:8000/docs`)
1. Open Airflow UI (`datanexus_enterprise_pipeline`) and show the 8-task linear dependency graph (`pipeline_start` through `pipeline_complete`).
2. Run `python tests/test_e2e_integration.py` in terminal to prove single-record lineage from Kafka offset -> Bronze -> Silver -> Gold -> ML -> PostgreSQL Star Schema.

---

## 3. Tough Technical Questions & How to Answer Them

### Q1: *"Why did you use Kafka in KRaft mode, and how do you prevent data loss or duplicate processing?"*
- **KRaft vs ZooKeeper**: Apache Kafka 3.7+ in KRaft mode handles cluster metadata consensus internally via Raft, eliminating the ZooKeeper cluster. That saved ~1.5 GB RAM and ~500 MB disk on my local machine while matching modern Amazon MSK KRaft deployments.
- **Ordering**: Events are keyed by `user_id`, guaranteeing all events for a single customer land on the same partition in FIFO order.
- **Delivery Guarantees**: The producer uses `acks='all'` and `enable_idempotence=True`, while invalid records go to `datanexus.events.dlq` instead of blocking the pipeline. The consumer sets `enable_auto_commit=False` and commits offsets *only after* the Parquet write succeeds (at-least-once ingestion), followed by Silver-tier deduplication on `transaction_id` for end-to-end **exactly-once semantics**.

### Q2: *"Why use local Snappy Parquet instead of MinIO or JSON files?"*
- **Columnar Efficiency**: Parquet stores data column-by-column with Snappy compression, reducing footprint by 85–90% over JSON and enabling predicate/column pushdown.
- **Engineering Adaptability**: MinIO archived its open-source Docker Hub community image during setup. Rather than hacking around unavailable binaries, I implemented `DataLakeClient` with clean `read_parquet` / `write_parquet` abstractions and atomic `.tmp` + `os.replace()` writes, keeping the interface one config swap away from Amazon S3 (`s3://` URIs via `boto3`).

### Q3: *"How do you avoid Foreign Key violations and duplicate rows when loading PostgreSQL?"*
- In `src/storage/warehouse_loader.py`, loading is strictly two-phase and idempotent:
  1. **Dimension Auto-Sync**: Distinct `user_id` and `product_id` keys from the Silver batch are upserted into `dim_users` and `dim_products` (`ON CONFLICT DO NOTHING`) *before* touching the fact table.
  2. **Idempotent Fact Upsert**: `fact_transactions` uses `INSERT ... ON CONFLICT (transaction_id) DO UPDATE`, meaning Airflow task retries or batch replays never inflate revenue or crash on duplicate keys.

### Q4: *"Why Isolation Forest for fraud/anomaly detection instead of a supervised classifier?"*
- In streaming transaction systems, verified fraud labels arrive days or weeks later (chargebacks). Unsupervised `IsolationForest` isolates outliers in feature space without requiring labeled training data.
- Crucially, I engineered **per-user behavioral baseline ratios** (`amount_to_user_avg_ratio`, `quantity_to_user_avg_ratio`) rather than raw amounts alone—catching a user who normally spends \$50 suddenly spending \$2,500. I then added an **Explainable AI (XAI)** layer translating those deviations into plain-English audit reasons for analysts.

### Q5: *"Why build a TF-IDF RAG engine instead of calling OpenAI or running a heavy 7B LLM?"*
- Two reasons: **strict ₹0 cost / offline reliability**, and **evidence-grounded deterministic responses** using ranked retrieval results from Gold Parquet marts and PostgreSQL aggregates (avoiding ungrounded LLM fabrication of numerical KPIs).
- `LakehouseRAGEngine` indexes every row of Gold business marts (`daily_product_performance`, `user_financial_profile`, `anomaly_detection_results`) plus live PostgreSQL aggregates into semantic chunks and ranks them with cosine similarity. Every claim is backed by exact retrieved Parquet/SQL evidence rows. In AWS production, the retriever/synthesizer interface maps directly to **Amazon Bedrock + OpenSearch Serverless Knowledge Bases**.

### Q6: *"Tell me about a real infrastructure bug you debugged while building this."*
Pick any of these three real bugs from this project:
1. **Docker Internal vs Host Kafka Listener Split-Brain**: Airflow ran inside Docker `datanexus_network`, while Kafka initially advertised only `PLAINTEXT://localhost:9092`. Containerized Airflow connected to `kafka:9092`, got redirected to `localhost:9092`, and hit `ECONNREFUSED` inside its own container. **Fix**: Configured dual Kafka listeners (`PLAINTEXT://0.0.0.0:9092` advertised as `localhost:9092` for host tools, and `PLAINTEXT_INTERNAL://0.0.0.0:29092` advertised as `kafka:29092` for containers).
2. **Airflow Container OOM Restart Loop**: `airflow standalone` (webserver + scheduler + triggerer) + 3 concurrent `LocalExecutor` pandas/sklearn tasks exceeded the `1.2 GB` container cap, triggering `RestartCount=181`. **Fix**: Cleaned orphaned runs in `airflow_db`, throttled `AIRFLOW__WEBSERVER__WORKERS=1` and `AIRFLOW__CORE__MAX_ACTIVE_TASKS_PER_DAG=1`, and raised the container cap to `2048M`.
3. **Windows Host Port 5432 Collision**: Native Windows `postgres.exe` already bound `localhost:5432`, causing auth failures when connecting to Docker Postgres. **Fix**: Isolated containerized Postgres on host port `5433:5432` while keeping internal Docker traffic on `postgres:5432`.

### Q7: *"How would you migrate this to AWS tomorrow?"*
- Walk directly through `docs/AWS_ARCHITECTURE_MAPPING.md`:
  - Kafka KRaft -> **Amazon MSK** (add `SASL_SSL` IAM auth)
  - Parquet directories -> **Amazon S3 + AWS Glue Data Catalog**
  - Python/PyArrow ETL -> **AWS Glue ETL / EMR Serverless**
  - PostgreSQL container -> **Amazon RDS PostgreSQL / Redshift** (zero SQL changes)
  - Airflow container -> **Amazon MWAA** (upload `dags/` + `src/`)
  - Isolation Forest -> **Amazon SageMaker Serverless Endpoint**
  - TF-IDF RAG -> **Amazon Bedrock + OpenSearch Serverless**
  - FastAPI Auth/RBAC -> **Amazon API Gateway + AWS Cognito + IAM Policies**
