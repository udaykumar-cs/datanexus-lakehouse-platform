# DataNexus AI v1.0.0 — Production Readiness & Release Checklist

## 1. Security & Secrets Hygiene
- [x] No hardcoded passwords, API keys, or fallback `JWT_SECRET_KEY` values in `src/`, `tests/`, `dags/`, `docker-compose.yml`, `README.md`, or `.env.example`.
- [x] `JWT_SECRET_KEY` (>= 32 chars) and `POSTGRES_PASSWORD` fail closed if missing from environment configuration.
- [x] Passwords hashed with `bcrypt` (`passlib`); `USERS_DB` provisioned strictly from `.env` hashes (`AUTH_*_HASH`).
- [x] Previously exposed default credentials and JWT keys rotated in `.env` and verified rejected (`401`).
- [x] Expired, malformed, wrong-secret, and `alg=none` JWT tokens verified rejected (`401`).
- [x] All 9 protected API routes verified across `viewer`, `analyst`, and `admin` (27/27 RBAC checks passed).
- [x] Strict CORS origins configured (no wildcard `*` with credentials) and HTTP `500` responses sanitized.
- [x] `.env`, `.env.*`, `*.parquet`, `data/pipeline_runs.json`, and `__pycache__/` excluded in `.gitignore`.

## 2. Code Quality & Data Integrity
- [x] Database connections, cursors, and Kafka admin clients wrapped in `try ... finally` with transaction `rollback()` on failures.
- [x] Atomic Parquet writes via `.parquet.tmp` + `os.replace()` and safe empty-DataFrame recovery on corrupt files.
- [x] Idempotent dimension synchronization and `ON CONFLICT` upserts into PostgreSQL Star Schema.
- [x] Failed pipeline runs logged cleanly to `data/pipeline_runs.json` without losing history.
- [x] `requirements.txt` aligned with actual runtime and test dependencies.

## 3. Reliability, Performance & Clean-Start Verification
- [x] Invalid API payloads rejected with HTTP `422` / `404`.
- [x] Kafka and PostgreSQL outages handled with `DEGRADED` `/api/v1/health` telemetry (~1–2s fail-fast) and full recovery with zero data loss.
- [x] Cold stop/restart (`docker compose down` -> `docker compose up -d`) verified with DB persistence intact and Airflow (`8080`), FastAPI (`8000`), Streamlit (`8501`), Kafka (`9092`), and PostgreSQL (`5433`) all healthy.
- [x] Total project footprint verified well below the 5 GB limit (`< 1 MB` workspace footprint excluding Docker images; `184+ GB` free on Drive `D:`).

## 4. GitHub Upload Steps (Windows CMD)
1. Verify ignored sensitive files before staging:
   ```cmd
   git status
   git check-ignore -v .env data/pipeline_runs.json
   ```
2. Stage and commit release `v1.0.0`:
   ```cmd
   git add .
   git commit -m "chore: release DataNexus AI v1.0.0"
   git tag -a v1.0.0 -m "DataNexus AI v1.0.0 production-ready release"
   ```
3. Push to GitHub:
   ```cmd
   git remote add origin https://github.com/<your-username>/datanexus-ai.git
   git branch -M main
   git push -u origin main --tags
   ```
