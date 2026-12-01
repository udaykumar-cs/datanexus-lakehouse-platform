# ==========================================
# DataNexus AI - Service Startup Script
# ==========================================
Write-Host ">>> Starting DataNexus AI Core Services (₹0 AWS Simulator)..." -ForegroundColor Cyan

docker compose up -d

Write-Host "`n>>> Checking Service Status..." -ForegroundColor Yellow
docker compose ps

Write-Host "`n>>> Core Services Endpoints:" -ForegroundColor Green
Write-Host "   - PostgreSQL Warehouse:  localhost:5433 (DB: datanexus_dw, credentials in .env)"
Write-Host "   - Apache Kafka Broker:   localhost:9092 (KRaft mode)"
Write-Host "   - Apache Airflow UI:     http://localhost:8080"
Write-Host "   - FastAPI Gateway Docs:  http://localhost:8000/docs"
Write-Host "`n>>> All services initialized with strict memory and log rotation limits." -ForegroundColor Cyan
