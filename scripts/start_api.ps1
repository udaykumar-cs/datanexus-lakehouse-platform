# ==========================================
# DataNexus AI - FastAPI Security Gateway Launcher
# ==========================================
Write-Host ">>> Launching DataNexus AI FastAPI Gateway (Port 8000)..." -ForegroundColor Cyan
Write-Host ">>> Swagger Docs: http://localhost:8000/docs" -ForegroundColor Green

uvicorn src.api.main:app --host 127.0.0.1 --port 8000
