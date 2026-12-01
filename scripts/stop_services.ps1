# ==========================================
# DataNexus AI - Service Teardown Script
# Releases all RAM and stops background processes
# ==========================================
Write-Host ">>> Stopping DataNexus AI Services..." -ForegroundColor Cyan

docker compose down

Write-Host ">>> Services stopped successfully. RAM reclaimed." -ForegroundColor Green
