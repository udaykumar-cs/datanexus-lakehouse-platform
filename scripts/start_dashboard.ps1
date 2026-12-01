# ==========================================
# DataNexus AI - Streamlit Dashboard Launcher
# ==========================================
Write-Host ">>> Launching DataNexus AI Enterprise Dashboard..." -ForegroundColor Cyan
Write-Host ">>> URL: http://localhost:8501" -ForegroundColor Green

streamlit run src/dashboard/app.py --server.port 8501 --server.headless false
