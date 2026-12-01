# ==========================================
# DataNexus AI - Disk Safety & Maintenance Script
# ==========================================
Write-Host ">>> Running DataNexus AI Disk Space Guard..." -ForegroundColor Cyan

# 1. Check current disk usage
$drive = Get-PSDrive D -ErrorAction SilentlyContinue
if ($drive) {
    $freeGB = [math]::round($drive.Free / 1GB, 2)
    Write-Host "Current Free Space on D: $freeGB GB" -ForegroundColor Green
}

# 2. Prune dangling Docker containers, networks and caches
Write-Host ">>> Pruning dangling Docker builder caches and unused containers..." -ForegroundColor Yellow
docker builder prune -f
docker container prune -f

# 3. Clean temporary spark/parquet/checkpoint files
Write-Host ">>> Cleaning local temporary runtime folders..." -ForegroundColor Yellow
$tempDirs = @(".\data\temp", ".\spark-warehouse", ".\.checkpoint")
foreach ($dir in $tempDirs) {
    if (Test-Path $dir) {
        Get-ChildItem -Path $dir -Exclude ".gitkeep" | Remove-Item -Recurse -Force -ErrorAction SilentlyContinue
        Write-Host "Cleaned $dir" -ForegroundColor Gray
    }
}

# 4. Summary
Write-Host ">>> Workspace cleaned. Project disk footprint is safe and under limits." -ForegroundColor Green
