# ===============================================
#  setup.ps1 - Windows PowerShell Setup Script
#  Run this once to initialize the project
# ===============================================

Write-Host ""
Write-Host "===============================================" -ForegroundColor Cyan
Write-Host "  Data Pipeline Setup" -ForegroundColor Cyan
Write-Host "===============================================" -ForegroundColor Cyan
Write-Host ""

# --- Check Docker is running ---
Write-Host "[1/5] Checking Docker..." -ForegroundColor Yellow
try {
    docker info | Out-Null
    Write-Host "  OK - Docker is running" -ForegroundColor Green
} catch {
    Write-Host "  ERROR - Docker is not running! Please start Docker Desktop first." -ForegroundColor Red
    exit 1
}

# --- Create required directories ---
Write-Host ""
Write-Host "[2/5] Creating directories..." -ForegroundColor Yellow
$dirs = @("data/raw", "data/processed", "logs", "dags", "jobs", "scripts", "config", "sql")
foreach ($dir in $dirs) {
    New-Item -ItemType Directory -Force -Path $dir | Out-Null
}
Write-Host "  OK - Directories created" -ForegroundColor Green

# --- Start Docker Compose ---
Write-Host ""
Write-Host "[3/5] Starting all services (HDFS + Spark + Airflow + PostgreSQL)..." -ForegroundColor Yellow
Write-Host "  This might take 3-5 minutes on first run (downloading images)..." -ForegroundColor Gray

docker-compose up -d

if ($LASTEXITCODE -ne 0) {
    Write-Host "  ERROR - docker-compose failed. Check the error above." -ForegroundColor Red
    exit 1
}

Write-Host ""
Write-Host "[4/5] Waiting 90 seconds for services to be ready..." -ForegroundColor Yellow
Start-Sleep -Seconds 90

# --- Check services ---
Write-Host ""
Write-Host "[5/5] Checking services..." -ForegroundColor Yellow

$services = @(
    @{Name="HDFS NameNode";    Url="http://localhost:9870"},
    @{Name="YARN ResourceMgr"; Url="http://localhost:8088"},
    @{Name="Spark Master";     Url="http://localhost:8080"},
    @{Name="Airflow UI";       Url="http://localhost:8090"}
)

foreach ($svc in $services) {
    try {
        Invoke-WebRequest -Uri $svc.Url -TimeoutSec 5 -UseBasicParsing -ErrorAction Stop | Out-Null
        Write-Host "  OK - $($svc.Name) is up at $($svc.Url)" -ForegroundColor Green
    } catch {
        Write-Host "  WAIT - $($svc.Name) not ready yet (still starting up)" -ForegroundColor Yellow
    }
}

# --- Create HDFS directories ---
Write-Host ""
Write-Host "Creating HDFS directories..." -ForegroundColor Yellow
docker exec namenode hdfs dfs -mkdir -p /pipeline/raw    2>$null
docker exec namenode hdfs dfs -mkdir -p /pipeline/processed 2>$null
docker exec namenode hdfs dfs -mkdir -p /pipeline/output 2>$null

if ($LASTEXITCODE -eq 0) {
    Write-Host "  OK - HDFS directories created" -ForegroundColor Green
} else {
    Write-Host "  WARN - HDFS not ready yet, directories will be created by the pipeline" -ForegroundColor Yellow
}

# --- Done ---
Write-Host ""
Write-Host "===============================================" -ForegroundColor Green
Write-Host "  Setup Complete!" -ForegroundColor Green
Write-Host "===============================================" -ForegroundColor Green
Write-Host ""
Write-Host "  Open these URLs in your browser:" -ForegroundColor Cyan
Write-Host "  +------------------------------------------------------+"
Write-Host "  |  Airflow UI   ->  http://localhost:8090              |"
Write-Host "  |  (user: admin / pass: admin)                         |"
Write-Host "  |                                                      |"
Write-Host "  |  HDFS UI      ->  http://localhost:9870              |"
Write-Host "  |  YARN UI      ->  http://localhost:8088              |"
Write-Host "  |  Spark UI     ->  http://localhost:8080              |"
Write-Host "  +------------------------------------------------------+"
Write-Host ""
Write-Host "  To run the pipeline manually, open Airflow UI" -ForegroundColor Cyan
Write-Host "  and trigger DAG: ecommerce_sales_pipeline" -ForegroundColor Cyan
Write-Host ""
Write-Host "  To stop everything:" -ForegroundColor Cyan
Write-Host "     docker-compose down" -ForegroundColor White
Write-Host ""
