# ═══════════════════════════════════════════════
#  setup.ps1 — Windows PowerShell Setup Script
#  شغّل الملف ده مرة واحدة بس عشان تجهّز المشروع
# ═══════════════════════════════════════════════

Write-Host ""
Write-Host "═══════════════════════════════════════" -ForegroundColor Cyan
Write-Host "  🚀 Data Pipeline Setup" -ForegroundColor Cyan
Write-Host "═══════════════════════════════════════" -ForegroundColor Cyan
Write-Host ""

# ─── تأكد إن Docker شغال ────────────────────────
Write-Host "🐳 Checking Docker..." -ForegroundColor Yellow
try {
    docker info | Out-Null
    Write-Host "  ✅ Docker is running" -ForegroundColor Green
} catch {
    Write-Host "  ❌ Docker is not running! Please start Docker Desktop first." -ForegroundColor Red
    exit 1
}

# ─── إنشاء المجلدات المطلوبة ─────────────────────
Write-Host ""
Write-Host "📁 Creating directories..." -ForegroundColor Yellow
$dirs = @("data/raw", "data/processed", "logs", "dags", "jobs", "scripts", "config", "sql")
foreach ($dir in $dirs) {
    New-Item -ItemType Directory -Force -Path $dir | Out-Null
}
Write-Host "  ✅ Directories created" -ForegroundColor Green

# ─── تشغيل Docker Compose ────────────────────────
Write-Host ""
Write-Host "🐳 Starting all services (HDFS + Spark + Airflow + PostgreSQL)..." -ForegroundColor Yellow
Write-Host "  This might take 3-5 minutes on first run..." -ForegroundColor Gray

docker-compose up -d

Write-Host ""
Write-Host "⏳ Waiting for services to be ready (60 seconds)..." -ForegroundColor Yellow
Start-Sleep -Seconds 60

# ─── تحقق من الـ Services ─────────────────────────
Write-Host ""
Write-Host "🔍 Checking services..." -ForegroundColor Yellow

$services = @(
    @{Name="HDFS NameNode";    Url="http://localhost:9870"},
    @{Name="YARN ResourceMgr"; Url="http://localhost:8088"},
    @{Name="Spark Master";     Url="http://localhost:8080"},
    @{Name="Airflow UI";       Url="http://localhost:8090"}
)

foreach ($svc in $services) {
    try {
        $response = Invoke-WebRequest -Uri $svc.Url -TimeoutSec 5 -UseBasicParsing -ErrorAction Stop
        Write-Host "  ✅ $($svc.Name) — $($svc.Url)" -ForegroundColor Green
    } catch {
        Write-Host "  ⚠️  $($svc.Name) — Not ready yet (try again in a moment)" -ForegroundColor Yellow
    }
}

# ─── إنشاء مجلدات HDFS ───────────────────────────
Write-Host ""
Write-Host "📂 Creating HDFS directories..." -ForegroundColor Yellow
docker exec namenode hdfs dfs -mkdir -p /pipeline/raw
docker exec namenode hdfs dfs -mkdir -p /pipeline/processed
docker exec namenode hdfs dfs -mkdir -p /pipeline/output
Write-Host "  ✅ HDFS directories created" -ForegroundColor Green

# ─── Done ────────────────────────────────────────
Write-Host ""
Write-Host "═══════════════════════════════════════" -ForegroundColor Green
Write-Host "  ✅ Setup Complete!" -ForegroundColor Green
Write-Host "═══════════════════════════════════════" -ForegroundColor Green
Write-Host ""
Write-Host "  🌐 Open these URLs in your browser:" -ForegroundColor Cyan
Write-Host "  ┌─────────────────────────────────────────────────────┐"
Write-Host "  │  Airflow UI    → http://localhost:8090              │"
Write-Host "  │  (user: admin / pass: admin)                        │"
Write-Host "  │                                                     │"
Write-Host "  │  HDFS UI       → http://localhost:9870              │"
Write-Host "  │  YARN UI       → http://localhost:8088              │"
Write-Host "  │  Spark UI      → http://localhost:8080              │"
Write-Host "  └─────────────────────────────────────────────────────┘"
Write-Host ""
Write-Host "  ▶️  To run the pipeline manually:" -ForegroundColor Cyan
Write-Host "     python scripts/generate_data.py" -ForegroundColor White
Write-Host "     python scripts/fetch_weather.py" -ForegroundColor White
Write-Host ""
Write-Host "  🛑 To stop everything:" -ForegroundColor Cyan
Write-Host "     docker-compose down" -ForegroundColor White
Write-Host ""
