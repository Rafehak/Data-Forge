param(
    [switch]$SkipIngest
)

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root

function Banner([string]$Title) {
    Write-Host ""
    Write-Host "==========================================================" -ForegroundColor Cyan
    Write-Host "  $Title" -ForegroundColor Cyan
    Write-Host "==========================================================" -ForegroundColor Cyan
}

# 1. Load .env
Banner "1/5  ENV & DOCKER CHECK"
Get-Content .\.env | ForEach-Object {
    if ($_ -match '^\s*([^#][^=]+)=(.*)$') {
        Set-Item -Path "Env:$($matches[1].Trim())" -Value $matches[2].Trim().Trim('"').Trim("'")
    }
}
$env:POSTGRES_HOST = "127.0.0.1"
docker compose ps

# 2. Optional API + CSV ingest smoke test
$job = $null
if (-not $SkipIngest) {
    Banner "2/5  FASTAPI /INGEST/TABULAR SMOKE TEST"
    $job = Start-Job -ScriptBlock {
        param($r, $u, $p, $d, $port, $h)
        $env:POSTGRES_USER = $u
        $env:POSTGRES_PASSWORD = $p
        $env:POSTGRES_DB = $d
        $env:POSTGRES_PORT = $port
        $env:POSTGRES_HOST = $h
        Set-Location (Join-Path $r "backend")
        & (Join-Path $r ".venv\Scripts\python.exe") -m uvicorn app.main:app --host 127.0.0.1 --port 8000 --log-level warning
    } -ArgumentList $root, $env:POSTGRES_USER, $env:POSTGRES_PASSWORD, $env:POSTGRES_DB, $env:POSTGRES_PORT, $env:POSTGRES_HOST

    try {
        $ready = $false
        for ($i = 0; $i -lt 20; $i++) {
            Start-Sleep -Milliseconds 500
            curl.exe -sf http://127.0.0.1:8000/health > $null 2>&1
            if ($LASTEXITCODE -eq 0) { $ready = $true; break }
        }
        if (-not $ready) { throw "FastAPI did not respond on /health" }

        $csv = Join-Path $env:TEMP "dataforge_screen_smoke.csv"
        @(
            "id,name,amount"
            "3,Charlie,310.25"
            ", ,"
        ) -join "`n" | Set-Content -Path $csv -Encoding UTF8

        curl.exe -s -X POST "http://127.0.0.1:8000/ingest/tabular" -F "file=@$csv"
        Write-Host ""
    }
    finally {
        if ($job) {
            Stop-Job -Job $job -ErrorAction SilentlyContinue
            Remove-Job -Job $job -ErrorAction SilentlyContinue
        }
    }
} else {
    Banner "2/5  FASTAPI INGEST (SKIPPED)"
}

# 3. dbt build (run + test)
Banner "3/5  DBT BUILD (RUN + 20 TESTS)"
Set-Location (Join-Path $root "dbt_project")
$env:DBT_PROFILES_DIR = (Get-Location).Path
& (Join-Path $root ".venv\Scripts\dbt.exe") build --no-partial-parse

# 4. Postgres layer counts & latest marts
Banner "4/5  POSTGRES RECONCILIATION"
Set-Location $root
docker compose exec -T postgres psql -U $env:POSTGRES_USER -d $env:POSTGRES_DB `
    -c "SELECT 'runs' AS layer, COUNT(*) AS cnt FROM audit.ingestion_runs UNION ALL SELECT 'quarantine', COUNT(*) FROM audit.quarantine_records UNION ALL SELECT 'raw', COUNT(*) FROM raw.tabular_records UNION ALL SELECT 'staging', COUNT(*) FROM analytics_staging.stg_tabular_records UNION ALL SELECT 'marts_fct', COUNT(*) FROM analytics_marts.fct_tabular_records;" `
    -c "SELECT run_id, status, rows_received, rows_accepted, staged_rows, quarantined_rows, total_amount FROM analytics_marts.mart_ingestion_run_summary ORDER BY started_at DESC LIMIT 5;"

# 5. Git hygiene check
Banner "5/5  GIT STATUS"
$dirty = git status -s
if ($dirty) {
    Write-Host $dirty -ForegroundColor Yellow
} else {
    Write-Host "Working tree clean." -ForegroundColor Green
}

Banner "DONE"
