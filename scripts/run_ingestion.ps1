$ErrorActionPreference = "Stop"
$Root = Split-Path $PSScriptRoot -Parent
Set-Location $Root
$Python = Join-Path $Root ".venv\Scripts\python.exe"
if (-not (Test-Path $Python)) { throw "Python environment is missing. Install requirements first." }
& $Python -m src.ingestion.ingest_tlc
if ($LASTEXITCODE -ne 0) { throw "TLC ingestion failed" }
& $Python -m src.ingestion.ingest_weather
if ($LASTEXITCODE -ne 0) { throw "Weather ingestion failed" }
Write-Host "METROPULSE_BRONZE_INGESTION=SUCCESS"
