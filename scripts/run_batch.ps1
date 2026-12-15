param()

$ErrorActionPreference = "Stop"
$Root = Split-Path $PSScriptRoot -Parent
Set-Location $Root

function Invoke-SqlFile([string]$File) {
    Write-Host "Applying $File"
    Get-Content -LiteralPath (Join-Path $Root $File) -Raw |
        docker exec -i metropulse-postgres psql -v ON_ERROR_STOP=1 -U metropulse -d metropulse
    if ($LASTEXITCODE -ne 0) {
        throw "SQL failed: $File"
    }
}

function Invoke-SparkModule([string]$Module) {
    Write-Host "Running Spark module $Module"
    & powershell -NoProfile -ExecutionPolicy Bypass -File (Join-Path $Root "scripts\run_spark.ps1") $Module
    if ($LASTEXITCODE -ne 0) {
        throw "Spark module failed: $Module"
    }
}

docker compose --env-file .env -f infra/docker-compose.yml up -d
if ($LASTEXITCODE -ne 0) { throw "Infrastructure startup failed" }

Invoke-SqlFile "sql\00_schemas.sql"
Invoke-SqlFile "sql\01_dimensions.sql"
Invoke-SqlFile "sql\02_fact_trips.sql"
Invoke-SqlFile "sql\03_control.sql"

$PeriodLine = Get-Content -LiteralPath ".env" | Where-Object { $_ -match "^TLC_REPORTING_PERIOD=" } | Select-Object -Last 1
$Period = if ($PeriodLine) { $PeriodLine.Split("=", 2)[1] } else { "2024-01" }
$RunIdLine = Get-Content -LiteralPath ".env" | Where-Object { $_ -match "^SILVER_RUN_ID=" } | Select-Object -Last 1
$SilverRunId = if ($RunIdLine) { $RunIdLine.Split("=", 2)[1] } else { "local" }
$PipelineRunOutput = docker exec metropulse-postgres psql -X -q -U metropulse -d metropulse -t -A -v ON_ERROR_STOP=1 -c "INSERT INTO control.pipeline_runs (pipeline_name, reporting_period, status) VALUES ('MetroPulse batch', '$Period', 'STARTED') RETURNING run_id;"
$PipelineRunId = ($PipelineRunOutput | Where-Object { $_ -match '^\d+$' } | Select-Object -First 1)
if (-not $PipelineRunId) { throw "Could not create pipeline audit record" }

try {
    Invoke-SqlFile "sql\04_seed_date_dimension.sql"
    Invoke-SqlFile "sql\05_extend_staging_fact.sql"
    Invoke-SqlFile "sql\08_weather_fact.sql"
    Invoke-SqlFile "sql\10_extend_date_dimension.sql"
    Invoke-SqlFile "sql\12_extend_quality_flags.sql"

    Invoke-SparkModule "src.transformations.bronze_to_silver"
    Invoke-SparkModule "src.transformation.weather_to_silver"
    Invoke-SparkModule "src.warehouse.load_silver_to_postgres"
    Invoke-SqlFile "sql\13_reconcile_source_hashes.sql"
    Invoke-SqlFile "sql\06_load_dimensions_fact.sql"
    Invoke-SqlFile "sql\11_repair_missing_fact_dates.sql"
    Invoke-SparkModule "src.warehouse.load_weather_to_postgres"
    Invoke-SqlFile "sql\07_gold_views.sql"
    Invoke-SqlFile "sql\14_reconcile_weather_hashes.sql"
    Invoke-SqlFile "sql\09_load_weather_gold.sql"

    docker exec metropulse-postgres psql -v ON_ERROR_STOP=1 -U metropulse -d metropulse -c "UPDATE control.pipeline_runs SET status='SUCCEEDED', finished_at=CURRENT_TIMESTAMP, warehouse_row_count=(SELECT COUNT(*) FROM warehouse.fact_trips WHERE reporting_period='$Period'), metadata=metadata || jsonb_build_object('silver_run_id', '$SilverRunId') WHERE run_id=$PipelineRunId;"
    if ($LASTEXITCODE -ne 0) { throw "Could not finalize pipeline audit record" }
    Write-Host "METROPULSE_BATCH_PIPELINE=SUCCESS"
    Write-Host "PIPELINE_RUN_ID=$PipelineRunId"
}
catch {
    $Message = $_.Exception.Message.Replace("'", "''")
    docker exec metropulse-postgres psql -U metropulse -d metropulse -c "UPDATE control.pipeline_runs SET status='FAILED', finished_at=CURRENT_TIMESTAMP, error_message='$Message' WHERE run_id=$PipelineRunId;"
    throw
}
