param(
    [switch]$SkipPipeline
)

$ErrorActionPreference = "Stop"
$Root = Split-Path $PSScriptRoot -Parent
Set-Location $Root

if (-not (Test-Path ".env")) {
    throw "Missing .env. Copy .env.example to .env and configure local credentials/source keys first."
}

if (-not $SkipPipeline) {
    & powershell -NoProfile -ExecutionPolicy Bypass -File (Join-Path $PSScriptRoot "run_batch.ps1")
    if ($LASTEXITCODE -ne 0) {
        throw "End-to-end batch pipeline failed."
    }
}

$Sql = @'
DO $$
DECLARE
    trip_count BIGINT;
    weather_count BIGINT;
    audit_status TEXT;
    audit_run_id BIGINT;
    reconciliation_status BOOLEAN;
    gold_view_count INTEGER;
BEGIN
    SELECT COUNT(*) INTO trip_count FROM warehouse.fact_trips;
    SELECT COUNT(*) INTO weather_count FROM warehouse.fact_weather_hourly;
    SELECT run_id, status INTO audit_run_id, audit_status
    FROM control.pipeline_runs
    ORDER BY run_id DESC
    LIMIT 1;
    SELECT reconciled INTO reconciliation_status
    FROM control.data_reconciliation
    WHERE run_id = audit_run_id
    ORDER BY reconciliation_id DESC
    LIMIT 1;
    SELECT COUNT(*) INTO gold_view_count
    FROM information_schema.views
    WHERE table_schema = 'gold'
      AND table_name IN (
        'daily_mobility_summary',
        'hourly_demand_summary',
        'zone_demand_summary',
        'route_performance_summary',
        'out_of_period_trip_summary',
        'data_quality_summary',
        'weather_mobility_daily'
      );

    IF trip_count = 0 THEN RAISE EXCEPTION 'No trip facts were loaded'; END IF;
    IF weather_count = 0 THEN RAISE EXCEPTION 'No weather facts were loaded'; END IF;
    IF audit_status IS DISTINCT FROM 'SUCCEEDED' THEN
        RAISE EXCEPTION 'Latest pipeline audit status is %, expected SUCCEEDED', audit_status;
    END IF;
    IF reconciliation_status IS DISTINCT FROM TRUE THEN
        RAISE EXCEPTION 'Latest pipeline run % has missing or failed data reconciliation', audit_run_id;
    END IF;
    IF gold_view_count <> 7 THEN
        RAISE EXCEPTION 'Expected 7 Gold views, found %', gold_view_count;
    END IF;
    RAISE NOTICE 'E2E_ASSERTIONS=SUCCESS trips=% weather=% gold_views=%',
        trip_count, weather_count, gold_view_count;
END $$;
'@

$Sql | docker exec -i metropulse-postgres psql -v ON_ERROR_STOP=1 -U metropulse -d metropulse
if ($LASTEXITCODE -ne 0) {
    throw "End-to-end warehouse assertions failed."
}

Write-Host "METROPULSE_E2E_TEST=SUCCESS"
