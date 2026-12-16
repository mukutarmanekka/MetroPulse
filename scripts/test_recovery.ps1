param(
    [datetime]$StartDate,
    [datetime]$EndDate
)

$ErrorActionPreference = "Stop"
$Root = Split-Path $PSScriptRoot -Parent
Set-Location $Root
if (-not $StartDate) {
    $PeriodLine = Get-Content .env | Where-Object { $_ -match "^TLC_REPORTING_PERIOD=" } | Select-Object -Last 1
    $Period = if ($PeriodLine) { $PeriodLine.Split("=", 2)[1] } else { "2024-01" }
    $StartDate = [datetime]::ParseExact("$Period-01", "yyyy-MM-dd", $null)
}
if (-not $EndDate) { $EndDate = $StartDate.AddMonths(1).AddDays(-1) }
if ($EndDate.Date -lt $StartDate.Date) { throw "End date must not be earlier than start date." }
if ($StartDate.ToString("yyyy-MM") -ne $EndDate.ToString("yyyy-MM")) {
    throw "The recovery test intentionally targets one reporting month at a time."
}

function Get-WarehouseSnapshot {
    $Sql = @"
SELECT
  COUNT(*)::text || '|' ||
  COUNT(DISTINCT source_record_hash)::text || '|' ||
  COALESCE(ROUND(SUM(total_amount), 2), 0)::text || '|' ||
  COALESCE(bit_xor(hashtext(source_record_hash::text)), 0)::text || '|' ||
  COALESCE(SUM(hashtextextended(source_record_hash::text, 0)), 0)::text
FROM warehouse.fact_trips
WHERE pickup_datetime::date BETWEEN '$($StartDate.ToString("yyyy-MM-dd"))'::date
                                AND '$($EndDate.ToString("yyyy-MM-dd"))'::date;
"@
    $Value = $Sql | docker exec -i metropulse-postgres psql -X -q -t -A -v ON_ERROR_STOP=1 -U metropulse -d metropulse
    if ($LASTEXITCODE -ne 0) { throw "Could not read warehouse snapshot." }
    return ($Value | Select-Object -Last 1).Trim()
}

$Arguments = @("-Mode", "backfill", "-StartDate", $StartDate.ToString("yyyy-MM-dd"),
               "-EndDate", $EndDate.ToString("yyyy-MM-dd"))
Write-Host "RECOVERY_TEST_RANGE=$($StartDate.ToString('yyyy-MM-dd'))..$($EndDate.ToString('yyyy-MM-dd'))"

$env:METROPULSE_ENABLE_TEST_FAILPOINTS = "1"
$env:METROPULSE_TEST_FAIL_AFTER_STAGE = "load_trip_facts"
try {
    & powershell -NoProfile -ExecutionPolicy Bypass -File scripts\run_batch.ps1 @Arguments
    $FailedAttemptExitCode = $LASTEXITCODE
}
finally {
    Remove-Item Env:METROPULSE_ENABLE_TEST_FAILPOINTS -ErrorAction SilentlyContinue
    Remove-Item Env:METROPULSE_TEST_FAIL_AFTER_STAGE -ErrorAction SilentlyContinue
}
if ($FailedAttemptExitCode -eq 0) {
    throw "The controlled failure was not triggered."
}

$FailedRun = docker exec metropulse-postgres psql -X -q -t -A -U metropulse -d metropulse -c "SELECT status || '|' || COALESCE(failure_stage,'') FROM control.pipeline_runs ORDER BY run_id DESC LIMIT 1"
if ($LASTEXITCODE -ne 0 -or ($FailedRun | Select-Object -Last 1).Trim() -ne "FAILED|load_trip_facts") {
    throw "The injected failure was not recorded correctly: $FailedRun"
}
$AfterFailure = Get-WarehouseSnapshot

& powershell -NoProfile -ExecutionPolicy Bypass -File scripts\run_batch.ps1 @Arguments
if ($LASTEXITCODE -ne 0) { throw "Retry after the injected failure did not succeed." }
$AfterRetry = Get-WarehouseSnapshot

if ($AfterFailure -ne $AfterRetry) {
    throw "RECOVERY_TEST=FAILED after_failure=$AfterFailure after_retry=$AfterRetry"
}
Write-Host "RECOVERY_TEST=SUCCESS"
Write-Host "FAILED_RUN=audited at load_trip_facts"
Write-Host "RETRY_WAREHOUSE_SNAPSHOT=$AfterRetry"
