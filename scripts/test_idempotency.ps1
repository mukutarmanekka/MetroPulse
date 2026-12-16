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
Write-Host "IDEMPOTENCY_TEST_RANGE=$($StartDate.ToString('yyyy-MM-dd'))..$($EndDate.ToString('yyyy-MM-dd'))"

& powershell -NoProfile -ExecutionPolicy Bypass -File scripts\run_batch.ps1 @Arguments
if ($LASTEXITCODE -ne 0) { throw "First backfill execution failed." }
$First = Get-WarehouseSnapshot

& powershell -NoProfile -ExecutionPolicy Bypass -File scripts\run_batch.ps1 @Arguments
if ($LASTEXITCODE -ne 0) { throw "Second backfill execution failed." }
$Second = Get-WarehouseSnapshot

if ($First -ne $Second) {
    throw "IDEMPOTENCY_TEST=FAILED first=$First second=$Second"
}
Write-Host "IDEMPOTENCY_TEST=SUCCESS"
Write-Host "WAREHOUSE_SNAPSHOT=$Second"
