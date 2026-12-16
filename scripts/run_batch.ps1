param(
    [ValidateSet("incremental", "backfill")]
    [string]$Mode = "incremental",
    [datetime]$StartDate,
    [datetime]$EndDate
)

$ErrorActionPreference = "Stop"
$Root = Split-Path $PSScriptRoot -Parent
Set-Location $Root
$Python = Join-Path $Root ".venv\Scripts\python.exe"
if (-not (Test-Path $Python)) { throw "Python environment is missing. Install requirements first." }

if ($StartDate -and -not $EndDate) { $EndDate = $StartDate }
if ($EndDate -and -not $StartDate) { throw "-EndDate requires -StartDate." }
if ($StartDate -and $EndDate -and $EndDate.Date -lt $StartDate.Date) {
    throw "-EndDate must not be earlier than -StartDate."
}

$Arguments = @("-m", "src.operations.batch", "--mode", $Mode)
if ($StartDate) {
    $Arguments += @("--start-date", $StartDate.ToString("yyyy-MM-dd"))
    $Arguments += @("--end-date", $EndDate.ToString("yyyy-MM-dd"))
}
$env:PYTHONPATH = $Root
Write-Host "MetroPulse mode: $Mode"
if ($StartDate) { Write-Host "Requested date range: $($StartDate.ToString('yyyy-MM-dd')) to $($EndDate.ToString('yyyy-MM-dd'))" }
& $Python @Arguments
if ($LASTEXITCODE -ne 0) { throw "MetroPulse batch pipeline failed with exit code $LASTEXITCODE" }
