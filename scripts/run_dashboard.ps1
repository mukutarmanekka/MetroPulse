param()

$ErrorActionPreference = "Stop"
$Root = Split-Path $PSScriptRoot -Parent
Set-Location $Root

$Python = Join-Path $Root ".venv\Scripts\python.exe"
if (-not (Test-Path $Python)) {
    throw "Python environment is missing. Run python -m venv .venv and install requirements first."
}

& $Python -m streamlit run (Join-Path $Root "dashboard\app.py")
exit $LASTEXITCODE
