param(
    [string]$Sizes = "10000,100000,500000",
    [string]$Output = "artifacts\benchmark.json"
)

$ErrorActionPreference = "Stop"
$Root = Split-Path $PSScriptRoot -Parent
Set-Location $Root
$Python = Join-Path $Root ".venv\Scripts\python.exe"
$JavaRoot = "C:\Program Files\Eclipse Adoptium"
$JavaHome = Get-ChildItem $JavaRoot -Directory |
    Where-Object { $_.Name -like "jdk-17*" } |
    Sort-Object Name -Descending |
    Select-Object -First 1 -ExpandProperty FullName
if (-not (Test-Path $Python)) { throw "Python environment is missing." }
if (-not $JavaHome) { throw "Temurin JDK 17 was not found." }

$HadoopHome = Join-Path $Root ".tools\hadoop-3.4.1"
$env:JAVA_HOME = $JavaHome
$env:PATH = "$JavaHome\bin;$env:PATH"
if (Test-Path (Join-Path $HadoopHome "bin\winutils.exe")) {
    $env:HADOOP_HOME = $HadoopHome
    $env:PATH = "$HadoopHome\bin;$env:PATH"
}
$env:PYSPARK_PYTHON = $Python
$env:PYSPARK_DRIVER_PYTHON = $Python

$SizeList = $Sizes.Split(",") | ForEach-Object { [int]$_.Trim() }
if (-not $SizeList -or ($SizeList | Where-Object { $_ -le 0 })) {
    throw "Benchmark sizes must be positive comma-separated integers."
}
$Arguments = @("scripts\benchmark_pipeline.py", "--sizes") + $SizeList + @("--output", $Output)
& $Python @Arguments
if ($LASTEXITCODE -ne 0) { throw "Spark benchmark failed with exit code $LASTEXITCODE" }
