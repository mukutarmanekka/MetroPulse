param(
    [Parameter(Mandatory = $true)]
    [string]$Module
)

$ErrorActionPreference = "Stop"
$Root = Split-Path $PSScriptRoot -Parent
$JavaRoot = "C:\Program Files\Eclipse Adoptium"
$JavaHome = Get-ChildItem $JavaRoot -Directory |
    Where-Object { $_.Name -like "jdk-17*" } |
    Sort-Object Name -Descending |
    Select-Object -First 1 -ExpandProperty FullName
if (-not $JavaHome) {
    throw "Temurin JDK 17 was not found. Install Eclipse Temurin 17 first."
}

$HadoopHome = Join-Path $Root ".tools\hadoop-3.4.1"
if (-not (Test-Path (Join-Path $HadoopHome "bin\winutils.exe"))) {
    throw "Hadoop winutils.exe is missing from $HadoopHome"
}

$env:JAVA_HOME = $JavaHome
$env:HADOOP_HOME = $HadoopHome
$env:PATH = "$HadoopHome\bin;$JavaHome\bin;$env:PATH"
$env:JAVA_TOOL_OPTIONS = "-Duser.timezone=UTC"
$DriverMemory = if ($env:SPARK_DRIVER_MEMORY) { $env:SPARK_DRIVER_MEMORY } else { "4g" }
$env:PYSPARK_SUBMIT_ARGS = "--driver-memory $DriverMemory pyspark-shell"
$env:TZ = "UTC"
$env:PYSPARK_PYTHON = Join-Path $Root ".venv\Scripts\python.exe"
$env:PYSPARK_DRIVER_PYTHON = $env:PYSPARK_PYTHON

Set-Location $Root
Write-Host "JAVA_HOME=$env:JAVA_HOME"
Write-Host "SPARK_DRIVER_MEMORY=$DriverMemory"
Write-Host "HADOOP_HOME=$env:HADOOP_HOME"
Write-Host "JAVA_TOOL_OPTIONS=$env:JAVA_TOOL_OPTIONS"
& (Join-Path $Root ".venv\Scripts\python.exe") -m $Module
exit $LASTEXITCODE
