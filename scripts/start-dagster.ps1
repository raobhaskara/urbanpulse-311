$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path -Parent $PSScriptRoot
$dagsterHome = Join-Path $HOME 'urbanpulse_runtime\dagster_home'
New-Item -ItemType Directory -Path $dagsterHome -Force | Out-Null
$configPath = Join-Path $dagsterHome 'dagster.yaml'
if (-not (Test-Path -LiteralPath $configPath)) {
    [IO.File]::Copy((Join-Path $projectRoot 'config\dagster.yaml'), $configPath)
}

$previousHome = $env:DAGSTER_HOME
$previousUtf8 = $env:PYTHONUTF8
Push-Location $projectRoot
try {
    $env:DAGSTER_HOME = $dagsterHome
    $env:PYTHONUTF8 = '1'
    Write-Host "Dagster home: $dagsterHome"
    # Initialize SQLite before the webserver and daemon open it concurrently.
    uv run python -c "from dagster import DagsterInstance; DagsterInstance.get().dispose()"
    if ($LASTEXITCODE -ne 0) {
        throw 'Dagster instance initialization failed.'
    }
    uv run dg dev
    if ($LASTEXITCODE -ne 0) {
        throw "Dagster exited with code $LASTEXITCODE"
    }
}
finally {
    $env:DAGSTER_HOME = $previousHome
    $env:PYTHONUTF8 = $previousUtf8
    Pop-Location
}
