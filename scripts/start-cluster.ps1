<#
.SYNOPSIS
    Builds BLACKBOX and starts the three local brokers from config/cluster.properties
    in the background. Logs go to logs/<broker>.log; process IDs to .run/<broker>.pid.

.EXAMPLE
    .\scripts\start-cluster.ps1                 # build and start broker-1..3
    .\scripts\start-cluster.ps1 -Brokers broker-2 -NoBuild   # restart one broker
#>
param(
    [string[]] $Brokers = @('broker-1', 'broker-2', 'broker-3'),
    [switch] $NoBuild
)
$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root

if (-not $NoBuild) {
    Write-Host 'Building...'
    & .\gradlew.bat installDist --console=plain -q
    if ($LASTEXITCODE -ne 0) { throw 'Build failed' }
}
$launcher = Join-Path $root 'build\install\Blackbox\bin\Blackbox.bat'
if (-not (Test-Path $launcher)) { throw "Launcher not found: $launcher (run without -NoBuild)" }

$ports = @{ 'broker-1' = 9092; 'broker-2' = 9093; 'broker-3' = 9094 }
$http = @{ 'broker-1' = 8081; 'broker-2' = 8082; 'broker-3' = 8083 }
New-Item -ItemType Directory -Force logs, .run | Out-Null

foreach ($id in $Brokers) {
    $pidFile = ".run\$id.pid"
    if (Test-Path $pidFile) {
        $old = Get-Content $pidFile
        if (Get-Process -Id $old -ErrorAction SilentlyContinue) {
            Write-Host "$id is already running (pid $old)"
            continue
        }
    }
    $brokerArgs = "$id $($ports[$id]) data\$id offsets\$id"
    $process = Start-Process -FilePath 'cmd.exe' `
        -ArgumentList "/c `"`"$launcher`" $brokerArgs > logs\$id.log 2>&1`"" `
        -WindowStyle Hidden -PassThru
    Set-Content -Path $pidFile -Value $process.Id
    Write-Host "Started $id (client $($ports[$id]), dashboard http://localhost:$($http[$id]))"
}

Write-Host 'Waiting for the dashboard...'
$deadline = (Get-Date).AddSeconds(40)
while ((Get-Date) -lt $deadline) {
    try {
        $health = Invoke-RestMethod -Uri 'http://localhost:8081/api/health' -TimeoutSec 2
        if ($health.controller) {
            Write-Host "Cluster up. Controller: $($health.controller). Open http://localhost:8081"
            exit 0
        }
    } catch { }
    Start-Sleep -Milliseconds 500
}
Write-Warning 'Brokers started but the cluster is not healthy yet; check logs\*.log'
