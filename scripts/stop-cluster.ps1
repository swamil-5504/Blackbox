<#
.SYNOPSIS
    Stops brokers started by start-cluster.ps1.

.EXAMPLE
    .\scripts\stop-cluster.ps1                    # stop all
    .\scripts\stop-cluster.ps1 -Brokers broker-2  # stop one, e.g. to watch failover
#>
param([string[]] $Brokers = @('broker-1', 'broker-2', 'broker-3'))
$root = Split-Path -Parent $PSScriptRoot
foreach ($id in $Brokers) {
    $pidFile = Join-Path $root ".run\$id.pid"
    if (-not (Test-Path $pidFile)) { Write-Host "${id}: not started by start-cluster.ps1"; continue }
    $processId = [int](Get-Content $pidFile)
    # The launcher is cmd.exe -> java.exe; stop the whole tree.
    & taskkill.exe /PID $processId /T /F 2>$null | Out-Null
    Remove-Item $pidFile -Force
    Write-Host "Stopped $id"
}
