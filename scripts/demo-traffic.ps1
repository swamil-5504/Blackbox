<#
.SYNOPSIS
    Generates demo traffic against a running cluster so the console has something to show:
    producers writing to "orders" and "payments" at a varying rate, and a consumer group
    "billing" with two members that heartbeat, poll their assigned partitions and commit.

.EXAMPLE
    .\scripts\demo-traffic.ps1                  # two minutes of traffic through broker-1
    .\scripts\demo-traffic.ps1 -Seconds 600 -Port 9093
#>
param(
    [int] $Seconds = 120,
    [string] $BrokerHost = 'localhost',
    [int] $Port = 9092
)
$ErrorActionPreference = 'Stop'

$script:client = $null
function Connect-Broker {
    if ($script:client) { $script:client.Close() }
    $script:client = New-Object System.Net.Sockets.TcpClient($BrokerHost, $Port)
    $stream = $script:client.GetStream()
    $script:writer = New-Object System.IO.StreamWriter($stream)
    $script:writer.AutoFlush = $true
    $script:reader = New-Object System.IO.StreamReader($stream)
}

# Sends one request; returns the parsed response or $null after an error response.
function Invoke-Broker([hashtable] $request) {
    try {
        $script:writer.WriteLine(($request | ConvertTo-Json -Compress -Depth 5))
        $response = $script:reader.ReadLine() | ConvertFrom-Json
    } catch {
        Write-Warning "Connection problem ($($_.Exception.Message)); reconnecting"
        Start-Sleep -Milliseconds 500
        try { Connect-Broker } catch { }
        return $null
    }
    if ($response.status -ne 'OK') { return $null }
    return $response
}

Connect-Broker
Write-Host "Connected to ${BrokerHost}:$Port"

# Topics and group (already-exists errors are fine).
$null = Invoke-Broker @{ command = 'CREATE_TOPIC'; topic = 'orders'; partitions = 3; replicationFactor = 3 }
$null = Invoke-Broker @{ command = 'CREATE_TOPIC'; topic = 'payments'; partitions = 2; replicationFactor = 2 }
$null = Invoke-Broker @{ command = 'CREATE_GROUP'; groupId = 'billing' }
$null = Invoke-Broker @{ command = 'SUBSCRIBE'; groupId = 'billing'; topic = 'orders' }
$consumers = @('billing-1', 'billing-2')
foreach ($c in $consumers) { $null = Invoke-Broker @{ command = 'JOIN_GROUP'; groupId = 'billing'; consumerId = $c } }

$statuses = @('created', 'paid', 'packed', 'shipped', 'delivered')
$deadline = (Get-Date).AddSeconds($Seconds)
$start = Get-Date
$produced = 0
$consumed = 0
$orderId = 1000

while ((Get-Date) -lt $deadline) {
    $tick = Get-Date
    $t = ($tick - $start).TotalSeconds

    # A wave between ~4 and ~34 records per second.
    $rate = [int](19 + 15 * [math]::Sin($t / 9))
    for ($i = 0; $i -lt $rate; $i++) {
        $orderId++
        $customer = "customer-$(Get-Random -Maximum 12)"
        $value = @{ orderId = $orderId; customer = $customer; amount = (Get-Random -Minimum 5 -Maximum 400); status = $statuses[$orderId % 5] } | ConvertTo-Json -Compress
        if (Invoke-Broker @{ command = 'PUBLISH'; topic = 'orders'; key = $customer; value = $value; acks = 'all' }) { $produced++ }
        if ($i % 3 -eq 0) {
            $payment = @{ orderId = $orderId; method = @('card', 'bank', 'wallet')[$i % 3] } | ConvertTo-Json -Compress
            if (Invoke-Broker @{ command = 'PUBLISH'; topic = 'payments'; key = $customer; value = $payment; acks = '1' }) { $produced++ }
        }
    }

    # Each consumer heartbeats, polls its partitions and commits what it read.
    foreach ($c in $consumers) {
        if (-not (Invoke-Broker @{ command = 'HEARTBEAT'; groupId = 'billing'; consumerId = $c })) {
            $null = Invoke-Broker @{ command = 'JOIN_GROUP'; groupId = 'billing'; consumerId = $c }
        }
        $assigned = Invoke-Broker @{ command = 'GET_ASSIGNMENTS'; groupId = 'billing'; consumerId = $c; topic = 'orders' }
        if (-not $assigned) { continue }
        foreach ($p in $assigned.partitions) {
            # Consume a bit slower than we produce so the console shows some lag.
            $batch = Invoke-Broker @{ command = 'FETCH_GROUP'; groupId = 'billing'; consumerId = $c; topic = 'orders'; partition = $p; limit = 6 }
            if ($batch -and $batch.messages.Count -gt 0) {
                $consumed += $batch.messages.Count
                $null = Invoke-Broker @{ command = 'COMMIT_OFFSET'; groupId = 'billing'; consumerId = $c; topic = 'orders'; partition = $p; offset = $batch.nextOffset }
            }
        }
    }

    Write-Host ("{0,5:n0}s  rate {1,2}/s  produced {2,6:n0}  consumed {3,6:n0}" -f $t, $rate, $produced, $consumed)
    $sleep = 1000 - ((Get-Date) - $tick).TotalMilliseconds
    if ($sleep -gt 0) { Start-Sleep -Milliseconds $sleep }
}

foreach ($c in $consumers) { $null = Invoke-Broker @{ command = 'LEAVE_GROUP'; groupId = 'billing'; consumerId = $c } }
$script:client.Close()
Write-Host "Done: produced $produced, consumed $consumed"
