param([switch]$NoBuild)
$ErrorActionPreference = 'Stop'
Set-Location (Split-Path -Parent $PSScriptRoot)
if (!$NoBuild) {
    cargo build --bins
    if ($LASTEXITCODE -ne 0) { throw 'cargo build failed' }
}
$runDir = Join-Path (Get-Location) ('demo-data/' + [guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Force -Path $runDir | Out-Null
$nodes = @('one', 'two', 'three')
$urls = @('http://127.0.0.1:8080', 'http://127.0.0.1:8081', 'http://127.0.0.1:8082')
$processes = @{}
$generation = 0
function Start-Node([string]$id) {
    $script:generation++
    $arguments = '--node-id {0} --cluster-config "{1}" --data-dir "{2}"' -f $id, (Join-Path (Get-Location) 'cluster.toml'), (Join-Path $runDir $id)
    $processes[$id] = Start-Process -FilePath './target/debug/broker.exe' -ArgumentList $arguments -WindowStyle Hidden -PassThru -RedirectStandardOutput (Join-Path $runDir "$id-$generation.stdout.log") -RedirectStandardError (Join-Path $runDir "$id-$generation.stderr.log")
}
function Stop-Node([string]$id) {
    if ($processes.ContainsKey($id)) {
        $process = $processes[$id]
        if (!$process.HasExited) { Stop-Process -Id $process.Id; $process.WaitForExit() }
        $processes.Remove($id)
    }
}
function Wait-Leader {
    $deadline = [DateTime]::UtcNow.AddSeconds(15)
    do {
        for ($i = 0; $i -lt 3; $i++) {
            try {
                $status = Invoke-RestMethod -Uri "$($urls[$i])/status" -TimeoutSec 1
                if ($status.role -eq 'leader') { return $i }
            } catch {}
        }
        Start-Sleep -Milliseconds 100
    } while ([DateTime]::UtcNow -lt $deadline)
    throw 'No cluster leader before deadline; inspect broker logs'
}
function Publish-Text([string]$text) {
    & './target/debug/publisher.exe' publish orders --text $text
    if ($LASTEXITCODE -ne 0) { throw 'Publish failed or uncertain' }
}
try {
    foreach ($port in @(8080, 8081, 8082)) {
        $probe = [System.Net.Sockets.TcpListener]::new([System.Net.IPAddress]::Loopback, $port)
        try { $probe.Start() } finally { $probe.Stop() }
    }
    foreach ($id in $nodes) { Start-Node $id }
    $leader = Wait-Leader
    & './target/debug/publisher.exe' create-topic orders
    if ($LASTEXITCODE -ne 0) { throw 'Create topic failed' }
    Publish-Text 'before failover'
    Write-Host "Killing acknowledged leader $($nodes[$leader])"
    Stop-Node $nodes[$leader]
    $null = Wait-Leader
    Publish-Text 'after failover'
    Start-Node $nodes[$leader]
    $consumer = Start-Process -FilePath './target/debug/consumer.exe' -ArgumentList 'orders' -WindowStyle Hidden -PassThru -RedirectStandardOutput (Join-Path $runDir 'events.jsonl') -RedirectStandardError (Join-Path $runDir 'consumer.stderr.log')
    try {
        $deadline = [DateTime]::UtcNow.AddSeconds(15)
        do {
            $leader = Wait-Leader
            $position = Invoke-RestMethod -Uri "$($urls[$leader])/topics/orders/committed-offset" -TimeoutSec 5
            if ($position.next_offset -eq 2) { break }
            Start-Sleep -Milliseconds 100
        } while ([DateTime]::UtcNow -lt $deadline)
        if ($position.next_offset -ne 2) { throw 'Consumer did not commit two flushed events' }
    } finally { if (!$consumer.HasExited) { Stop-Process -Id $consumer.Id; $consumer.WaitForExit() } }
    Get-Content -LiteralPath (Join-Path $runDir 'events.jsonl')
    foreach ($id in $nodes) { Stop-Node $id }
    foreach ($id in $nodes) { Start-Node $id }
    $leader = Wait-Leader
    $position = Invoke-RestMethod -Uri "$($urls[$leader])/topics/orders/committed-offset" -TimeoutSec 5
    $batch = Invoke-RestMethod -Uri "$($urls[$leader])/topics/orders/events?offset=0" -TimeoutSec 5
    if ($position.next_offset -ne 2 -or $batch.events.Count -ne 2) { throw 'Restart lost events or consumer progress' }
    Write-Host "PASS: publish, consume, failover, and restart. Data and logs: $runDir"
} finally {
    foreach ($id in $nodes) { Stop-Node $id }
}
