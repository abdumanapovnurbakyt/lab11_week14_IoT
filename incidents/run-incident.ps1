<#
Runs one incident against the Lab 11 stack and measures detection.
  -Name broker   docker stop mosquitto                                  (expected: MQTTBrokerDown, DeliveryDrop; DevicesOffline inhibited)
  -Name db       tc netem delay on the TimescaleDB container interface  (expected: E2ELatencyP99High, IngestLagHigh)
  -Name devices  15 of 50 devices (30 %): 12 powered off + 3 silent      (expected: DevicesOffline)
All timestamps are taken on the host clock (the Docker VM wall clock is stepped by the time sync).
MTTD = first time the alert is seen in state firing in Prometheus - T0 (injection); notification = first
time the webhook receiver (alert-sink) holds a firing notification for it.
#>
param(
    [Parameter(Mandatory)] [ValidateSet('broker', 'db', 'devices')] [string]$Name,
    [int]$HoldSeconds = 240,
    [int]$ResolveTimeoutSeconds = 600,
    [string]$NetemDelay = '1000ms'
)
$ErrorActionPreference = 'Stop'
$prom = 'http://127.0.0.1:9090'
$am = 'http://127.0.0.1:9093'
$sink = 'http://127.0.0.1:9099'
$fleet = 'http://127.0.0.1:8080'
$expected = @{
    broker  = @('MQTTBrokerDown', 'DeliveryDrop')
    db      = @('E2ELatencyP99High', 'IngestLagHigh')
    devices = @('DevicesOffline')
}[$Name]

function Now { [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds() / 1000.0 }
function Iso([double]$t) { [DateTimeOffset]::FromUnixTimeMilliseconds([long]($t * 1000)).UtcDateTime.ToString('yyyy-MM-ddTHH:mm:ss.fffZ') }
function Log([string]$m) { Write-Host ("[{0}] {1}" -f ([DateTimeOffset]::UtcNow.ToString('HH:mm:ss')), $m) }
# Windows PowerShell 5.1 decodes JSON responses without a charset as ISO-8859-1; restore the UTF-8 text
function FixText([string]$s) { if (-not $s) { return $s }; [Text.Encoding]::UTF8.GetString([Text.Encoding]::GetEncoding('ISO-8859-1').GetBytes($s)) }

function Inject {
    switch ($Name) {
        'broker' { docker stop lab11-mosquitto-1 | Out-Null }
        'db' { docker run --rm --net container:lab11-timescaledb-1 --cap-add NET_ADMIN nicolaka/netshoot:v0.13 tc qdisc add dev eth0 root netem delay $NetemDelay | Out-Null }
        'devices' { Invoke-RestMethod "$fleet/control?off=12&silent=3&seed=11" | Out-Null }
    }
}
function Recover {
    switch ($Name) {
        'broker' { docker start lab11-mosquitto-1 | Out-Null }
        'db' { docker run --rm --net container:lab11-timescaledb-1 --cap-add NET_ADMIN nicolaka/netshoot:v0.13 tc qdisc del dev eth0 root | Out-Null }
        'devices' { Invoke-RestMethod "$fleet/control?reset=1" | Out-Null }
    }
}

$seen = @{}   # alertname -> @{pending; firing; notified; resolved; resolved_notified; inhibited}
function Get-Rec([string]$a) { if (-not $seen.ContainsKey($a)) { $seen[$a] = [ordered]@{ pending = $null; firing = $null; notified = $null; notified_route = $null; resolved = $null; resolved_notified = $null; inhibited = $false; summary = $null } }; $seen[$a] }

$sinkSeen = @{}
function Poll([double]$t0) {
    $t = Now
    $active = @{}
    try {
        foreach ($a in (Invoke-RestMethod "$prom/api/v1/alerts" -TimeoutSec 3).data.alerts) {
            $n = $a.labels.alertname
            $active[$n] = $true
            $r = Get-Rec $n
            if (-not $r.pending) { $r.pending = $t; Log "$n -> $($a.state)" }
            if ($a.state -eq 'firing' -and -not $r.firing) { $r.firing = $t; $r.summary = FixText $a.annotations.summary; Log ("{0} FIRING after {1:N1} s: {2}" -f $n, ($t - $t0), $r.summary) }
        }
    } catch { Log "prometheus poll failed: $_" }
    foreach ($n in @($seen.Keys)) { $r = $seen[$n]; if ($r.firing -and -not $active.ContainsKey($n) -and -not $r.resolved) { $r.resolved = $t; Log "$n resolved in Prometheus" } }
    try {
        foreach ($a in (Invoke-RestMethod "$am/api/v2/alerts?inhibited=true&active=true" -TimeoutSec 3)) {
            if ($a.status.inhibitedBy.Count -gt 0) { $r = Get-Rec $a.labels.alertname; if (-not $r.inhibited) { $r.inhibited = $true; Log "$($a.labels.alertname) inhibited by Alertmanager" } }
        }
    } catch { }
    try {
        foreach ($e in (Invoke-RestMethod "$sink/events?since=0" -TimeoutSec 3)) {
            $key = "$($e.alertname)|$($e.status)|$($e.received_at)"
            if ($sinkSeen.ContainsKey($key)) { continue }
            $sinkSeen[$key] = $true
            if ($e.received_at -lt $script:sinkSince) { continue }
            $r = Get-Rec $e.alertname
            if ($e.status -eq 'firing' -and -not $r.notified) { $r.notified = $t; $r.notified_route = $e.route; Log ("{0} NOTIFIED ({1}) after {2:N1} s" -f $e.alertname, $e.route, ($t - $t0)) }
            if ($e.status -eq 'resolved' -and $r.notified -and -not $r.resolved_notified) { $r.resolved_notified = $t; Log "$($e.alertname) resolved notification" }
        }
    } catch { Log "sink poll failed: $_" }
}

# --- preflight: system must be calm
$pre = (Invoke-RestMethod "$prom/api/v1/alerts").data.alerts
if ($pre.Count -gt 0) { throw "Not calm: active alerts: $($pre.labels.alertname -join ', ')" }
# sink events received before the incident are ignored (sink timestamps are VM wall clock; 5 s margin)
$script:sinkSince = [double](Invoke-RestMethod "$prom/api/v1/query?query=time()").data.result[0] - 5
foreach ($e in (Invoke-RestMethod "$sink/events?since=0")) { $sinkSeen["$($e.alertname)|$($e.status)|$($e.received_at)"] = $true }

Log "incident '$Name': injecting (hold $HoldSeconds s)"
$t0 = Now
Inject
$tInjected = Now
Log ("injected (command took {0:N1} s)" -f ($tInjected - $t0))
while ((Now) - $t0 -lt $HoldSeconds) { Poll $t0; Start-Sleep -Milliseconds 1000 }

Log 'recovering'
$tRec = Now
Recover
while ((Now) - $tRec -lt $ResolveTimeoutSeconds) {
    Poll $t0
    $open = @($seen.Values | Where-Object { $_.firing -and (-not $_.resolved -or ($_.notified -and -not $_.resolved_notified)) })
    $pending = @((Invoke-RestMethod "$prom/api/v1/alerts").data.alerts)
    if ($open.Count -eq 0 -and $pending.Count -eq 0 -and (Now) - $tRec -gt 30) { break }
    Start-Sleep -Milliseconds 1000
}
$tEnd = Now

$alerts = [ordered]@{}
foreach ($n in ($seen.Keys | Sort-Object)) {
    $r = $seen[$n]
    $alerts[$n] = [ordered]@{
        expected          = $expected -contains $n
        summary           = $r.summary
        pending_after_s   = if ($r.pending) { [math]::Round($r.pending - $t0, 1) } else { $null }
        mttd_firing_s     = if ($r.firing) { [math]::Round($r.firing - $t0, 1) } else { $null }
        notified_after_s  = if ($r.notified) { [math]::Round($r.notified - $t0, 1) } else { $null }
        notified_route    = $r.notified_route
        inhibited         = $r.inhibited
        resolved_after_recovery_s = if ($r.resolved) { [math]::Round($r.resolved - $tRec, 1) } else { $null }
        resolved_notified_after_recovery_s = if ($r.resolved_notified) { [math]::Round($r.resolved_notified - $tRec, 1) } else { $null }
    }
}
$missing = @($expected | Where-Object { -not ($seen.ContainsKey($_) -and $seen[$_].firing) })
$result = [ordered]@{
    incident   = $Name
    t0         = Iso $t0
    recovered  = Iso $tRec
    ended      = Iso $tEnd
    hold_s     = $HoldSeconds
    expected   = $expected
    detected   = ($missing.Count -eq 0)
    missing    = $missing
    alerts     = $alerts
}
$dir = Join-Path $PSScriptRoot 'results'
New-Item -ItemType Directory -Force $dir | Out-Null
$file = Join-Path $dir ("{0}-{1}.json" -f $Name, [DateTimeOffset]::UtcNow.ToString('yyyyMMdd-HHmmss'))
$json = $result | ConvertTo-Json -Depth 6
[IO.File]::WriteAllText($file, $json, (New-Object Text.UTF8Encoding $false))
Log "result -> $file"
$json
