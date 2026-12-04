<#
Calm-mode check: no alert may fire or even go pending, and SLIs must stay within SLO.
  .\incidents\calm-check.ps1 -From 2026-12-04T14:10:00Z [-To ...]
The first minutes after a Prometheus TSDB start are skipped by -From (rate windows are only partly filled).
#>
param([Parameter(Mandatory)] [string]$From, [string]$To)
$ErrorActionPreference = 'Stop'
$prom = 'http://127.0.0.1:9090'
$sink = 'http://127.0.0.1:9099'
$start = [DateTimeOffset]::Parse($From).ToUnixTimeSeconds()
$end = if ($To) { [DateTimeOffset]::Parse($To).ToUnixTimeSeconds() } else { [DateTimeOffset]::UtcNow.ToUnixTimeSeconds() }
$win = "{0}s" -f ($end - $start)

function Instant([string]$q) {
    $r = Invoke-RestMethod ("$prom/api/v1/query?query=" + [uri]::EscapeDataString($q) + "&time=$end")
    @($r.data.result)
}
function Scalar([string]$q) { $r = Instant $q; if ($r.Count -eq 0) { $null } else { [double]$r[0].value[1] } }
function Series([string]$q) {
    $r = Invoke-RestMethod ("$prom/api/v1/query_range?query=" + [uri]::EscapeDataString($q) + "&start=$start&end=$end&step=5")
    @($r.data.result[0].values | ForEach-Object { [double]$_[1] } | Where-Object { -not [double]::IsNaN($_) })
}
function Stats([string]$q) {
    $v = Series $q
    if ($v.Count -eq 0) { return $null }
    $m = $v | Measure-Object -Minimum -Maximum -Average
    [ordered]@{ min = [math]::Round($m.Minimum, 5); avg = [math]::Round($m.Average, 5); max = [math]::Round($m.Maximum, 5); samples = $m.Count }
}

$alerts = Instant "count by (alertname, alertstate) (count_over_time(ALERTS[$win]))"
$events = @(Invoke-RestMethod "$sink/events?since=0") | Where-Object { $_.received_at -ge $start -and $_.received_at -le $end + 5 }
$received = Scalar "sum_over_time(sli:delivery:received_rate1m[$win])"
$produced = Scalar "sum_over_time(sli:delivery:produced_rate1m[$win])"

$result = [ordered]@{
    from                 = ([DateTimeOffset]::FromUnixTimeSeconds($start)).UtcDateTime.ToString('yyyy-MM-ddTHH:mm:ssZ')
    to                   = ([DateTimeOffset]::FromUnixTimeSeconds($end)).UtcDateTime.ToString('yyyy-MM-ddTHH:mm:ssZ')
    duration_min         = [math]::Round(($end - $start) / 60, 1)
    alerts_pending_or_firing = @($alerts | ForEach-Object { "$($_.metric.alertname)/$($_.metric.alertstate)" })
    notifications        = @($events).Count
    delivery_ratio       = if ($produced) { [math]::Round($received / $produced, 5) } else { $null }
    delivery_rate5m      = Stats 'sli:delivery:ratio_rate5m'
    delivery_rate1m      = Stats 'sli:delivery:ratio_rate1m'
    delivery_inband_5m   = Stats 'sli:delivery_inband:ratio_rate5m'
    e2e_p50_s            = Stats 'sli:e2e_latency:p50_1m'
    e2e_p99_s            = Stats 'sli:e2e_latency:p99_1m'
    e2e_good_ratio_5m    = Stats 'sli:e2e_latency:good_ratio_rate5m'
    online_ratio         = Stats 'sli:online:ratio'
    lag_s                = Stats 'sli:lag:seconds'
    broker_probe_rtt_ms  = Stats '1000 * max(mqtt_probe_rtt_seconds)'
    db_tx_p99_s          = Stats 'histogram_quantile(0.99, sum by (le) (rate(ingest_db_write_seconds_bucket[1m])))'
    messages_produced    = [math]::Round((Scalar "sum(increase(edge_messages_produced_total[$win]))"), 0)
    messages_written     = [math]::Round((Scalar "sum(increase(ingest_messages_written_total[$win]))"), 0)
    radio_loss_injected  = [math]::Round((Scalar "sum(increase(edge_simulated_radio_loss_total[$win]))"), 0)
    lost_by_seq          = [math]::Round((Scalar "sum(increase(iot_messages_lost_total[$win]))"), 0)
    reboots_injected     = [math]::Round((Scalar "sum(increase(edge_simulated_reboots_total[$win]))"), 0)
    reboots_seen_by_boot_id = [math]::Round((Scalar "sum(increase(iot_device_boots_total[$win]))"), 0)
    max_devices_not_online = Scalar "max_over_time((count(iot_device_up) - sum(iot_device_up))[$($win):5s])"
    budget_remaining     = [ordered]@{
        delivery = Scalar 'slo:delivery:error_budget_remaining'
        latency  = Scalar 'slo:e2e_latency:error_budget_remaining'
        online   = Scalar 'slo:online:error_budget_remaining'
        lag      = Scalar 'slo:lag:error_budget_remaining'
    }
}
$dir = Join-Path $PSScriptRoot 'results'
New-Item -ItemType Directory -Force $dir | Out-Null
$file = Join-Path $dir ("calm-{0}.json" -f [DateTimeOffset]::UtcNow.ToString('yyyyMMdd-HHmmss'))
$json = $result | ConvertTo-Json -Depth 5
[IO.File]::WriteAllText($file, $json, (New-Object Text.UTF8Encoding $false))
$json
