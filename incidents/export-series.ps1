<#
Exports the SLI series around one incident (for the report charts).
  .\incidents\export-series.ps1 -Result .\incidents\results\broker-20261204-150000.json [-Step 5]
Writes <result>.series.csv with columns: t (s from injection), series, value.
#>
param([Parameter(Mandatory)] [string]$Result, [int]$Step = 5, [int]$Before = 60, [int]$After = 120)
$ErrorActionPreference = 'Stop'
$prom = 'http://127.0.0.1:9090'
$r = [IO.File]::ReadAllText((Resolve-Path $Result), [Text.Encoding]::UTF8) | ConvertFrom-Json
$t0 = [DateTimeOffset]::Parse($r.t0).ToUnixTimeMilliseconds() / 1000.0
$tRec = [DateTimeOffset]::Parse($r.recovered).ToUnixTimeMilliseconds() / 1000.0
$tEnd = [DateTimeOffset]::Parse($r.ended).ToUnixTimeMilliseconds() / 1000.0
$queries = @{
    broker  = [ordered]@{
        broker_up      = 'max(mqtt_broker_up)'
        delivery_1m    = 'sli:delivery:ratio_rate1m'
        delivery_5m    = 'sli:delivery:ratio_rate5m'
        ingest_rate    = 'sum(rate(ingest_messages_received_total[1m]))'
        online         = 'sli:online:ratio'
    }
    db      = [ordered]@{
        lag_s          = 'sli:lag:seconds'
        p99_s          = 'sli:e2e_latency:p99_1m'
        slow_share_5m  = '1 - sli:e2e_latency:good_ratio_rate5m'
        written_rate   = 'sum(rate(ingest_messages_written_total[1m]))'
        queue          = 'sum(ingest_queue_depth)'
    }
    devices = [ordered]@{
        online         = 'sli:online:ratio'
        state_online   = 'sum(iot_devices{state="online"})'
        state_silent   = 'sum(iot_devices{state="silent"})'
        state_offline  = 'sum(iot_devices{state="offline"})'
    }
}[$r.incident]

$start = [math]::Floor($t0 - $Before)
$end = [math]::Ceiling([math]::Max($tRec + $After, $tEnd))
$sb = New-Object Text.StringBuilder
[void]$sb.AppendLine('t,series,value')
foreach ($name in $queries.Keys) {
    $q = $queries[$name]
    $res = Invoke-RestMethod ("$prom/api/v1/query_range?query=" + [uri]::EscapeDataString($q) + "&start=$start&end=$end&step=$Step")
    foreach ($v in $res.data.result[0].values) {
        $val = [double]$v[1]
        if ([double]::IsNaN($val)) { continue }
        [void]$sb.AppendLine(('{0},{1},{2}' -f [math]::Round([double]$v[0] - $t0, 1).ToString([Globalization.CultureInfo]::InvariantCulture), $name, $val.ToString('G6', [Globalization.CultureInfo]::InvariantCulture)))
    }
}
$out = [IO.Path]::ChangeExtension((Resolve-Path $Result).Path, '.series.csv')
[IO.File]::WriteAllText($out, $sb.ToString(), (New-Object Text.UTF8Encoding $false))
"written $out (recovered at t=$([math]::Round($tRec - $t0, 1)) s)"
