# Generates alerts_test.yml (promtool unit tests for the alerting rules).
# Run:  powershell -File prometheus/tests/gen_tests.ps1
#       docker run --rm -v ${PWD}/prometheus:/etc/prometheus:ro --entrypoint promtool prom/prometheus:v2.55.1 test rules /etc/prometheus/tests/alerts_test.yml
$ErrorActionPreference = 'Stop'
$sb = New-Object System.Text.StringBuilder
function L([string]$s) { [void]$sb.AppendLine($s) }

function Devices([int]$down, [string]$downPattern, [string]$single) {
    # 50 devices; the first $down devices follow $downPattern, d01 may follow $single
    for ($i = 1; $i -le 50; $i++) {
        $name = 'd{0:D2}' -f $i
        $v = '1x60'
        if ($i -le $down) { $v = $downPattern }
        if ($i -eq 1 -and $single) { $v = $single }
        L "      - series: 'iot_device_up{device=`"$name`",source=`"fleet`"}'"
        L "        values: '$v'"
    }
}

L 'rule_files:'
L '  - ../rules/sli.yml'
L '  - ../rules/alerts.yml'
L 'evaluation_interval: 5s'
L 'tests:'

# ---------------------------------------------------------------- DevicesOffline
L '  # DevicesOffline, noise: one device reboots for 40 s -> no alert (1 of 50 offline = 98 %, not < 98 %)'
L '  - interval: 5s'
L '    input_series:'
Devices 0 '' '1x12 0x7 1x40'
L '    promql_expr_test:'
L '      - expr: ALERTS{alertname="DevicesOffline"}'
L '        eval_time: 2m'
L '        exp_samples: []'
L '      - expr: ALERTS{alertname="DevicesOffline"}'
L '        eval_time: 4m'
L '        exp_samples: []'

L '  # DevicesOffline, incident: 15 of 50 devices (30 %) go offline at 65 s -> pending, firing after for: 1m'
L '  - interval: 5s'
L '    input_series:'
Devices 15 '1x12 0x48' ''
L '    promql_expr_test:'
L '      - expr: ALERTS{alertname="DevicesOffline"}'
L '        eval_time: 1m50s'
L '        exp_samples:'
L '          - labels: ''ALERTS{alertname="DevicesOffline",alertstate="pending",severity="critical",slo="online"}'''
L '            value: 1'
L '      - expr: ALERTS{alertname="DevicesOffline"}'
L '        eval_time: 2m15s'
L '        exp_samples:'
L '          - labels: ''ALERTS{alertname="DevicesOffline",alertstate="firing",severity="critical",slo="online"}'''
L '            value: 1'

# ---------------------------------------------------------------- DeliveryDrop
$prod = "      - series: 'edge_messages_produced_total{source=`"fleet`"}'`r`n        values: '0+250x240'"
L '  # DeliveryDrop, noise: 0.05 % radio loss all the time -> no alert'
L '  - interval: 5s'
L '    input_series:'
L $prod
L "      - series: 'ingest_messages_received_total{source=`"fleet`"}'"
L "        values: '0+249.875x240'"
L '    promql_expr_test:'
L '      - expr: ALERTS{alertname="DeliveryDrop"}'
L '        eval_time: 15m'
L '        exp_samples: []'

L '  # DeliveryDrop, blip: nothing delivered for 20 s (broker restart) -> 5m window loses 6.7 % < 7.2 % -> no alert'
L '  - interval: 5s'
L '    input_series:'
L $prod
L "      - series: 'ingest_messages_received_total{source=`"fleet`"}'"
L "        values: '0+250x120 30000x3 30250+250x100'"
L '    promql_expr_test:'
L '      - expr: ALERTS{alertname="DeliveryDrop"}'
L '        eval_time: 11m'
L '        exp_samples: []'
L '      - expr: ALERTS{alertname="DeliveryDrop"}'
L '        eval_time: 12m'
L '        exp_samples: []'

L '  # DeliveryDrop, incident: broker down 3 min from t=10m -> pending at ~10m22s, firing ~1 min later'
L '  - interval: 5s'
L '    input_series:'
L $prod
L "      - series: 'ingest_messages_received_total{source=`"fleet`"}'"
L "        values: '0+250x120 30000x35 30250+250x80'"
L '    promql_expr_test:'
L '      - expr: ALERTS{alertname="DeliveryDrop"}'
L '        eval_time: 11m05s'
L '        exp_samples:'
L '          - labels: ''ALERTS{alertname="DeliveryDrop",alertstate="pending",severity="critical",slo="delivery"}'''
L '            value: 1'
L '      - expr: ALERTS{alertname="DeliveryDrop"}'
L '        eval_time: 11m40s'
L '        exp_samples:'
L '          - labels: ''ALERTS{alertname="DeliveryDrop",alertstate="firing",severity="critical",slo="delivery"}'''
L '            value: 1'

# ---------------------------------------------------------------- E2ELatencyP99High
function Hist([string]$fast, [string]$slow) {
    foreach ($le in '0.25', '1.0', '2.0') {
        L "      - series: 'iot_e2e_latency_seconds_bucket{le=`"$le`"}'"
        L "        values: '$fast'"
    }
    foreach ($le in '5.0', '+Inf') {
        L "      - series: 'iot_e2e_latency_seconds_bucket{le=`"$le`"}'"
        L "        values: '$slow'"
    }
    L "      - series: 'iot_e2e_latency_seconds_count'"
    L "        values: '$slow'"
}
L '  # E2ELatencyP99High, noise: 30 s DB stall (all messages 2-5 s) -> 10 % slow on 5m window < 14.4 % -> no alert'
L '  - interval: 5s'
L '    input_series:'
Hist '0+250x60 15000x5 15250+250x114' '0+250x180'
L '    promql_expr_test:'
L '      - expr: ALERTS{alertname="E2ELatencyP99High"}'
L '        eval_time: 6m'
L '        exp_samples: []'
L '      - expr: ALERTS{alertname="E2ELatencyP99High"}'
L '        eval_time: 7m'
L '        exp_samples: []'

L '  # E2ELatencyP99High, incident: from t=5m every message takes 2-5 s -> pending ~5m45s, firing ~6m45s'
L '  - interval: 5s'
L '    input_series:'
Hist '0+250x60 15000x120' '0+250x180'
L '    promql_expr_test:'
L '      - expr: ALERTS{alertname="E2ELatencyP99High"}'
L '        eval_time: 6m'
L '        exp_samples:'
L '          - labels: ''ALERTS{alertname="E2ELatencyP99High",alertstate="pending",severity="warning",slo="latency"}'''
L '            value: 1'
L '      - expr: ALERTS{alertname="E2ELatencyP99High"}'
L '        eval_time: 7m'
L '        exp_samples:'
L '          - labels: ''ALERTS{alertname="E2ELatencyP99High",alertstate="firing",severity="warning",slo="latency"}'''
L '            value: 1'

# ---------------------------------------------------------------- IngestLagHigh
L '  # IngestLagHigh, noise: lag jumps to 15 s for 40 s (checkpoint) -> shorter than for: 1m -> no alert'
L '  - interval: 5s'
L '    input_series:'
L "      - series: 'ingest_lag_seconds{instance=`"ingest:8000`",job=`"ingest`"}'"
L "        values: '0.2x60 15x7 0.2x60'"
L '    promql_expr_test:'
L '      - expr: ALERTS{alertname="IngestLagHigh"}'
L '        eval_time: 6m'
L '        exp_samples: []'

L '  # IngestLagHigh, incident: from t=5m lag grows by 0.4 s every second -> > 10 s at 5m35s, firing at 6m35s'
L '  - interval: 5s'
L '    input_series:'
L "      - series: 'ingest_lag_seconds{instance=`"ingest:8000`",job=`"ingest`"}'"
L "        values: '0.2x60 0+2x60'"
L '    promql_expr_test:'
L '      - expr: ALERTS{alertname="IngestLagHigh"}'
L '        eval_time: 6m'
L '        exp_samples:'
L '          - labels: ''ALERTS{alertname="IngestLagHigh",alertstate="pending",severity="warning",slo="lag"}'''
L '            value: 1'
L '      - expr: ALERTS{alertname="IngestLagHigh"}'
L '        eval_time: 7m'
L '        exp_samples:'
L '          - labels: ''ALERTS{alertname="IngestLagHigh",alertstate="firing",severity="warning",slo="lag"}'''
L '            value: 1'

# ---------------------------------------------------------------- DiskFillingUp
$disk = 'device="/dev/sde",fstype="ext4",instance="node-exporter:9100",job="node",mountpoint="/var/lib"'
L '  # DiskFillingUp, noise: only 10 % free but stable (no trend) -> no alert'
L '  - interval: 1m'
L '    input_series:'
L "      - series: 'node_filesystem_size_bytes{$disk}'"
L "        values: '100000000000x300'"
L "      - series: 'node_filesystem_avail_bytes{$disk}'"
L "        values: '10000000000x300'"
L '    promql_expr_test:'
L '      - expr: ALERTS{alertname="DiskFillingUp"}'
L '        eval_time: 4h'
L '        exp_samples: []'

L '  # DiskFillingUp, incident: 50 MB/min growth from 20 % free -> < 15 % at 100 min, firing at 115 min'
L '  - interval: 1m'
L '    input_series:'
L "      - series: 'node_filesystem_size_bytes{$disk}'"
L "        values: '100000000000x300'"
L "      - series: 'node_filesystem_avail_bytes{$disk}'"
L "        values: '20000000000-50000000x300'"
L '    promql_expr_test:'
L '      - expr: ALERTS{alertname="DiskFillingUp"}'
L '        eval_time: 110m'
L '        exp_samples:'
L "          - labels: 'ALERTS{alertname=`"DiskFillingUp`",alertstate=`"pending`",severity=`"warning`",$disk}'"
L '            value: 1'
L '      - expr: ALERTS{alertname="DiskFillingUp"}'
L '        eval_time: 2h'
L '        exp_samples:'
L "          - labels: 'ALERTS{alertname=`"DiskFillingUp`",alertstate=`"firing`",severity=`"warning`",$disk}'"
L '            value: 1'

# ---------------------------------------------------------------- MQTTBrokerDown
L '  # MQTTBrokerDown: probe fails from 65 s -> pending, firing after for: 20s'
L '  - interval: 5s'
L '    input_series:'
L "      - series: 'mqtt_broker_up{instance=`"mqtt-exporter:9234`",job=`"mosquitto`"}'"
L "        values: '1x12 0x12 1x12'"
L "      - series: 'up{instance=`"mqtt-exporter:9234`",job=`"mosquitto`"}'"
L "        values: '1x36'"
L '    promql_expr_test:'
L '      - expr: ALERTS{alertname="MQTTBrokerDown"}'
L '        eval_time: 75s'
L '        exp_samples:'
L '          - labels: ''ALERTS{alertname="MQTTBrokerDown",alertstate="pending",instance="mqtt-exporter:9234",job="mosquitto",severity="critical"}'''
L '            value: 1'
L '      - expr: ALERTS{alertname="MQTTBrokerDown"}'
L '        eval_time: 100s'
L '        exp_samples:'
L '          - labels: ''ALERTS{alertname="MQTTBrokerDown",alertstate="firing",instance="mqtt-exporter:9234",job="mosquitto",severity="critical"}'''
L '            value: 1'

$out = Join-Path $PSScriptRoot 'alerts_test.yml'
[IO.File]::WriteAllText($out, $sb.ToString(), (New-Object Text.UTF8Encoding $false))
"written $out"
