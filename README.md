# Lab 11 — Monitoring & Observability IoT-платформы (+ промышленные протоколы)

Стенд целиком поднимается в Docker Compose: эмуляторы OPC UA (15 узлов) и Modbus TCP, промышленный шлюз,
флот из 40 MQTT-устройств, Mosquitto, ingest, TimescaleDB, Prometheus, Alertmanager, Grafana и экспортеры.

## Запуск

```powershell
docker compose up -d --build
```

| Что | Адрес |
| --- | --- |
| Grafana (дашборд «Lab 11 — IoT-платформа», анонимный просмотр; admin/admin) | http://127.0.0.1:3000 |
| Prometheus | http://127.0.0.1:9090 |
| Alertmanager | http://127.0.0.1:9093 |
| Журнал уведомлений (alert-sink) | http://127.0.0.1:9099/events |
| Управление флотом устройств | http://127.0.0.1:8080/state, /control?off=N, /control?silent=N, /control?reset=1 |
| MQTT | 127.0.0.1:1883 |
| OPC UA | opc.tcp://127.0.0.1:4840/lab11/ |
| Modbus TCP | 127.0.0.1:5020 (slave id 1..5) |
| TimescaleDB | 127.0.0.1:15432, iot/iot |

Пароли в `docker-compose.yml` (`iot/iot`, `admin/admin`) — учебные значения для локального стенда: все порты
опубликованы только на 127.0.0.1.

## Состав

```
docker-compose.yml
services/            Python-сервисы (один образ lab11-py)
  modbus_sim.py        Modbus TCP эмулятор, 5 PLC
  opcua_sim.py         OPC UA сервер (asyncua), 5 станков x 3 переменные = 15 узлов
  gateway.py           шлюз Modbus/OPC UA -> MQTT, seq + heartbeat, метрики
  device_sim.py        40 MQTT-устройств, фоновый шум, API отключения
  ingest.py            MQTT -> очередь -> TimescaleDB, SLI-метрики, состояние устройств
  mqtt_exporter.py     $SYS брокера + активная проба publish/subscribe
  alert_sink.py        webhook-приёмник Alertmanager с журналом времени
prometheus/
  prometheus.yml
  rules/sli.yml        SLI и error budget (recording rules)
  rules/alerts.yml     5 правил оповещения + MQTTBrokerDown
  tests/               unit-тесты правил (promtool)
alertmanager/alertmanager.yml
grafana/             provisioning + дашборд (4 раздела, 12 панелей)
incidents/run-incident.ps1   проведение инцидента и замер MTTD
incidents/calm-check.ps1     проверка спокойного режима (нет pending/firing, SLI в норме)
incidents/export-series.ps1  выгрузка рядов SLI вокруг инцидента (CSV для графиков отчёта)
incidents/results/           результаты: calm-*.json, broker|db|devices-*.json, *.series.csv
incidents/alert-log/         журнал уведомлений alert-sink (alerts.jsonl)
report/img/                  снимки дашборда
```

## Проверка правил

```powershell
powershell -File prometheus/tests/gen_tests.ps1
docker run --rm -v "${PWD}\prometheus:/etc/prometheus:ro" --entrypoint promtool prom/prometheus:v2.55.1 test rules /etc/prometheus/tests/alerts_test.yml
```

## Инциденты

```powershell
.\incidents\run-incident.ps1 -Name broker  -HoldSeconds 180   # остановка брокера
.\incidents\run-incident.ps1 -Name db      -HoldSeconds 240   # tc netem delay 1000ms на интерфейсе TimescaleDB
.\incidents\run-incident.ps1 -Name devices -HoldSeconds 240   # 30 % устройств: 12 обесточены + 3 «тихие»
```

Скрипт проверяет, что перед инцидентом нет активных оповещений, вносит сбой, раз в секунду опрашивает
Prometheus, Alertmanager и alert-sink, затем восстанавливает систему и ждёт снятия оповещений.
MTTD = момент, когда оповещение впервые видно в состоянии firing, минус момент внесения сбоя (часы хоста).

```powershell
.\incidents\calm-check.ps1 -From 2026-12-04T14:10:00Z -To 2026-12-04T14:50:00Z   # спокойный режим: ложных срабатываний нет
.\incidents\export-series.ps1 -Result .\incidents\results\broker-20261204-145440.json
```

Снимок дашборда (нужен профиль `render`: `docker compose --profile render up -d renderer`):

```powershell
$h = @{ Authorization = 'Basic ' + [Convert]::ToBase64String([Text.Encoding]::ASCII.GetBytes('admin:admin')) }
Invoke-WebRequest "http://127.0.0.1:3000/render/d/lab11-iot/x?orgId=1&from=now-30m&to=now&width=1800&height=1500&kiosk=true&theme=light&tz=UTC" -Headers $h -OutFile report\img\dashboard.png
```
