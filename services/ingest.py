"""Ingest service: MQTT -> in-memory queue -> batched writes to TimescaleDB, instrumented for SLIs.

SLI-related metrics
  ingest_messages_received_total{source}       messages accepted from the broker (delivered to the platform)
  iot_messages_expected_total{source}          messages the devices say they produced (seq, incl. heartbeat seq)
  iot_messages_lost_total{source}              seq gaps (expected but never received)
  iot_e2e_latency_seconds                      device timestamp -> row committed in TimescaleDB
  ingest_lag_seconds / ingest_queue_depth      age of the oldest not-yet-persisted message / backlog size
  iot_device_up{device}, iot_device_state{device,state}, iot_devices{state}
Device state (per device, evaluated at scrape time)
  online   telemetry seen within 3 telemetry intervals (or within the heartbeat timeout as grace)
  silent   heartbeat is fresh and arrived after telemetry stopped -> device alive but produces no data
  offline  neither telemetry nor heartbeat within 3 heartbeat intervals (15 s)
"""
import collections
import json
import logging
import math
import os
import threading
import time

import paho.mqtt.client as mqtt
import psycopg2
import psycopg2.extras
from prometheus_client import Counter, Gauge, Histogram, REGISTRY, start_http_server
from prometheus_client.core import CounterMetricFamily, GaugeMetricFamily

MQTT_HOST = os.getenv("MQTT_HOST", "mosquitto")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
DB_DSN = os.getenv("DB_DSN", "host=timescaledb dbname=iot user=iot password=iot")
BATCH_MAX = int(os.getenv("BATCH_MAX", "100"))
BATCH_WAIT = float(os.getenv("BATCH_WAIT", "0.2"))
QUEUE_MAX = int(os.getenv("QUEUE_MAX", "200000"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s ingest %(levelname)s %(message)s")
log = logging.getLogger("ingest")

RECEIVED = Counter("ingest_messages_received_total", "Telemetry messages received from MQTT", ["source"])
EXPECTED = Counter("iot_messages_expected_total", "Messages expected according to device seq counters", ["source"])
LOST = Counter("iot_messages_lost_total", "Messages missing according to seq gaps", ["source"])
OOO = Counter("ingest_messages_out_of_order_total", "Late or duplicate messages (seq <= max seen)", ["source"])
HEARTBEATS = Counter("ingest_heartbeats_total", "Heartbeats received", ["source"])
BOOTS = Counter("iot_device_boots_total", "Device (re)boots observed via boot id change", ["source"])
INVALID = Counter("ingest_messages_invalid_total", "Unparseable MQTT payloads")
DROPPED = Counter("ingest_messages_dropped_total", "Messages dropped because the queue was full")
WRITTEN = Counter("ingest_messages_written_total", "Rows committed to TimescaleDB", ["source"])
DB_ERR = Counter("ingest_db_errors_total", "Failed DB transactions (retried)")
E2E = Histogram("iot_e2e_latency_seconds", "End-to-end latency: device timestamp -> committed in DB",
                buckets=[0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 0.75, 1, 1.5, 2, 3, 5, 7.5, 10, 15, 30, 60, 120])
DB_WRITE = Histogram("ingest_db_write_seconds", "Duration of one batch transaction (INSERT telemetry + upsert devices + COMMIT)",
                     buckets=[0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 4, 8, 16])
BATCH = Histogram("ingest_batch_size", "Rows per DB batch", buckets=[1, 5, 10, 25, 50, 100, 200, 500])
MQTT_UP = Gauge("ingest_mqtt_connected", "1 if ingest is connected to the broker")
DB_UP = Gauge("ingest_db_connected", "1 if ingest holds a working DB connection")


class Dev:
    __slots__ = ("id", "source", "boot", "max_seq", "last_tel", "last_hb", "hb_interval", "interval",
                 "expected", "received", "lost")

    def __init__(self, dev_id, source):
        self.id, self.source = dev_id, source
        self.boot = None
        self.max_seq = 0
        self.last_tel = 0.0
        self.last_hb = 0.0
        self.hb_interval = 5.0
        self.interval = 1.0
        self.expected = self.received = self.lost = 0

    def state(self, now):
        tel_age = now - self.last_tel if self.last_tel else math.inf
        hb_age = now - self.last_hb if self.last_hb else math.inf
        hb_timeout = 3 * self.hb_interval
        if tel_age <= max(3 * self.interval, 3.0):
            return "online"
        if hb_age <= hb_timeout and self.last_hb > self.last_tel + self.interval:
            return "silent"
        if tel_age <= hb_timeout:
            return "online"
        return "offline"


devices: dict[str, Dev] = {}
dev_lock = threading.Lock()
new_devices: set[str] = set()

queue = collections.deque()
qcv = threading.Condition()
inflight_oldest = [None]  # receive time of the oldest row in the batch being written


def get_dev(dev_id, source):
    d = devices.get(dev_id)
    if d is None:
        d = devices[dev_id] = Dev(dev_id, source)
        new_devices.add(dev_id)
    return d


def advance_seq(d: Dev, boot, seq, from_heartbeat: bool):
    """Update the device-side expectation from (boot, seq); returns True if seq is new."""
    if d.boot != boot:
        if d.boot is not None:
            BOOTS.labels(d.source).inc()
            d.max_seq = 0                          # after a reboot the device counts from 1
        else:
            d.max_seq = seq - (0 if from_heartbeat else 1)  # first sight since ingest start
        d.boot = boot
    if seq > d.max_seq:
        gap = seq - d.max_seq
        EXPECTED.labels(d.source).inc(gap)
        d.expected += gap
        missing = gap if from_heartbeat else gap - 1
        if missing:
            LOST.labels(d.source).inc(missing)
            d.lost += missing
        d.max_seq = seq
        return True
    return False


def on_message(client, userdata, msg):
    # Wall clock only for timestamps compared with the device clock (e2e latency, DB columns).
    # All intervals inside the service use the monotonic clock: the Docker Desktop VM steps its
    # wall clock back by ~1.5 s every ~30 s, which would corrupt deadlines, ages and lag.
    now = time.time()
    mono = time.monotonic()
    try:
        m = json.loads(msg.payload)
        dev_id, source, boot, seq = m["device"], m.get("source", "unknown"), m["boot"], int(m["seq"])
    except Exception:  # noqa: BLE001
        INVALID.inc()
        return
    kind = msg.topic.rsplit("/", 1)[-1]
    with dev_lock:
        d = get_dev(dev_id, source)
        if kind == "heartbeat":
            HEARTBEATS.labels(source).inc()
            d.last_hb = mono
            d.hb_interval = float(m.get("hb_interval", 5))
            d.interval = float(m.get("interval", d.interval))
            advance_seq(d, boot, seq, from_heartbeat=True)
            return
        if not advance_seq(d, boot, seq, from_heartbeat=False):
            OOO.labels(source).inc()
        d.last_tel = mono
        d.interval = float(m.get("interval", d.interval))
        d.received += 1
    RECEIVED.labels(source).inc()
    # (device ts, device, source, boot, seq, received wall, payload) + monotonic receive time for lag
    row = (float(m.get("ts", now)), dev_id, source, boot, seq, now, json.dumps(m.get("values", {})), mono)
    with qcv:
        if len(queue) >= QUEUE_MAX:
            DROPPED.inc()
            return
        queue.append(row)
        qcv.notify()


def on_connect(client, userdata, flags, rc, props=None):
    log.info("MQTT connected rc=%s, subscribing", rc)
    client.subscribe([("iot/+/telemetry", 0), ("iot/+/heartbeat", 0)])
    MQTT_UP.set(1)


def on_disconnect(client, userdata, flags, rc, props=None):
    log.warning("MQTT disconnected rc=%s", rc)
    MQTT_UP.set(0)


def db_connect():
    conn = psycopg2.connect(DB_DSN, connect_timeout=5)
    conn.autocommit = False
    return conn


def load_registry():
    while True:
        try:
            conn = db_connect()
            with conn.cursor() as cur:
                cur.execute("SELECT device_id, source FROM devices")
                rows = cur.fetchall()
            conn.rollback()
            conn.close()
            with dev_lock:
                for dev_id, source in rows:
                    devices.setdefault(dev_id, Dev(dev_id, source))
            log.info("device registry loaded: %d devices", len(rows))
            return
        except psycopg2.Error as e:
            log.warning("registry load failed (%s), retry", e)
            time.sleep(2)


def writer():
    conn = None
    while True:
        with qcv:
            while not queue:
                qcv.wait(1.0)
        # let the batch fill up a little (monotonic deadline: immune to wall-clock steps)
        deadline = time.monotonic() + BATCH_WAIT
        while len(queue) < BATCH_MAX and time.monotonic() < deadline:
            time.sleep(0.02)
        with qcv:
            batch = [queue.popleft() for _ in range(min(len(queue), BATCH_MAX))]
            inflight_oldest[0] = batch[0][7]
        with dev_lock:
            regs = [(i, devices[i].source) for i in new_devices]
            new_devices.clear()
        last_seen = {}
        for r in batch:
            last_seen[r[1]] = (r[1], r[2], r[0])
        while True:
            try:
                if conn is None or conn.closed:
                    conn = db_connect()
                    DB_UP.set(1)
                t0 = time.perf_counter()
                with conn.cursor() as cur:
                    psycopg2.extras.execute_values(
                        cur,
                        "INSERT INTO telemetry (time, device_id, source, boot, seq, received_at, payload) VALUES %s",
                        [r[:7] for r in batch],
                        template="(to_timestamp(%s), %s, %s, %s, %s, to_timestamp(%s), %s::jsonb)",
                        page_size=len(batch))
                    rows = list(last_seen.values()) + [(i, s, None) for i, s in regs if i not in last_seen]
                    psycopg2.extras.execute_values(
                        cur,
                        "INSERT INTO devices (device_id, source, last_seen) VALUES %s "
                        "ON CONFLICT (device_id) DO UPDATE SET last_seen = COALESCE(EXCLUDED.last_seen, devices.last_seen)",
                        rows, template="(%s, %s, to_timestamp(%s))", page_size=len(rows))
                conn.commit()
                done = time.time()
                DB_WRITE.observe(time.perf_counter() - t0)
                BATCH.observe(len(batch))
                per_src = collections.Counter(r[2] for r in batch)
                for s, n in per_src.items():
                    WRITTEN.labels(s).inc(n)
                for r in batch:
                    E2E.observe(max(0.0, done - r[0]))
                break
            except psycopg2.Error as e:
                DB_ERR.inc()
                DB_UP.set(0)
                log.warning("DB write failed (%s), retry in 1 s", str(e).strip()[:200])
                try:
                    conn.close()
                except Exception:  # noqa: BLE001
                    pass
                conn = None
                time.sleep(1)
        inflight_oldest[0] = None


class StateCollector:
    """Per-device state and lag are computed at scrape time so they are always fresh."""

    def collect(self):
        now = time.monotonic()
        up = GaugeMetricFamily("iot_device_up", "1 if the device delivers telemetry (online)", labels=["device", "source"])
        st = GaugeMetricFamily("iot_device_state", "Current device state (1 for the active state)", labels=["device", "source", "state"])
        agg = GaugeMetricFamily("iot_devices", "Devices by state", labels=["source", "state"])
        tel_age = GaugeMetricFamily("iot_device_telemetry_age_seconds", "Seconds since last telemetry", labels=["device", "source"])
        hb_age = GaugeMetricFamily("iot_device_heartbeat_age_seconds", "Seconds since last heartbeat", labels=["device", "source"])
        exp = CounterMetricFamily("iot_device_messages_expected", "Per-device messages expected by seq", labels=["device", "source"])
        rec = CounterMetricFamily("iot_device_messages_received", "Per-device messages received", labels=["device", "source"])
        lost = CounterMetricFamily("iot_device_messages_lost", "Per-device messages missing by seq", labels=["device", "source"])
        counts = collections.defaultdict(int)
        with dev_lock:
            devs = list(devices.values())
            for d in devs:
                s = d.state(now)
                counts[(d.source, s)] += 1
                up.add_metric([d.id, d.source], 1 if s == "online" else 0)
                for name in ("online", "silent", "offline"):
                    st.add_metric([d.id, d.source, name], 1 if s == name else 0)
                tel_age.add_metric([d.id, d.source], round(now - d.last_tel, 1) if d.last_tel else 1e6)
                hb_age.add_metric([d.id, d.source], round(now - d.last_hb, 1) if d.last_hb else 1e6)
                exp.add_metric([d.id, d.source], d.expected)
                rec.add_metric([d.id, d.source], d.received)
                lost.add_metric([d.id, d.source], d.lost)
        for src in {d.source for d in devs}:
            for name in ("online", "silent", "offline"):
                agg.add_metric([src, name], counts[(src, name)])
        with qcv:
            depth = len(queue)
            oldest = queue[0][7] if queue else None
        if inflight_oldest[0] is not None:
            oldest = inflight_oldest[0] if oldest is None else min(oldest, inflight_oldest[0])
        lag = GaugeMetricFamily("ingest_lag_seconds", "Age of the oldest received but not yet persisted message")
        lag.add_metric([], round(now - oldest, 3) if oldest else 0.0)
        qd = GaugeMetricFamily("ingest_queue_depth", "Messages waiting in the ingest queue (in-flight batch not included)")
        qd.add_metric([], depth)
        yield from (up, st, agg, tel_age, hb_age, exp, rec, lost, lag, qd)


def main():
    # Counters must exist (value 0) before the first message: otherwise the first scraped value is not
    # counted by rate()/increase() and the delivery SLI is underestimated right after a restart.
    for s in os.getenv("KNOWN_SOURCES", "fleet,modbus,opcua").split(","):
        for c in (RECEIVED, EXPECTED, LOST, OOO, HEARTBEATS, BOOTS, WRITTEN):
            c.labels(s)
    REGISTRY.register(StateCollector())
    start_http_server(8000)
    MQTT_UP.set(0)
    DB_UP.set(0)
    load_registry()
    threading.Thread(target=writer, daemon=True, name="writer").start()
    c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="ingest-1")
    c.reconnect_delay_set(1, 5)
    c.on_connect, c.on_disconnect, c.on_message = on_connect, on_disconnect, on_message
    c.connect_async(MQTT_HOST, MQTT_PORT, keepalive=10)
    c.loop_forever(retry_first_connection=True)


if __name__ == "__main__":
    main()
