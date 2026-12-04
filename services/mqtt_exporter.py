"""mqtt-exporter: Mosquitto broker metrics ($SYS/#) + an active publish/subscribe probe.

mqtt_broker_up             1 if connected AND the last probe made a full round trip within 6 s
mqtt_probe_rtt_seconds     round-trip time of the last probe message (QoS 1)
mosquitto_*                values from $SYS (only while connected: stale values are not exported)
"""
import json
import logging
import os
import threading
import time

import paho.mqtt.client as mqtt
from prometheus_client import Counter, Histogram, REGISTRY, start_http_server
from prometheus_client.core import CounterMetricFamily, GaugeMetricFamily

HOST = os.getenv("MQTT_HOST", "mosquitto")
PORT = int(os.getenv("MQTT_PORT", "1883"))
PROBE_EVERY = float(os.getenv("PROBE_EVERY", "2"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s mqtt-exporter %(levelname)s %(message)s")
log = logging.getLogger("mqtt-exporter")

COUNTERS = {
    "$SYS/broker/messages/received": ("mosquitto_messages_received", "All MQTT packets received"),
    "$SYS/broker/messages/sent": ("mosquitto_messages_sent", "All MQTT packets sent"),
    "$SYS/broker/publish/messages/received": ("mosquitto_publish_messages_received", "PUBLISH messages received"),
    "$SYS/broker/publish/messages/sent": ("mosquitto_publish_messages_sent", "PUBLISH messages sent"),
    "$SYS/broker/publish/messages/dropped": ("mosquitto_publish_messages_dropped", "PUBLISH messages dropped"),
    "$SYS/broker/bytes/received": ("mosquitto_bytes_received", "Bytes received"),
    "$SYS/broker/bytes/sent": ("mosquitto_bytes_sent", "Bytes sent"),
}
GAUGES = {
    "$SYS/broker/clients/connected": ("mosquitto_clients_connected", "Connected clients"),
    "$SYS/broker/clients/total": ("mosquitto_clients_total", "Known clients (connected + persistent)"),
    "$SYS/broker/subscriptions/count": ("mosquitto_subscriptions", "Active subscriptions"),
    "$SYS/broker/store/messages/count": ("mosquitto_store_messages", "Messages held in the store"),
    "$SYS/broker/heap/current": ("mosquitto_heap_bytes", "Heap in use"),
    "$SYS/broker/load/messages/received/1min": ("mosquitto_load_messages_received_1min", "Moving avg msgs received per minute"),
}

state = {"connected": False, "values": {}, "uptime": None, "last_probe_ok": 0.0, "rtt": None}
lock = threading.Lock()
PROBE_FAIL = Counter("mqtt_probe_failures_total", "Probe messages not returned within 5 s")
PROBE_RTT = Histogram("mqtt_probe_rtt_hist_seconds", "Probe round-trip time",
                      buckets=[0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5])
pending = {}


class Collector:
    def collect(self):
        now = time.monotonic()
        with lock:
            connected = state["connected"]
            up = 1 if connected and now - state["last_probe_ok"] < 6 else 0
            vals = dict(state["values"]) if connected else {}
            rtt = state["rtt"] if up else None
            uptime = state["uptime"] if connected else None
        g = GaugeMetricFamily("mqtt_broker_up", "1 if the broker accepts connections and routes a probe message")
        g.add_metric([], up)
        yield g
        if rtt is not None:
            r = GaugeMetricFamily("mqtt_probe_rtt_seconds", "Round-trip time of the last probe message")
            r.add_metric([], rtt)
            yield r
        if uptime is not None:
            u = GaugeMetricFamily("mosquitto_uptime_seconds", "Broker uptime")
            u.add_metric([], uptime)
            yield u
        for topic, (name, doc) in COUNTERS.items():
            if topic in vals:
                c = CounterMetricFamily(name, doc)
                c.add_metric([], vals[topic])
                yield c
        for topic, (name, doc) in GAUGES.items():
            if topic in vals:
                gg = GaugeMetricFamily(name, doc)
                gg.add_metric([], vals[topic])
                yield gg


def on_connect(client, userdata, flags, rc, props=None):
    log.info("connected rc=%s", rc)
    client.subscribe([("$SYS/#", 0), ("lab11/probe", 1)])
    with lock:
        state["connected"] = True


def on_disconnect(client, userdata, flags, rc, props=None):
    log.warning("disconnected rc=%s", rc)
    with lock:
        state["connected"] = False
        state["values"].clear()


def on_message(client, userdata, msg):
    now = time.monotonic()
    if msg.topic == "lab11/probe":
        try:
            pid = json.loads(msg.payload)["id"]
        except Exception:  # noqa: BLE001
            return
        sent = pending.pop(pid, None)
        if sent is not None:
            rtt = now - sent
            PROBE_RTT.observe(rtt)
            with lock:
                state["rtt"] = rtt
                state["last_probe_ok"] = now
        return
    payload = msg.payload.decode(errors="ignore").strip()
    if msg.topic == "$SYS/broker/uptime":
        try:
            with lock:
                state["uptime"] = float(payload.split()[0])
        except ValueError:
            pass
        return
    if msg.topic in COUNTERS or msg.topic in GAUGES:
        try:
            with lock:
                state["values"][msg.topic] = float(payload)
        except ValueError:
            pass


def prober(client):
    n = 0
    while True:
        time.sleep(PROBE_EVERY)
        now = time.monotonic()
        for pid, sent in list(pending.items()):
            if now - sent > 5:
                pending.pop(pid, None)
                PROBE_FAIL.inc()
        if client.is_connected():
            n += 1
            pending[n] = now
            client.publish("lab11/probe", json.dumps({"id": n, "t": now}), qos=1)


def main():
    REGISTRY.register(Collector())
    start_http_server(9234)
    c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="mqtt-exporter")
    c.reconnect_delay_set(1, 5)
    c.on_connect, c.on_disconnect, c.on_message = on_connect, on_disconnect, on_message
    c.connect_async(HOST, PORT, keepalive=10)
    threading.Thread(target=prober, args=(c,), daemon=True).start()
    c.loop_forever(retry_first_connection=True)


if __name__ == "__main__":
    main()
