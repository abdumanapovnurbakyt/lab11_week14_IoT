"""Fleet of MQTT-native field devices (dev-001..dev-040) with an HTTP control API.

Each device has its own MQTT session, publishes telemetry every INTERVAL s with a monotonic `seq`
(restarts at 1 after a reboot, `boot` changes) and a heartbeat every HB_INTERVAL s carrying the last seq.

Background noise (NOISE=1) makes the calm mode realistic:
  * radio loss: a produced message is not delivered with probability NOISE_LOSS_P;
  * random reboots: on average one device of the fleet reboots every NOISE_REBOOT_EVERY_S, 20-40 s offline.

Control API (port 8080):
  GET /control?off=15        power off 15 random devices (no telemetry, no heartbeat)
  GET /control?silent=3      3 devices keep heartbeats but stop telemetry ("silent" devices)
  GET /control?reset=1       everything back on
  GET /state                 current modes
Metrics on :8000/metrics.
"""
import json
import logging
import os
import random
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

import paho.mqtt.client as mqtt
from prometheus_client import Counter, Gauge, start_http_server

MQTT_HOST = os.getenv("MQTT_HOST", "mosquitto")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
N = int(os.getenv("DEVICES", "40"))
INTERVAL = float(os.getenv("INTERVAL", "1.0"))
HB_INTERVAL = float(os.getenv("HB_INTERVAL", "5"))
NOISE = os.getenv("NOISE", "1") == "1"
LOSS_P = float(os.getenv("NOISE_LOSS_P", "0.0005"))
REBOOT_EVERY = float(os.getenv("NOISE_REBOOT_EVERY_S", "600"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s device-sim %(levelname)s %(message)s")
log = logging.getLogger("device-sim")

PRODUCED = Counter("edge_messages_produced_total", "Telemetry messages produced at the edge (device-side seq counter)", ["source"])
PUB_FAIL = Counter("edge_publish_failures_total", "Publish calls that failed locally (no broker connection)", ["source"])
RADIO_LOSS = Counter("edge_simulated_radio_loss_total", "Messages dropped on purpose to emulate radio loss", ["source"])
REBOOTS = Counter("edge_simulated_reboots_total", "Random device reboots injected as background noise", ["source"])
MODES = Gauge("fleet_devices", "Fleet devices by simulated mode (ground truth)", ["mode"])


class Device(threading.Thread):
    def __init__(self, dev_id: str, phase: float):
        super().__init__(daemon=True, name=dev_id)
        self.id, self.phase = dev_id, phase
        self.mode = "on"            # on | off | silent (set by control API)
        self.reboot_until = 0.0     # noise reboot in progress
        self.client = None
        self.boot = 0
        self.seq = 0
        self.tick = 0

    # --- MQTT session -------------------------------------------------------
    def power_on(self) -> None:
        self.boot = int(time.time() * 1000)
        self.seq = 0
        c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=self.id)
        c.reconnect_delay_set(1, 5)
        c.connect_async(MQTT_HOST, MQTT_PORT, keepalive=10)
        c.loop_start()
        self.client = c
        # a freshly booted device first joins the network, then starts producing
        deadline = time.monotonic() + 3
        while not c.is_connected() and time.monotonic() < deadline:
            time.sleep(0.05)

    def power_off(self) -> None:
        if self.client is not None:
            try:
                self.client.disconnect()
                self.client.loop_stop()
            except Exception:  # noqa: BLE001
                pass
            self.client = None

    # --- main loop -----------------------------------------------------------
    def effective_mode(self, now: float) -> str:
        if now < self.reboot_until:
            return "off"
        return self.mode

    def run(self) -> None:
        # schedule on the monotonic clock (the VM wall clock is stepped), timestamps on the wall clock
        nxt = time.monotonic() + self.phase
        rnd = random.Random(self.id)
        while True:
            nxt += INTERVAL
            time.sleep(max(0.0, nxt - time.monotonic()))
            now = time.monotonic()
            mode = self.effective_mode(now)
            if mode == "off":
                self.power_off()
                continue
            if self.client is None:
                self.power_on()
                nxt = now = time.monotonic()
            self.tick += 1
            if mode == "on":
                self.send_telemetry(time.time(), rnd)
            if self.tick % int(HB_INTERVAL / INTERVAL) == 0:
                self.send_heartbeat(time.time())
            if NOISE and self.mode == "on" and rnd.random() < INTERVAL / (REBOOT_EVERY * N):
                dur = rnd.uniform(20, 40)
                self.reboot_until = now + dur
                REBOOTS.labels("fleet").inc()
                log.info("noise: %s reboots for %.0f s", self.id, dur)

    def send_telemetry(self, now: float, rnd: random.Random) -> None:
        self.seq += 1
        PRODUCED.labels("fleet").inc()
        if NOISE and rnd.random() < LOSS_P:
            RADIO_LOSS.labels("fleet").inc()
            return
        msg = {"device": self.id, "source": "fleet", "boot": self.boot, "seq": self.seq, "ts": now,
               "interval": INTERVAL,
               "values": {"temperature": round(21 + rnd.gauss(0, 0.5), 2),
                          "humidity": round(45 + rnd.gauss(0, 2), 1),
                          "battery": round(3.6 - (self.tick % 100000) * 1e-6, 4)}}
        if self.client.publish(f"iot/{self.id}/telemetry", json.dumps(msg), qos=0).rc != mqtt.MQTT_ERR_SUCCESS:
            PUB_FAIL.labels("fleet").inc()

    def send_heartbeat(self, now: float) -> None:
        msg = {"device": self.id, "source": "fleet", "boot": self.boot, "seq": self.seq, "ts": now,
               "hb_interval": HB_INTERVAL, "interval": INTERVAL}
        self.client.publish(f"iot/{self.id}/heartbeat", json.dumps(msg), qos=0)


DEVICES = [Device(f"dev-{i:03d}", phase=random.random() * INTERVAL) for i in range(1, N + 1)]


def update_mode_gauge() -> None:
    now = time.monotonic()
    counts = {"on": 0, "off": 0, "silent": 0}
    for d in DEVICES:
        counts[d.effective_mode(now)] += 1
    for k, v in counts.items():
        MODES.labels(k).set(v)


class Control(BaseHTTPRequestHandler):
    def log_message(self, *args):  # quiet
        pass

    def reply(self, obj, code=200):
        body = json.dumps(obj, indent=1).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        u = urlparse(self.path)
        q = {k: v[0] for k, v in parse_qs(u.query).items()}
        if u.path == "/state":
            now = time.monotonic()
            return self.reply({d.id: d.effective_mode(now) for d in DEVICES})
        if u.path != "/control":
            return self.reply({"error": "use /control or /state"}, 404)
        changed = {}
        if q.get("reset"):
            for d in DEVICES:
                d.mode = "on"
            changed["reset"] = True
        on = [d for d in DEVICES if d.mode == "on"]
        rnd = random.Random(int(q.get("seed", "11")))
        for mode in ("off", "silent"):
            if mode in q:
                pick = rnd.sample(on, min(int(q[mode]), len(on)))
                for d in pick:
                    d.mode = mode
                    on.remove(d)
                changed[mode] = sorted(d.id for d in pick)
        log.info("control: %s", changed)
        update_mode_gauge()
        self.reply({"changed": changed, "ts": time.time()})


def main() -> None:
    start_http_server(8000)
    PRODUCED.labels("fleet")
    PUB_FAIL.labels("fleet")
    RADIO_LOSS.labels("fleet")
    REBOOTS.labels("fleet")
    for d in DEVICES:
        d.start()
    threading.Thread(target=ThreadingHTTPServer(("0.0.0.0", 8080), Control).serve_forever, daemon=True).start()
    log.info("fleet of %d devices started, noise=%s", N, NOISE)
    while True:
        update_mode_gauge()
        time.sleep(2)


if __name__ == "__main__":
    main()
