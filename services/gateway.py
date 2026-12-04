"""Industrial gateway: Modbus TCP + OPC UA -> MQTT (JSON), with Prometheus metrics.

Every polled device becomes a logical IoT device:
  modbus unit N  -> plc-0N   (source=modbus)
  OPC UA CNC0N   -> cnc-0N   (source=opcua, 3 nodes per machine)
Telemetry: iot/<device>/telemetry  {device, source, boot, seq, ts, interval, values}
Heartbeat: iot/<device>/heartbeat  {device, source, boot, seq, ts, hb_interval, interval}
seq is the device-side counter of produced messages; the platform compares it with what it received.
"""
import asyncio
import json
import logging
import os
import time

import paho.mqtt.client as mqtt
from asyncua import Client as UaClient, ua
from prometheus_client import Counter, Gauge, Histogram, start_http_server
from pymodbus.client import AsyncModbusTcpClient

MQTT_HOST = os.getenv("MQTT_HOST", "mosquitto")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MODBUS_HOST = os.getenv("MODBUS_HOST", "modbus-sim")
MODBUS_PORT = int(os.getenv("MODBUS_PORT", "502"))
MODBUS_UNITS = int(os.getenv("MODBUS_UNITS", "5"))
OPCUA_URL = os.getenv("OPCUA_URL", "opc.tcp://opcua-sim:4840/lab11/")
OPCUA_NS = "urn:lab11:opcua-sim"
OPCUA_MACHINES = int(os.getenv("OPCUA_MACHINES", "5"))
OPCUA_VARS = ("Temperature", "SpindleSpeed", "Vibration")
INTERVAL = float(os.getenv("POLL_INTERVAL", "1.0"))
HB_INTERVAL = float(os.getenv("HB_INTERVAL", "5"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s gateway %(levelname)s %(message)s")
logging.getLogger("asyncua").setLevel(logging.ERROR)
logging.getLogger("pymodbus").setLevel(logging.CRITICAL)
log = logging.getLogger("gateway")

POLL = Histogram("gateway_poll_seconds", "Duration of one poll cycle of a field protocol", ["protocol"],
                 buckets=[0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5])
POLL_ERR = Counter("gateway_poll_errors_total", "Failed reads from field devices", ["protocol"])
REACHABLE = Gauge("gateway_device_reachable", "1 if the last read of the field device succeeded", ["device", "protocol"])
NODES = Gauge("gateway_opcua_nodes", "OPC UA variable nodes polled")
PRODUCED = Counter("edge_messages_produced_total", "Telemetry messages produced at the edge (device-side seq counter)", ["source"])
PUB_FAIL = Counter("edge_publish_failures_total", "Publish calls that failed locally (no broker connection)", ["source"])
MQTT_UP = Gauge("edge_mqtt_connected", "1 if the edge publisher is connected to the broker", ["source"])

BOOT = int(time.time() * 1000)


class Dev:
    def __init__(self, dev_id: str, source: str):
        self.id, self.source, self.seq, self.last_ok = dev_id, source, 0, 0.0


def make_mqtt() -> mqtt.Client:
    c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="industrial-gateway")
    c.reconnect_delay_set(1, 5)

    def on_connect(client, userdata, flags, rc, props=None):
        log.info("MQTT connected rc=%s", rc)
        for s in ("modbus", "opcua"):
            MQTT_UP.labels(s).set(1)

    def on_disconnect(client, userdata, flags, rc, props=None):
        log.warning("MQTT disconnected rc=%s", rc)
        for s in ("modbus", "opcua"):
            MQTT_UP.labels(s).set(0)

    c.on_connect, c.on_disconnect = on_connect, on_disconnect
    c.connect_async(MQTT_HOST, MQTT_PORT, keepalive=10)
    c.loop_start()
    return c


MQ = None


def publish_telemetry(dev: Dev, values: dict) -> None:
    dev.seq += 1
    dev.last_ok = time.monotonic()
    PRODUCED.labels(dev.source).inc()
    msg = {"device": dev.id, "source": dev.source, "boot": BOOT, "seq": dev.seq, "ts": time.time(),
           "interval": INTERVAL, "values": values}
    if MQ.publish(f"iot/{dev.id}/telemetry", json.dumps(msg), qos=0).rc != mqtt.MQTT_ERR_SUCCESS:
        PUB_FAIL.labels(dev.source).inc()


def publish_heartbeats(devs) -> None:
    now = time.monotonic()
    for d in devs:
        # the gateway vouches for a field device only while it answers polls
        if now - d.last_ok > 3 * HB_INTERVAL:
            continue
        msg = {"device": d.id, "source": d.source, "boot": BOOT, "seq": d.seq, "ts": time.time(),
               "hb_interval": HB_INTERVAL, "interval": INTERVAL}
        MQ.publish(f"iot/{d.id}/heartbeat", json.dumps(msg), qos=0)


async def ticker(interval: float):
    nxt = time.monotonic()
    while True:
        nxt += interval
        yield
        await asyncio.sleep(max(0.0, nxt - time.monotonic()))


async def modbus_loop(devs) -> None:
    client = AsyncModbusTcpClient(MODBUS_HOST, port=MODBUS_PORT, timeout=1, retries=0)
    async for _ in ticker(INTERVAL):
        if not client.connected:
            try:
                await client.connect()
            except Exception as e:  # noqa: BLE001
                log.warning("modbus connect failed: %s", e)
        t0 = time.perf_counter()
        for unit, d in enumerate(devs, start=1):
            try:
                rr = await client.read_holding_registers(0, 5, slave=unit)
                if rr.isError():
                    raise RuntimeError(str(rr))
                r = rr.registers
                REACHABLE.labels(d.id, "modbus").set(1)
                publish_telemetry(d, {"temperature": r[0] / 10, "pressure": r[1] / 100, "power_w": r[2],
                                      "state": r[3], "cycles": r[4]})
            except Exception:  # noqa: BLE001
                POLL_ERR.labels("modbus").inc()
                REACHABLE.labels(d.id, "modbus").set(0)
        POLL.labels("modbus").observe(time.perf_counter() - t0)


async def opcua_loop(devs) -> None:
    while True:
        try:
            async with UaClient(url=OPCUA_URL, timeout=4) as client:
                idx = await client.get_namespace_index(OPCUA_NS)
                nodes = [client.get_node(ua.NodeId(f"CNC{m:02d}.{v}", idx))
                         for m in range(1, OPCUA_MACHINES + 1) for v in OPCUA_VARS]
                NODES.set(len(nodes))
                log.info("OPC UA connected: %d nodes (ns=%d)", len(nodes), idx)
                async for _ in ticker(INTERVAL):
                    t0 = time.perf_counter()
                    vals = await client.read_values(nodes)
                    POLL.labels("opcua").observe(time.perf_counter() - t0)
                    for i, d in enumerate(devs):
                        t, s, v = vals[3 * i: 3 * i + 3]
                        REACHABLE.labels(d.id, "opcua").set(1)
                        publish_telemetry(d, {"temperature": round(t, 2), "spindle_speed": round(s, 1),
                                              "vibration": round(v, 3)})
        except Exception as e:  # noqa: BLE001
            POLL_ERR.labels("opcua").inc()
            for d in devs:
                REACHABLE.labels(d.id, "opcua").set(0)
            log.warning("OPC UA error: %r; reconnect in 2 s", e)
            await asyncio.sleep(2)


async def heartbeat_loop(devs) -> None:
    async for _ in ticker(HB_INTERVAL):
        publish_heartbeats(devs)


async def main() -> None:
    global MQ
    start_http_server(8000)
    MQ = make_mqtt()
    for s in ("modbus", "opcua"):
        MQTT_UP.labels(s).set(0)
        PRODUCED.labels(s)
        PUB_FAIL.labels(s)
    mb = [Dev(f"plc-{u:02d}", "modbus") for u in range(1, MODBUS_UNITS + 1)]
    oc = [Dev(f"cnc-{m:02d}", "opcua") for m in range(1, OPCUA_MACHINES + 1)]
    await asyncio.gather(modbus_loop(mb), opcua_loop(oc), heartbeat_loop(mb + oc))


if __name__ == "__main__":
    asyncio.run(main())
