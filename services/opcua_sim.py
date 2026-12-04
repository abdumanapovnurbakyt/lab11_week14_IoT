"""OPC UA server emulator (asyncua): 5 CNC machines x 3 variables = 15 variable nodes.

NodeIds: ns=<urn:lab11:opcua-sim>;s=CNC01.Temperature, CNC01.SpindleSpeed, CNC01.Vibration, ...
"""
import asyncio
import logging
import math
import os
import random
import time

from asyncua import Server, ua

ENDPOINT = os.getenv("OPCUA_ENDPOINT", "opc.tcp://0.0.0.0:4840/lab11/")
NS_URI = "urn:lab11:opcua-sim"
MACHINES = int(os.getenv("OPCUA_MACHINES", "5"))
VARIABLES = (("Temperature", 40.0), ("SpindleSpeed", 1200.0), ("Vibration", 0.5))

logging.basicConfig(level=logging.WARNING, format="%(asctime)s opcua-sim %(levelname)s %(message)s")
log = logging.getLogger("opcua-sim")
log.setLevel(logging.INFO)


async def main() -> None:
    server = Server()
    await server.init()
    server.set_endpoint(ENDPOINT)
    server.set_server_name("Lab11 OPC UA simulator")
    server.set_security_policy([ua.SecurityPolicyType.NoSecurity])
    idx = await server.register_namespace(NS_URI)
    plant = await server.nodes.objects.add_folder(idx, "Plant")

    nodes = []
    for m in range(1, MACHINES + 1):
        name = f"CNC{m:02d}"
        obj = await plant.add_object(ua.NodeId(name, idx), f"{idx}:{name}")
        for var, init in VARIABLES:
            node = await obj.add_variable(ua.NodeId(f"{name}.{var}", idx), f"{idx}:{var}", float(init))
            nodes.append((m, var, node))
    log.info("OPC UA server %s, namespace %s (ns=%d), %d variable nodes", ENDPOINT, NS_URI, idx, len(nodes))

    t0 = time.time()
    async with server:
        while True:
            t = time.time() - t0
            for m, var, node in nodes:
                if var == "Temperature":
                    val = 45 + 10 * math.sin(t / 120 + m) + random.gauss(0, 0.3)
                elif var == "SpindleSpeed":
                    val = 1200 + 600 * math.sin(t / 60 + m) + random.gauss(0, 10)
                else:
                    val = abs(0.6 + 0.3 * math.sin(t / 20 + m) + random.gauss(0, 0.05))
                await node.write_value(float(val))
            await asyncio.sleep(0.5)


if __name__ == "__main__":
    asyncio.run(main())
