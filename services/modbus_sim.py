"""Modbus TCP emulator: 5 PLC units (slave id 1..5), holding registers 0..4.

HR0 temperature  x10 (degC)
HR1 pressure     x100 (bar)
HR2 power        W
HR3 state        0=idle 1=run 2=alarm
HR4 cycle counter (wraps at 65535)
"""
import asyncio
import logging
import math
import os
import random
import time

from pymodbus.datastore import ModbusSequentialDataBlock, ModbusServerContext, ModbusSlaveContext
from pymodbus.server import StartAsyncTcpServer

UNITS = int(os.getenv("MODBUS_UNITS", "5"))
PORT = int(os.getenv("MODBUS_PORT", "502"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s modbus-sim %(levelname)s %(message)s")
log = logging.getLogger("modbus-sim")

slaves = {u: ModbusSlaveContext(hr=ModbusSequentialDataBlock(0, [0] * 16)) for u in range(1, UNITS + 1)}
context = ModbusServerContext(slaves=slaves, single=False)


async def updater() -> None:
    t0 = time.time()
    cycles = {u: 0 for u in slaves}
    while True:
        t = time.time() - t0
        for u in slaves:
            temp = 600 + 80 * math.sin(t / 90 + u) + random.randint(-5, 5)
            pressure = 250 + 30 * math.sin(t / 45 + 2 * u) + random.randint(-3, 3)
            power = 1500 + 400 * math.sin(t / 30 + u) + random.randint(-50, 50)
            state = 1 if math.sin(t / 300 + u) > -0.9 else 0
            cycles[u] = (cycles[u] + state) & 0xFFFF
            context[u].setValues(3, 0, [int(temp), int(pressure), int(power), state, cycles[u]])
        await asyncio.sleep(0.5)


async def main() -> None:
    asyncio.create_task(updater())
    log.info("Modbus TCP server on :%d, units 1..%d", PORT, UNITS)
    await StartAsyncTcpServer(context=context, address=("0.0.0.0", PORT))


if __name__ == "__main__":
    asyncio.run(main())
