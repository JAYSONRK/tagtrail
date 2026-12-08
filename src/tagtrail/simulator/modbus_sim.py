"""A simulated Modbus TCP device with fault injection, so tagtrail can be tested without hardware.

The device is read-only: every write request is refused. Register map (shared by holding and
input registers), matching config/tags.example.yaml:

    0        uint16   motor temperature, 0.1 degC per count   (~47..63 degC)
    1        int16    panel temperature, 0.1 degC per count   (~35..41 degC)
    2        uint16   supply voltage, 0.1 V per count         (~227..233 V)
    10-11    float32  power in kW, high word first            (~10..15 kW)
    20-21    uint32   energy, 0.01 kWh per count, high word first
    30       uint16   run hours, 0.1 h per count
"""

from __future__ import annotations

import asyncio
import math
import struct
import time
from dataclasses import dataclass, field

from pymodbus.constants import ExcCodes
from pymodbus.server import ModbusTcpServer
from pymodbus.simulator import DataType, SimData, SimDevice

BLOCK_SIZE = 100  # registers 0..99 exist; anything above answers "illegal address"


def _u16(x: float) -> int:
    return max(0, min(0xFFFF, int(round(x))))


def _i16(x: float) -> int:
    return max(-32768, min(32767, int(round(x)))) & 0xFFFF


def signal_registers(t: float) -> dict[int, int]:
    """Register values at `t` seconds after the simulator started."""
    power_kw = 12.5 + 2.5 * math.sin(2 * math.pi * t / 90)
    power_hi, power_lo = struct.unpack(">HH", struct.pack(">f", power_kw))
    energy = max(0, min(2**32 - 1, int(t * 12.5 / 3600 * 100)))
    return {
        0: _u16((55 + 8 * math.sin(2 * math.pi * t / 120)) * 10),
        1: _i16((38 + 3 * math.sin(2 * math.pi * t / 300)) * 10),
        2: _u16((230 + 3 * math.sin(2 * math.pi * t / 60)) * 10),
        10: power_hi,
        11: power_lo,
        20: energy >> 16,
        21: energy & 0xFFFF,
        30: _u16(t / 360),
    }


@dataclass
class SimState:
    """Faults and timing for the simulator. Change the fields while it runs."""

    device_failure: bool = False  # answer every read with a "device failure" exception
    delay_s: float = 0.0  # wait this long before answering (use it to cause timeouts)
    fail_after_s: float | None = None  # scripted fault window, seconds after start
    fail_for_s: float | None = None  # how long the window lasts (None = for ever)
    started: float = field(default_factory=time.monotonic)

    def elapsed(self) -> float:
        return time.monotonic() - self.started

    def is_failing(self) -> bool:
        if self.device_failure:
            return True
        if self.fail_after_s is None:
            return False
        t = self.elapsed()
        if t < self.fail_after_s:
            return False
        return self.fail_for_s is None or t < self.fail_after_s + self.fail_for_s


def _make_action(state: SimState):
    async def action(
        function_code: int,
        start_address: int,
        address: int,
        count: int,
        current_registers: list[int],
        set_values: list[int] | list[bool] | None,
    ) -> ExcCodes | None:
        if state.delay_s > 0:
            await asyncio.sleep(state.delay_s)
        if state.is_failing():
            return ExcCodes.DEVICE_FAILURE
        if set_values is not None:
            return ExcCodes.ILLEGAL_FUNCTION  # this device is read-only
        if function_code in (3, 4):
            values = signal_registers(state.elapsed())
            for i in range(count):
                if address + i in values:
                    current_registers[address + i - start_address] = values[address + i]
        return None

    return action


class ModbusSimulator:
    """Start and stop the simulated device inside a running event loop."""

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 5020,
        device_id: int = 1,
        state: SimState | None = None,
    ) -> None:
        self.host = host
        self.port = port
        self.device_id = device_id
        self.state = state or SimState()
        self._server: ModbusTcpServer | None = None
        self._task: asyncio.Task[None] | None = None

    async def start(self) -> None:
        device = SimDevice(
            id=self.device_id,
            simdata=[SimData(address=0, count=BLOCK_SIZE, values=0, datatype=DataType.REGISTERS)],
            action=_make_action(self.state),
        )
        self._server = ModbusTcpServer(device, address=(self.host, self.port))
        self._task = asyncio.create_task(self._server.serve_forever())
        await self._wait_until_listening()

    async def stop(self) -> None:
        server, task = self._server, self._task
        self._server = self._task = None
        if server is not None:
            await server.shutdown()
        if task is not None:
            try:
                await asyncio.wait_for(task, timeout=5)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                task.cancel()

    async def _wait_until_listening(self) -> None:
        for _ in range(100):
            try:
                _, writer = await asyncio.open_connection(self.host, self.port)
            except OSError:
                await asyncio.sleep(0.05)
                continue
            writer.close()
            await writer.wait_closed()
            return
        raise RuntimeError(f"simulator did not start listening on {self.host}:{self.port}")

    async def __aenter__(self) -> ModbusSimulator:
        await self.start()
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.stop()
