"""The collector against the simulated Modbus device, including failures and recovery."""

import asyncio
import json
import socket
from contextlib import asynccontextmanager

import pytest

from tagtrail.collector.logic import Quality
from tagtrail.collector.runner import DevicePoller
from tagtrail.collector.sinks import MemorySink
from tagtrail.config import DeviceConfig
from tagtrail.simulator import ModbusSimulator, SimState

TAGS = [
    {"name": "motor_temp", "address": 0, "scale": 0.1, "unit": "degC", "deadband": 1000},
    {
        "name": "panel_temp",
        "address": 1,
        "data_type": "int16",
        "scale": 0.1,
        "unit": "degC",
        "deadband": 1000,
    },
    {"name": "supply_voltage", "address": 2, "scale": 0.1, "unit": "V", "deadband": 1000},
    {
        "name": "power_kw",
        "address": 10,
        "data_type": "float32",
        "unit": "kW",
        "deadband": 1000,
    },
    {
        "name": "energy_kwh",
        "address": 20,
        "data_type": "uint32",
        "scale": 0.01,
        "unit": "kWh",
        "deadband": 1000,
    },
    {"name": "run_hours", "address": 30, "scale": 0.1, "unit": "h", "deadband": 1000},
]


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def device(port: int, tags=None, **overrides) -> DeviceConfig:
    data = {
        "id": "panel-01",
        "protocol": "modbus_tcp",
        "host": "127.0.0.1",
        "port": port,
        "unit_id": 1,
        "poll_interval_s": 0.2,
        "timeout_s": 0.5,
        "retries": 0,
        "heartbeat_s": 3600,
        "tags": tags or TAGS,
    }
    data.update(overrides)
    return DeviceConfig.model_validate(data)


@asynccontextmanager
async def poller_for(port: int, sink=None, **kwargs):
    poller = DevicePoller("test-site", device(port, **kwargs), sink or MemorySink(), "tagtrail/v1")
    try:
        yield poller
    finally:
        await poller.close()


async def wait_until(predicate, timeout=10.0):
    deadline = asyncio.get_running_loop().time() + timeout
    while not predicate():
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError("condition not met in time")
        await asyncio.sleep(0.05)


def by_tag(readings):
    return {r.tag: r for r in readings}


async def test_poll_reads_and_scales_values():
    port = free_port()
    async with ModbusSimulator(port=port), poller_for(port) as poller:
        readings = by_tag(await poller.poll_once())
    assert set(readings) == {t["name"] for t in TAGS}
    assert all(r.quality is Quality.GOOD for r in readings.values())
    assert 47 <= readings["motor_temp"].value <= 63
    assert 35 <= readings["panel_temp"].value <= 41
    assert 227 <= readings["supply_voltage"].value <= 233
    assert 10 <= readings["power_kw"].value <= 15
    assert readings["energy_kwh"].value >= 0
    assert readings["run_hours"].value == 0.0
    assert readings["motor_temp"].unit == "degC"


async def test_device_failure_gives_comm_fail_not_zero_then_recovers():
    port = free_port()
    state = SimState()
    async with ModbusSimulator(port=port, state=state), poller_for(port) as poller:
        state.device_failure = True
        failed = await poller.poll_once()
        assert all(r.quality is Quality.COMM_FAIL and r.value is None for r in failed)
        state.device_failure = False
        recovered = await poller.poll_once()
        assert all(r.quality is Quality.GOOD for r in recovered)


async def test_server_down_then_back_up():
    port = free_port()
    async with poller_for(port) as poller:
        async with ModbusSimulator(port=port):
            assert all(r.quality is Quality.GOOD for r in await poller.poll_once())
        down = await poller.poll_once()
        assert all(r.quality is Quality.COMM_FAIL and r.value is None for r in down)
        async with ModbusSimulator(port=port):
            up = await poller.poll_once()
            assert all(r.quality is Quality.GOOD for r in up)


async def test_never_started_server_is_comm_fail():
    port = free_port()
    async with poller_for(port) as poller:
        readings = await poller.poll_once()
    assert len(readings) == len(TAGS)
    assert all(r.quality is Quality.COMM_FAIL for r in readings)


async def test_slow_device_times_out_as_comm_fail():
    port = free_port()
    state = SimState(delay_s=1.5)  # longer than the 0.5 s timeout
    one_tag = TAGS[:1]
    async with ModbusSimulator(port=port, state=state), poller_for(port, tags=one_tag) as poller:
        readings = await poller.poll_once()
    assert readings[0].quality is Quality.COMM_FAIL


async def test_bad_address_fails_only_that_tag():
    port = free_port()
    tags = [TAGS[0], {"name": "ghost", "address": 500}]
    async with ModbusSimulator(port=port), poller_for(port, tags=tags) as poller:
        readings = by_tag(await poller.poll_once())
    assert readings["motor_temp"].quality is Quality.GOOD
    assert readings["ghost"].quality is Quality.COMM_FAIL
    assert readings["ghost"].value is None


async def test_simulated_device_refuses_writes():
    from pymodbus.client import AsyncModbusTcpClient

    port = free_port()
    async with ModbusSimulator(port=port):
        client = AsyncModbusTcpClient("127.0.0.1", port=port, timeout=1, retries=0)
        await client.connect()
        response = await client.write_register(0, 123, device_id=1)
        client.close()
    assert response.isError()


async def test_run_publishes_first_poll_then_only_changes():
    port = free_port()
    sink = MemorySink()
    stop = asyncio.Event()
    async with ModbusSimulator(port=port), poller_for(port, sink=sink) as poller:
        task = asyncio.create_task(poller.run(stop))
        await asyncio.sleep(1.0)  # ~5 polls; deadband and heartbeat are huge
        stop.set()
        await asyncio.wait_for(task, timeout=5)
    assert len(sink.messages) == 1
    topic, body = sink.messages[0]
    assert topic == "tagtrail/v1/site/test-site/device/panel-01/telemetry"
    payload = json.loads(body)
    assert payload["site"] == "test-site"
    assert len(payload["readings"]) == len(TAGS)
    assert {r["quality"] for r in payload["readings"]} == {"good"}


async def test_run_publishes_quality_changes_both_ways():
    port = free_port()
    sink = MemorySink()
    stop = asyncio.Event()
    state = SimState()
    async with ModbusSimulator(port=port, state=state), poller_for(port, sink=sink) as poller:
        task = asyncio.create_task(poller.run(stop))
        await wait_until(lambda: len(sink.messages) >= 1)
        state.device_failure = True
        await wait_until(lambda: len(sink.messages) >= 2)
        state.device_failure = False
        await wait_until(lambda: len(sink.messages) >= 3)
        stop.set()
        await asyncio.wait_for(task, timeout=5)
    qualities = [{r["quality"] for r in json.loads(m[1])["readings"]} for m in sink.messages[:3]]
    assert qualities == [{"good"}, {"comm_fail"}, {"good"}]
    failed = json.loads(sink.messages[1][1])
    assert all(r["value"] is None for r in failed["readings"])


class FlakySink(MemorySink):
    """Refuses the first message, like a broker that is briefly unreachable."""

    async def publish(self, topic: str, payload: str) -> bool:
        if not self.messages and not getattr(self, "refused", False):
            self.refused = True
            return False
        return await super().publish(topic, payload)


async def test_refused_publish_is_retried_on_the_next_poll():
    port = free_port()
    sink = FlakySink()
    stop = asyncio.Event()
    async with ModbusSimulator(port=port), poller_for(port, sink=sink) as poller:
        task = asyncio.create_task(poller.run(stop))
        await wait_until(lambda: len(sink.messages) >= 1)
        stop.set()
        await asyncio.wait_for(task, timeout=5)
        assert poller.failed_publishes == 1
    assert len(json.loads(sink.messages[0][1])["readings"]) == len(TAGS)


async def test_stop_ends_run_promptly():
    port = free_port()
    stop = asyncio.Event()
    async with poller_for(port, poll_interval_s=30) as poller:
        task = asyncio.create_task(poller.run(stop))
        await asyncio.sleep(0.3)
        stop.set()
        await asyncio.wait_for(task, timeout=3)


@pytest.mark.parametrize("fault_after,fault_for,expected", [(None, None, False), (0.0, None, True)])
def test_simstate_fault_window(fault_after, fault_for, expected):
    assert SimState(fail_after_s=fault_after, fail_for_s=fault_for).is_failing() is expected
