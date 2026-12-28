"""Store-and-forward against a real Mosquitto broker: outage, broker restart, collector restart.

Skipped when the `mosquitto` program is not installed (it is not a Python dependency).
"""

import asyncio
import json
import shutil
import socket
import subprocess
import time
from datetime import datetime, timezone

import aiomqtt
import pytest

from tagtrail.buffer import DiskQueue, FullPolicy, KindLimit
from tagtrail.collector.buffered_sink import BufferedSink
from tagtrail.collector.events import EventPublisher
from tagtrail.collector.sinks import MqttSink
from tagtrail.config import MqttConfig

MOSQUITTO = shutil.which("mosquitto")
pytestmark = pytest.mark.skipif(MOSQUITTO is None, reason="mosquitto is not installed")

TOPIC = "tagtrail/v1/site/test/device/d1/telemetry"
EVENT = "tagtrail/v1/site/test/device/d1/event"
STATUS = "tagtrail/v1/site/test/collector/buffer"


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Broker:
    """A throwaway Mosquitto with persistence, so a subscriber's queued messages survive."""

    def __init__(self, tmp_path, port: int) -> None:
        self.port = port
        self.conf = tmp_path / "mosquitto.conf"
        data = tmp_path / "broker-data"
        data.mkdir()
        self.conf.write_text(
            f"listener {port} 127.0.0.1\nallow_anonymous true\n"
            f"persistence true\npersistence_location {data}/\n"
        )
        self.proc: subprocess.Popen | None = None

    def start(self) -> None:
        self.proc = subprocess.Popen(
            [MOSQUITTO, "-c", str(self.conf)],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            with socket.socket() as s:
                if s.connect_ex(("127.0.0.1", self.port)) == 0:
                    return
            time.sleep(0.05)
        raise RuntimeError("mosquitto did not start")

    def stop(self) -> None:
        if self.proc is not None:
            self.proc.terminate()
            self.proc.wait(timeout=5)
            self.proc = None


@pytest.fixture
def broker(tmp_path):
    b = Broker(tmp_path, free_port())
    yield b
    b.stop()


def checker(port: int) -> aiomqtt.Client:
    # Persistent session: QoS 1 messages are queued by the broker while we are away.
    return aiomqtt.Client("127.0.0.1", port, identifier="tt-checker", clean_session=False)


async def register_checker(port: int) -> None:
    async with checker(port) as c:
        await c.subscribe("tagtrail/v1/site/test/device/#", qos=1)


async def collect(port: int, n: int, timeout: float = 20.0) -> list[str]:
    got: list[str] = []
    async with checker(port) as c:
        await c.subscribe("tagtrail/v1/site/test/device/#", qos=1)

        async def read() -> None:
            async for msg in c.messages:
                got.append(msg.payload.decode())
                if len(got) >= n:
                    return

        try:
            await asyncio.wait_for(read(), timeout)
        except asyncio.TimeoutError:
            pass
    return got


def make_sink(tmp_path, port: int) -> BufferedSink:
    mqtt = MqttSink(
        MqttConfig(host="127.0.0.1", port=port, client_id="tt-collector"),
        "test",
        retry_interval_s=0.3,
        buffered=True,
    )
    q = DiskQueue(
        tmp_path / "buffer.sqlite3",
        {
            "reading": KindLimit(10_000, FullPolicy.DROP_OLDEST),
            "event": KindLimit(1_000, FullPolicy.REFUSE),
        },
    )
    return BufferedSink(mqtt, q, STATUS, retry_interval_s=0.2, idle_wait_s=0.1)


async def test_outage_broker_restart_and_collector_restart(tmp_path, broker):
    broker.start()
    await register_checker(broker.port)
    broker.stop()  # outage begins before the collector starts

    sink = make_sink(tmp_path, broker.port)
    await sink.start()
    for i in range(30):
        await sink.publish(TOPIC, f"r{i}")
    await sink.publish(EVENT, "e0")
    await asyncio.sleep(0.5)
    await sink.stop()  # collector restarts in the middle of the outage

    sink = make_sink(tmp_path, broker.port)
    await sink.start()
    for i in range(30, 40):
        await sink.publish(TOPIC, f"r{i}")

    broker.start()  # outage ends
    got = await collect(broker.port, 41)
    expected = [f"r{i}" for i in range(30)] + ["e0"] + [f"r{i}" for i in range(30, 40)]
    assert got == expected

    # Broker restart while the collector keeps running.
    broker.stop()
    for i in range(40, 60):
        await sink.publish(TOPIC, f"r{i}")
    broker.start()
    got = await collect(broker.port, 20)
    assert got == [f"r{i}" for i in range(40, 60)]
    # The subscriber can see the last message just before the collector has handled the broker's
    # acknowledgement and removed it from the queue, so give that a moment.
    deadline = time.monotonic() + 5
    while any(sink.stats()["queued"].values()) and time.monotonic() < deadline:
        await asyncio.sleep(0.02)
    assert sink.stats()["queued"] == {"reading": 0, "event": 0}
    await sink.stop()


async def test_events_made_during_an_outage_survive_a_restart_and_arrive_once(tmp_path, broker):
    broker.start()
    await register_checker(broker.port)
    broker.stop()

    ts = datetime(2026, 12, 28, 10, 0, tzinfo=timezone.utc)
    sink = make_sink(tmp_path, broker.port)
    await sink.start()
    events = EventPublisher("test", sink, "tagtrail/v1")
    for i in range(10):
        assert await events.emit("d1", "door.opened", ts, {"n": i})
    await sink.stop()  # collector restarts during the outage

    sink = make_sink(tmp_path, broker.port)
    await sink.start()
    broker.start()
    got = [json.loads(p) for p in await collect(broker.port, 10)]
    assert [e["data"]["n"] for e in got] == list(range(10))
    assert len({e["event_id"] for e in got}) == 10
    await sink.stop()
