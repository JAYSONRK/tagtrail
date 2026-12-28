"""BufferedSink with a fake inner sink: outage, recovery, order, restart, limits."""

import asyncio
import json

from tagtrail.buffer import DiskQueue, FullPolicy, KindLimit
from tagtrail.collector.buffered_sink import BufferedSink, message_kind
from tagtrail.config import SiteConfig

TELEMETRY = "tagtrail/v1/site/s/device/d/telemetry"
EVENT = "tagtrail/v1/site/s/device/d/event"
STATUS = "tagtrail/v1/site/s/collector/buffer"


class FlakySink:
    """Accepts messages only while `up` is True. Records what was delivered."""

    def __init__(self) -> None:
        self.up = True
        self.delivered: list[tuple[str, str]] = []
        self.retained: dict[str, str] = {}

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None

    async def publish(self, topic: str, payload: str) -> bool:
        if not self.up:
            return False
        self.delivered.append((topic, payload))
        return True

    async def publish_retained(self, topic: str, payload: str) -> bool:
        if not self.up:
            return False
        self.retained[topic] = payload
        return True


def queue(path, readings=1000, events=1000) -> DiskQueue:
    return DiskQueue(
        path,
        {
            "reading": KindLimit(readings, FullPolicy.DROP_OLDEST),
            "event": KindLimit(events, FullPolicy.REFUSE),
        },
    )


def sink(inner, q) -> BufferedSink:
    return BufferedSink(
        inner, q, STATUS, retry_interval_s=0.02, idle_wait_s=0.02, status_interval_s=0.05
    )


async def wait_until(cond, timeout=3.0):
    deadline = asyncio.get_running_loop().time() + timeout
    while not cond():
        assert asyncio.get_running_loop().time() < deadline, "timed out"
        await asyncio.sleep(0.01)


def test_message_kind():
    assert message_kind(TELEMETRY) == "reading"
    assert message_kind(EVENT) == "event"
    assert message_kind("tagtrail/v1/site/s/device/event-logger/telemetry") == "reading"


async def test_outage_then_recovery_keeps_order_and_loses_nothing(tmp_path):
    inner = FlakySink()
    s = sink(inner, queue(tmp_path / "q"))
    await s.start()
    inner.up = False
    for i in range(50):
        assert await s.publish(TELEMETRY, f"r{i}")
        if i % 10 == 0:
            assert await s.publish(EVENT, f"e{i}")
    await asyncio.sleep(0.1)
    assert inner.delivered == []
    inner.up = True
    await wait_until(lambda: len(inner.delivered) == 55)
    payloads = [p for _, p in inner.delivered]
    expected = []
    for i in range(50):
        expected.append(f"r{i}")
        if i % 10 == 0:
            expected.append(f"e{i}")
    assert payloads == expected
    await s.stop()


async def test_restart_during_outage_loses_nothing(tmp_path):
    inner = FlakySink()
    inner.up = False
    s = sink(inner, queue(tmp_path / "q"))
    await s.start()
    for i in range(20):
        await s.publish(TELEMETRY, f"r{i}")
    await s.stop()  # collector stops while the broker is still down

    inner2 = FlakySink()
    s2 = sink(inner2, queue(tmp_path / "q"))
    await s2.start()
    await wait_until(lambda: len(inner2.delivered) == 20)
    assert [p for _, p in inner2.delivered] == [f"r{i}" for i in range(20)]
    await s2.stop()


async def test_full_buffer_rules_and_status_counters(tmp_path):
    inner = FlakySink()
    inner.up = False
    s = sink(inner, queue(tmp_path / "q", readings=5, events=2))
    await s.start()
    for i in range(8):
        assert await s.publish(TELEMETRY, f"r{i}") is True
    assert await s.publish(EVENT, "e0") is True
    assert await s.publish(EVENT, "e1") is True
    assert await s.publish(EVENT, "e2") is False  # refused, reported to the caller
    stats = s.stats()
    assert stats["queued"] == {"reading": 5, "event": 2}
    assert stats["dropped"] == {"reading": 3, "event": 0}
    assert stats["refused"] == {"reading": 0, "event": 1}
    inner.up = True
    await wait_until(lambda: len(inner.delivered) == 7)
    assert [p for _, p in inner.delivered] == ["r3", "r4", "r5", "r6", "r7", "e0", "e1"]
    await wait_until(lambda: STATUS in inner.retained)
    status = json.loads(inner.retained[STATUS])
    assert status["v"] == 1 and status["ts"].endswith("Z")
    assert status["refused"]["event"] == 1
    await s.stop()


async def test_inner_sink_exception_does_not_stop_draining(tmp_path):
    class Boom(FlakySink):
        calls = 0

        async def publish(self, topic, payload):
            Boom.calls += 1
            if Boom.calls == 1:
                raise RuntimeError("boom")
            return await super().publish(topic, payload)

    inner = Boom()
    s = sink(inner, queue(tmp_path / "q"))
    await s.start()
    await s.publish(TELEMETRY, "r0")
    await wait_until(lambda: len(inner.delivered) == 1)
    await s.stop()


def test_buffer_config_defaults_and_old_files_still_load():
    site = SiteConfig.model_validate(
        {
            "config_version": 1,
            "site_id": "demo",
            "devices": [
                {
                    "id": "d1",
                    "protocol": "modbus_tcp",
                    "host": "127.0.0.1",
                    "tags": [{"name": "t", "address": 0}],
                }
            ],
        }
    )
    assert site.buffer.enabled is True
    assert site.buffer.path == "data/buffer.sqlite3"
    assert site.buffer.max_readings == 200_000
    assert site.buffer.max_events == 50_000


async def test_first_drop_after_a_restart_is_logged_again(tmp_path, caplog):
    for run in (1, 2):
        caplog.clear()
        inner = FlakySink()
        inner.up = False
        s = sink(inner, queue(tmp_path / "q", readings=2))
        await s.start()
        for i in range(5):
            await s.publish(TELEMETRY, f"r{i}")
        assert caplog.text.count("buffer_full_dropping_oldest") == 1, f"run {run}"
        await s.stop()
    assert s.stats()["dropped"]["reading"] == 8  # 3 in the first run, 5 in the second
