"""Ingest against a real Mosquitto: acknowledge after storing, restarts, broker outage.

Skipped when the `mosquitto` program is not installed.
"""

import asyncio
import json
from contextlib import asynccontextmanager
from datetime import datetime, timezone

import aiomqtt

from tagtrail.collector.events import Event, EventPublisher, build_event_message
from tagtrail.collector.logic import Quality, Reading, build_payload
from tagtrail.config import MqttConfig
from tagtrail.ingest.dedupe import SeenEvents
from tagtrail.ingest.service import MessageHandler, run_ingest
from tagtrail.storage import MemoryStorage
from test_buffer_mosquitto import EVENT, TOPIC, broker, make_sink, pytestmark  # noqa: F401
from test_buffered_sink import wait_until

TS = datetime(2026, 12, 28, 10, 0, tzinfo=timezone.utc)


class SwitchStorage(MemoryStorage):
    up = True

    async def write_event(self, record):
        if not self.up:
            raise ConnectionError("database is down")
        await super().write_event(record)

    async def write_telemetry(self, record):
        if not self.up:
            raise ConnectionError("database is down")
        await super().write_telemetry(record)


@asynccontextmanager
async def ingest(port, storage, tmp_path):
    seen = SeenEvents(tmp_path / "seen.sqlite3")
    handler = MessageHandler("tagtrail/v1", storage, seen, retry_min_s=0.05, retry_max_s=0.1)
    stop = asyncio.Event()
    task = asyncio.create_task(
        run_ingest(
            MqttConfig(host="127.0.0.1", port=port),
            "test",
            handler,
            stop,
            retry_min_s=0.1,
            retry_max_s=0.2,
        )
    )
    try:
        yield handler
    finally:
        stop.set()
        await asyncio.wait_for(task, 10)
        seen.close()


def telemetry(i: int) -> str:
    return json.dumps(build_payload("test", "d1", TS, [Reading("t", i, "V", Quality.GOOD)]))


def event(n: int) -> str:
    return build_event_message("test", Event("d1", "x", TS, {"n": n}))


def numbers(storage) -> list[int]:
    return [r.event.data["n"] for r in storage.events]


async def connected(broker, caplog) -> None:  # noqa: F811
    await wait_until(lambda: "ingest_connected" in caplog.text)


async def test_repeat_and_bad_message(tmp_path, broker, caplog):  # noqa: F811
    caplog.set_level("INFO")
    broker.start()
    storage = SwitchStorage()
    async with ingest(broker.port, storage, tmp_path) as h:
        await connected(broker, caplog)
        e = event(0)
        async with aiomqtt.Client("127.0.0.1", broker.port) as c:
            for topic, payload in [(EVENT, e), (EVENT, e), (TOPIC, "junk"), (TOPIC, telemetry(1))]:
                await c.publish(topic, payload, qos=1)
        await wait_until(lambda: h.stats.telemetry == 1)
        assert (h.stats.events, h.stats.duplicates, h.stats.rejected) == (1, 1, 1)


async def test_nothing_is_lost_when_storage_is_down_and_ingest_restarts(
    tmp_path,
    broker,  # noqa: F811
    caplog,
):
    """More messages than the broker sends at once (20), so some wait in the broker."""
    caplog.set_level("INFO")
    broker.start()
    storage = SwitchStorage()
    storage.up = False
    async with ingest(broker.port, storage, tmp_path):
        await connected(broker, caplog)
        async with aiomqtt.Client("127.0.0.1", broker.port) as c:
            for i in range(50):
                await c.publish(EVENT, event(i), qos=1)
        await wait_until(lambda: "storage_unavailable" in caplog.text)
    assert storage.events == []  # stopped with everything unacknowledged

    async with aiomqtt.Client("127.0.0.1", broker.port) as c:  # while ingest is off
        await c.publish(EVENT, event(50), qos=1)

    storage.up = True
    async with ingest(broker.port, storage, tmp_path) as h:
        await wait_until(lambda: len(storage.events) >= 51)
        await asyncio.sleep(0.2)
        assert numbers(storage) == list(range(51))
        assert h.stats.duplicates == 0


async def test_stored_but_not_acknowledged_is_recognised_as_a_repeat(
    tmp_path,
    broker,  # noqa: F811
    caplog,
    monkeypatch,
):
    """Like a crash between storing and acknowledging."""
    caplog.set_level("INFO")
    broker.start()
    storage = SwitchStorage()
    with monkeypatch.context() as m:
        m.setattr("tagtrail.ingest.service._ack", lambda client, message: None)
        async with ingest(broker.port, storage, tmp_path):
            await connected(broker, caplog)
            async with aiomqtt.Client("127.0.0.1", broker.port) as c:
                for i in range(5):
                    await c.publish(EVENT, event(i), qos=1)
            await wait_until(lambda: len(storage.events) == 5)
    async with ingest(broker.port, storage, tmp_path) as h:
        await wait_until(lambda: h.stats.duplicates == 5)
    assert numbers(storage) == list(range(5))


async def test_collector_to_ingest_through_a_broker_restart(tmp_path, broker, caplog):  # noqa: F811
    caplog.set_level("INFO")
    broker.start()
    storage = SwitchStorage()
    async with ingest(broker.port, storage, tmp_path) as h:
        await connected(broker, caplog)
        sink = make_sink(tmp_path, broker.port)
        await sink.start()
        events = EventPublisher("test", sink, "tagtrail/v1")
        for i in range(10):
            await events.emit("d1", "x", TS, {"n": i})
        await wait_until(lambda: len(storage.events) == 10)
        broker.stop()
        for i in range(10, 30):
            await events.emit("d1", "x", TS, {"n": i})
            await sink.publish(TOPIC, telemetry(i))
        broker.start()
        await wait_until(lambda: h.stats.telemetry >= 20 and len(storage.events) >= 30, timeout=15)
        await sink.stop()
    assert numbers(storage) == list(range(30))
    values = [r.readings[0].value for r in storage.telemetry]
    assert sorted(set(values)) == list(range(10, 30))  # a repeated reading is allowed


async def test_ready_file_follows_the_connection(tmp_path, broker, caplog):  # noqa: F811
    broker.start()
    ready = tmp_path / "ready"
    ready.touch()  # left over from a crash
    seen = SeenEvents(tmp_path / "seen")
    stop = asyncio.Event()
    port = broker.port
    broker.stop()
    task = asyncio.create_task(
        run_ingest(
            MqttConfig(host="127.0.0.1", port=port),
            "test",
            MessageHandler("tagtrail/v1", MemoryStorage(), seen),
            stop,
            retry_min_s=0.1,
            retry_max_s=0.2,
            ready_file=ready,
        )
    )
    await wait_until(lambda: not ready.exists())
    broker.start()
    await wait_until(ready.exists)
    broker.stop()
    await wait_until(lambda: not ready.exists())
    stop.set()
    await asyncio.wait_for(task, 5)
    seen.close()
