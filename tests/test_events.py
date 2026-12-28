"""Events: validation, payload, publishing through the disk buffer, and the collector's own
device.reachable / device.unreachable events against the simulator."""

import asyncio
import json
import uuid
from datetime import datetime, timedelta, timezone

import pytest

from tagtrail.buffer import DiskQueue, FullPolicy, KindLimit
from tagtrail.collector.buffered_sink import BufferedSink, message_kind
from tagtrail.collector.events import (
    MAX_DATA_BYTES,
    Event,
    EventError,
    EventPublisher,
    build_event_message,
    event_topic,
)
from tagtrail.collector.runner import run_collector
from tagtrail.collector.sinks import MemorySink
from tagtrail.config import SiteConfig
from tagtrail.simulator import ModbusSimulator, SimState
from test_buffered_sink import STATUS, FlakySink, queue, sink, wait_until
from test_collector_sim import free_port

TS = datetime(2026, 12, 28, 10, 0, 0, 123000, tzinfo=timezone.utc)
PREFIX = "tagtrail/v1"


# -- the event itself -----------------------------------------------------------------


def test_payload_matches_the_documented_format():
    event = Event("gate-01", "door.opened", TS, {"door": 2})
    assert json.loads(build_event_message("demo-site", event)) == {
        "v": 1,
        "site": "demo-site",
        "device": "gate-01",
        "event_id": event.event_id,
        "type": "door.opened",
        "ts": "2026-12-28T10:00:00.123Z",
        "data": {"door": 2},
    }
    assert uuid.UUID(event.event_id).version == 4


def test_data_is_optional_and_left_out():
    assert "data" not in json.loads(build_event_message("s", Event("d", "door.opened", TS)))


def test_two_events_get_different_ids():
    assert Event("d", "x", TS).event_id != Event("d", "x", TS).event_id


def test_local_time_is_converted_to_utc():
    ist = timezone(timedelta(hours=5, minutes=30))
    event = Event("d", "x", datetime(2026, 12, 28, 15, 30, tzinfo=ist))
    assert json.loads(build_event_message("s", event))["ts"] == "2026-12-28T10:00:00.000Z"


def test_event_topic_is_buffered_as_an_event():
    topic = event_topic(PREFIX, "s", "gate-01")
    assert topic == "tagtrail/v1/site/s/device/gate-01/event"
    assert message_kind(topic) == "event"


@pytest.mark.parametrize(
    "bad", ["", "Door.Opened", "door..opened", ".door", "a b", "x\n", "a" * 65]
)
def test_bad_type_is_rejected(bad):
    with pytest.raises(EventError, match="type"):
        Event("d", bad, TS)


@pytest.mark.parametrize("bad", ["", "a/b", "#", "+", "Gate", "gate\n", None])
def test_bad_device_cannot_change_the_topic(bad):
    with pytest.raises(EventError, match="device"):
        Event(bad, "x", TS)


def test_time_without_a_zone_is_rejected():
    with pytest.raises(EventError, match="time zone"):
        Event("d", "x", datetime(2026, 12, 28))


@pytest.mark.parametrize("bad", ["not-a-uuid", "", None, str(uuid.uuid4()).upper() + "x"])
def test_bad_event_id_is_rejected(bad):
    with pytest.raises(EventError, match="event_id"):
        Event("d", "x", TS, event_id=bad)


@pytest.mark.parametrize(
    "bad", [[1], "text", {"x": float("nan")}, {"x": object()}, {"x": "\ud800"}]
)
def test_bad_data_is_rejected(bad):
    with pytest.raises(EventError, match="data"):
        Event("d", "x", TS, bad)


def test_data_limit_counts_utf8_bytes():
    overhead = len('{"x":""}')
    Event("d", "x", TS, {"x": "a" * (MAX_DATA_BYTES - overhead)})
    with pytest.raises(EventError, match="limit"):
        Event("d", "x", TS, {"x": "a" * (MAX_DATA_BYTES - overhead + 1)})
    with pytest.raises(EventError, match="limit"):
        Event("d", "x", TS, {"x": "é" * (MAX_DATA_BYTES // 2)})


# -- publishing -----------------------------------------------------------------------


async def test_invalid_event_is_counted_not_raised_and_data_is_not_logged(caplog):
    inner = MemorySink()
    events = EventPublisher("s", inner, PREFIX)
    assert await events.emit("d", "BAD", TS, {"card": "SECRET"}) is False
    assert events.invalid == 1
    assert inner.messages == []
    assert "event_invalid" in caplog.text and "SECRET" not in caplog.text


async def test_sink_exception_is_counted_not_raised():
    class Boom(MemorySink):
        async def publish(self, topic, payload):
            raise RuntimeError("boom")

    events = EventPublisher("s", Boom(), PREFIX)
    assert await events.emit("d", "x", TS) is False
    assert events.not_accepted == 1


async def test_full_event_buffer_is_loud_and_keeps_stored_events(tmp_path, caplog):
    inner = FlakySink()
    inner.up = False
    s = sink(inner, queue(tmp_path / "q", readings=3, events=2))
    await s.start()
    events = EventPublisher("s", s, PREFIX)
    results = [await events.emit("d", f"n{i}", TS) for i in range(4)]
    for i in range(10):  # a flood of readings must not push events out
        await s.publish("tagtrail/v1/site/s/device/d/telemetry", f"r{i}")
    assert results == [True, True, False, False]
    assert events.not_accepted == 2
    assert s.stats()["refused"] == {"reading": 0, "event": 2}
    assert s.stats()["dropped"] == {"reading": 7, "event": 0}
    assert caplog.text.count("event_lost") == 2
    inner.up = True
    await wait_until(lambda: len(inner.delivered) == 5)
    sent = [json.loads(p)["type"] for t, p in inner.delivered if t.endswith("/event")]
    assert sent == ["n0", "n1"]
    await wait_until(lambda: STATUS in inner.retained)
    assert json.loads(inner.retained[STATUS])["refused"]["event"] == 2
    # Room again: new events are accepted.
    assert await events.emit("d", "n4", TS) is True
    await s.stop()


async def test_resend_after_a_crash_keeps_the_same_event_id(tmp_path):
    """Delivered, but the process dies before the queue is told: sent again, same id."""
    q = queue(tmp_path / "q")
    first = FlakySink()
    s = BufferedSink(first, q, STATUS)
    await EventPublisher("s", s, PREFIX).emit("d", "x", TS)
    message = q.oldest()[0]
    await first.publish(message.topic, message.payload)  # delivered; confirm() never happens
    q.close()

    second = FlakySink()
    s2 = sink(second, queue(tmp_path / "q"))
    await s2.start()
    await wait_until(lambda: len(second.delivered) == 1)
    await s2.stop()
    assert second.delivered == first.delivered


async def test_full_disk_is_refused_and_counted(tmp_path, caplog):
    q = DiskQueue(
        tmp_path / "q",
        {
            "reading": KindLimit(100, FullPolicy.DROP_OLDEST),
            "event": KindLimit(100, FullPolicy.REFUSE),
        },
    )
    s = BufferedSink(FlakySink(), q, STATUS)
    events = EventPublisher("s", s, PREFIX)
    pages = q._conn.execute("PRAGMA page_count").fetchone()[0]
    q._conn.execute(f"PRAGMA max_page_count={pages}")  # SQLite now reports "disk is full"
    results = [await events.emit("d", "x", TS, {"x": "a" * 4000}) for _ in range(5)]
    assert results[-1] is False
    assert q.counts()["event"] == results.count(True) == len(q.oldest())
    assert q.refused["event"] == results.count(False)
    assert "storage_error" in caplog.text
    q._conn.execute("PRAGMA max_page_count=100000")
    assert await events.emit("d", "x", TS) is True
    q.close()


# -- the collector's own events ---------------------------------------------------------


def site(port: int) -> SiteConfig:
    return SiteConfig.model_validate(
        {
            "config_version": 1,
            "site_id": "s",
            "devices": [
                {
                    "id": "panel-01",
                    "protocol": "modbus_tcp",
                    "host": "127.0.0.1",
                    "port": port,
                    "poll_interval_s": 0.1,
                    "timeout_s": 0.5,
                    "retries": 0,
                    "tags": [{"name": "t", "address": 0}],
                }
            ],
        }
    )


def event_types(sink: MemorySink) -> list[str]:
    return [json.loads(p)["type"] for t, p in sink.messages if t.endswith("/event")]


async def test_device_going_away_and_back_gives_one_event_each():
    port = free_port()
    out = MemorySink()
    stop = asyncio.Event()
    async with ModbusSimulator(port=port):
        task = asyncio.create_task(run_collector(site(port), out, stop))
        await wait_until(lambda: len(event_types(out)) == 1)
    await wait_until(lambda: len(event_types(out)) == 2)
    await asyncio.sleep(0.5)  # several failed polls: still one event
    assert len(event_types(out)) == 2
    async with ModbusSimulator(port=port):
        await wait_until(lambda: len(event_types(out)) == 3)
        stop.set()
        await asyncio.wait_for(task, timeout=5)
    assert event_types(out) == ["device.reachable", "device.unreachable", "device.reachable"]


async def test_read_error_on_a_connected_device_is_not_unreachable():
    port = free_port()
    out = MemorySink()
    stop = asyncio.Event()
    async with ModbusSimulator(port=port, state=SimState(device_failure=True)):
        task = asyncio.create_task(run_collector(site(port), out, stop))
        await asyncio.sleep(0.5)
        stop.set()
        await asyncio.wait_for(task, timeout=5)
    assert event_types(out) == ["device.reachable"]
    assert any('"comm_fail"' in p for _, p in out.messages)
