"""Ingest without a broker: message checks, duplicate detection, order of the steps."""

import asyncio
import json
from datetime import datetime, timezone

import pytest

from tagtrail.buffer import DiskQueue, FullPolicy, KindLimit
from tagtrail.collector.buffered_sink import BufferedSink, buffer_topic
from tagtrail.collector.events import Event, build_event_message, event_topic
from tagtrail.collector.logic import Quality, Reading, build_payload, telemetry_topic
from tagtrail.ingest.__main__ import main
from tagtrail.ingest.dedupe import SeenEvents, SeenEventsError
from tagtrail.ingest.messages import MessageError, parse_message
from tagtrail.ingest.service import MessageHandler
from tagtrail.storage import (
    BufferCounts,
    BufferRecord,
    EventRecord,
    MemoryStorage,
    StdoutStorage,
    StorageRejected,
    TelemetryRecord,
)
from tagtrail.storage.registry import Registry

PREFIX = "tagtrail/v1"
TS = datetime(2026, 12, 28, 10, 0, 0, 123000, tzinfo=timezone.utc)
NOW = datetime(2026, 12, 28, 10, 0, 5, tzinfo=timezone.utc)
T_TOPIC = telemetry_topic(PREFIX, "s", "d1")
E_TOPIC = event_topic(PREFIX, "s", "d1")
B_TOPIC = buffer_topic(PREFIX, "s")
READINGS = [Reading("t", 55.1, "degC", Quality.GOOD), Reading("u", None, "V", Quality.COMM_FAIL)]


def telemetry(**changes) -> bytes:
    return json.dumps({**build_payload("s", "d1", TS, READINGS), **changes}).encode()


def reading(**changes) -> bytes:
    return telemetry(
        readings=[{"tag": "t", "value": 1.5, "unit": "V", "quality": "good", **changes}]
    )


def event(**changes) -> bytes:
    e = Event("d1", "door.opened", TS, {"door": 2})
    return json.dumps({**json.loads(build_event_message("s", e)), **changes}).encode()


def buffer(**changes) -> bytes:
    counts = {"reading": 0, "event": 0}
    message = {"v": 1, "ts": "2026-12-28T10:00:00.123Z"}
    message |= {"queued": counts, "dropped": {**counts, "reading": 2}, "refused": counts}
    return json.dumps({**message, **changes}).encode()


def parse(topic, payload):
    return parse_message(PREFIX, topic, payload, NOW)


# -- checking messages ------------------------------------------------------------------


def test_what_the_collector_builds_is_what_ingest_reads():
    assert parse(T_TOPIC, telemetry()) == TelemetryRecord("s", "d1", TS, NOW, tuple(READINGS))
    e = Event("d1", "door.opened", TS, {"door": 2})
    assert parse(E_TOPIC, build_event_message("s", e).encode()) == EventRecord("s", e, NOW)


def test_the_collectors_buffer_report_is_what_ingest_reads(tmp_path):
    limits = {
        "reading": KindLimit(1, FullPolicy.DROP_OLDEST),
        "event": KindLimit(1, FullPolicy.REFUSE),
    }
    queue = DiskQueue(tmp_path / "q", limits)
    for kind in ("reading", "event") * 2:
        queue.add(kind, "t", "x")
    record = parse(B_TOPIC, json.dumps(BufferedSink(None, queue, B_TOPIC).stats()).encode())
    queue.close()
    assert record.site == "s"
    assert record.kinds == {"reading": BufferCounts(1, 1, 0), "event": BufferCounts(1, 0, 1)}


@pytest.mark.parametrize(
    "changes",
    [
        {"v": 2},
        {"ts": "yesterday"},
        {"queued": {"reading": 1}},
        {"queued": {"reading": -1, "event": 0}},
        {"queued": {"reading": 2**63, "event": 0}},
        {"queued": {"reading": 1.5, "event": 0}},
    ],
)
def test_bad_buffer_reports_are_rejected(changes):
    with pytest.raises(MessageError):
        parse(B_TOPIC, buffer(**changes))


async def test_buffer_report_is_stored_and_counted():
    storage = MemoryStorage()
    handler = MessageHandler(PREFIX, storage, SeenEvents(":memory:", 10))
    assert await handler.handle(B_TOPIC, buffer(), asyncio.Event())
    kinds = {"reading": BufferCounts(0, 2, 0), "event": BufferCounts(0, 0, 0)}
    (record,) = storage.buffer
    assert isinstance(record, BufferRecord)
    assert (record.site, record.ts, record.kinds) == ("s", TS, kinds)
    assert handler.stats.buffer == 1


def test_unknown_extra_fields_are_ignored():
    assert parse(T_TOPIC, telemetry(new_field=1))
    assert parse(E_TOPIC, event(new_field=1))


@pytest.mark.parametrize(
    "payload",
    [
        b"",
        b"not json",
        b"[]",
        b"\xff\xfe",
        b" " * 70000,
        telemetry(v=2),
        telemetry(v="1"),
        telemetry(site="other"),
        telemetry(device="other"),
        telemetry(readings=[]),
        telemetry(ts="2026-12-28T10:00:00.123"),
        telemetry(ts="2026-12-28T10:00:00.123+05:30"),
        telemetry(ts="2026-13-28T10:00:00.123Z"),
        telemetry(ts=1798452000),
        reading(value="1.5"),
        reading(value=True),
        reading(value=float("nan")),
        reading(value=None),  # good without a value
        reading(quality="comm_fail"),  # comm_fail with a value
        reading(quality="stale"),  # reserved for the server side
        reading(tag="Bad Tag"),
    ],
)
def test_bad_telemetry_is_rejected(payload):
    with pytest.raises(MessageError):
        parse(T_TOPIC, payload)


@pytest.mark.parametrize(
    "payload",
    [
        event(v=2),
        event(event_id="123"),
        event(type="Door Opened"),
        event(data=[1]),
        event(data={"x": "a" * 5000}),
        event(data={"x": float("nan")}),
        event(device="other"),
    ],
)
def test_bad_event_is_rejected(payload):
    with pytest.raises(MessageError):
        parse(E_TOPIC, payload)


@pytest.mark.parametrize(
    "topic",
    ["x", f"{PREFIX}/site/s/device/d1", f"{PREFIX}/site/s/collector/d1/event", "x/" + E_TOPIC],
)
def test_unexpected_topic_is_rejected(topic):
    with pytest.raises(MessageError, match="topic"):
        parse(topic, event())


def test_rejection_text_never_contains_values():
    with pytest.raises(MessageError) as info:
        parse(T_TOPIC, reading(tag="SECRET Tag", value="SECRET"))
    assert "SECRET" not in str(info.value)
    assert "readings.0.value" in str(info.value)


# -- remembering events -------------------------------------------------------------------


def test_seen_ids_survive_a_restart_and_are_bounded(tmp_path):
    seen = SeenEvents(tmp_path / "a" / "s.sqlite3", max_ids=3)
    for i in range(5):
        seen.add(f"e{i}")
    seen.add("e4")  # twice is harmless
    seen.close()
    seen = SeenEvents(tmp_path / "a" / "s.sqlite3", max_ids=3)
    assert "e4" in seen and "e3" in seen and "e0" not in seen
    assert len(seen) <= 3
    seen.close()


def test_seen_file_has_one_owner_and_bad_files_are_refused(tmp_path):
    seen = SeenEvents(tmp_path / "s")
    with pytest.raises(SeenEventsError):
        SeenEvents(tmp_path / "s")
    seen.close()
    (tmp_path / "bad").write_bytes(b"not sqlite" * 200)
    with pytest.raises(SeenEventsError):
        SeenEvents(tmp_path / "bad")


# -- one message from start to end ----------------------------------------------------------


class FailingStorage(MemoryStorage):
    """Refuses the first `failures` writes."""

    def __init__(self, failures: int) -> None:
        super().__init__()
        self.failures = failures

    async def write_event(self, record):
        if self.failures > 0:
            self.failures -= 1
            raise ConnectionError("database is down")
        await super().write_event(record)


@pytest.fixture
def seen(tmp_path):
    s = SeenEvents(tmp_path / "seen.sqlite3")
    yield s
    s.close()


def handler(storage, seen) -> MessageHandler:
    return MessageHandler(PREFIX, storage, seen, retry_min_s=0.01, retry_max_s=0.02)


async def test_duplicate_event_is_stored_once_and_counted(seen):
    storage = MemoryStorage()
    h = handler(storage, seen)
    stop = asyncio.Event()
    first, other = event(), event()
    for payload in (first, first, other):
        assert await h.handle(E_TOPIC, payload, stop) is True
    assert len(storage.events) == 2
    assert (h.stats.events, h.stats.duplicates) == (2, 1)


async def test_bad_message_is_counted_and_does_not_block_the_next(seen, caplog):
    storage = MemoryStorage()
    h = handler(storage, seen)
    stop = asyncio.Event()
    assert await h.handle(T_TOPIC, b"SECRET", stop) is True  # acknowledged: never gets better
    assert await h.handle(T_TOPIC, telemetry(), stop) is True
    assert (h.stats.rejected, h.stats.telemetry) == (1, 1)
    assert "message_rejected" in caplog.text and "SECRET" not in caplog.text


async def test_storage_failure_is_retried_until_it_works(seen, caplog):
    storage = FailingStorage(5)
    h = handler(storage, seen)
    assert await h.handle(E_TOPIC, event(), asyncio.Event()) is True
    assert len(storage.events) == 1
    assert caplog.text.count("storage_unavailable") == 1  # logged once, not per attempt


async def test_stop_while_storage_is_down_does_not_finish_or_remember_the_event(seen):
    storage = FailingStorage(10**9)
    h = handler(storage, seen)
    stop = asyncio.Event()
    payload = event()
    task = asyncio.create_task(h.handle(E_TOPIC, payload, stop))
    await asyncio.sleep(0.05)
    stop.set()
    assert await asyncio.wait_for(task, 2) is False  # not acknowledged
    assert len(seen) == 0
    storage.failures = 0  # the broker delivers it again later: stored, not taken for a repeat
    assert await h.handle(E_TOPIC, payload, asyncio.Event()) is True
    assert len(storage.events) == 1


async def test_broken_id_file_gives_a_possible_duplicate_never_a_loss(seen, caplog):
    storage = MemoryStorage()
    h = handler(storage, seen)
    seen._conn.execute("DROP TABLE seen")
    payload = event()
    assert await h.handle(E_TOPIC, payload, asyncio.Event()) is True
    assert await h.handle(E_TOPIC, payload, asyncio.Event()) is True
    assert len(storage.events) == 2
    assert "dedupe_unavailable" in caplog.text


async def test_record_storage_will_never_accept_is_counted_and_passed_over(seen, caplog):
    class Picky(MemoryStorage):
        async def write_event(self, record):
            raise StorageRejected("InfluxDB answered 422")

    storage = Picky()
    h = handler(storage, seen)
    assert await h.handle(E_TOPIC, event(), asyncio.Event()) is True
    assert await h.handle(T_TOPIC, telemetry(), asyncio.Event()) is True  # not blocked
    assert (h.stats.storage_rejected, h.stats.events, h.stats.telemetry) == (1, 0, 1)
    assert "record_refused_by_storage" in caplog.text


async def test_registry_is_filled_and_its_failure_never_blocks(seen, tmp_path, caplog):
    registry = Registry(tmp_path / "r")
    storage = MemoryStorage()
    h = MessageHandler(PREFIX, storage, seen, registry=registry)
    assert await h.handle(T_TOPIC, telemetry(), asyncio.Event()) is True
    assert [e.tag for e in registry.entries()] == [None, "t", "u"]
    registry._conn.execute("DROP TABLE devices")
    assert await h.handle(E_TOPIC, event(), asyncio.Event()) is True
    assert len(storage.events) == 1 and "registry_unavailable" in caplog.text
    registry.close()


# -- command line -----------------------------------------------------------------------------


def test_refuses_to_run_without_a_database_token(capsys, monkeypatch):
    monkeypatch.delenv("INFLUXDB_TOKEN", raising=False)
    assert main(["--config", "config/tags.example.yaml"]) == 2
    assert "INFLUXDB_TOKEN" in capsys.readouterr().err


async def test_stdout_storage_prints_one_line_each(capsys):
    out = StdoutStorage()
    await out.write_telemetry(parse(T_TOPIC, telemetry()))
    await out.write_event(parse(E_TOPIC, event()))
    lines = capsys.readouterr().out.splitlines()
    assert lines[0] == "reading 2026-12-28T10:00:00.123Z s d1 t 55.1 degC good"
    assert lines[2].startswith("event 2026-12-28T10:00:00.123Z s d1 door.opened ")
