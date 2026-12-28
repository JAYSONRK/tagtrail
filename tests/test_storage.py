"""InfluxDB line protocol and HTTP answers (against a small fake server), and the registry.

test_influxdb_real.py checks the same backend against a real InfluxDB.
"""

import json
import sqlite3
import threading
import uuid
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from tagtrail.collector.events import Event
from tagtrail.collector.logic import Quality, Reading
from tagtrail.storage import (
    BufferCounts,
    BufferRecord,
    EventRecord,
    StorageRejected,
    TelemetryRecord,
)
from tagtrail.storage.influx import (
    InfluxError,
    InfluxStorage,
    buffer_lines,
    event_line,
    event_offset_ns,
    telemetry_lines,
)
from tagtrail.storage.registry import Registry, RegistryError

TS = datetime(2026, 12, 28, 10, 0, 0, 123000, tzinfo=timezone.utc)
TS_NS = 1798452000123 * 1_000_000
RECEIVED = TS + timedelta(seconds=5)


def telemetry(*readings: Reading, ts=TS, device="d1") -> TelemetryRecord:
    return TelemetryRecord("s", device, ts, RECEIVED, readings)


def event(event_id=None, data=None) -> EventRecord:
    return EventRecord(
        "s", Event("d1", "door.opened", TS, data, event_id or str(uuid.uuid4())), RECEIVED
    )


GOOD = Reading("t", 55, "degC", Quality.GOOD)


# -- line protocol ----------------------------------------------------------------------


def test_reading_lines():
    fail = Reading("u", None, "V", Quality.COMM_FAIL)
    assert telemetry_lines(telemetry(GOOD, fail)).splitlines() == [
        'reading,site=s,device=d1,tag=t value=55.0,unit="degC",quality="good",'
        f"received_ms=1798452005123i {TS_NS}",
        'reading,site=s,device=d1,tag=u unit="V",quality="comm_fail",'
        f"received_ms=1798452005123i {TS_NS}",
    ]


def test_event_line_escapes_text():
    e = event(data={"note": 'a "b" \\ c'})
    assert event_line(e) == (
        f'event,site=s,device=d1,type=door.opened event_id="{e.event.event_id}",'
        'data="{\\"note\\":\\"a \\\\\\"b\\\\\\" \\\\\\\\ c\\"}",received_ms=1798452005123i '
        f"{TS_NS + event_offset_ns(e.event.event_id)}"
    )


def test_buffer_lines():
    kinds = {"reading": BufferCounts(3, 2, 1), "event": BufferCounts(0, 0, 4)}
    assert buffer_lines(BufferRecord("s", TS, RECEIVED, kinds)).splitlines() == [
        "buffer,site=s,kind=reading queued=3i,dropped=2i,refused=1i,"
        f"received_ms=1798452005123i {TS_NS}",
        "buffer,site=s,kind=event queued=0i,dropped=0i,refused=4i,"
        f"received_ms=1798452005123i {TS_NS}",
    ]


def test_event_offset_is_stable_and_stays_inside_the_millisecond():
    ids = [str(uuid.UUID(int=i)) for i in range(1000)]
    offsets = [event_offset_ns(i) for i in ids]
    assert offsets == [event_offset_ns(i) for i in ids]
    assert all(0 <= o < 1_000_000 for o in offsets)
    assert len(set(offsets)) > 990


# -- HTTP answers -------------------------------------------------------------------------


@pytest.fixture
def server():
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            s = self.server
            s.seen.append(
                (
                    self.path,
                    dict(self.headers),
                    self.rfile.read(int(self.headers["Content-Length"])),
                )
            )
            body = json.dumps({"code": "some code", "message": "SECRET data"}).encode()
            self.send_response(s.answer)
            if s.answer != 204:
                self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if s.answer != 204:
                self.wfile.write(body)

        def log_message(self, *args):
            pass

    s = HTTPServer(("127.0.0.1", 0), Handler)
    s.answer, s.seen = 204, []
    threading.Thread(target=s.serve_forever, daemon=True).start()
    yield s
    s.shutdown()
    s.server_close()


def storage(server) -> InfluxStorage:
    return InfluxStorage(
        f"http://127.0.0.1:{server.server_port}/", "my org", "b", "tok", timeout_s=2
    )


async def test_request(server):
    await storage(server).write_telemetry(telemetry(GOOD))
    path, headers, body = server.seen[0]
    assert path == "/api/v2/write?org=my+org&bucket=b&precision=ns"
    assert headers["Authorization"] == "Token tok"
    assert body.decode() == telemetry_lines(telemetry(GOOD))


@pytest.mark.parametrize("answer", [400, 413, 422])
async def test_data_that_can_never_be_stored_is_rejected(server, answer):
    server.answer = answer
    with pytest.raises(StorageRejected, match="some code") as info:
        await storage(server).write_event(event())
    assert "SECRET" not in str(info.value)


@pytest.mark.parametrize("answer", [200, 401, 403, 404, 429, 500, 503])
async def test_anything_repairable_is_tried_again(server, answer):
    server.answer = answer
    with pytest.raises(InfluxError) as info:
        await storage(server).write_event(event())
    assert "tok" not in str(info.value) and "SECRET" not in str(info.value)


async def test_no_server_is_tried_again():
    with pytest.raises(InfluxError, match="no answer"):
        await InfluxStorage("http://127.0.0.1:9", "o", "b", "t").write_event(event())


def test_bad_url_is_refused():
    with pytest.raises(ValueError):
        InfluxStorage("influxdb:8086", "o", "b", "t")


# -- registry ---------------------------------------------------------------------------------


def test_registry_fills_itself_and_survives_reopen(tmp_path):
    r = Registry(tmp_path / "a" / "r.sqlite3")
    r.note(telemetry(GOOD))
    r.note(telemetry(GOOD, ts=TS + timedelta(minutes=1)))
    r.note(event())
    r.note(telemetry(GOOD, device="d0"))
    r.close()
    r = Registry(tmp_path / "a" / "r.sqlite3")
    entries = r.entries()
    assert [(e.device, e.tag, e.unit) for e in entries] == [
        ("d0", None, None),
        ("d0", "t", "degC"),
        ("d1", None, None),
        ("d1", "t", "degC"),
    ]
    assert entries[2].first_seen == "2026-12-28T10:00:00.123Z"
    assert entries[2].last_seen == "2026-12-28T10:01:00.123Z"
    r.close()


def test_late_message_does_not_turn_the_clock_or_the_unit_back(tmp_path):
    r = Registry(tmp_path / "r")
    r.note(telemetry(Reading("t", 1, "kW", Quality.GOOD)))
    r.note(telemetry(Reading("t", 1, "W", Quality.GOOD), ts=TS - timedelta(days=1)))
    tag = r.entries()[1]
    assert (tag.unit, tag.first_seen[:10], tag.last_seen[:10]) == ("kW", "2026-12-27", "2026-12-28")
    r.close()


def test_registry_can_be_read_by_another_program_while_open(tmp_path):
    r = Registry(tmp_path / "r")
    r.note(telemetry(GOOD))
    other = sqlite3.connect(f"file:{tmp_path / 'r'}?mode=ro", uri=True)
    assert other.execute("SELECT COUNT(*) FROM tags").fetchone() == (1,)
    other.close()
    r.close()


def test_damaged_registry_is_refused(tmp_path):
    (tmp_path / "bad").write_bytes(b"not sqlite" * 200)
    with pytest.raises(RegistryError):
        Registry(tmp_path / "bad")
