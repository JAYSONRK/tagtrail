"""The InfluxDB backend against a real InfluxDB 2.x.

Skipped unless TAGTRAIL_TEST_INFLUXDB_URL and TAGTRAIL_TEST_INFLUXDB_TOKEN are set (org
`tagtrail`, bucket `telemetry`). Use a throwaway database: the test writes to it.
"""

import csv
import io
import os
import urllib.request
import uuid
from datetime import datetime, timedelta, timezone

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
from tagtrail.storage.influx import InfluxError, InfluxStorage

URL = os.environ.get("TAGTRAIL_TEST_INFLUXDB_URL")
TOKEN = os.environ.get("TAGTRAIL_TEST_INFLUXDB_TOKEN", "")
pytestmark = pytest.mark.skipif(not URL, reason="no test InfluxDB configured")

NOW = datetime.now(timezone.utc).replace(microsecond=123000)


def query(site: str, measurement: str) -> list[dict[str, str]]:
    flux = (
        'from(bucket: "telemetry") |> range(start: -1h, stop: 1h) '
        f'|> filter(fn: (r) => r._measurement == "{measurement}" and r.site == "{site}") '
        '|> pivot(rowKey: ["_time"], columnKey: ["_field"], valueColumn: "_value") |> group()'
    )
    request = urllib.request.Request(
        f"{URL}/api/v2/query?org=tagtrail",
        data=flux.encode(),
        headers={"Authorization": f"Token {TOKEN}", "Content-Type": "application/vnd.flux"},
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        return list(csv.DictReader(io.StringIO(response.read().decode())))


@pytest.fixture
def site() -> str:
    return "t" + uuid.uuid4().hex[:12]


@pytest.fixture
def storage() -> InfluxStorage:
    return InfluxStorage(URL, "tagtrail", "telemetry", TOKEN)


async def test_readings_round_trip_and_repeat_overwrites(site, storage):
    readings = (
        Reading("a", 0, "V", Quality.GOOD),
        Reading("b", None, "V", Quality.COMM_FAIL),
        Reading("c", 1.5, 'odd "unit" \\ °\nx', Quality.OUT_OF_RANGE),
    )
    for delay in (0, 60):  # the repeat arrives later
        received = NOW + timedelta(seconds=delay)
        await storage.write_telemetry(TelemetryRecord(site, "d1", NOW, received, readings))
    rows = {r["tag"]: r for r in query(site, "reading")}
    assert len(query(site, "reading")) == 3
    assert (rows["a"]["value"], rows["a"]["quality"]) == ("0", "good")
    assert (rows["b"]["value"], rows["b"]["quality"]) == ("", "comm_fail")  # not zero
    # InfluxDB's CSV answer turns a line break into CR LF.
    assert rows["c"]["unit"].replace("\r\n", "\n") == 'odd "unit" \\ °\nx'


async def test_events_in_the_same_millisecond_are_all_kept_and_repeats_are_not(site, storage):
    events = [Event("d1", "x", NOW, {"n": i, "t": 'a "b" \\ é'}) for i in range(50)]
    for e in events + events[:10]:
        await storage.write_event(EventRecord(site, e, NOW))
    rows = query(site, "event")
    assert sorted(r["event_id"] for r in rows) == sorted(e.event_id for e in events)
    assert all(r["_time"].startswith(NOW.strftime("%Y-%m-%dT%H:%M:%S.123")) for r in rows)
    assert '"t":"a \\"b\\" \\\\ é"' in rows[0]["data"]


async def test_wrong_token_or_bucket_is_repairable(site):
    e = EventRecord(site, Event("d1", "x", NOW), NOW)
    with pytest.raises(InfluxError, match="401"):
        await InfluxStorage(URL, "tagtrail", "telemetry", "wrong").write_event(e)
    with pytest.raises(InfluxError, match="404"):
        await InfluxStorage(URL, "tagtrail", "nope", TOKEN).write_event(e)


async def test_time_the_database_cannot_hold_is_rejected(site, storage):
    old = Event("d1", "x", datetime(1500, 1, 1, tzinfo=timezone.utc))
    with pytest.raises(StorageRejected):
        await storage.write_event(EventRecord(site, old, NOW))


async def test_buffer_report_repeat_overwrites(site, storage):
    record = BufferRecord(site, NOW, NOW, {"reading": BufferCounts(5, 2, 1)})
    await storage.write_buffer(record)
    await storage.write_buffer(record)  # the broker keeps the last report and repeats it
    (row,) = query(site, "buffer")
    assert (row["kind"], row["queued"], row["dropped"], row["refused"]) == (
        "reading",
        "5",
        "2",
        "1",
    )
