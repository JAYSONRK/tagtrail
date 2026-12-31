"""The InfluxDB backend against a real InfluxDB 2.x.

Skipped unless TAGTRAIL_TEST_INFLUXDB_URL and TAGTRAIL_TEST_INFLUXDB_TOKEN are set (org
`tagtrail`, bucket `telemetry`). Use a throwaway database: the test writes to it.
"""

import csv
import io
import json
import os
import urllib.request
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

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
    return run(flux)


def run(flux: str) -> list[dict[str, str]]:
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


async def test_latest_values_panel_shows_each_tag_with_its_own_unit_and_value(storage, site):
    now = datetime.now(timezone.utc).replace(microsecond=0)
    good, failed = Quality.GOOD, Quality.COMM_FAIL
    tags = [
        # device, tag, seconds ago, value, unit, quality
        ("meter", "energy_kwh", 1, 1650.0, "kWh", good),
        ("meter", "power_factor", 1, 0.97, "", good),
        ("meter", "power_w", 1, 313.0, "W", good),
        ("meter", "voltage_v", 1, 238.0, "V", good),
        ("panel", "motor_temp", 30, 62.0, "degC", good),
        ("panel", "motor_temp", 1, None, "degC", failed),
        ("panel", "run_hours", 1, 5.0, "h", good),
    ]
    for device, tag, age, value, unit, quality in tags:
        ts = now - timedelta(seconds=age)
        reading = Reading(tag, value, unit, quality)
        await storage.write_telemetry(TelemetryRecord(site, device, ts, ts, (reading,)))

    path = Path(__file__).parent.parent / "grafana/provisioning/dashboards/tagtrail-overview.json"
    panels = json.loads(path.read_text(encoding="utf-8"))["panels"]
    flux = next(p for p in panels if p["title"] == "Latest values")["targets"][0]["query"]
    for name, text in {
        "v.defaultBucket": '"telemetry"',
        "${site}": site,
        "${device:regex}": ".*",
        "${tag:regex}": ".*",
        "${stale_after}": "3m",
    }.items():
        flux = flux.replace(name, text)
    rows = run(flux)

    assert [(r["device"], r["tag"], r["value"], r["unit"], r["status"]) for r in rows] == [
        ("meter", "energy_kwh", "1650", "kWh", "good"),
        ("meter", "power_factor", "0.97", "-", "good"),
        ("meter", "power_w", "313", "W", "good"),
        ("meter", "voltage_v", "238", "V", "good"),
        ("panel", "motor_temp", "", "degC", "comm_fail"),  # no value, and never a zero
        ("panel", "run_hours", "5", "h", "good"),
    ]
