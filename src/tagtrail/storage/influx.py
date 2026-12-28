"""InfluxDB 2.x storage backend, over its HTTP write API (standard library only).

Data model, the same for every kind of project:

    reading  tags: site, device, tag    fields: value, unit, quality, received_ms
    event    tags: site, device, type   fields: event_id, data, received_ms
    buffer   tags: site, kind           fields: queued, dropped, refused, received_ms

A point in InfluxDB is identified by measurement, tags and time; writing it again overwrites it.
For a reading that is what we want. Two different events could share the same millisecond,
though, and one would replace the other. So an event's time gets an offset below one
millisecond, calculated from its `event_id`: the same event always lands on the same point, and
different events on different ones. (`event_id` is not a tag: every new tag value costs the
database memory for ever.)
"""

from __future__ import annotations

import asyncio
import hashlib
import http.client
import json
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone

from tagtrail.storage import BufferRecord, EventRecord, StorageRejected, TelemetryRecord

_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
# These answers mean "this data will never be accepted". Everything else (no connection, wrong
# token, missing bucket, overload) can be repaired, so the record is offered again.
_REJECTED = {400, 413, 422}


class InfluxError(Exception):
    """The write did not succeed but may succeed later."""


class InfluxStorage:
    def __init__(
        self, url: str, org: str, bucket: str, token: str, *, timeout_s: float = 10.0
    ) -> None:
        if not url.startswith(("http://", "https://")):
            raise ValueError("the InfluxDB URL must start with http:// or https://")
        query = urllib.parse.urlencode({"org": org, "bucket": bucket, "precision": "ns"})
        self._url = f"{url.rstrip('/')}/api/v2/write?{query}"
        self._token = token
        self._timeout_s = timeout_s

    async def write_telemetry(self, record: TelemetryRecord) -> None:
        await asyncio.to_thread(self._write, telemetry_lines(record))

    async def write_event(self, record: EventRecord) -> None:
        await asyncio.to_thread(self._write, event_line(record))

    async def write_buffer(self, record: BufferRecord) -> None:
        await asyncio.to_thread(self._write, buffer_lines(record))

    def _write(self, lines: str) -> None:
        request = urllib.request.Request(
            self._url,
            data=lines.encode("utf-8"),
            method="POST",
            headers={
                "Authorization": f"Token {self._token}",
                "Content-Type": "text/plain; charset=utf-8",
            },
        )
        try:
            with urllib.request.urlopen(request, timeout=self._timeout_s) as response:
                status = response.status
        except urllib.error.HTTPError as exc:
            with exc:
                detail = f"InfluxDB answered {exc.code} ({_error_code(exc)})"
            if exc.code in _REJECTED:
                raise StorageRejected(detail) from None
            raise InfluxError(detail) from None
        except (OSError, http.client.HTTPException) as exc:
            raise InfluxError(f"no answer from InfluxDB: {exc}") from exc
        if status != 204:
            raise InfluxError(f"InfluxDB answered {status} instead of 204")


def _error_code(response: urllib.error.HTTPError) -> str:
    """The short error code only: the full message can contain the data itself."""
    try:
        return str(json.loads(response.read(65536))["code"])[:64]
    except (ValueError, KeyError, TypeError, OSError, http.client.HTTPException):
        return "no details"


# -- line protocol (pure) -----------------------------------------------------------------
# Site, device, tag and event type can only hold letters, digits, "_", "-" and ".", so they
# need no escaping. Free text goes into string fields, which do.


def telemetry_lines(record: TelemetryRecord) -> str:
    time_ns = _epoch_ns(record.ts)
    received = _received(record.received_at)
    lines = []
    for r in record.readings:
        # No value: the field is left out. It must never look like a zero.
        value = "" if r.value is None else f"value={float(r.value)!r},"
        lines.append(
            f"reading,site={record.site},device={record.device},tag={r.tag} "
            f"{value}unit={_text(r.unit)},quality={_text(r.quality.value)},{received} {time_ns}"
        )
    return "\n".join(lines)


def event_line(record: EventRecord) -> str:
    e = record.event
    data = ""
    if e.data is not None:
        text = json.dumps(e.data, separators=(",", ":"), ensure_ascii=False)
        data = f"data={_text(text)},"
    return (
        f"event,site={record.site},device={e.device},type={e.type} "
        f"event_id={_text(e.event_id)},{data}{_received(record.received_at)} "
        f"{_epoch_ns(e.ts) + event_offset_ns(e.event_id)}"
    )


def buffer_lines(record: BufferRecord) -> str:
    return "\n".join(
        f"buffer,site={record.site},kind={kind} "
        f"queued={c.queued}i,dropped={c.dropped}i,refused={c.refused}i,"
        f"{_received(record.received_at)} {_epoch_ns(record.ts)}"
        for kind, c in record.kinds.items()
    )


def event_offset_ns(event_id: str) -> int:
    """0 to 999,999 ns, always the same for the same event."""
    digest = hashlib.sha256(event_id.encode()).digest()
    return int.from_bytes(digest[:8], "big") % 1_000_000


def _received(received_at: datetime) -> str:
    return f"received_ms={_epoch_ns(received_at) // 1_000_000}i"


def _epoch_ns(ts: datetime) -> int:
    # Whole numbers only: a float cannot hold today's time in nanoseconds exactly.
    return (ts - _EPOCH) // timedelta(microseconds=1) * 1000


def _text(value: str) -> str:
    escaped = value.replace("\\", "\\\\").replace('"', '\\"')
    return f'"{escaped}"'
