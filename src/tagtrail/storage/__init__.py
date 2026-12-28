"""What the ingest service hands over, and the small interface a storage backend implements.

The real backend is in `tagtrail.storage.influx`. `MemoryStorage` is for tests, `StdoutStorage`
for `--dry-run`; neither keeps anything.
"""

from __future__ import annotations

import sys
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from tagtrail.collector.events import Event
from tagtrail.collector.logic import Reading, format_timestamp


@dataclass(frozen=True)
class TelemetryRecord:
    site: str
    device: str
    ts: datetime  # time at the source
    received_at: datetime  # time the ingest service took the message
    readings: tuple[Reading, ...]


@dataclass(frozen=True)
class EventRecord:
    site: str
    event: Event
    received_at: datetime


@dataclass(frozen=True)
class BufferCounts:
    queued: int
    dropped: int
    refused: int


@dataclass(frozen=True)
class BufferRecord:
    """The collector's report about its own disk buffer."""

    site: str
    ts: datetime
    received_at: datetime
    kinds: dict[str, BufferCounts]  # "reading" and "event"


Record = TelemetryRecord | EventRecord | BufferRecord


class StorageRejected(Exception):
    """The storage will never accept this record, so trying again is pointless."""


class Storage(Protocol):
    """Rules for a backend:

    - Return only when the data is safely stored. The message is acknowledged after that.
    - Raise StorageRejected only if it can never be stored. The record is then counted, logged
      and given up.
    - Raise anything else if it could not be stored now. The same record is then offered again,
      for as long as it takes, so use a timeout inside and never block for ever.
    - The same record can arrive twice, so writing it again must not create a second copy.
      For readings the key is (site, device, tag, ts), for events it is `event_id`, for buffer
      reports (site, kind, ts).
    """

    async def write_telemetry(self, record: TelemetryRecord) -> None: ...

    async def write_event(self, record: EventRecord) -> None: ...

    async def write_buffer(self, record: BufferRecord) -> None: ...


class MemoryStorage:
    """Keeps records in lists. Used by tests."""

    def __init__(self) -> None:
        self.telemetry: list[TelemetryRecord] = []
        self.events: list[EventRecord] = []
        self.buffer: list[BufferRecord] = []

    async def write_telemetry(self, record: TelemetryRecord) -> None:
        self.telemetry.append(record)

    async def write_event(self, record: EventRecord) -> None:
        self.events.append(record)

    async def write_buffer(self, record: BufferRecord) -> None:
        self.buffer.append(record)


class StdoutStorage:
    """Prints one line per reading, event or buffer kind. Used by --dry-run."""

    async def write_telemetry(self, record: TelemetryRecord) -> None:
        for r in record.readings:
            self._print(
                "reading", record.ts, record.site, record.device, r.tag, r.value, r.unit, r.quality
            )

    async def write_event(self, record: EventRecord) -> None:
        e = record.event
        self._print("event", e.ts, record.site, e.device, e.type, e.event_id, e.data)

    async def write_buffer(self, record: BufferRecord) -> None:
        for kind, c in record.kinds.items():
            counts = f"queued={c.queued} dropped={c.dropped} refused={c.refused}"
            self._print("buffer", record.ts, record.site, kind, counts)

    @staticmethod
    def _print(kind: str, ts: datetime, *values: object) -> None:
        text = " ".join(str(getattr(v, "value", v)) for v in values)
        print(f"{kind} {format_timestamp(ts)} {text}", file=sys.stdout, flush=True)
