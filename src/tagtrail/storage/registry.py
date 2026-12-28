"""Registry of every site, device and tag that ever sent something (SQLite).

It fills itself from the messages and holds no measurements, only what exists, its unit and when
it was first and last heard. Other programs may read the file while the ingest service runs.

The methods are blocking. From asyncio code, call them with `asyncio.to_thread`.
"""

from __future__ import annotations

import sqlite3
import threading
from dataclasses import dataclass
from pathlib import Path

from tagtrail.collector.logic import format_timestamp
from tagtrail.storage import EventRecord, TelemetryRecord

SCHEMA_VERSION = 1

_SCHEMA = """
CREATE TABLE IF NOT EXISTS devices (
    site TEXT NOT NULL,
    device TEXT NOT NULL,
    first_seen TEXT NOT NULL,
    last_seen TEXT NOT NULL,
    PRIMARY KEY (site, device)
);
CREATE TABLE IF NOT EXISTS tags (
    site TEXT NOT NULL,
    device TEXT NOT NULL,
    tag TEXT NOT NULL,
    unit TEXT NOT NULL,
    first_seen TEXT NOT NULL,
    last_seen TEXT NOT NULL,
    PRIMARY KEY (site, device, tag)
);
"""
# Times are source times in one fixed UTC format, so comparing the text compares the time.
# min/max: an old message that arrives late must not turn the clock back.
_DEVICE = """
INSERT INTO devices VALUES (?, ?, ?, ?)
ON CONFLICT (site, device) DO UPDATE SET
    first_seen = min(first_seen, excluded.first_seen),
    last_seen = max(last_seen, excluded.last_seen)
"""
_TAG = """
INSERT INTO tags VALUES (?, ?, ?, ?, ?, ?)
ON CONFLICT (site, device, tag) DO UPDATE SET
    unit = CASE WHEN excluded.last_seen >= last_seen THEN excluded.unit ELSE unit END,
    first_seen = min(first_seen, excluded.first_seen),
    last_seen = max(last_seen, excluded.last_seen)
"""


class RegistryError(Exception):
    """The file cannot be opened, read or written."""


@dataclass(frozen=True)
class RegistryEntry:
    """`tag` is None for the device itself."""

    site: str
    device: str
    tag: str | None
    unit: str | None
    first_seen: str
    last_seen: str


class Registry:
    def __init__(self, path: str | Path) -> None:
        self._path = path
        self._lock = threading.Lock()
        try:
            Path(path).parent.mkdir(parents=True, exist_ok=True)
            self._conn = sqlite3.connect(path, check_same_thread=False, timeout=1.0)
            self._conn.execute("PRAGMA journal_mode=WAL")
            # NORMAL: a power cut can undo the last updates. The next message repeats them.
            self._conn.execute("PRAGMA synchronous=NORMAL")
            version = self._conn.execute("PRAGMA user_version").fetchone()[0]
            if version not in (0, SCHEMA_VERSION):
                self._conn.close()
                raise RegistryError(f"{path}: format version {version} is not supported")
            self._conn.executescript(_SCHEMA)
            self._conn.execute(f"PRAGMA user_version={SCHEMA_VERSION}")
        except (sqlite3.Error, OSError) as exc:
            raise RegistryError(f"{path}: cannot open the file: {exc}") from exc

    def note(self, record: TelemetryRecord | EventRecord) -> None:
        """Remember who sent this record."""
        if isinstance(record, EventRecord):
            device, ts, readings = record.event.device, record.event.ts, ()
        else:
            device, ts, readings = record.device, record.ts, record.readings
        seen = format_timestamp(ts)
        with self._lock:
            try:
                with self._conn:  # one transaction
                    self._conn.execute(_DEVICE, (record.site, device, seen, seen))
                    self._conn.executemany(
                        _TAG,
                        [(record.site, device, r.tag, r.unit, seen, seen) for r in readings],
                    )
            except sqlite3.Error as exc:
                raise RegistryError(f"{self._path}: cannot write: {exc}") from exc

    def entries(self) -> list[RegistryEntry]:
        """Every device, each followed by its tags."""
        with self._lock:
            try:
                rows = self._conn.execute(
                    "SELECT site, device, NULL AS tag, NULL AS unit, first_seen, last_seen "
                    "FROM devices UNION ALL "
                    "SELECT site, device, tag, unit, first_seen, last_seen FROM tags "
                    "ORDER BY site, device, tag"  # NULL sorts first
                ).fetchall()
            except sqlite3.Error as exc:
                raise RegistryError(f"{self._path}: cannot read: {exc}") from exc
        return [RegistryEntry(*row) for row in rows]

    def close(self) -> None:
        with self._lock:
            self._conn.close()
