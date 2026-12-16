"""Disk-backed FIFO queue on SQLite (standard library only).

Interface, in short:
    add(kind, topic, payload)   store one message; returns what happened
    oldest(limit)               the oldest messages, in the order they were added
    confirm(message_id)         remove a message after it was delivered

Every message has a *kind* (for example "reading" or "event"). Each kind has its own size
limit and its own rule for what happens when that limit is reached:

    FullPolicy.DROP_OLDEST  the oldest message of that kind is removed to make room (counted)
    FullPolicy.REFUSE       the new message is refused (counted); nothing stored is lost

A message is only removed by `confirm` (or by DROP_OLDEST), so anything not confirmed is
still there after a crash or restart. Delivery is therefore at-least-once: if the process
stops after delivering a message but before confirming it, that message is delivered again.

Only one DiskQueue (one process) can own a queue file at a time; a second one gets
DiskQueueError.

The methods are blocking (each one is a short SQLite transaction). From asyncio code, call
them with `asyncio.to_thread`. One DiskQueue object may be used from several threads.
"""

from __future__ import annotations

import sqlite3
import threading
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from enum import Enum
from pathlib import Path

SCHEMA_VERSION = 1


class DiskQueueError(Exception):
    """The queue file cannot be opened or has an unknown format."""


class FullPolicy(str, Enum):
    DROP_OLDEST = "drop_oldest"
    REFUSE = "refuse"


class AddResult(str, Enum):
    STORED = "stored"
    STORED_DROPPED_OLDEST = "stored_dropped_oldest"
    REFUSED_FULL = "refused_full"
    REFUSED_TOO_LARGE = "refused_too_large"

    @property
    def stored(self) -> bool:
        return self in (AddResult.STORED, AddResult.STORED_DROPPED_OLDEST)


@dataclass(frozen=True)
class KindLimit:
    max_messages: int
    when_full: FullPolicy

    def __post_init__(self) -> None:
        if self.max_messages < 1:
            raise ValueError("max_messages must be at least 1")


@dataclass(frozen=True)
class Message:
    id: int
    kind: str
    topic: str
    payload: str
    created_at: float


_SCHEMA = """
CREATE TABLE IF NOT EXISTS messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    kind TEXT NOT NULL,
    topic TEXT NOT NULL,
    payload TEXT NOT NULL,
    created_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS messages_kind_id ON messages (kind, id);
"""


class DiskQueue:
    """A bounded, persistent FIFO queue. See the module docstring."""

    def __init__(
        self,
        path: str | Path,
        limits: Mapping[str, KindLimit],
        *,
        max_payload_bytes: int = 65536,
        clock: Callable[[], float] = time.time,
    ) -> None:
        if not limits:
            raise ValueError("at least one kind must be configured")
        if max_payload_bytes < 1:
            raise ValueError("max_payload_bytes must be at least 1")
        self.path = Path(path)
        self._limits = dict(limits)
        self._max_payload_bytes = max_payload_bytes
        self._clock = clock
        self._lock = threading.Lock()
        self._conn = self._open()
        self._counts = self._load_counts()
        # Counters since this object was created (not kept across restarts).
        self.dropped: dict[str, int] = {k: 0 for k in self._limits}
        self.refused: dict[str, int] = {k: 0 for k in self._limits}

    # -- public interface -------------------------------------------------------------

    def add(self, kind: str, topic: str, payload: str) -> AddResult:
        limit = self._limit(kind)
        if len(payload.encode("utf-8")) > self._max_payload_bytes:
            with self._lock:
                self.refused[kind] += 1
            return AddResult.REFUSED_TOO_LARGE
        with self._lock:
            result = AddResult.STORED
            with self._conn:  # one transaction
                if self._counts[kind] >= limit.max_messages:
                    if limit.when_full is FullPolicy.REFUSE:
                        self.refused[kind] += 1
                        return AddResult.REFUSED_FULL
                    removed = self._conn.execute(
                        "DELETE FROM messages WHERE id = "
                        "(SELECT id FROM messages WHERE kind = ? ORDER BY id LIMIT 1)",
                        (kind,),
                    ).rowcount
                    self._counts[kind] -= removed
                    self.dropped[kind] += removed
                    result = AddResult.STORED_DROPPED_OLDEST
                self._conn.execute(
                    "INSERT INTO messages (kind, topic, payload, created_at) VALUES (?, ?, ?, ?)",
                    (kind, topic, payload, self._clock()),
                )
            self._counts[kind] += 1
            return result

    def oldest(self, limit: int = 100) -> list[Message]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT id, kind, topic, payload, created_at FROM messages ORDER BY id LIMIT ?",
                (limit,),
            ).fetchall()
        return [Message(*row) for row in rows]

    def confirm(self, message_id: int) -> bool:
        """Remove a delivered message. Returns False if it was already gone."""
        with self._lock:
            with self._conn:
                row = self._conn.execute(
                    "SELECT kind FROM messages WHERE id = ?", (message_id,)
                ).fetchone()
                if row is None:
                    return False
                self._conn.execute("DELETE FROM messages WHERE id = ?", (message_id,))
            if row[0] in self._counts:
                self._counts[row[0]] -= 1
            else:
                self._unknown_kinds -= 1
            return True

    def counts(self) -> dict[str, int]:
        """Number of stored messages per configured kind."""
        with self._lock:
            return dict(self._counts)

    def __len__(self) -> int:
        with self._lock:
            return sum(self._counts.values()) + self._unknown_kinds

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    # -- internals --------------------------------------------------------------------

    def _limit(self, kind: str) -> KindLimit:
        try:
            return self._limits[kind]
        except KeyError:
            raise ValueError(f"unknown message kind {kind!r}") from None

    def _open(self) -> sqlite3.Connection:
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            conn = sqlite3.connect(self.path, check_same_thread=False, timeout=1.0)
            # One owner per file: a second process (for example a stray second collector)
            # cannot open the same queue, which would deliver and delete messages twice.
            conn.execute("PRAGMA locking_mode=EXCLUSIVE")
            conn.execute("PRAGMA journal_mode=WAL")
            # FULL: a committed message survives a power cut, at the cost of more disk writes.
            conn.execute("PRAGMA synchronous=FULL")
            version = conn.execute("PRAGMA user_version").fetchone()[0]
            if version not in (0, SCHEMA_VERSION):
                conn.close()
                raise DiskQueueError(
                    f"{self.path}: queue format version {version} is not supported "
                    f"(expected {SCHEMA_VERSION})"
                )
            conn.executescript(_SCHEMA)
            conn.execute(f"PRAGMA user_version={SCHEMA_VERSION}")
            check = conn.execute("PRAGMA quick_check").fetchone()[0]
            if check != "ok":
                conn.close()
                raise DiskQueueError(f"{self.path}: the queue file is damaged: {check}")
        except (sqlite3.Error, OSError) as exc:
            raise DiskQueueError(f"{self.path}: cannot open the queue file: {exc}") from exc
        return conn

    def _load_counts(self) -> dict[str, int]:
        counts = {k: 0 for k in self._limits}
        self._unknown_kinds = 0
        for kind, n in self._conn.execute("SELECT kind, COUNT(*) FROM messages GROUP BY kind"):
            if kind in counts:
                counts[kind] = n
            else:
                # Left from an older configuration: still delivered, just not limited.
                self._unknown_kinds += n
        return counts
