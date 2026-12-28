"""Remembers which events were already stored, on disk, so a repeat is recognised after a
restart too.

Only the newest `max_ids` ids are kept. A repeat normally follows its original closely (it is
sent again right after a reconnect or restart), so a large enough window catches it.

The methods are blocking. From asyncio code, call them with `asyncio.to_thread`.
"""

from __future__ import annotations

import sqlite3
import threading
from pathlib import Path

SCHEMA_VERSION = 1


class SeenEventsError(Exception):
    """The file cannot be opened, read or written."""


class SeenEvents:
    def __init__(self, path: str | Path, max_ids: int = 100_000) -> None:
        """`path` may be ":memory:" (nothing is kept)."""
        if max_ids < 1:
            raise ValueError("max_ids must be at least 1")
        self._path = path
        self._max_ids = max_ids
        self._lock = threading.Lock()
        try:
            if str(path) != ":memory:":
                Path(path).parent.mkdir(parents=True, exist_ok=True)
            self._conn = sqlite3.connect(path, check_same_thread=False, timeout=1.0)
            # One owner per file: two ingest services would not see each other's ids in time.
            self._conn.execute("PRAGMA locking_mode=EXCLUSIVE")
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA synchronous=FULL")
            version = self._conn.execute("PRAGMA user_version").fetchone()[0]
            if version not in (0, SCHEMA_VERSION):
                self._conn.close()
                raise SeenEventsError(f"{path}: format version {version} is not supported")
            self._conn.execute(
                "CREATE TABLE IF NOT EXISTS seen "
                "(seq INTEGER PRIMARY KEY AUTOINCREMENT, event_id TEXT NOT NULL UNIQUE)"
            )
            self._conn.execute(f"PRAGMA user_version={SCHEMA_VERSION}")
        except (sqlite3.Error, OSError) as exc:
            raise SeenEventsError(f"{path}: cannot open the file: {exc}") from exc

    def __contains__(self, event_id: str) -> bool:
        with self._lock:
            try:
                row = self._conn.execute(
                    "SELECT 1 FROM seen WHERE event_id = ?", (event_id,)
                ).fetchone()
            except sqlite3.Error as exc:
                raise SeenEventsError(f"{self._path}: cannot read: {exc}") from exc
        return row is not None

    def add(self, event_id: str) -> None:
        with self._lock:
            try:
                with self._conn:  # one transaction
                    self._conn.execute(
                        "INSERT OR IGNORE INTO seen (event_id) VALUES (?)", (event_id,)
                    )
                    self._conn.execute(
                        "DELETE FROM seen WHERE seq <= (SELECT MAX(seq) FROM seen) - ?",
                        (self._max_ids,),
                    )
            except sqlite3.Error as exc:
                raise SeenEventsError(f"{self._path}: cannot write: {exc}") from exc

    def __len__(self) -> int:
        with self._lock:
            return self._conn.execute("SELECT COUNT(*) FROM seen").fetchone()[0]

    def close(self) -> None:
        with self._lock:
            self._conn.close()
