"""The disk queue on its own (tagtrail.buffer): order, persistence, limits, bad files."""

import ast
import sqlite3
from pathlib import Path

import pytest

from tagtrail.buffer import AddResult, DiskQueue, DiskQueueError, FullPolicy, KindLimit

LIMITS = {
    "reading": KindLimit(3, FullPolicy.DROP_OLDEST),
    "event": KindLimit(2, FullPolicy.REFUSE),
}


def make(tmp_path: Path, **kw) -> DiskQueue:
    return DiskQueue(tmp_path / "q.sqlite3", LIMITS, **kw)


def test_fifo_order_across_kinds(tmp_path):
    q = make(tmp_path)
    q.add("reading", "t/r", "r1")
    q.add("event", "t/e", "e1")
    q.add("reading", "t/r", "r2")
    assert [m.payload for m in q.oldest()] == ["r1", "e1", "r2"]
    assert q.counts() == {"reading": 2, "event": 1}


def test_confirm_removes_only_that_message(tmp_path):
    q = make(tmp_path)
    q.add("reading", "t", "a")
    q.add("reading", "t", "b")
    first = q.oldest(1)[0]
    assert q.confirm(first.id) is True
    assert q.confirm(first.id) is False  # already gone
    assert [m.payload for m in q.oldest()] == ["b"]
    assert len(q) == 1


def test_survives_reopen(tmp_path):
    q = make(tmp_path)
    for i in range(3):
        q.add("reading", "t", f"r{i}")
    q.add("event", "t/event", "e0")
    q.close()
    q2 = make(tmp_path)
    assert [m.payload for m in q2.oldest()] == ["r0", "r1", "r2", "e0"]
    assert q2.counts() == {"reading": 3, "event": 1}


def test_ids_keep_growing_after_reopen(tmp_path):
    """AUTOINCREMENT: a new message never reuses the id of a confirmed one."""
    q = make(tmp_path)
    q.add("reading", "t", "a")
    old = q.oldest()[0].id
    q.confirm(old)
    q.close()
    q2 = make(tmp_path)
    q2.add("reading", "t", "b")
    assert q2.oldest()[0].id > old


def test_readings_full_drops_oldest_and_counts(tmp_path):
    q = make(tmp_path)
    results = [q.add("reading", "t", f"r{i}") for i in range(5)]
    assert results[:3] == [AddResult.STORED] * 3
    assert results[3:] == [AddResult.STORED_DROPPED_OLDEST] * 2
    assert [m.payload for m in q.oldest()] == ["r2", "r3", "r4"]
    assert q.dropped["reading"] == 2
    assert q.counts()["reading"] == 3


def test_events_full_refuses_new_and_keeps_old(tmp_path):
    q = make(tmp_path)
    assert q.add("event", "t", "e0").stored
    assert q.add("event", "t", "e1").stored
    assert q.add("event", "t", "e2") is AddResult.REFUSED_FULL
    assert [m.payload for m in q.oldest()] == ["e0", "e1"]
    assert q.refused["event"] == 1
    assert q.dropped["event"] == 0


def test_full_readings_never_push_out_events(tmp_path):
    q = make(tmp_path)
    q.add("event", "t", "e0")
    for i in range(10):
        q.add("reading", "t", f"r{i}")
    assert [m.payload for m in q.oldest()][0] == "e0"
    assert q.counts() == {"reading": 3, "event": 1}


def test_too_large_is_refused(tmp_path):
    q = make(tmp_path, max_payload_bytes=10)
    assert q.add("reading", "t", "x" * 11) is AddResult.REFUSED_TOO_LARGE
    assert q.refused["reading"] == 1
    assert len(q) == 0


def test_unknown_kind_is_an_error(tmp_path):
    q = make(tmp_path)
    with pytest.raises(ValueError, match="unknown message kind"):
        q.add("alarm", "t", "x")


def test_kind_removed_from_config_is_still_delivered(tmp_path):
    q = make(tmp_path)
    q.add("event", "t", "e0")
    q.close()
    q2 = DiskQueue(tmp_path / "q.sqlite3", {"reading": KindLimit(3, FullPolicy.DROP_OLDEST)})
    assert len(q2) == 1
    msg = q2.oldest()[0]
    assert msg.payload == "e0"
    assert q2.confirm(msg.id)
    assert len(q2) == 0


def test_not_a_database_is_refused_loudly(tmp_path):
    path = tmp_path / "q.sqlite3"
    path.write_bytes(b"this is not sqlite" * 100)
    with pytest.raises(DiskQueueError):
        DiskQueue(path, LIMITS)


def test_newer_format_is_refused(tmp_path):
    path = tmp_path / "q.sqlite3"
    conn = sqlite3.connect(path)
    conn.execute("PRAGMA user_version=99")
    conn.close()
    with pytest.raises(DiskQueueError, match="version 99"):
        DiskQueue(path, LIMITS)


def test_creates_missing_folder(tmp_path):
    q = DiskQueue(tmp_path / "a" / "b" / "q.sqlite3", LIMITS)
    q.add("reading", "t", "x")
    assert (tmp_path / "a" / "b" / "q.sqlite3").exists()


def test_bad_limits_rejected():
    with pytest.raises(ValueError):
        KindLimit(0, FullPolicy.REFUSE)


def test_buffer_package_imports_nothing_else_from_tagtrail():
    """tagtrail.buffer must stay standalone so other tools can reuse it."""
    root = Path(__file__).resolve().parents[1] / "src" / "tagtrail" / "buffer"
    for file in root.glob("*.py"):
        tree = ast.parse(file.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            names = []
            if isinstance(node, ast.Import):
                names = [a.name for a in node.names]
            elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                names = [node.module]
            for name in names:
                assert not name.startswith("tagtrail"), f"{file.name} imports {name}"


def test_second_owner_is_refused(tmp_path):
    q = make(tmp_path)
    q.add("reading", "t", "a")
    with pytest.raises(DiskQueueError):
        make(tmp_path)
    q.close()
    q2 = make(tmp_path)  # free again once the first owner closed it
    assert len(q2) == 1


def test_failed_write_changes_nothing_but_the_refused_counter(tmp_path):
    """Full queue and full disk at once: the oldest message must not vanish uncounted."""
    q = make(tmp_path)
    for i in range(3):
        q.add("reading", "t", f"r{i}")
    pages = q._conn.execute("PRAGMA page_count").fetchone()[0]
    q._conn.execute(f"PRAGMA max_page_count={pages}")
    with pytest.raises(DiskQueueError, match="cannot store"):
        q.add("reading", "t", "x" * 60000)
    assert [m.payload for m in q.oldest()] == ["r0", "r1", "r2"]
    assert q.counts()["reading"] == 3
    assert q.dropped["reading"] == 0
    assert q.refused["reading"] == 1


def test_totals_survive_reopen(tmp_path):
    q = make(tmp_path)
    for i in range(5):
        q.add("reading", "t", f"r{i}")  # limit 3: two dropped
        q.add("event", "t", f"e{i}")  # limit 2: three refused
    q.close()
    q2 = make(tmp_path)
    assert q2.dropped == {"reading": 2, "event": 0}
    assert q2.refused == {"reading": 0, "event": 3}
    q2.add("reading", "t", "r5")
    q2.add("event", "t", "e5")
    q2.close()
    q3 = make(tmp_path)
    assert q3.dropped["reading"] == 3
    assert q3.refused["event"] == 4


def test_refusal_that_cannot_be_written_is_saved_later(tmp_path):
    q = make(tmp_path)
    q._conn.execute("PRAGMA query_only=ON")  # like a dead disk: not even the total is written
    with pytest.raises(DiskQueueError):
        q.add("event", "t", "lost")
    assert q.refused["event"] == 1
    q._conn.execute("PRAGMA query_only=OFF")
    q.add("reading", "t", "r0")  # another kind: still saves the waiting total
    q.close()
    assert make(tmp_path).refused["event"] == 1


def test_file_from_before_the_counters_table_still_opens(tmp_path):
    q = make(tmp_path)
    q.add("reading", "t", "r0")
    q._conn.execute("DROP TABLE counters")
    q.close()
    q2 = make(tmp_path)
    assert [m.payload for m in q2.oldest()] == ["r0"]
    assert q2.dropped == {"reading": 0, "event": 0}
