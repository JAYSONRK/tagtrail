"""Store-and-forward in front of another sink (normally MQTT).

The collector hands every message to `BufferedSink.publish`, which only writes it to the disk
queue and returns. A background task sends queued messages, oldest first, through the inner
sink and removes each one only after the inner sink reports it delivered (for MQTT: the broker
acknowledged it at QoS 1). If the broker is down, messages wait on disk and go out in order
when it returns, also after a collector restart.

Buffer-full rule (docs/mqtt-topics.md): readings and events have separate limits. Full of
readings: the oldest readings are dropped and counted. Full of events: new events are refused
and counted, never dropped silently. Counters are published, retained, on the buffer topic.
"""

from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime, timezone

from tagtrail.buffer import AddResult, DiskQueue, DiskQueueError
from tagtrail.collector.sinks import Sink

log = logging.getLogger(__name__)

KIND_READING = "reading"
KIND_EVENT = "event"
BUFFER_PAYLOAD_VERSION = 1


def message_kind(topic: str) -> str:
    """Events go to `.../event`; everything else the collector sends is a reading."""
    return KIND_EVENT if topic.endswith("/event") else KIND_READING


def buffer_topic(prefix: str, site_id: str) -> str:
    return f"{prefix}/site/{site_id}/collector/buffer"


class BufferedSink:
    def __init__(
        self,
        inner: Sink,
        queue: DiskQueue,
        status_topic: str,
        *,
        batch_size: int = 100,
        retry_interval_s: float = 1.0,
        idle_wait_s: float = 1.0,
        status_interval_s: float = 30.0,
    ) -> None:
        self._inner = inner
        self._queue = queue
        self._status_topic = status_topic
        self._batch_size = batch_size
        self._retry_interval_s = retry_interval_s
        self._idle_wait_s = idle_wait_s
        self._status_interval_s = status_interval_s
        self._wake = asyncio.Event()
        self._stopping = asyncio.Event()
        self._tasks: list[asyncio.Task[None]] = []
        self._drop_logged: set[str] = set()
        self.sent = 0

    async def start(self) -> None:
        await self._inner.start()
        queued = await asyncio.to_thread(self._queue.counts)
        if any(queued.values()):
            log.info("buffer_resume queued=%s", queued)
        self._stopping.clear()
        self._tasks = [
            asyncio.create_task(self._drain_forever(), name="buffer-drain"),
            asyncio.create_task(self._report_forever(), name="buffer-status"),
        ]

    async def stop(self) -> None:
        self._stopping.set()
        self._wake.set()
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks = []
        await self._publish_status()
        await self._inner.stop()
        await asyncio.to_thread(self._queue.close)

    async def publish(self, topic: str, payload: str) -> bool:
        """Store the message on disk. True if stored, False if it was refused."""
        kind = message_kind(topic)
        try:
            result = await asyncio.to_thread(self._queue.add, kind, topic, payload)
        except DiskQueueError as exc:
            log.error(
                "buffer_refused kind=%s reason=storage_error refused_total=%d error=%s",
                kind,
                self._queue.refused[kind],
                exc,
            )
            return False
        if result is AddResult.STORED_DROPPED_OLDEST:
            dropped = self._queue.dropped[kind]
            # The total survives restarts: log the first drop of this run, then every 1000th.
            if kind not in self._drop_logged or dropped % 1000 == 0:
                self._drop_logged.add(kind)
                log.warning("buffer_full_dropping_oldest kind=%s dropped_total=%d", kind, dropped)
        elif not result.stored:
            log.error(
                "buffer_refused kind=%s reason=%s refused_total=%d topic=%s",
                kind,
                result.value,
                self._queue.refused[kind],
                topic,
            )
            return False
        self._wake.set()
        return True

    def stats(self) -> dict[str, object]:
        return {
            "v": BUFFER_PAYLOAD_VERSION,
            "ts": _utc_iso(),
            "queued": self._queue.counts(),
            "dropped": dict(self._queue.dropped),
            "refused": dict(self._queue.refused),
        }

    async def drain_once(self) -> int:
        """Send one batch. Returns how many were delivered; stops at the first failure."""
        batch = await asyncio.to_thread(self._queue.oldest, self._batch_size)
        delivered = 0
        for message in batch:
            try:
                ok = await self._inner.publish(message.topic, message.payload)
            except Exception:  # noqa: BLE001 - a broken inner sink must not kill the drain task
                log.exception("buffer_send_error")
                ok = False
            if not ok:
                break
            await asyncio.to_thread(self._queue.confirm, message.id)
            delivered += 1
        self.sent += delivered
        if batch and delivered < len(batch):
            raise _SendFailed
        return delivered

    async def _drain_forever(self) -> None:
        while not self._stopping.is_set():
            try:
                delivered = await self.drain_once()
            except _SendFailed:
                await self._sleep(self._retry_interval_s)
                continue
            except Exception:  # noqa: BLE001 - e.g. a disk error: log, wait, try again
                log.exception("buffer_drain_error")
                await self._sleep(self._retry_interval_s)
                continue
            if delivered == 0:
                self._wake.clear()
                try:
                    await asyncio.wait_for(self._wake.wait(), timeout=self._idle_wait_s)
                except asyncio.TimeoutError:
                    pass

    async def _report_forever(self) -> None:
        while not self._stopping.is_set():
            await self._publish_status()
            await self._sleep(self._status_interval_s)

    async def _publish_status(self) -> None:
        """Counters, retained, sent directly (not queued): they describe the queue itself."""
        payload = json.dumps(await asyncio.to_thread(self.stats), separators=(",", ":"))
        send = getattr(self._inner, "publish_retained", self._inner.publish)
        try:
            await send(self._status_topic, payload)
        except Exception:  # noqa: BLE001 - status is best effort
            log.debug("buffer_status_not_sent", exc_info=True)

    async def _sleep(self, seconds: float) -> None:
        try:
            await asyncio.wait_for(self._stopping.wait(), timeout=seconds)
        except asyncio.TimeoutError:
            pass


class _SendFailed(Exception):
    """The inner sink did not accept a message; retry later."""


def _utc_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
