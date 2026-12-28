"""The ingest service: broker -> check -> drop duplicate events -> storage -> acknowledge.

The order matters. A message is acknowledged to the broker only after storage has it, and the
session is persistent, so whatever is not acknowledged is delivered again: after a crash, a
restart or a lost connection. That can deliver a message twice but never lose it. Repeated
events are recognised by `event_id`; a repeated reading overwrites itself in storage.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path

import aiomqtt

from tagtrail.config import MqttConfig
from tagtrail.ingest.dedupe import SeenEvents, SeenEventsError
from tagtrail.ingest.messages import MessageError, parse_message, subscriptions
from tagtrail.storage import (
    BufferRecord,
    EventRecord,
    Record,
    Storage,
    StorageRejected,
    TelemetryRecord,
)
from tagtrail.storage.registry import Registry, RegistryError

log = logging.getLogger(__name__)


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


@dataclass
class IngestStats:
    """Counted since the service started."""

    telemetry: int = 0  # telemetry messages stored
    events: int = 0  # events stored
    buffer: int = 0  # buffer reports stored
    duplicates: int = 0  # repeated events, not stored again
    rejected: int = 0  # messages that break the documented format
    storage_rejected: int = 0  # correct messages that storage will never accept


class MessageHandler:
    """Handles one message from start to end. Knows nothing about MQTT connections."""

    def __init__(
        self,
        prefix: str,
        storage: Storage,
        seen: SeenEvents,
        *,
        registry: Registry | None = None,
        retry_min_s: float = 1.0,
        retry_max_s: float = 30.0,
        clock: Callable[[], datetime] = _utcnow,
    ) -> None:
        self._prefix = prefix
        self._storage = storage
        self._seen = seen
        self._registry = registry
        self._retry_min_s = retry_min_s
        self._retry_max_s = retry_max_s
        self._clock = clock
        self.stats = IngestStats()

    async def handle(self, topic: str, payload: bytes, stop: asyncio.Event) -> bool:
        """True when the message is finished and may be acknowledged. False only if `stop` was
        set while storage was unavailable: leave the message with the broker."""
        try:
            record = parse_message(self._prefix, topic, payload, self._clock())
        except MessageError as exc:
            # It will not get better by trying again, and it must not block the ones behind it.
            self.stats.rejected += 1
            log.error(
                "message_rejected topic=%r reason=%s rejected_total=%d",
                topic,
                exc,
                self.stats.rejected,
            )
            return True
        try:
            return await self._handle_record(topic, record, stop)
        except StorageRejected as exc:
            self.stats.storage_rejected += 1
            log.error(
                "record_refused_by_storage topic=%r reason=%s refused_total=%d",
                topic,
                exc,
                self.stats.storage_rejected,
            )
            return True

    async def _handle_record(self, topic: str, record: Record, stop: asyncio.Event) -> bool:
        if isinstance(record, BufferRecord):
            # Kept by the broker, so it arrives again after every reconnect: same time, same point.
            if not await self._store(lambda: self._storage.write_buffer(record), stop):
                return False
            self.stats.buffer += 1
            return True
        if not isinstance(record, EventRecord):
            if not await self._store(lambda: self._storage.write_telemetry(record), stop):
                return False
            self.stats.telemetry += 1
            await self._register(record)
            return True
        event_id = record.event.event_id
        if await self._is_duplicate(event_id):
            self.stats.duplicates += 1
            log.info("event_duplicate topic=%r event_id=%s", topic, event_id)
            return True
        # Store first, remember second. The other way round, a crash in between would make the
        # repeat look like a duplicate, and the event would be lost.
        if not await self._store(lambda: self._storage.write_event(record), stop):
            return False
        self.stats.events += 1
        await self._remember(event_id)
        await self._register(record)
        return True

    async def _store(self, write: Callable[[], Awaitable[None]], stop: asyncio.Event) -> bool:
        """Try until it works. Waiting here also stops new messages: the broker keeps them."""
        delay = self._retry_min_s
        failed = False
        while True:
            try:
                await write()
            except StorageRejected:
                raise
            except Exception as exc:  # noqa: BLE001 - whatever went wrong, the data must not be lost
                if not failed:
                    log.error("storage_unavailable error=%s: %s", type(exc).__name__, exc)
                failed = True
            else:
                if failed:
                    log.info("storage_available")
                return True
            if await wait_or_stop(stop, delay):
                return False
            delay = min(delay * 2, self._retry_max_s)

    # If the id file fails, a possible duplicate is better than a lost event.

    async def _is_duplicate(self, event_id: str) -> bool:
        try:
            return await asyncio.to_thread(self._seen.__contains__, event_id)
        except SeenEventsError as exc:
            log.error("dedupe_unavailable error=%s", exc)
            return False

    async def _remember(self, event_id: str) -> None:
        try:
            await asyncio.to_thread(self._seen.add, event_id)
        except SeenEventsError as exc:
            log.error("dedupe_unavailable error=%s", exc)

    async def _register(self, record: TelemetryRecord | EventRecord) -> None:
        """The data is already safe, and the next message repeats this: never hold up for it."""
        if self._registry is None:
            return
        try:
            await asyncio.to_thread(self._registry.note, record)
        except RegistryError as exc:
            log.error("registry_unavailable error=%s", exc)


async def run_ingest(
    mqtt: MqttConfig,
    site_id: str,
    handler: MessageHandler,
    stop: asyncio.Event,
    *,
    username: str | None = None,
    password: str | None = None,
    persistent: bool = True,
    ready_file: Path | None = None,
    retry_min_s: float = 1.0,
    retry_max_s: float = 30.0,
    stats_interval_s: float = 60.0,
) -> None:
    """Run until `stop` is set; reconnects with growing pauses.

    `persistent=False` (dry run) uses a throwaway session, so it takes nothing away from the
    real service.

    `ready_file` exists while the service is subscribed. The Compose files use it as a health
    check, so the collector starts only once the broker keeps messages for us.
    """
    reporter = asyncio.create_task(_report(handler, stop, stats_interval_s))
    delay = retry_min_s
    outage_logged = False
    _set_ready(ready_file, False)
    try:
        while not stop.is_set():
            client = aiomqtt.Client(
                mqtt.host,
                mqtt.port,
                username=username,
                password=password,
                # The broker finds our waiting messages by this id, so it must never change.
                identifier=f"tagtrail-ingest-{site_id}" if persistent else None,
                clean_session=not persistent,
                timeout=5,
            )
            _use_manual_ack(client)
            try:
                async with client:
                    await _subscribe(client, subscriptions(mqtt.topic_prefix, site_id))
                    _set_ready(ready_file, True)
                    log.info("ingest_connected host=%s port=%s", mqtt.host, mqtt.port)
                    delay = retry_min_s
                    outage_logged = False
                    await _consume(client, handler, stop)
            except (aiomqtt.MqttError, OSError) as exc:
                _set_ready(ready_file, False)
                if not outage_logged:
                    log.warning("mqtt_unavailable error=%s", exc)
                    outage_logged = True
                if await wait_or_stop(stop, delay):
                    break
                delay = min(delay * 2, retry_max_s)
    finally:
        _set_ready(ready_file, False)
        reporter.cancel()
        await asyncio.gather(reporter, return_exceptions=True)
        log.info("ingest_stats %s", asdict(handler.stats))


async def _consume(client: aiomqtt.Client, handler: MessageHandler, stop: asyncio.Event) -> None:
    """One message at a time, so the order is kept."""
    stopping = asyncio.ensure_future(stop.wait())
    try:
        while not stop.is_set():
            following = asyncio.ensure_future(anext(client.messages))
            await asyncio.wait({following, stopping}, return_when=asyncio.FIRST_COMPLETED)
            if not following.done():
                following.cancel()
                await asyncio.gather(following, return_exceptions=True)
                return
            message = following.result()
            if await handler.handle(str(message.topic), message.payload, stop):
                _ack(client, message)
    finally:
        stopping.cancel()


async def _subscribe(client: aiomqtt.Client, topics: list[str]) -> None:
    granted = await client.subscribe([(topic, 1) for topic in topics])
    if any(getattr(code, "is_failure", code == 128) for code in granted):
        raise aiomqtt.MqttError("the broker refused the subscription (check its access rules)")


# aiomqtt acknowledges a message as soon as it arrives and has no option to wait. The library
# below it (paho) has one, so these two functions reach through. Keep it to these two.


def _use_manual_ack(client: aiomqtt.Client) -> None:
    client._client.manual_ack_set(True)


def _ack(client: aiomqtt.Client, message: aiomqtt.Message) -> None:
    # If the connection is gone this does nothing, and the broker delivers the message again.
    client._client.ack(message.mid, message.qos)


def _set_ready(path: Path | None, ready: bool) -> None:
    if path is None:
        return
    try:
        if ready:
            path.touch()
        else:
            path.unlink(missing_ok=True)
    except OSError as exc:
        log.error("ready_file_error error=%s", exc)


async def _report(handler: MessageHandler, stop: asyncio.Event, interval_s: float) -> None:
    while not await wait_or_stop(stop, interval_s):
        log.info("ingest_stats %s", asdict(handler.stats))


async def wait_or_stop(stop: asyncio.Event, seconds: float) -> bool:
    """True if `stop` was set, False if the time passed."""
    try:
        await asyncio.wait_for(stop.wait(), timeout=seconds)
    except asyncio.TimeoutError:
        return False
    return True
