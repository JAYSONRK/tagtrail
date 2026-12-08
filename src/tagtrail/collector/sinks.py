"""Where the collector sends its messages: stdout (dry run), memory (tests) or MQTT."""

from __future__ import annotations

import logging
import sys
import time
from collections.abc import Callable
from typing import Protocol

import aiomqtt

from tagtrail.collector.logic import status_topic
from tagtrail.config import MqttConfig

log = logging.getLogger(__name__)


class Sink(Protocol):
    async def start(self) -> None: ...

    async def publish(self, topic: str, payload: str) -> bool:
        """Send one message. Return True if it was accepted, False if it was lost."""
        ...

    async def stop(self) -> None: ...


class StdoutSink:
    """Prints `topic payload` lines. Used for --dry-run."""

    async def start(self) -> None:
        return None

    async def publish(self, topic: str, payload: str) -> bool:
        print(f"{topic} {payload}", file=sys.stdout, flush=True)
        return True

    async def stop(self) -> None:
        return None


class MemorySink:
    """Keeps messages in a list. Used by tests."""

    def __init__(self) -> None:
        self.messages: list[tuple[str, str]] = []

    async def start(self) -> None:
        return None

    async def publish(self, topic: str, payload: str) -> bool:
        self.messages.append((topic, payload))
        return True

    async def stop(self) -> None:
        return None


class MqttSink:
    """Publishes to an MQTT broker and reconnects with a fixed retry interval.

    LIMITATION (v0.0.1): there is no disk buffer yet. While the broker is unreachable,
    messages are dropped and counted in `dropped`; the collector republishes each tag
    on its next poll so values are not stale for long, but the history in between is lost.
    """

    def __init__(
        self,
        config: MqttConfig,
        site_id: str,
        *,
        username: str | None = None,
        password: str | None = None,
        retry_interval_s: float = 5.0,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self._config = config
        self._username = username
        self._password = password
        self._retry_interval_s = retry_interval_s
        self._monotonic = monotonic
        self._status_topic = status_topic(config.topic_prefix, site_id)
        self._client: aiomqtt.Client | None = None
        self._next_attempt = 0.0
        self._outage_logged = False
        self.dropped = 0

    async def start(self) -> None:
        await self._connect()

    async def stop(self) -> None:
        client, self._client = self._client, None
        if client is None:
            return
        try:
            await client.publish(self._status_topic, "offline", qos=1, retain=True)
        except (aiomqtt.MqttError, OSError):
            pass
        await self._close(client)

    async def publish(self, topic: str, payload: str) -> bool:
        if self._client is None and not await self._connect():
            self._count_drop("broker unreachable")
            return False
        assert self._client is not None
        try:
            await self._client.publish(topic, payload, qos=1)
        except (aiomqtt.MqttError, OSError) as exc:
            client, self._client = self._client, None
            self._next_attempt = self._monotonic() + self._retry_interval_s
            await self._close(client)
            self._count_drop(f"publish failed: {exc}")
            return False
        return True

    async def _connect(self) -> bool:
        now = self._monotonic()
        if now < self._next_attempt:
            return False
        client = aiomqtt.Client(
            hostname=self._config.host,
            port=self._config.port,
            username=self._username,
            password=self._password,
            identifier=self._config.client_id,
            will=aiomqtt.Will(self._status_topic, payload="offline", qos=1, retain=True),
            timeout=5,
        )
        try:
            await client.__aenter__()
            await client.publish(self._status_topic, "online", qos=1, retain=True)
        except (aiomqtt.MqttError, OSError) as exc:
            self._next_attempt = now + self._retry_interval_s
            await self._close(client)
            if not self._outage_logged:
                log.warning(
                    "mqtt_unreachable host=%s port=%s error=%s",
                    self._config.host,
                    self._config.port,
                    exc,
                )
                self._outage_logged = True
            return False
        self._client = client
        if self._outage_logged:
            log.info("mqtt_connected dropped_total=%d", self.dropped)
        self._outage_logged = False
        return True

    def _count_drop(self, reason: str) -> None:
        self.dropped += 1
        if not self._outage_logged:
            log.warning("mqtt_message_dropped reason=%s", reason)
            self._outage_logged = True

    @staticmethod
    async def _close(client: aiomqtt.Client) -> None:
        try:
            await client.__aexit__(None, None, None)
        except Exception:  # noqa: BLE001 - closing a broken connection must never raise
            pass
