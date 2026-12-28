"""Events: things that happen once, next to readings, which are sampled again and again.

The first half is pure logic (validate and build an event). `EventPublisher` at the end hands
the finished message to a sink; with the disk buffer enabled that means it is stored on disk
before `emit` returns. tagtrail never interprets `type` or `data`: their meaning belongs to
whoever produces or reads the event. Format: docs/mqtt-topics.md.
"""

from __future__ import annotations

import json
import logging
import re
import uuid
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from tagtrail.collector.logic import format_timestamp
from tagtrail.collector.sinks import Sink
from tagtrail.config.models import NAME_PATTERN

log = logging.getLogger(__name__)

EVENT_PAYLOAD_VERSION = 1
MAX_TYPE_LENGTH = 64
MAX_DATA_BYTES = 4096

_NAME = re.compile(NAME_PATTERN)
_TYPE = re.compile(r"[a-z0-9_]+(\.[a-z0-9_]+)*")

# Events the collector itself produces (collector/runner.py).
DEVICE_REACHABLE = "device.reachable"
DEVICE_UNREACHABLE = "device.unreachable"


class EventError(ValueError):
    """The event does not follow the format in docs/mqtt-topics.md."""


@dataclass(frozen=True)
class Event:
    """One validated event. `event_id` is made here, once, so every resend carries the same id."""

    device: str
    type: str
    ts: datetime
    data: Mapping[str, Any] | None = None
    event_id: str = field(default_factory=lambda: str(uuid.uuid4()))

    def __post_init__(self) -> None:
        if not isinstance(self.device, str) or not _NAME.fullmatch(self.device):
            raise EventError("device must be a valid id (see docs/tag-config.md)")
        if (
            not isinstance(self.type, str)
            or len(self.type) > MAX_TYPE_LENGTH
            or not _TYPE.fullmatch(self.type)
        ):
            raise EventError(
                f"type must be lowercase words separated by dots, at most {MAX_TYPE_LENGTH} "
                "characters"
            )
        if not isinstance(self.ts, datetime) or self.ts.utcoffset() is None:
            raise EventError("ts must be a datetime with a time zone")
        if not _is_uuid(self.event_id):
            raise EventError("event_id must be a UUID in its usual lowercase form")
        if self.data is not None:
            _check_data(self.data)


def _is_uuid(value: object) -> bool:
    try:
        return isinstance(value, str) and str(uuid.UUID(value)) == value
    except ValueError:
        return False


def _check_data(data: Mapping[str, Any]) -> None:
    if not isinstance(data, dict):
        raise EventError("data must be a JSON object")
    try:
        size = len(_to_json(data).encode("utf-8"))
    except (TypeError, ValueError, RecursionError) as exc:
        raise EventError(f"data is not valid JSON: {type(exc).__name__}") from exc
    if size > MAX_DATA_BYTES:
        raise EventError(f"data is {size} bytes, the limit is {MAX_DATA_BYTES}")


def _to_json(value: Mapping[str, Any]) -> str:
    # allow_nan=False: NaN and Infinity are not JSON and would break strict consumers.
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


def event_topic(prefix: str, site_id: str, device_id: str) -> str:
    return f"{prefix}/site/{site_id}/device/{device_id}/event"


def build_event_message(site_id: str, event: Event) -> str:
    """The JSON text that is stored and sent. `data` is left out when there is none."""
    payload: dict[str, Any] = {
        "v": EVENT_PAYLOAD_VERSION,
        "site": site_id,
        "device": event.device,
        "event_id": event.event_id,
        "type": event.type,
        "ts": format_timestamp(event.ts),
    }
    if event.data is not None:
        payload["data"] = event.data
    return _to_json(payload)


class EventPublisher:
    """Hands events to the sink. An event that is not accepted is logged and counted."""

    def __init__(self, site_id: str, sink: Sink, topic_prefix: str) -> None:
        self._site_id = site_id
        self._sink = sink
        self._prefix = topic_prefix
        self.invalid = 0
        self.not_accepted = 0

    async def emit(
        self,
        device: str,
        type: str,  # noqa: A002 - the field is called `type` in the payload
        ts: datetime,
        data: Mapping[str, Any] | None = None,
    ) -> bool:
        """True if the sink accepted the event (with the buffer: it is on disk). Never raises."""
        try:
            event = Event(device, type, ts, data)
            message = build_event_message(self._site_id, event)
        except EventError as exc:
            self.invalid += 1
            # The values are not logged: they may hold ids that do not belong in a log file.
            log.error("event_invalid reason=%s invalid_total=%d", exc, self.invalid)
            return False
        try:
            accepted = await self._sink.publish(
                event_topic(self._prefix, self._site_id, event.device), message
            )
        except Exception:  # noqa: BLE001 - one bad publish must not stop the caller
            log.exception("event_publish_error")
            accepted = False
        if not accepted:
            self.not_accepted += 1
            log.error(
                "event_lost device=%s type=%s event_id=%s lost_total=%d",
                event.device,
                event.type,
                event.event_id,
                self.not_accepted,
            )
        return accepted
