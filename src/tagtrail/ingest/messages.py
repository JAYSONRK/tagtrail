"""Turn a topic and a payload into a checked record. Pure logic: no network, clock or disk.

The format is in docs/mqtt-topics.md. Unknown extra fields are accepted and ignored, because
later versions may add optional fields; a different `v` is rejected.
"""

from __future__ import annotations

import re
from datetime import datetime, timezone
from typing import Annotated, Any, Literal

from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    ValidationError,
    model_validator,
)

from tagtrail.collector.events import Event, EventError
from tagtrail.collector.logic import Quality, Reading
from tagtrail.config.models import NAME_PATTERN
from tagtrail.storage import BufferCounts, BufferRecord, EventRecord, Record, TelemetryRecord

MAX_PAYLOAD_BYTES = 65536  # the same limit as the collector's disk buffer

_TIMESTAMP = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{3}Z")


class MessageError(ValueError):
    """The message does not follow the documented format. The text never contains values."""


def _check_timestamp(value: str) -> str:
    if not _TIMESTAMP.fullmatch(value):
        raise ValueError("must look like 2026-01-31T10:00:00.000Z")
    datetime.fromisoformat(value[:-1])  # e.g. month 13
    return value


Name = Annotated[str, Field(pattern=NAME_PATTERN)]
Timestamp = Annotated[str, AfterValidator(_check_timestamp)]


class _Message(BaseModel):
    # strict: "55.1" or true is not a number. extra: see the module docstring.
    model_config = ConfigDict(strict=True, extra="ignore", allow_inf_nan=False)


class _Reading(_Message):
    tag: Name
    value: float | None
    unit: str
    quality: Literal["good", "out_of_range", "comm_fail"]

    @model_validator(mode="after")
    def _check(self) -> _Reading:
        if self.quality == "comm_fail" and self.value is not None:
            raise ValueError("a comm_fail reading must have value null")
        if self.quality == "good" and self.value is None:
            raise ValueError("a good reading must have a value")
        return self


class _Telemetry(_Message):
    v: Literal[1]
    site: Name
    device: Name
    ts: Timestamp
    readings: list[_Reading] = Field(min_length=1)


class _Event(_Message):
    v: Literal[1]
    site: Name
    device: Name
    event_id: str
    type: str
    ts: Timestamp
    data: dict[str, Any] | None = None


# InfluxDB whole numbers have 64 bits.
Count = Annotated[int, Field(ge=0, lt=2**63)]


class _Counts(_Message):
    reading: Count
    event: Count


class _Buffer(_Message):
    v: Literal[1]
    ts: Timestamp
    queued: _Counts
    dropped: _Counts
    refused: _Counts


_MODELS = {"telemetry": _Telemetry, "event": _Event, "buffer": _Buffer}


def subscriptions(prefix: str, site_id: str) -> list[str]:
    base = f"{prefix}/site/{site_id}"
    return [f"{base}/device/+/telemetry", f"{base}/device/+/event", f"{base}/collector/buffer"]


def parse_message(prefix: str, topic: str, payload: bytes, received_at: datetime) -> Record:
    """Raises MessageError if anything is wrong."""
    site, device, kind = _split_topic(prefix, topic)
    if len(payload) > MAX_PAYLOAD_BYTES:
        raise MessageError(f"payload is larger than {MAX_PAYLOAD_BYTES} bytes")
    try:
        message = _MODELS[kind].model_validate_json(payload)
    except ValidationError as exc:
        raise MessageError(_describe(exc)) from None
    ts = datetime.fromisoformat(message.ts[:-1]).replace(tzinfo=timezone.utc)
    if isinstance(message, _Buffer):
        return BufferRecord(site, ts, received_at, _counts_by_kind(message))
    if (message.site, message.device) != (site, device):
        raise MessageError("site or device in the payload does not match the topic")
    if isinstance(message, _Telemetry):
        readings = tuple(
            Reading(r.tag, r.value, r.unit, Quality(r.quality)) for r in message.readings
        )
        return TelemetryRecord(site, device, ts, received_at, readings)
    try:
        event = Event(device, message.type, ts, message.data, message.event_id)
    except EventError as exc:
        raise MessageError(str(exc)) from None
    return EventRecord(site, event, received_at)


def _counts_by_kind(message: _Buffer) -> dict[str, BufferCounts]:
    return {
        kind: BufferCounts(
            getattr(message.queued, kind),
            getattr(message.dropped, kind),
            getattr(message.refused, kind),
        )
        for kind in _Counts.model_fields
    }


def _split_topic(prefix: str, topic: str) -> tuple[str, str, str]:
    """Site, device ("" for the collector's own report) and kind."""
    if topic.startswith(prefix + "/"):
        match topic.removeprefix(prefix + "/").split("/"):
            case ["site", site, "device", device, ("telemetry" | "event") as kind]:
                return site, device, kind
            case ["site", site, "collector", "buffer"]:
                return site, "", "buffer"
    raise MessageError("unexpected topic")


def _describe(exc: ValidationError) -> str:
    """Where and what, without the values: they may hold ids that do not belong in a log."""
    errors = exc.errors(include_input=False, include_url=False, include_context=False)
    shown = [
        f"{'.'.join(str(p) for p in e['loc'] if e['loc'][0] != 'data') or 'message'}: {e['type']}"
        for e in errors[:3]
    ]
    more = f" (and {len(errors) - 3} more)" if len(errors) > 3 else ""
    return "; ".join(shown) + more
