"""Pure logic: decoding, scaling, quality, deadband and payload building.

Nothing here touches the network, the clock or the disk, so it is easy to test.
"""

from __future__ import annotations

import math
import struct
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
from typing import Any

from tagtrail.config import DataType, TagConfig, WordOrder

PAYLOAD_VERSION = 1


class Quality(str, Enum):
    """Quality flag on every reading. A failed read is never reported as zero."""

    GOOD = "good"
    OUT_OF_RANGE = "out_of_range"
    COMM_FAIL = "comm_fail"


@dataclass(frozen=True)
class Reading:
    tag: str
    value: float | None
    unit: str
    quality: Quality


def decode_registers(
    registers: Sequence[int],
    data_type: DataType,
    word_order: WordOrder = WordOrder.BIG,
) -> int | float:
    """Turn raw 16-bit register values into a number. Raises ValueError on bad input."""
    if len(registers) != data_type.words:
        raise ValueError(
            f"expected {data_type.words} register(s) for {data_type.value}, got {len(registers)}"
        )
    if any(not 0 <= r <= 0xFFFF for r in registers):
        raise ValueError("register values must be in 0..65535")
    if data_type.words == 1:
        word = registers[0]
        if data_type is DataType.INT16:
            return struct.unpack(">h", struct.pack(">H", word))[0]
        return word
    if word_order is WordOrder.BIG:
        high, low = registers[0], registers[1]
    else:
        high, low = registers[1], registers[0]
    raw = struct.pack(">HH", high, low)
    if data_type is DataType.UINT32:
        return struct.unpack(">I", raw)[0]
    if data_type is DataType.INT32:
        return struct.unpack(">i", raw)[0]
    return struct.unpack(">f", raw)[0]


def scale_value(raw: float, scale: float, offset: float) -> float:
    """Engineering value = raw * scale + offset (rounded to remove float noise)."""
    return round(raw * scale + offset, 6)


def assess_quality(value: float, eng_min: float | None, eng_max: float | None) -> Quality:
    """Flag values that are not finite or fall outside the configured range."""
    if not math.isfinite(value):
        return Quality.OUT_OF_RANGE
    if eng_min is not None and value < eng_min:
        return Quality.OUT_OF_RANGE
    if eng_max is not None and value > eng_max:
        return Quality.OUT_OF_RANGE
    return Quality.GOOD


def comm_fail_reading(tag: TagConfig) -> Reading:
    return Reading(tag=tag.name, value=None, unit=tag.unit, quality=Quality.COMM_FAIL)


def make_reading(tag: TagConfig, registers: Sequence[int]) -> Reading:
    """Decode, scale and grade one tag. Undecodable data becomes comm_fail."""
    try:
        raw = decode_registers(registers, tag.data_type, tag.word_order)
    except ValueError:
        return comm_fail_reading(tag)
    return grade_value(tag, raw)


def grade_value(tag: TagConfig, raw: float) -> Reading:
    """Scale and grade a number, wherever it came from."""
    value = scale_value(raw, tag.scale, tag.offset)
    quality = assess_quality(value, tag.eng_min, tag.eng_max)
    return Reading(
        tag=tag.name,
        value=value if math.isfinite(value) else None,
        unit=tag.unit,
        quality=quality,
    )


class DeadbandFilter:
    """Decides which readings are worth publishing.

    A reading is published when it is the first for its tag, when its quality changed,
    when it moved more than the deadband from the last published value, or when the
    heartbeat interval has passed (so silence can be told from "no change").
    """

    def __init__(self) -> None:
        self._last: dict[tuple[str, str], tuple[float | None, Quality, float]] = {}

    def should_publish(
        self,
        device_id: str,
        reading: Reading,
        deadband: float,
        heartbeat_s: float,
        now: float,
    ) -> bool:
        key = (device_id, reading.tag)
        last = self._last.get(key)
        if last is None:
            publish = True
        else:
            last_value, last_quality, last_time = last
            if reading.quality != last_quality or now - last_time >= heartbeat_s:
                publish = True
            elif reading.value is None or last_value is None:
                publish = reading.value != last_value
            else:
                delta = abs(reading.value - last_value)
                publish = delta > deadband if deadband > 0 else delta != 0
        if publish:
            self._last[key] = (reading.value, reading.quality, now)
        return publish

    def forget(self, device_id: str, tag_names: Sequence[str]) -> None:
        """Drop state so these tags are published again on the next poll."""
        for name in tag_names:
            self._last.pop((device_id, name), None)


def telemetry_topic(prefix: str, site_id: str, device_id: str) -> str:
    return f"{prefix}/site/{site_id}/device/{device_id}/telemetry"


def status_topic(prefix: str, site_id: str) -> str:
    return f"{prefix}/site/{site_id}/collector/status"


def format_timestamp(ts: datetime) -> str:
    """UTC ISO-8601 with millisecond precision and a trailing Z."""
    return ts.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def build_payload(
    site_id: str,
    device_id: str,
    ts: datetime,
    readings: Sequence[Reading],
) -> dict[str, Any]:
    return {
        "v": PAYLOAD_VERSION,
        "site": site_id,
        "device": device_id,
        "ts": format_timestamp(ts),
        "readings": [
            {"tag": r.tag, "value": r.value, "unit": r.unit, "quality": r.quality.value}
            for r in readings
        ],
    }
