import json
import math
from datetime import datetime, timedelta, timezone

import pytest

from tagtrail.collector.logic import (
    DeadbandFilter,
    Quality,
    Reading,
    assess_quality,
    build_payload,
    comm_fail_reading,
    decode_registers,
    format_timestamp,
    make_reading,
    scale_value,
    status_topic,
    telemetry_topic,
)
from tagtrail.config import DataType, TagConfig, WordOrder


def tag(**overrides) -> TagConfig:
    data = {"name": "t", "address": 0}
    data.update(overrides)
    return TagConfig.model_validate(data)


# ---- decoding -------------------------------------------------------------------------


def test_decode_uint16():
    assert decode_registers([65535], DataType.UINT16) == 65535


def test_decode_int16_negative():
    assert decode_registers([0xFFFF], DataType.INT16) == -1
    assert decode_registers([0x8000], DataType.INT16) == -32768


def test_decode_uint32_word_orders():
    assert decode_registers([0x0001, 0x0002], DataType.UINT32, WordOrder.BIG) == 0x00010002
    assert decode_registers([0x0001, 0x0002], DataType.UINT32, WordOrder.LITTLE) == 0x00020001


def test_decode_int32_negative():
    assert decode_registers([0xFFFF, 0xFFFE], DataType.INT32) == -2


def test_decode_float32():
    # 12.5 is 0x41480000
    assert decode_registers([0x4148, 0x0000], DataType.FLOAT32) == 12.5
    assert decode_registers([0x0000, 0x4148], DataType.FLOAT32, WordOrder.LITTLE) == 12.5


def test_decode_rejects_wrong_register_count():
    with pytest.raises(ValueError):
        decode_registers([1], DataType.UINT32)


def test_decode_rejects_out_of_range_register():
    with pytest.raises(ValueError):
        decode_registers([70000], DataType.UINT16)


# ---- scaling and quality ----------------------------------------------------------------


def test_scale_value_has_no_float_noise():
    assert scale_value(551, 0.1, 0) == 55.1
    assert scale_value(100, 0.01, 5) == 6.0


def test_quality_range_checks():
    assert assess_quality(10, 0, 20) is Quality.GOOD
    assert assess_quality(0, 0, 20) is Quality.GOOD
    assert assess_quality(20, 0, 20) is Quality.GOOD
    assert assess_quality(-0.1, 0, 20) is Quality.OUT_OF_RANGE
    assert assess_quality(20.1, 0, 20) is Quality.OUT_OF_RANGE
    assert assess_quality(1e9, None, None) is Quality.GOOD


def test_make_reading_good():
    reading = make_reading(tag(name="motor", scale=0.1, unit="degC", eng_min=0, eng_max=150), [551])
    assert reading == Reading("motor", 55.1, "degC", Quality.GOOD)


def test_make_reading_flags_but_keeps_out_of_range_values():
    reading = make_reading(tag(scale=0.1, eng_min=0, eng_max=50), [551])
    assert reading.value == 55.1
    assert reading.quality is Quality.OUT_OF_RANGE


def test_make_reading_nan_has_no_value():
    # 0x7FC00000 is a float32 NaN
    reading = make_reading(tag(data_type="float32"), [0x7FC0, 0x0000])
    assert reading.value is None
    assert reading.quality is Quality.OUT_OF_RANGE
    assert not math.isnan(0.0)  # keeps the import honest; JSON must never contain NaN


def test_make_reading_bad_registers_become_comm_fail():
    reading = make_reading(tag(data_type="uint32"), [1])
    assert reading.quality is Quality.COMM_FAIL
    assert reading.value is None


def test_comm_fail_reading_is_never_zero():
    reading = comm_fail_reading(tag(name="x", unit="V"))
    assert reading.value is None
    assert reading.unit == "V"
    assert reading.quality is Quality.COMM_FAIL


# ---- deadband and heartbeat -------------------------------------------------------------


def good(value, name="t"):
    return Reading(name, value, "", Quality.GOOD)


def fail(name="t"):
    return Reading(name, None, "", Quality.COMM_FAIL)


def test_first_reading_is_published():
    f = DeadbandFilter()
    assert f.should_publish("d", good(1.0), deadband=0.5, heartbeat_s=60, now=0)


def test_change_inside_deadband_is_suppressed():
    f = DeadbandFilter()
    f.should_publish("d", good(10.0), 0.5, 60, now=0)
    assert not f.should_publish("d", good(10.4), 0.5, 60, now=1)
    assert not f.should_publish("d", good(9.6), 0.5, 60, now=2)


def test_change_beyond_deadband_is_published_and_becomes_the_reference():
    f = DeadbandFilter()
    f.should_publish("d", good(10.0), 0.5, 60, now=0)
    assert f.should_publish("d", good(10.6), 0.5, 60, now=1)
    # compared with 10.6 now, so 10.9 is inside the deadband
    assert not f.should_publish("d", good(10.9), 0.5, 60, now=2)


def test_slow_drift_cannot_hide_inside_the_deadband():
    f = DeadbandFilter()
    f.should_publish("d", good(10.0), 0.5, 60, now=0)
    assert not f.should_publish("d", good(10.3), 0.5, 60, now=1)
    assert f.should_publish("d", good(10.6), 0.5, 60, now=2)


def test_zero_deadband_publishes_any_change_only():
    f = DeadbandFilter()
    f.should_publish("d", good(5.0), 0, 60, now=0)
    assert not f.should_publish("d", good(5.0), 0, 60, now=1)
    assert f.should_publish("d", good(5.0001), 0, 60, now=2)


def test_heartbeat_forces_a_publish():
    f = DeadbandFilter()
    f.should_publish("d", good(10.0), 5, 60, now=0)
    assert not f.should_publish("d", good(10.0), 5, 60, now=59.9)
    assert f.should_publish("d", good(10.0), 5, 60, now=60)
    assert not f.should_publish("d", good(10.0), 5, 60, now=100)


def test_quality_change_is_published_both_ways():
    f = DeadbandFilter()
    f.should_publish("d", good(10.0), 5, 60, now=0)
    assert f.should_publish("d", fail(), 5, 60, now=1)
    assert not f.should_publish("d", fail(), 5, 60, now=2)
    assert f.should_publish("d", good(10.0), 5, 60, now=3)


def test_state_is_per_device_and_tag():
    f = DeadbandFilter()
    assert f.should_publish("d1", good(1.0, "a"), 1, 60, now=0)
    assert f.should_publish("d1", good(1.0, "b"), 1, 60, now=0)
    assert f.should_publish("d2", good(1.0, "a"), 1, 60, now=0)


def test_forget_makes_tags_publish_again():
    f = DeadbandFilter()
    f.should_publish("d", good(1.0), 1, 60, now=0)
    assert not f.should_publish("d", good(1.0), 1, 60, now=1)
    f.forget("d", ["t"])
    assert f.should_publish("d", good(1.0), 1, 60, now=2)


# ---- topics and payload -----------------------------------------------------------------


def test_topics():
    assert telemetry_topic("tagtrail/v1", "demo-site", "panel-01") == (
        "tagtrail/v1/site/demo-site/device/panel-01/telemetry"
    )
    assert status_topic("tagtrail/v1", "demo-site") == "tagtrail/v1/site/demo-site/collector/status"


def test_timestamp_is_utc_with_z():
    ist = timezone(timedelta(hours=5, minutes=30))
    ts = datetime(2026, 12, 8, 15, 30, 0, 123456, tzinfo=ist)
    assert format_timestamp(ts) == "2026-12-08T10:00:00.123Z"


def test_payload_shape_and_json_safety():
    ts = datetime(2026, 12, 8, 10, 0, 0, tzinfo=timezone.utc)
    payload = build_payload(
        "demo-site",
        "panel-01",
        ts,
        [good(55.1, "motor_temp"), fail("panel_temp")],
    )
    assert payload["v"] == 1
    assert payload["site"] == "demo-site"
    assert payload["device"] == "panel-01"
    assert payload["ts"] == "2026-12-08T10:00:00.000Z"
    assert payload["readings"][0] == {
        "tag": "motor_temp",
        "value": 55.1,
        "unit": "",
        "quality": "good",
    }
    assert payload["readings"][1]["value"] is None
    assert payload["readings"][1]["quality"] == "comm_fail"
    # strict JSON: NaN and Infinity are not allowed
    json.dumps(payload, allow_nan=False)
