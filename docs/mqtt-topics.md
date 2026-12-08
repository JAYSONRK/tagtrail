# MQTT topics and payloads (draft)

These formats are drafts until `v0.1.0` is tagged. After that they change only by adding optional fields; a breaking change bumps the version in the topic and in the payload.

## Topics

| Topic | Retained | Meaning |
|---|---|---|
| `tagtrail/v1/site/{site_id}/device/{device_id}/telemetry` | no | Readings from one device. |
| `tagtrail/v1/site/{site_id}/collector/status` | yes | `online` when the collector connects; `offline` is the MQTT last-will, sent by the broker if the collector disappears. |

The status topic describes the *collector*, not each device. Whether a device is reachable is carried in its readings: quality `comm_fail`.

All messages use QoS 1.

## Telemetry payload

```json
{
  "v": 1,
  "site": "demo-site",
  "device": "panel-01",
  "ts": "2026-12-08T10:00:00.123Z",
  "readings": [
    {"tag": "motor_temp", "value": 55.1, "unit": "degC", "quality": "good"},
    {"tag": "panel_temp", "value": null, "unit": "degC", "quality": "comm_fail"}
  ]
}
```

| Field | Meaning |
|---|---|
| `v` | Payload schema version (`1`). |
| `site`, `device` | Same ids as in the config and the topic. |
| `ts` | UTC time when the poll started, ISO-8601 with milliseconds and a trailing `Z`. |
| `readings` | Only the tags that are worth publishing (see deadband and heartbeat in `docs/architecture.md`). |
| `readings[].value` | Engineering value, or `null` when there is none. Never `NaN` or `Infinity`. |
| `readings[].quality` | See below. |

The receive time is added by the ingest service when it stores the reading, so the clock of the collector and the time of arrival are both kept.

## Quality

| Quality | Meaning |
|---|---|
| `good` | Read successfully and inside the configured range. |
| `out_of_range` | Read successfully but outside `eng_min` / `eng_max`, or not a finite number. The value is kept as read (`null` if it is not finite). |
| `comm_fail` | The device could not be read: unreachable, timeout, an error answer, or undecodable data. `value` is `null`. |
| `stale` | Reserved. Set later by the ingest service when data stops arriving. The collector never sends it. |

## Known limitation

There is no disk buffer yet. If the broker is unreachable, messages are dropped and counted (the total is logged when the connection returns), not replayed later.
