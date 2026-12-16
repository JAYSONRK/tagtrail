# MQTT topics and payloads (draft)

These formats are drafts until `v0.1.0` is tagged. After that they change only by adding optional fields; a breaking change bumps the version in the topic and in the payload.

## Topics

| Topic | Retained | Meaning |
|---|---|---|
| `tagtrail/v1/site/{site_id}/device/{device_id}/telemetry` | no | Readings from one device. |
| `tagtrail/v1/site/{site_id}/device/{device_id}/event` | no | One-off events from one device (draft, not produced yet). |
| `tagtrail/v1/site/{site_id}/collector/buffer` | yes | Disk buffer counters, JSON (below). Sent every `buffer.status_interval_s` seconds while connected. |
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

## Event payload (draft, not produced yet)

Telemetry carries values that are sampled again and again. An event is something that happens once: a door opens, an alarm is acknowledged, a card is tapped. tagtrail stores events as they are and never interprets them; their meaning belongs to the tool that produces or reads them.

```json
{
  "v": 1,
  "site": "demo-site",
  "device": "gate-01",
  "event_id": "3f6c2a9e-5b1d-4c8e-9a7f-2d4e6b8c0a11",
  "type": "access.tap",
  "ts": "2026-12-16T11:30:00.123Z",
  "data": {"card": "A1B2C3D4", "asset": "R-12"}
}
```

| Field | Meaning |
|---|---|
| `v` | Payload schema version (`1`). |
| `site`, `device` | Same ids as in the config and the topic. |
| `event_id` | UUID created where the event happens. It stays the same on every retry, so the ingest service can drop duplicates. |
| `type` | Lowercase words separated by dots (`[a-z0-9_.]`), at most 64 characters, for example `door.opened` or `access.tap`. |
| `ts` | UTC time at the source, ISO-8601 with milliseconds and a trailing `Z`. |
| `data` | Optional JSON object, at most 4 KB, stored as-is. Put ids in it, not names, personal details or secrets. |

The receive time is added by the ingest service. An invalid event is logged and counted, never a crash. Events are published with QoS 1 and are not retained.

The example values above are invented.

## Buffer counters payload

```json
{
  "v": 1,
  "ts": "2026-12-16T11:30:00.123Z",
  "queued": {"reading": 0, "event": 0},
  "dropped": {"reading": 0, "event": 0},
  "refused": {"reading": 0, "event": 0}
}
```

| Field | Meaning |
|---|---|
| `queued` | Messages waiting on disk, per kind. |
| `dropped` | Messages removed to make room (only readings), since the collector started. |
| `refused` | Messages not stored because the buffer was full or the message was larger than 64 KB, since the collector started. |

## Delivery and the buffer-full rule

The collector writes every telemetry and event message to a disk buffer first and sends it from there, oldest first, at QoS 1. A message is deleted from the buffer only after the broker acknowledged it, so messages survive a broker outage and a collector restart. Delivery is **at-least-once**: after a crash, a message may arrive twice. Consumers drop duplicate events by `event_id`; a repeated reading has the same series and `ts` and simply overwrites itself in the database.

Readings and events have separate size limits (`buffer` in the config). When the readings buffer is full, the oldest readings are dropped first, counted and logged. Events are never dropped silently: when the events buffer is full, new events are refused, a counter goes up, and the buffer topic reports it.

The `status` (online/offline) and `buffer` topics are not buffered: they describe the collector's state now.
