# Architecture

tagtrail is a small data historian. This page describes what exists today and what is planned. Anything marked *planned* is not built yet.

```
field device (Modbus, HTTP JSON)
      |
 collector      poll, decode, scale, grade quality, deadband        (built)
      |         disk buffer for offline periods                     (built)
      v
 MQTT broker (Mosquitto)                                            (in Compose)
      |
 ingest service  check, drop repeated events, hand to storage       (built)
      |
 InfluxDB 2.x                                                       (built)
      |
 Grafana         overview dashboard, loaded from files              (built)
      |
 FastAPI: device registry, status, alarms, daily summaries          (planned)
```

## Collector (built)

- One asynchronous poller per device, on a fixed interval. A slow device does not delay the others, and a crashed poller restarts after a short pause without stopping the rest.
- **Read-only.** For Modbus only read function codes are used. For HTTP devices only `GET` is used, and a URL with parameters is refused, because many devices take commands that way.
- **Two kinds of reader, one path after them.** A Modbus reader and an HTTP JSON reader (`collector/http_json.py`) both produce the same readings; everything behind them does not know the difference.
- A Modbus tag is read with its own request (grouped reads are planned). An HTTP device is asked once per poll, so all its tags belong to the same moment.
- A value is decoded from raw registers, scaled (`raw * scale + offset`), and graded against its engineering range.
- A failed read or an unreachable device gives `comm_fail` with a `null` value. A failure is never reported as zero.
- **Deadband and heartbeat.** A tag is published when it first appears, when its quality changes, when it moves more than its deadband from the *last published* value, or when the heartbeat interval passes. The heartbeat lets a consumer tell "no change" from "the collector is gone".
- If a publish is refused, those tags are published again on the next poll.
- Timestamps are UTC, taken when the poll starts.

## Events (built)

- An event is something that happens once, such as a lost connection. `collector/events.py` validates it, gives it an `event_id` and hands it to the same sink as the readings, so it goes through the disk buffer under the event limit.
- `EventPublisher.emit(...)` returns `True` once the event is on disk, `False` if it was refused or invalid, and never raises. The caller decides what to do about a `False`.
- The `event_id` is part of the stored message, so a message sent twice after a crash carries the same id and a consumer can drop the copy.
- The collector is the first producer: `device.reachable` and `device.unreachable`. `type` and `data` are free for other producers; tagtrail does not interpret them.

## Disk buffer (built)

- `tagtrail.buffer` is a small, standalone package (standard library only, imports nothing else from tagtrail): a bounded FIFO queue in a SQLite file. Interface: add a message, read the oldest, confirm one delivered.
- In the collector, `BufferedSink` (`collector/buffered_sink.py`) sits in front of the MQTT sink. A publish only writes to disk; a background task sends the oldest messages first and deletes each one only after the broker acknowledged it (QoS 1). Delivery is at-least-once.
- Readings and events have separate limits. Readings: when full, the oldest are dropped and counted. Events: when full, new ones are refused and counted, never dropped silently.
- If a write fails (for example the disk is full), the transaction is undone, the new message is refused and counted, and the collector keeps running.
- SQLite runs in WAL mode with `synchronous=FULL` (a stored message survives a power cut) and an exclusive lock, so a second collector cannot open the same file.
- Counters are published on the retained `.../collector/buffer` topic (see `docs/mqtt-topics.md`).

## Ingest service (built)

```
 MQTT broker   keeps each message until it is acknowledged
      |
   1. check        format, ids, limits           bad -> log + count, acknowledge
      |
   2. seen before? events only, by event_id      repeat -> count, acknowledge
      |
   3. store        InfluxDB                      down -> wait and try again
      |                                          never accepted -> log + count, acknowledge
   4. remember     event_id, in a small SQLite file; site/device/tag in the registry
      |
   5. acknowledge  the broker may now forget the message
```

- `python -m tagtrail.ingest --config ...` stores in InfluxDB. The connection comes from the environment: `INFLUXDB_TOKEN` (required), `INFLUXDB_URL` (default `http://localhost:8086`), `INFLUXDB_ORG` (`tagtrail`) and `INFLUXDB_BUCKET` (`telemetry`). `--dry-run` only prints the records; it can miss messages while it is not connected.
- **Acknowledge last.** The MQTT session is persistent and a message is acknowledged only after it is stored, so a crash, a restart or a storage outage means "delivered again", not "lost".
- **Store first, remember second.** A crash between steps 3 and 4 can store an event twice, so storage must accept the same event twice without making a copy (it does, see below). The other order could lose the event.
- **One message at a time**, in order. While storage is down, messages wait in the broker.
- The ids of the newest 100,000 events are kept (`ingest.max_event_ids`). If that file fails, events are stored anyway: a possible duplicate is better than a loss.
- Readings are not checked for repeats: a repeated reading has the same site, device, tag and time, and overwrites itself.
- The storage interface is `tagtrail.storage.Storage`: write telemetry, write an event, raise if it failed. `StorageRejected` means "never", anything else means "try again".
- **The broker is a second buffer.** While ingest or InfluxDB is down, messages wait in Mosquitto. The broker files in this repository keep up to 100,000 messages (the Mosquitto default is 1,000) and write each one to disk (SQLite persistence, Mosquitto 2.1). Limits: beyond 100,000 the broker discards the newest messages, events too, and only its own statistics show it. In 7 tests that force-killed the broker in the middle of a fast stream, 6 lost nothing and 1 lost a single acknowledged message; a real power cut was not tested.
- The broker keeps messages only for a client it knows, so in Compose the collector starts after ingest has subscribed.

## Storage in InfluxDB (built)

| Measurement | Tags (indexed) | Fields |
|---|---|---|
| `reading` | `site`, `device`, `tag` | `value` (always a decimal number; missing when there is none), `unit`, `quality`, `received_ms` |
| `event` | `site`, `device`, `type` | `event_id`, `data` (JSON text), `received_ms` |
| `buffer` | `site`, `kind` (`reading` or `event`) | `queued`, `dropped`, `refused`, `received_ms`: the collector's own report about its disk buffer |

- The time of a point is the source time (`ts`). `received_ms` is when the ingest service took the message.
- **Repeats overwrite.** InfluxDB identifies a point by measurement, tags and time. The same reading twice is one point.
- **Events in the same millisecond.** Two different events of one device and type could share a millisecond and overwrite each other. So the event time gets an offset below one millisecond, calculated from `event_id`: the same event always lands on the same point, and two different ones collide only by a one-in-a-million chance per pair. Cut the time to milliseconds to get the original `ts`.
- `event_id` is a field, not a tag: each new tag value makes the database index grow for ever.
- The backend uses the HTTP API with the Python standard library, so there is no extra dependency.
- A wrong token or a missing bucket is treated as repairable: the service logs it and keeps trying, and the messages wait in the broker.

## Registry (built)

A SQLite file with every site, device and tag that ever sent something, its unit, and when it was first and last heard. It fills itself from the messages; nothing is configured twice. If the file cannot be written, data is stored anyway. To see it:

```
python -m tagtrail.ingest --config config/tags.yaml --show-registry
```

## Dashboard (built)

`grafana/provisioning/` holds the data source and one dashboard, "tagtrail overview". Grafana loads both from these files, so a new installation has them without any clicking.

- **Generic.** It has no site, device or tag names in it. The selectors at the top ask the database what exists, and one trend panel is repeated for each tag.
- **Stale is worked out when the page is read**, not stored: a tag is `stale` when its newest reading is older than "Stale after" (default 3 minutes; it must be longer than `heartbeat_s`). A stored flag would need a service that writes it, and that service could be the very thing that stopped.
- **Gaps stay gaps.** When nothing arrives for longer than "Stale after", the line stops. Shorter pauses are drawn as the last value being held, which is what report-on-change means.
- **Trends show the last value of each time step**, never an average, so every point was really measured. Over long ranges short peaks can be missing. The quality panel shows the worst quality of each time step, so short failures stay visible.
- **Grafana only needs to read.** It can use its own read-only token (`INFLUXDB_READ_TOKEN`, see `docs/deployment.md`).
- Edits in the browser are not saved to the provisioned dashboard. Use "Save as copy", or change the file.

## Simulator (built)

`python -m tagtrail.simulator` runs a read-only Modbus TCP device with a fixed register map and fault injection (failure window, delays). The tests and the Compose stack use it, so no hardware is needed.

## Planned pieces and the order they will be built

1. ~~Disk-backed buffer in the collector (store-and-forward), with a size limit.~~ Built.
2. ~~Ingest service and InfluxDB storage behind a small storage interface.~~ Built. Stale tags are worked out by the dashboard; an alarm for them comes with the alarm engine.
3. ~~Device registry~~ (built) and health API.
4. Alarm engine (limits with delay and hysteresis), notifications, daily summaries.
5. ~~Provisioned Grafana dashboard.~~ Built.
6. MQTT authentication and TLS for anything beyond a local test.

Later: a CAN adapter (reusing python-can and cantools), Sparkplug B, a web configuration UI.

## Design rules

See `AI_GUIDELINES.md` section 5 if you work on this project with an AI assistant. In short: no silent zeros, UTC everywhere, validate at the edges, fail softly, bounded buffers, and additive-only changes once `v0.1.0` is tagged.
