# Architecture

tagtrail is a small data historian. This page describes what exists today and what is planned. Anything marked *planned* is not built yet.

```
field device (Modbus)
      |
 collector      poll, decode, scale, grade quality, deadband        (built)
      |         disk buffer for offline periods                     (built)
      v
 MQTT broker (Mosquitto)                                            (in Compose)
      |
 ingest service  check, drop repeated events, hand to storage       (built, dry run only)
      |
 InfluxDB 2.x  ->  Grafana dashboards                               (in Compose, nothing writes yet)
      |
 FastAPI: device registry, status, alarms, daily summaries          (planned)
```

## Collector (built)

- One asynchronous poller per device, on a fixed interval. A slow device does not delay the others, and a crashed poller restarts after a short pause without stopping the rest.
- **Read-only.** Only Modbus read function codes are used. Nothing is ever written to a device.
- Each tag is read with its own request (grouped reads are planned).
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

## Ingest service (built, no storage backend yet)

```
 MQTT broker   keeps each message until it is acknowledged
      |
   1. check        format, ids, limits           bad -> log + count, acknowledge
      |
   2. seen before? events only, by event_id      repeat -> count, acknowledge
      |
   3. store        storage interface             fails -> wait and try again
      |
   4. remember     event_id, in a small SQLite file
      |
   5. acknowledge  the broker may now forget the message
```

- `python -m tagtrail.ingest --config ... --dry-run` prints the checked records. Without `--dry-run` it refuses to start until a storage backend exists, because acknowledging a message without storing it would lose it. It is not in the Compose stacks yet.
- **Acknowledge last.** The MQTT session is persistent and a message is acknowledged only after it is stored, so a crash, a restart or a storage outage means "delivered again", not "lost".
- **Store first, remember second.** A crash between steps 3 and 4 can store an event twice, so a storage backend must also accept the same `event_id` twice without making a copy. The other order could lose the event.
- **One message at a time**, in order. While storage is down, messages wait in the broker.
- The ids of the newest 100,000 events are kept (`ingest.max_event_ids`). If that file fails, events are stored anyway: a possible duplicate is better than a loss.
- Readings are not checked for repeats: a repeated reading has the same site, device, tag and time, and overwrites itself.
- The storage interface is `tagtrail.storage.Storage`: write telemetry, write an event, raise if it failed.
- **Limits in the broker.** Mosquitto keeps at most 1,000 waiting messages per client by default and discards newer ones beyond that. It writes them to disk only every 30 minutes and at a normal stop, so killing the broker or a power cut can lose waiting messages. And it keeps nothing for a client it has never seen, so ingest must have connected once before the collector's messages count on it. The broker settings for this come with the storage backend.

## Simulator (built)

`python -m tagtrail.simulator` runs a read-only Modbus TCP device with a fixed register map and fault injection (failure window, delays). The tests and the Compose stack use it, so no hardware is needed.

## Planned pieces and the order they will be built

1. ~~Disk-backed buffer in the collector (store-and-forward), with a size limit.~~ Built.
2. ~~Ingest service~~ (built) and InfluxDB storage behind the storage interface; marking `stale` tags; broker queue settings.
3. Device registry and health API.
4. Alarm engine (limits with delay and hysteresis), notifications, daily summaries.
5. Provisioned Grafana dashboards.
6. MQTT authentication and TLS for anything beyond a local test.

Later: a CAN adapter (reusing python-can and cantools), Sparkplug B, a web configuration UI.

## Design rules

See `AI_GUIDELINES.md` section 5 if you work on this project with an AI assistant. In short: no silent zeros, UTC everywhere, validate at the edges, fail softly, bounded buffers, and additive-only changes once `v0.1.0` is tagged.
