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
 ingest service  validate, write, mark stale / comm-fail            (planned)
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

## Disk buffer (built)

- `tagtrail.buffer` is a small, standalone package (standard library only, imports nothing else from tagtrail): a bounded FIFO queue in a SQLite file. Interface: add a message, read the oldest, confirm one delivered.
- In the collector, `BufferedSink` (`collector/buffered_sink.py`) sits in front of the MQTT sink. A publish only writes to disk; a background task sends the oldest messages first and deletes each one only after the broker acknowledged it (QoS 1). Delivery is at-least-once.
- Readings and events have separate limits. Readings: when full, the oldest are dropped and counted. Events: when full, new ones are refused and counted, never dropped silently.
- SQLite runs in WAL mode with `synchronous=FULL` (a stored message survives a power cut) and an exclusive lock, so a second collector cannot open the same file.
- Counters are published on the retained `.../collector/buffer` topic (see `docs/mqtt-topics.md`).

## Simulator (built)

`python -m tagtrail.simulator` runs a read-only Modbus TCP device with a fixed register map and fault injection (failure window, delays). The tests and the Compose stack use it, so no hardware is needed.

## Planned pieces and the order they will be built

1. ~~Disk-backed buffer in the collector (store-and-forward), with a size limit.~~ Built.
2. Ingest service and InfluxDB storage behind a small storage interface.
3. Device registry and health API.
4. Alarm engine (limits with delay and hysteresis), notifications, daily summaries.
5. Provisioned Grafana dashboards.
6. MQTT authentication and TLS for anything beyond a local test.

Later: a CAN adapter (reusing python-can and cantools), Sparkplug B, a web configuration UI.

## Design rules

See `AI_GUIDELINES.md` section 5 if you work on this project with an AI assistant. In short: no silent zeros, UTC everywhere, validate at the edges, fail softly, bounded buffers, and additive-only changes once `v0.1.0` is tagged.
