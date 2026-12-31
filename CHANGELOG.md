# Changelog

All notable changes are listed here. The topic, payload and config formats are drafts until `v0.1.0`.

## Unreleased

### Added
- Project scaffold: tag configuration (schema version 1) with validation.
- Modbus TCP collector: scaling, quality flags, deadband with heartbeat, MQTT publishing (no disk buffer yet).
- Modbus simulator with fault injection.
- Docker Compose stack (Mosquitto, InfluxDB, Grafana, simulator, collector).
- Tests.
- Deployment docs: any 64-bit Linux host (amd64 or arm64; Raspberry Pi, mini PC or server); 32-bit is not supported.
- Deployment docs updated after a first run on a Raspberry Pi 5 (arm64, 2026-12-23): the image builds, the stack starts, and telemetry from the simulator arrives with quality `good`; a real device and a long run are not proven yet. The setup steps now cover the broker host name (`mosquitto`, not `localhost`), the owner of the `passwd` file, the password prompt, a buffer check and reading recent logs. New section: "Try it with the simulator".
- Disk buffer (store-and-forward): standalone `tagtrail.buffer` package (SQLite queue), `BufferedSink` in the collector, optional `buffer` config section, retained `.../collector/buffer` counters topic, `collector-data` volume in both Compose files. `MqttSink` gained `publish_retained` and a `buffered` option.
- Draft event topic and payload (`.../device/{device_id}/event`) and the planned buffer-full rule, documented in `docs/mqtt-topics.md`.
- Events through the disk buffer: `collector/events.py` (validation, `event_id`, `EventPublisher`). The collector now sends `device.reachable` and `device.unreachable`; no config change.
- InfluxDB 2.x storage backend (`tagtrail.storage.influx`, no new dependency) and a registry of sites, devices and tags (`tagtrail.storage.registry`, `--show-registry`). New environment variable `INFLUXDB_URL` and config key `ingest.registry_path`, both optional.
- `ingest` service in both Compose files, with its own volume `ingest-data`. The collector starts after it.
- Ingest service (`tagtrail.ingest`, command `tagtrail-ingest`): checks every message, drops repeated events by `event_id`, retries while storage is down, and acknowledges a message only after it is stored. New storage interface (`tagtrail.storage`) and optional `ingest` config section. No topic or payload change.
- Grafana dashboard "tagtrail overview", loaded from `grafana/provisioning/`: latest values with status (including stale), events, quality, one trend per tag, buffer counters.
- The ingest service also stores the collector's buffer reports (InfluxDB measurement `buffer`). No topic or payload change.
- Optional `INFLUXDB_READ_TOKEN`: a read-only InfluxDB token for Grafana. Without it Grafana uses `INFLUXDB_TOKEN`, as before.
- HTTP JSON devices: `protocol: http_json` with `url`, and `path` and `valid_path` for each tag. New example `config/tags.http-json.example.yaml`. Existing config files stay valid; no topic, payload or dependency change.
- Apache-2.0 licence (`LICENSE`, `NOTICE`).
- Raspberry Pi production stack (`deploy/`) with an authenticated broker, started by hand with Docker Compose (draft). No deployment pipeline.

### Changed
- Mosquitto 2.0.18 -> 2.1.4 in both Compose files. It now keeps up to 100,000 waiting messages (before: 1,000) and writes each one to disk at once with its SQLite persistence.
- Deployment docs: results of the first long run on a Raspberry Pi 5 (the stack kept running; the simulated device was missing for most or all of it). Updating now includes recreating Grafana when its files change. The simulator moves to a git-ignored `deploy/docker-compose.override.yml`.
- Deployment guide rewritten for a first installation: what you should see after each step, how to write and check `tags.yaml`, how to verify that an update really runs, how to open Grafana from another computer, and a table of common problems.

### Fixed
- Dashboard, "Latest values": as soon as one tag had no unit, units could appear next to the wrong tags (InfluxDB's `sort()` loses empty strings). A tag without a unit now shows `-`, in the trend legends too. Stored data was never wrong.
- Dashboard, "Latest values": a failed reading could be shown as 0. It now has no value.
- Disk buffer: when a write failed while the readings buffer was full (for example a full disk), the counters reported a dropped reading that was still stored. A failed write now changes nothing except the `refused` counter.
- Disk buffer: the `dropped` and `refused` totals are kept in the buffer file and survive a collector restart. Existing buffer files get the new table automatically.
