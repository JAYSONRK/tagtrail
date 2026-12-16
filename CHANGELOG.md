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
- Disk buffer (store-and-forward): standalone `tagtrail.buffer` package (SQLite queue), `BufferedSink` in the collector, optional `buffer` config section, retained `.../collector/buffer` counters topic, `collector-data` volume in both Compose files. `MqttSink` gained `publish_retained` and a `buffered` option.
- Draft event topic and payload (`.../device/{device_id}/event`) and the planned buffer-full rule, documented in `docs/mqtt-topics.md`. Nothing produces events yet.
- Apache-2.0 licence (`LICENSE`, `NOTICE`).
- Raspberry Pi production stack (`deploy/`) with an authenticated broker, started by hand with Docker Compose (draft, untried). No deployment pipeline.
