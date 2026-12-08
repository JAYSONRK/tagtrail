# Changelog

All notable changes are listed here. The topic, payload and config formats are drafts until `v0.1.0`.

## Unreleased

### Added
- Project scaffold: tag configuration (schema version 1) with validation.
- Modbus TCP collector: scaling, quality flags, deadband with heartbeat, MQTT publishing (no disk buffer yet).
- Modbus simulator with fault injection.
- Docker Compose stack (Mosquitto, InfluxDB, Grafana, simulator, collector).
- Tests.
- Apache-2.0 licence (`LICENSE`, `NOTICE`).
- Raspberry Pi production stack (`deploy/`) with an authenticated broker, started by hand with Docker Compose (draft, untried). No deployment pipeline.
