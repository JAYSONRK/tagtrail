# tagtrail

**An open-source data logger for industrial sensors: a small data historian for workshops, small plants and edge devices.**

tagtrail reads values ("tags") from field devices, marks each one with a quality flag and a UTC timestamp, and publishes them over MQTT. It is meant to run for months on a Raspberry Pi, a mini or industrial PC, or a server (any 64-bit Linux, amd64 or arm64), and to be honest about what it knows: a failed read is reported as a failed read, never as a zero.

> **Status: pre-alpha (v0.0.1).** The collector and a simulator work and are tested. Readings and events are stored in InfluxDB. A Grafana dashboard shows them. Alarms and reports are planned and **not built yet**. Read [Status](#status) and [Known limitations](#known-limitations) before relying on anything here.

## Why it exists

Most sensor-logging examples poll a device, write a number to a database, and stop there. Real plants need more: values with units and valid ranges, a clear difference between "the value is zero" and "the device did not answer", no flood of identical readings, and a collector that can never change anything on the machine it watches. tagtrail is built around those points.

## How it works

```
field device (Modbus, HTTP JSON)
      |
 collector     poll, decode, scale, grade quality, deadband          built
      |
 MQTT broker (Mosquitto)                                             in Compose
      |
 ingest service   check, drop repeated events, store                 built
      |
 InfluxDB 2.x                                                        built
      |
 Grafana dashboard                                                   built
      |
 API, alarms, daily summaries                                        planned
```

Design rules:

- **Read-only towards devices.** For Modbus the collector only uses read functions: it never writes a register or a coil. For HTTP devices it only sends `GET` and refuses URLs with parameters.
- **Honest values.** Every reading has a quality: `good`, `out_of_range` or `comm_fail`. A failed read has the value `null`.
- **Report on change, prove you are alive.** A tag is published when it moves more than its deadband, when its quality changes, or when its heartbeat interval passes, so "nothing changed" can be told apart from "the collector is gone".
- **Everything is testable without hardware.** A built-in Modbus simulator with fault injection runs the tests and the demo.
- **Config is data.** Tags, scaling, units, ranges and deadbands live in one validated YAML file. Unknown or invalid settings are rejected at start.

## Status

| Piece | State |
|---|---|
| Tag configuration (YAML, validated) | built |
| Modbus TCP collector, quality flags, deadband and heartbeat | built, tested against the simulator |
| MQTT publishing with retained online/offline status | built, tested against a test broker |
| Disk buffer for offline periods (store and forward) | built, tested against Mosquitto in a sandbox (outage, broker restart, collector killed mid-outage); on a Raspberry Pi 5 it drained with nothing dropped after the broker was unreachable at first |
| Events (one-off happenings), sent through the disk buffer; the collector reports a device becoming reachable or unreachable | built, tested against the simulator and Mosquitto in a sandbox |
| Modbus simulator with fault injection | built |
| Docker Compose stacks (development and production on a Linux host) | production stack run on a Raspberry Pi 5 (arm64) with the simulator, readings shown with quality `good`; a real device and a long run with good readings are not yet proven; the development stack has run in a sandbox only |
| Modbus RTU (serial) | written, not tested on hardware |
| HTTP JSON devices (for example energy meters with a status page) | built, tested against a fake device in a sandbox; read one real energy meter on a Raspberry Pi 5 for a short time |
| Ingest service: checks messages, drops repeated events | built, tested against Mosquitto in a sandbox (database down, restarts, broker force-killed) |
| InfluxDB storage, registry of sites, devices and tags | built, tested against InfluxDB 2.7 in a sandbox; runs on a Raspberry Pi 5: 24 hours without a crash or a rejected message, but with the simulated device missing for most or all of that time |
| Grafana dashboard (latest values, trends, quality, events, buffer), loaded from files | built, runs on a Raspberry Pi 5 with the simulator |
| Alarms, daily summaries, health and registry API | planned |
| CAN bus | later |

## Quick start

Requires Python 3.10 or newer. This runs the collector against the built-in simulator and prints what it would publish; no broker or database is needed.

```
python -m venv .venv
.venv\Scripts\activate          # Windows;  on Linux/macOS: source .venv/bin/activate
pip install -e ".[dev]"

# terminal 1: a simulated Modbus device on port 5020
python -m tagtrail.simulator --port 5020

# terminal 2: the collector, in dry-run mode
python -m tagtrail.collector --config config/tags.example.yaml --dry-run
```

You will see messages like this (the second one only carries the tags that moved beyond their deadband):

```
tagtrail/v1/site/demo-site/device/panel-01/telemetry {"v":1,"site":"demo-site","device":"panel-01","ts":"2026-12-08T11:05:50.309Z","readings":[{"tag":"motor_temp","value":55.9,"unit":"degC","quality":"good"},{"tag":"panel_temp","value":38.1,"unit":"degC","quality":"good"},{"tag":"supply_voltage","value":230.7,"unit":"V","quality":"good"},{"tag":"power_kw","value":12.865334,"unit":"kW","quality":"good"},{"tag":"energy_kwh","value":0.0,"unit":"kWh","quality":"good"},{"tag":"run_hours","value":0.0,"unit":"h","quality":"good"}]}
tagtrail/v1/site/demo-site/device/panel-01/telemetry {"v":1,"site":"demo-site","device":"panel-01","ts":"2026-12-08T11:05:55.315Z","readings":[{"tag":"motor_temp","value":57.9,"unit":"degC","quality":"good"},{"tag":"supply_voltage","value":232.0,"unit":"V","quality":"good"},{"tag":"power_kw","value":13.690033,"unit":"kW","quality":"good"}]}
```

To see what the ingest service makes of the messages, run a broker, start the collector without `--dry-run`, and in another terminal:

```
python -m tagtrail.ingest --config config/tags.example.yaml --dry-run
```

To see a failure, restart the simulator with a fault window, for example `--fail-after 30 --fail-for 20`. The collector then publishes `comm_fail` readings with a `null` value, and recovers by itself when the device answers again.

### With Docker Compose

```
copy .env.example .env          # Windows;  on Linux/macOS: cp .env.example .env
# edit .env and set your own passwords and token
docker compose up --build
```

This starts Mosquitto, InfluxDB, Grafana, the simulator, the collector and the ingest service. Watch the messages with:

```
docker compose exec mosquitto mosquitto_sub -t "tagtrail/#" -v
```

Grafana is at http://localhost:3000 and InfluxDB at http://localhost:8086 (both bound to this computer only). In Grafana, open Dashboards, folder `tagtrail`, "tagtrail overview".

## Configuration

One YAML file describes the site, the broker and every device with its tags:

```yaml
config_version: 1
site_id: demo-site
mqtt:
  host: localhost
  port: 1883
devices:
  - id: panel-01
    protocol: modbus_tcp
    host: 192.0.2.10
    port: 502
    unit_id: 1
    poll_interval_s: 5
    heartbeat_s: 60
    tags:
      - name: motor_temp
        address: 0
        data_type: uint16
        scale: 0.1
        unit: degC
        eng_min: -40
        eng_max: 150
        deadband: 0.5
```

The full reference is in [`docs/tag-config.md`](docs/tag-config.md), and a complete working example is [`config/tags.example.yaml`](config/tags.example.yaml). A device that answers with JSON over HTTP uses `protocol: http_json`; see [`config/tags.http-json.example.yaml`](config/tags.http-json.example.yaml). Passwords are never stored in the file: set `TAGTRAIL_MQTT_USERNAME` and `TAGTRAIL_MQTT_PASSWORD` in the environment.

## Run it on a Raspberry Pi, mini PC or server

[`deploy/docker-compose.yml`](deploy/docker-compose.yml) is a production stack with an authenticated broker and nothing exposed to the network by default. It runs on any 64-bit Linux host (amd64 or arm64; 32-bit is not supported). You clone the repository on the host and start it with Docker Compose by hand; the steps are in [`docs/deployment.md`](docs/deployment.md). This is a draft: it has been run on one Raspberry Pi 5 with the simulator, but not yet with a real device or for a long time with good readings.

## Known limitations

- **Disk buffer limits.** While the broker is unreachable, messages wait on disk and are sent in order when it returns. The buffer is bounded (default 200,000 readings and 50,000 events): when it is full, the oldest readings are dropped and counted, and new events are refused and counted. Delivery is at-least-once, so a message can arrive twice after a crash; the ingest service drops repeated events. The dropped and refused totals are kept in the buffer file and survive a restart. Not yet measured on a Raspberry Pi (SD-card wear, speed, power loss).
- **The broker's waiting list has a limit.** While the ingest service or the database is down, Mosquitto keeps up to 100,000 messages on disk, then discards the newest ones, events too. See `docs/architecture.md`.
- **No alarms or reports yet.** The dashboard shows a problem only to someone who looks at it.
- **Modbus RTU (serial) is untested** on real hardware.
- **HTTP JSON has been used with one real meter only**, and for a short time. Devices that need a login are not supported.
- **The Compose stacks have had little testing.** The production stack was run on one Raspberry Pi 5 with the simulator, from the device to the dashboard; a real device and a long run with good readings are not proven. The development stack has run only in a sandbox.
- Each Modbus tag is read with its own request; grouped reads come later.
- The development MQTT broker has no authentication or TLS. Do not expose it beyond your own computer. The production stack requires a password but also has no TLS, so keep its port unpublished.
- The topic, payload and config formats are drafts until `v0.1.0`.

## Roadmap

1. ~~A disk-backed buffer in the collector, with a size limit.~~ Built.
2. ~~The ingest service and InfluxDB storage behind a small storage interface.~~ Built.
3. ~~A device registry~~ (built) and health API.
4. An alarm engine (limits with delay and hysteresis), notifications and daily summaries.
5. ~~A provisioned Grafana dashboard~~ (built), a long soak test, and a first tagged release (`v0.1.0`).
6. CAN bus support.

## Development

```
pytest
ruff check .
ruff format --check .
```

There is no CI pipeline; run these before you commit.

## Documentation

- [`docs/architecture.md`](docs/architecture.md): the pieces and how data flows.
- [`docs/tag-config.md`](docs/tag-config.md): the configuration file.
- [`docs/mqtt-topics.md`](docs/mqtt-topics.md): topics, payloads and quality flags.
- [`docs/deployment.md`](docs/deployment.md): running the stack on a Linux host (Raspberry Pi, mini PC or server).
- [`CHANGELOG.md`](CHANGELOG.md): what changed.

## Contributing

Bug reports and ideas are welcome as issues. This is a young project maintained in spare time, so replies may be slow, and the formats are still changing. Please open an issue before starting a large change.

## Licence

Apache License 2.0. See [`LICENSE`](LICENSE) and [`NOTICE`](NOTICE).

tagtrail runs next to other software as separate containers and does not include their code: Mosquitto (EPL-2.0 / EDL-1.0), InfluxDB 2.x (MIT) and Grafana (AGPL-3.0). Check their licences before redistributing images that contain them.
