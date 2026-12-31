# Deployment on a Linux host (Raspberry Pi, mini PC or server)

Status: draft, **telemetry proven on one real host with the simulator, not yet with a real device**. On 2026-12-23 the
stack was run on a Raspberry Pi 5 (arm64, Debian 12, Docker 28.3.2, Compose 2.38.2):

- Worked: the collector image built on the Pi, the stack came up, the collector logged in to the broker and reported
  `online`. Messages buffered on disk while the broker could not be reached at first were sent afterwards, with 0
  dropped and 0 refused.
- Worked with the built-in simulator as the Modbus device: telemetry arrived with quality `good`, the deadband kept
  unchanged tags out of the messages, and the buffer showed 0 queued, 0 dropped and 0 refused.
- Not proven: readings from a real Modbus device, and a long run.

The version with the ingest service, InfluxDB storage and Mosquitto 2.1 runs on the same Raspberry Pi 5 since
2026-12-28, and the dashboard since 2026-12-31. What the first long run showed, and what it did not:

- The log of 24 hours (30 to 31 December 2026) shows no crash of the stack. The ingest service stored messages all the
  time, rejected none, and saw no repeated event.
- For most or all of that time the simulated device was **missing**: the collector could not find it from the first
  minutes of the log on. So this shows that the stack keeps running, and keeps reporting `comm_fail`, while a device is
  unreachable. It does not show 24 hours of good readings.
- With the simulator back, the dashboard on the Pi shows all six demo tags with quality `good`.
- Still not proven: a long run with a device that answers, a real Modbus device, and a power cut.

## Supported hosts

Any **64-bit Linux** machine, **amd64 (x86-64) or arm64**: a Raspberry Pi 4 or 5 with a 64-bit OS, a mini PC, an
industrial PC or a server. **32-bit systems are not supported** (InfluxDB 2 has no 32-bit ARM image), so an old
32-bit Raspberry Pi OS will not work.

In this guide, "the host" means that machine.

## How it works

There is no deployment pipeline, no CI/CD, no runner on the host and no Docker Hub account involved. You clone the
repository on the host and run Docker Compose by hand. The collector image is built on the host itself, so it
always matches its architecture (amd64 or arm64).

On the host everything runs as containers from `deploy/docker-compose.yml`: Mosquitto, InfluxDB, Grafana, the
collector and the ingest service. Only Grafana publishes a port (by default on the host itself only). The broker is reachable only by
containers of the same stack.

Nothing on GitHub connects to the host. Run the tests yourself with `pytest` (see the README).

## What stays on the host only

Three files are created by hand in `deploy/`. They are git-ignored and never leave the host:

| File | What it is |
|------|------------|
| `deploy/.env` | passwords and token (start from `deploy/.env.example`) |
| `deploy/config/tags.yaml` | the real site config: devices, addresses, tags (start from `config/tags.example.yaml`; `config/tags.http-json.example.yaml` shows an HTTP JSON device) |
| `deploy/mosquitto/passwd` | the MQTT users |

Device lists and register maps of real equipment belong in `deploy/config/tags.yaml` on the host only, never in
the repository.

## One-time setup

You need a 64-bit Linux (for example Raspberry Pi OS 64-bit, Debian or Ubuntu) with Docker Engine, the Docker
Compose plugin (`docker compose`, version 2) and `git`.

```
git clone https://github.com/<your-account>/tagtrail.git
cd tagtrail/deploy
mkdir -p config
cp .env.example .env                       # then edit .env: passwords and token
cp ../config/tags.example.yaml config/tags.yaml   # then edit it: broker host (below) and your devices
```

In `config/tags.yaml`, change the broker host from `localhost` to `mosquitto`:

```yaml
mqtt:
  host: mosquitto
  port: 1883
```

Inside Compose, `localhost` means the collector's own container, not the host and not the broker. Containers of the
same stack reach each other by service name, and the broker's service is called `mosquitto`. If you forget this, the
collector log shows `mqtt_unreachable host=localhost`.

Create the MQTT user, then give the file to the broker:

```
docker run --rm -it -v "$PWD/mosquitto:/work" eclipse-mosquitto:2.1.4-alpine \
  mosquitto_passwd -c /work/passwd tagtrail
sudo chown 1883:1883 mosquitto/passwd
```

`mosquitto_passwd` asks for the password. Type it there and do not put it on the command line, where it would stay in
the shell history. The user name (`tagtrail` above) and the password must be the same as `TAGTRAIL_MQTT_USERNAME` and
`TAGTRAIL_MQTT_PASSWORD` in `.env`.

The `chown` is needed because the file is created owned by root and readable only by its owner (mode 600), while the
broker runs as user 1883.

Start it:

```
docker compose up -d --build
docker compose ps
docker compose logs -f collector
```

The first build downloads the base images and installs the packages, which takes a few minutes on a Raspberry Pi and less on a PC.

## Check that it works

```
docker compose exec mosquitto sh -c 'mosquitto_sub -h 127.0.0.1 -u "$MQTT_USER" -P "$MQTT_PASS" -t "tagtrail/#" -v'
```

You should see the retained collector status `online`, the buffer counters and telemetry messages. A status of
`online` shows that the image runs, the config is valid and the MQTT login works; it does not show that the
devices answer. Look at the readings and their `quality` for that: a device that does not answer gives
`comm_fail` with a `null` value.

Check the disk buffer too. Replace `<site>` with the `site_id` from `config/tags.yaml`:

```
docker compose exec mosquitto sh -c 'mosquitto_sub -h 127.0.0.1 -u "$MQTT_USER" -P "$MQTT_PASS" -t "tagtrail/v1/site/<site>/collector/buffer" -v'
```

`queued` should be at or near 0 (messages are leaving the disk), and `dropped` and `refused` should be 0 (nothing was
lost since the collector started). A `queued` number that keeps growing means messages are not reaching the broker.
The fields are explained in [`mqtt-topics.md`](mqtt-topics.md). Press Ctrl+C to stop watching.

`mosquitto_sub` is run through `docker compose exec mosquitto` because it is installed inside the broker's container,
not on the host.

Check that data reaches the database. The registry lists every device and tag that was stored, with the last time:

```
docker compose exec ingest python -m tagtrail.ingest --config /config/tags.yaml --show-registry
```

`docker compose ps` shows `ingest` as healthy while it is connected to the broker. That says nothing about InfluxDB: if
the database cannot be reached, `docker compose logs ingest` shows `storage_unavailable`, and the messages wait in the
broker until it is back.

In Grafana, open Dashboards, folder `tagtrail`, "tagtrail overview": latest values, events, quality, one trend per tag
and the buffer counters. Grafana listens on the host itself only. From another computer, use an SSH tunnel and open
http://localhost:3000 there:

```
ssh -L 3000:localhost:3000 <user>@<host>
```

### Give Grafana a read-only token

Grafana only reads, so it should not hold the admin token. Until you do this it uses `INFLUXDB_TOKEN`. Create a token
that can read this one bucket and nothing else (run it once, in `deploy/`):

```
docker compose exec influxdb sh -c 'influx auth create --org "$DOCKER_INFLUXDB_INIT_ORG" --description "grafana read only" --read-bucket "$(influx bucket list --org "$DOCKER_INFLUXDB_INIT_ORG" --name "$DOCKER_INFLUXDB_INIT_BUCKET" --hide-headers | cut -f1)"'
```

Copy the token from the output into `.env` as `INFLUXDB_READ_TOKEN=...`, then run `docker compose up -d`. Only Grafana
restarts. Treat the token like a password: whoever has it can read all stored data.

To read the collector's recent log:

```
docker compose logs --since 1m collector
```

Use `--since` rather than `--tail`: `--tail` shows the last lines however old they are, so a problem that is already
fixed can look current. The collector logs changes, not every poll: one line when a device or the broker is lost and
one when it is back. An empty log therefore means that nothing changed in that time, not that everything works. Judge
that by the `quality` of the readings and the buffer counters.

## Try it with the simulator

This tests the whole path (Modbus, collector, broker) without hardware. The simulator is part of the collector image.

1. Create the file `deploy/docker-compose.override.yml` with this content. Docker Compose reads it together with
   `docker-compose.yml`, and Git ignores it, so it survives an update and never blocks `git pull`:

   ```yaml
   services:
     simulator:
       image: tagtrail-collector:local
       restart: unless-stopped
       command: ["python", "-m", "tagtrail.simulator", "--host", "0.0.0.0", "--port", "5020"]
   ```

2. In `config/tags.yaml`, keep the example device `panel-01` and its tags, which match the simulator, and change the
   device `host` from `127.0.0.1` to `simulator`. The reason is the same as for `mosquitto`: inside the collector's
   container, `127.0.0.1` is that container itself.

   ```yaml
   devices:
     - id: panel-01
       protocol: modbus_tcp
       host: simulator
       port: 5020
   ```

3. Start it. The restart makes the collector read the changed `tags.yaml`, which it only does when it starts:

   ```
   docker compose up -d --build
   docker compose restart collector
   ```

4. Run the first `mosquitto_sub` command from "Check that it works". You should see telemetry from `panel-01` with
   quality `good`. Not every tag is in every message: a tag is sent when it moves more than its deadband, when its
   quality changes, or when its heartbeat time (`heartbeat_s`) has passed.

When you are done, delete `docker-compose.override.yml`, set the device `host` and `port` to your real device, and run:

```
docker compose up -d --remove-orphans
docker compose restart collector
```

`--remove-orphans` removes the simulator container, which is no longer in any file. It does not delete volumes.

If the simulator is gone but `tags.yaml` still points to it, the collector logs `Name or service not known` and every
tag becomes `comm_fail`. The rest of the stack looks healthy, so check the dashboard before you start a long run.

## Add an HTTP JSON device

For a meter or gateway that answers a web request with JSON. This has been tested with a fake device only.

1. On the host, check that the device can be reached and look at its answer:

   ```
   curl -m 5 http://<device address>/status
   ```

   If this fails on the host, the collector cannot reach the device either. Use a page that only shows values
   (see [`tag-config.md`](tag-config.md#http-json-devices)).
2. Copy the device block from `config/tags.http-json.example.yaml` into `deploy/config/tags.yaml`, under `devices:`. Set
   `id`, `url` and the paths. The real address stays in this file, which Git ignores.
3. Restart the collector, which reads the file only when it starts, then look at the log and the dashboard:

   ```
   docker compose restart collector
   docker compose logs --since 1m collector
   ```

## Update

```
cd tagtrail
git pull
cd deploy
docker compose up -d --build
docker compose up -d --force-recreate grafana
```

The last command is needed when files in `grafana/provisioning/` changed. Grafana reads its list of dashboard folders
only when it starts, and Compose does not restart a container just because a mounted file is different. Grafana is away
for a few seconds; no data is lost.

If you once added the simulator to `docker-compose.yml` itself, take it out before `git pull` (Git can refuse to update
a file with local changes) and use the override file from "Try it with the simulator" instead.

### From a version without the ingest service

The same commands. Mosquitto changes from 2.0 to 2.1 and keeps its waiting messages in a new file
(`mosquitto.sqlite3`); the old `mosquitto.db` is no longer read. That loses nothing that matters: before this version no
service had messages waiting there. `.env`, `config/tags.yaml` and `passwd` stay as they are.

### From a version without the dashboard

The same commands, including the one for Grafana: without it the dashboard does not appear. Then create the read-only
token (above). The buffer counters start on the day of the update, because
they were not stored before.

### From a version without HTTP JSON devices

The same commands. `config/tags.yaml` stays valid as it is. Update first and add an `http_json` device afterwards: an
older version refuses to start with a config file that contains one. For the same reason, take the device out of
`tags.yaml` before you roll back to an older version.

## Roll back

```
cd tagtrail
git log --oneline            # find a commit that worked
git checkout <commit>
cd deploy && docker compose up -d --build
```

Go back to the newest version with `git checkout main`.

## Known limitations

- Run on one real host only (a Raspberry Pi 5), with the simulator as the Modbus device. Readings from a real device and
  a long run with good readings are not proven yet. On amd64 the full stack has run in a sandbox only.
- The broker has a password but **no TLS and no access control list**. That is acceptable only because its port
  is not published. Add TLS before publishing it or connecting a device from another machine.
- The collector's disk buffer lives in the `collector-data` volume. It is bounded, but it adds steady small writes;
  this has not been measured on a Raspberry Pi SD card. Never delete that volume while messages may still be queued.
- One host, no redundancy.
- On a Raspberry Pi, an SD card wears out under database writes: use an SSD for the Docker data. Mini PCs and
  servers with an SSD do not need this step.
- HTTP JSON devices have been tested with a fake device in a sandbox only, not on the Raspberry Pi and not with a real
  device.
- Modbus RTU through a USB-RS485 adapter needs the `devices` and `group_add` lines in the compose file
  (commented out) and has not been tested on hardware.
- Updates are manual. Nothing restarts the stack when the repository changes.
- The ingest service uses the InfluxDB admin token from `.env`. A token that can only write to the one bucket would be
  safer and is not set up yet. Grafana also uses it until you set `INFLUXDB_READ_TOKEN`.
- InfluxDB keeps data for ever by default, so watch the disk. There is no backup routine yet.
- While ingest or InfluxDB is down, the broker keeps up to 100,000 messages and then discards the newest ones.
