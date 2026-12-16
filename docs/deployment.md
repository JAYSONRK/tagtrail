# Deployment on a Linux host (Raspberry Pi, mini PC or server)

Status: draft, **not yet tried on a real host**. The Compose files are validated (`docker compose config`) and
the collector image was built on amd64 in a test sandbox, but it has not been built on arm64 and the stack has not
been started on a real machine.

## Supported hosts

Any **64-bit Linux** machine, **amd64 (x86-64) or arm64**: a Raspberry Pi 4 or 5 with a 64-bit OS, a mini PC, an
industrial PC or a server. **32-bit systems are not supported** (InfluxDB 2 has no 32-bit ARM image), so an old
32-bit Raspberry Pi OS will not work.

In this guide, "the host" means that machine.

## How it works

There is no deployment pipeline, no CI/CD, no runner on the host and no Docker Hub account involved. You clone the
repository on the host and run Docker Compose by hand. The collector image is built on the host itself, so it
always matches its architecture (amd64 or arm64).

On the host everything runs as containers from `deploy/docker-compose.yml`: Mosquitto, InfluxDB, Grafana and the
collector. Only Grafana publishes a port (by default on the host itself only). The broker is reachable only by
containers of the same stack.

Nothing on GitHub connects to the host. Run the tests yourself with `pytest` (see the README).

## What stays on the host only

Three files are created by hand in `deploy/`. They are git-ignored and never leave the host:

| File | What it is |
|------|------------|
| `deploy/.env` | passwords and token (start from `deploy/.env.example`) |
| `deploy/config/tags.yaml` | the real site config: devices, addresses, tags (start from `config/tags.example.yaml`) |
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
cp ../config/tags.example.yaml config/tags.yaml   # then edit it for your devices
docker run --rm -it -v "$PWD/mosquitto:/work" eclipse-mosquitto:2.0.18 \
  mosquitto_passwd -c /work/passwd tagtrail
```

The user name and password for `mosquitto_passwd` must be the same as `TAGTRAIL_MQTT_USERNAME` and
`TAGTRAIL_MQTT_PASSWORD` in `.env`. If the broker log complains about the permissions of `mosquitto/passwd`,
change the owner of the file to the broker user (`sudo chown 1883:1883 mosquitto/passwd`). This was not tried.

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

You should see the retained collector status `online` and, once a device answers, telemetry messages. A status of
`online` shows that the image runs, the config is valid and the MQTT login works; it does not show that the
Modbus devices answer. Look at the readings and their `quality` for that.

## Update

```
cd tagtrail
git pull
cd deploy
docker compose up -d --build
```

## Roll back

```
cd tagtrail
git log --oneline            # find a commit that worked
git checkout <commit>
cd deploy && docker compose up -d --build
```

Go back to the newest version with `git checkout main`.

## Known limitations

- Not tried on a real host yet, and not built on arm64 yet. The image tags of Mosquitto, InfluxDB and Grafana were set by hand and not checked
  against Docker Hub.
- The broker has a password but **no TLS and no access control list**. That is acceptable only because its port
  is not published. Add TLS before publishing it or connecting a device from another machine.
- The collector's disk buffer lives in the `collector-data` volume. It is bounded, but it adds steady small writes;
  this has not been measured on a Raspberry Pi SD card. Never delete that volume while messages may still be queued.
- One host, no redundancy.
- On a Raspberry Pi, an SD card wears out under database writes: use an SSD for the Docker data. Mini PCs and
  servers with an SSD do not need this step.
- Modbus RTU through a USB-RS485 adapter needs the `devices` and `group_add` lines in the compose file
  (commented out) and has not been tested on hardware.
- Updates are manual. Nothing restarts the stack when the repository changes.
- Nothing checks InfluxDB or Grafana yet, because nothing writes to InfluxDB yet.
