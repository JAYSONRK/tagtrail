# Deployment on a Raspberry Pi

Status: draft, **not yet tried on a real Pi**. The Compose files are validated (`docker compose config`),
but the image has not been built on a Pi and the stack has not been started there.

## How it works

There is no deployment pipeline, no CI/CD, no runner on the Pi and no Docker Hub account involved. You clone the
repository on the Pi and run Docker Compose by hand. The collector image is built on the Pi itself, so it is
always the right architecture (arm64 on a 64-bit Raspberry Pi OS).

On the Pi everything runs as containers from `deploy/docker-compose.yml`: Mosquitto, InfluxDB, Grafana and the
collector. Only Grafana publishes a port (by default on the Pi itself only). The broker is reachable only by
containers of the same stack.

Nothing on GitHub connects to the Pi. Run the tests yourself with `pytest` (see the README).

## What stays on the Pi only

Three files are created by hand in `deploy/`. They are git-ignored and never leave the Pi:

| File | What it is |
|------|------------|
| `deploy/.env` | passwords and token (start from `deploy/.env.example`) |
| `deploy/config/tags.yaml` | the real site config: devices, addresses, tags (start from `config/tags.example.yaml`) |
| `deploy/mosquitto/passwd` | the MQTT users |

Device lists and register maps of real equipment belong in `deploy/config/tags.yaml` on the Pi only, never in
the repository.

## One-time setup

You need a 64-bit Raspberry Pi OS with Docker and the Compose plugin, and `git`.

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

The first build downloads the base images and installs the packages, which takes a few minutes on a Pi.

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

- Not tried on a real Pi. The image tags of Mosquitto, InfluxDB and Grafana were set by hand and not checked
  against Docker Hub.
- The broker has a password but **no TLS and no access control list**. That is acceptable only because its port
  is not published. Add TLS before publishing it or connecting a device from another machine.
- There is no disk buffer in the collector: while the broker is down, messages are dropped and counted.
- Only one Pi, no redundancy. An SD card wears out under database writes; use an SSD for the Docker data.
- Modbus RTU through a USB-RS485 adapter needs the `devices` and `group_add` lines in the compose file
  (commented out) and has not been tested on hardware.
- Updates are manual. Nothing restarts the stack when the repository changes.
- Nothing checks InfluxDB or Grafana yet, because nothing writes to InfluxDB yet.
