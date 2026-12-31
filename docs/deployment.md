# Deployment on a Linux host (Raspberry Pi, mini PC or server)

This guide takes you from an empty Linux machine to a dashboard with live values. Every step says **what you should
see** before you go on. If you see something else, look at [If something is wrong](#if-something-is-wrong).

| You want to | Go to |
|---|---|
| install tagtrail for the first time | [One-time setup](#one-time-setup) |
| open the dashboard from your own PC | [Open the dashboard](#open-the-dashboard) |
| try it without a real device | [Try it with the simulator](#try-it-with-the-simulator) |
| write or change `tags.yaml`, or add a second device | [Edit tags.yaml step by step](#edit-tagsyaml-step-by-step) |
| add a meter that answers with JSON | [Add an HTTP JSON device](#add-an-http-json-device) |
| get a newer version, and check that it really runs | [Update](#update) |

This is a draft. What has been tried on real hardware so far is in [What has been proven](#what-has-been-proven).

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

You create three files by hand in `deploy/`. Git ignores them, so they never leave the host and `git pull` never
changes them:

| File | What it is |
|------|------------|
| `deploy/.env` | passwords and token (start from `deploy/.env.example`) |
| `deploy/config/tags.yaml` | **the real site config, the only one the running stack reads**: devices, addresses, tags |
| `deploy/mosquitto/passwd` | the MQTT users |

The files in the `config/` folder at the top of the repository are examples. Editing them changes nothing on the running
stack. `config/tags.example.yaml` shows a Modbus device, `config/tags.http-json.example.yaml` an HTTP JSON device.

Device lists, addresses and register maps of real equipment belong in `deploy/config/tags.yaml` only, never in the
repository.

## One-time setup

You need a 64-bit Linux (for example Raspberry Pi OS 64-bit, Debian or Ubuntu) with Docker Engine, the Docker
Compose plugin and `git`. Check:

```
uname -m
docker compose version
git --version
```

**You should see** `aarch64` or `x86_64`, a Compose version 2 or newer, and a Git version.

### 1. Get the code and create your own files

```
git clone https://github.com/<your-account>/tagtrail.git
cd tagtrail/deploy
mkdir -p config
cp .env.example .env
cp ../config/tags.example.yaml config/tags.yaml
```

All commands from here on are run in `tagtrail/deploy`, unless a step says otherwise.

**You should see** both files with `ls .env config/tags.yaml`.

### 2. Set the passwords

Open the file with `nano .env` and replace every placeholder (`replace-with-...`). Save with Ctrl+O and Enter,
leave with Ctrl+X. For the InfluxDB token, `openssl rand -hex 32` prints a good random value. Choose the values before
the first start: InfluxDB and Grafana take their passwords only then, and changing `.env` later does not change them.

**You should see** nothing when you run `grep replace-with .env`.

### 3. Set the broker and your devices

Open `nano config/tags.yaml` and change the broker host from `localhost` to `mosquitto`:

```yaml
mqtt:
  host: mosquitto
  port: 1883
```

Inside Compose, `localhost` means the collector's own container, not the host and not the broker. Containers of the
same stack reach each other by service name, and the broker's service is called `mosquitto`.

Then set `site_id` and your devices, as in [Edit tags.yaml step by step](#edit-tagsyaml-step-by-step). No device at hand? Follow
steps 1 and 2 of [Try it with the simulator](#try-it-with-the-simulator) now.

### 4. Create the MQTT user

```
docker run --rm -it -v "$PWD/mosquitto:/work" eclipse-mosquitto:2.1.4-alpine \
  mosquitto_passwd -c /work/passwd tagtrail
sudo chown 1883:1883 mosquitto/passwd
```

`mosquitto_passwd` asks for the password twice. Type it there and do not put it on the command line, where it would stay
in the shell history. The user name (`tagtrail` above) and the password must be the same as `TAGTRAIL_MQTT_USERNAME` and
`TAGTRAIL_MQTT_PASSWORD` in `.env`.

The `chown` is needed because the file is created owned by root and readable only by its owner (mode 600), while the
broker runs as user 1883.

**You should see** `1883 1883` in the output of `ls -ln mosquitto/passwd`.

### 5. Start it

```
docker compose up -d --build
```

The first build downloads the base images and installs the packages, which takes a few minutes on a Raspberry Pi and
less on a PC. Wait half a minute after it has finished, then check:

```
docker compose ps
```

**You should see** five services, all `Up`: `mosquitto`, `influxdb`, `ingest`, `collector` and `grafana`. The first
three also say `(healthy)`. A service that says `Restarting` has a problem: read its log with
`docker compose logs --tail 20 <service>`.

## Check that it works

Four checks, following the data from the device to the database.

**1. The collector is not complaining.**

```
docker compose logs --since 5m collector
```

**You should see** nothing at all. **An empty log is good news here**: the collector writes a line when a device or the
broker is lost and when it is back, not for every reading. Just after a
start, a line about something lost is harmless if a line that it is back follows. Use `--since` rather than `--tail`: `--tail` shows the last
lines however old they are, so a problem that is already fixed can look current.

**2. Readings arrive.**

```
docker compose exec mosquitto sh -c 'mosquitto_sub -h 127.0.0.1 -u "$MQTT_USER" -P "$MQTT_PASS" -t "tagtrail/#" -v'
```

**You should see** a line with `"status":"online"`, one with the buffer counters, and within a minute lines that end in
`/telemetry` followed by your tags with `"quality":"good"`. Press Ctrl+C to stop watching. `online` alone is not enough:
it does not show that the devices answer. A device that does not answer gives `"value":null` and
`"quality":"comm_fail"`.

`mosquitto_sub` is run through `docker compose exec mosquitto` because it is installed inside the broker's container,
not on the host.

**3. Nothing is stuck or lost.** In the same output, look at the line that ends in `/collector/buffer`.

**You should see** `queued` at or near 0 (messages are leaving the disk), and `dropped` and `refused` at 0. A `queued`
number that keeps growing means messages are not reaching the broker. The fields are explained in
[`mqtt-topics.md`](mqtt-topics.md).

**4. The database has them.**

```
docker compose exec ingest python -m tagtrail.ingest --config /config/tags.yaml --show-registry
```

**You should see** every device and tag from your `tags.yaml`, each with a `last` time (in UTC) from the last minutes.

`docker compose ps` shows `ingest` as healthy while it is connected to the broker. That says nothing about InfluxDB: if
the database cannot be reached, `docker compose logs --since 5m ingest` shows `storage_unavailable`, and the messages
wait in the broker until it is back.

## Open the dashboard

Grafana listens on the host itself only, so `http://<host>:3000` does not open from another computer. That is on
purpose. Use an SSH tunnel: **on your own PC** (on Windows in PowerShell or the Command Prompt), not on the host, run

```
ssh -L 3000:localhost:3000 <user>@<host>
```

for example with `pi@raspberrypi.local` or `pi@` and the address of your Pi. Leave that window open: closing it closes
the tunnel. Then open http://localhost:3000 in the browser on the same PC and log in with `GRAFANA_ADMIN_USER` and
`GRAFANA_ADMIN_PASSWORD` from `.env`. If port 3000 is already used on your PC, use `-L 3001:localhost:3000` and
http://localhost:3001.

Open Dashboards, folder `tagtrail`, "tagtrail overview". **You should see**

- the tiles at the top green: 0 tags with a problem, nothing waiting for long, nothing lost, and "Collector last heard"
  not much more than a minute;
- under "Latest values" one row for each tag, with its own unit (`-` means that the tag has none), status `good`, and "a
  few seconds ago" or "a minute ago";
- under "Events" one `device.reachable` for each device, after every start of the collector;
- under "Quality" green bars that reach the right edge, and under "Trends" one graph for each tag.

A tag with the status `comm fail` has no value, because none could be read. It never means zero.

### Give Grafana a read-only token

Grafana only reads, so it should not hold the admin token. Until you do this it uses `INFLUXDB_TOKEN`. Create a token
that can read this one bucket and nothing else (run it once, in `deploy/`):

```
docker compose exec influxdb sh -c 'influx auth create --org "$DOCKER_INFLUXDB_INIT_ORG" --description "grafana read only" --read-bucket "$(influx bucket list --org "$DOCKER_INFLUXDB_INIT_ORG" --name "$DOCKER_INFLUXDB_INIT_BUCKET" --hide-headers | cut -f1)"'
```

Copy the token from the output into `.env` as `INFLUXDB_READ_TOKEN=...`, then run `docker compose up -d`. Only Grafana
restarts. Treat the token like a password: whoever has it can read all stored data.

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

4. Run check 2 from [Check that it works](#check-that-it-works). **You should see** telemetry from `panel-01` with
   quality `good`. Not every tag is in every message: a tag is sent when it moves more than its deadband, when its
   quality changes, or when its heartbeat time (`heartbeat_s`) has passed.

### Stop and start the simulator

```
docker compose stop simulator
docker compose start simulator
docker compose ps -a simulator
```

The last command shows its state: `Up` or `Exited`. Without `-a` a stopped container is not listed.

Stopping it is a handy way to test what happens when a device is lost. **You should see** in the dashboard, within about
half a minute, the event `device.unreachable` for `panel-01` and its tags with the status `comm fail` and no value. Other
devices are not affected. After `start`, `device.reachable` appears and the tags are `good` again, without restarting
anything else.

A stopped simulator stays stopped when the host restarts, but `docker compose up -d` starts it again. Before a long run,
check that it is `Up`.

### Remove the simulator

When you are done, delete `docker-compose.override.yml`, set the device `host` and `port` to your real device, and run:

```
docker compose up -d --remove-orphans
docker compose restart collector
```

`--remove-orphans` removes the simulator container, which is no longer in any file. It does not delete volumes.

If the simulator is gone but `tags.yaml` still points to it, the collector logs `Name or service not known` and every
tag becomes `comm_fail`. The rest of the stack looks healthy, so check the dashboard before you start a long run.

## Edit tags.yaml step by step

`deploy/config/tags.yaml` tells tagtrail which devices to read. All commands are run in `tagtrail/deploy`.

**1. Create the file**, only once on a new host. If it already exists, skip this step: copying again would replace your
settings.

```
mkdir -p config
cp ../config/tags.example.yaml config/tags.yaml
```

**2. Open it** with `nano config/tags.yaml`. The file has this shape:

```yaml
config_version: 1
site_id: my-workshop            # letters, digits, "-" and "_"; part of every topic

mqtt:
  host: mosquitto               # not localhost
  port: 1883

devices:
  - id: panel-01                # first device
    protocol: modbus_tcp
    host: 192.0.2.10            # the address of the device
    port: 502
    poll_interval_s: 5
    tags:
      - name: motor_temp        # first tag of this device
        address: 0
        scale: 0.1
        unit: degC

  - id: energy-meter            # second device: below the first, same indentation
    protocol: http_json
    url: http://192.0.2.20/status
    poll_interval_s: 10
    tags:
      - name: power
        path: emeters[0].power
        unit: W
```

**3. Add a device** by adding another block that starts with `- id:` at the end of the list, below the last tag of the
device before it. There is only one line `devices:` in the file, whatever the number of devices. Each `id` must be
different, and so must the tag names inside one device. [`tag-config.md`](tag-config.md) explains every key.

**Indentation matters.** The spaces at the start of a line say what belongs to what:

- Use spaces, never the Tab key.
- `- id:` has 2 spaces before it, `protocol:` and `tags:` have 4, `- name:` has 6, and the keys of a tag have 8.
- Copy a block that works and change it, rather than typing a new one.

Save with Ctrl+O and Enter, leave with Ctrl+X.

**4. Check the file** before you use it. This works before the first start too; it then builds the image first, which takes
a few minutes:

```
docker compose run --rm --no-deps collector python -c "from tagtrail.config import load_site_config as f; print('CONFIG OK:', [d.id for d in f('/config/tags.yaml').devices])"
```

**You should see** `CONFIG OK:` and the ids of **all** your devices. If one is missing, look for a second `devices:` line:
only the last one counts. If there is a mistake, the last lines say where: a line number, or a place such as
`devices.1.tags.0`. Counting starts at 0, so that is the first tag of the second device.

**5. Use it.** The collector reads the file only when it starts:

```
docker compose restart collector
docker compose logs --since 1m collector
```

**You should see** an empty log, and within a minute the new device in the [dashboard](#open-the-dashboard).

## Add an HTTP JSON device

For a meter or gateway that answers a web request with JSON.

1. On the host, check that the device can be reached and look at its answer:

   ```
   curl -m 5 http://<device address>/status
   ```

   **You should see** the JSON answer. If this fails on the host, the collector cannot reach
   the device either. Use a page that only shows values (see [`tag-config.md`](tag-config.md#http-json-devices)).
2. Copy the device block from `config/tags.http-json.example.yaml` into `deploy/config/tags.yaml`, below the last device
   ([how](#edit-tagsyaml-step-by-step)). Set `id`, `url` and the paths. The real address stays in this file, which Git
   ignores.
3. Check the file as described there, restart the collector, and look at its log:

   ```
   docker compose restart collector
   docker compose logs --since 1m collector
   ```

   **You should see** an empty log, and within a minute the new device in the dashboard with status `good`. If the log
   says `Extra inputs are not permitted` for `url` or `path`, the host still runs a version without this feature:
   [update](#update) first and check that the new code runs.

## Update

**1. Get the new code**, in the `tagtrail` folder:

```
git pull
git log -1 --oneline
```

**You should see** the newest commit of the repository on GitHub. If `git pull` stops with an error, the code is still the
old one, and building it again changes nothing.

**2. Build and start it:**

```
cd deploy
docker compose up -d --build
docker compose up -d --force-recreate grafana
```

The last command is needed when files in `grafana/provisioning/` changed. Grafana reads its list of dashboard folders
only when it starts, and Compose does not restart a container just because a mounted file is different. Grafana is away
for a few seconds; no data is lost.

**3. Verify that the new code really runs.** A stack that is `Up` can still be the old version. This copies the code out
of the running container and compares it with the code you just pulled (run it in `deploy/`):

```
T=$(mktemp -d) && docker compose cp collector:/app/src "$T/" \
  && diff -rq -x __pycache__ -x '*.egg-info' ../src "$T/src" && echo "NEW CODE OK"
```

**You should see** `NEW CODE OK`. If it lists files that differ instead, the container still runs an old image. Build it
again without the cache, start it, and repeat the check:

```
docker compose build --no-cache collector
docker compose up -d
```

**4. Look at the dashboard**, as in [Open the dashboard](#open-the-dashboard), after a reload of the page (Ctrl+F5).

If you once added the simulator to `docker-compose.yml` itself, take it out before `git pull` (Git can refuse to update
a file with local changes) and use the override file from [Try it with the simulator](#try-it-with-the-simulator) instead.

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

## If something is wrong

| What you see | What it usually means |
|---|---|
| collector log: `mqtt_unreachable host=localhost` | The broker host in `deploy/config/tags.yaml` must be `mosquitto`. |
| collector log: `mqtt_unreachable host=mosquitto` | The broker is not running, or its user or password differs from `.env`. |
| collector log: `Name or service not known` | The device `host` is a name that does not exist, for example `simulator` after its container was removed. |
| collector log: `device_unreachable` | The device does not answer from this host: wrong address, switched off, or another network. |
| collector log: `Extra inputs are not permitted` | A key in `tags.yaml` that this version does not know: a typing error, or the host runs an older version. |
| changes in `tags.yaml` have no effect | The collector reads it only when it starts: `docker compose restart collector`. Check that you edited `deploy/config/tags.yaml`. |
| a device that you took out of `tags.yaml` is still in the dashboard, `stale` | The dashboard shows stored readings. The device disappears 30 days after its last one. Until then, choose the others under "Device". |
| http://localhost:3000 does not open | The SSH tunnel is closed, or was started on the host instead of on your PC. |
| the dashboard still looks like the old version | Run `docker compose up -d --force-recreate grafana`, then reload the page with Ctrl+F5. |

`docker compose restart` and `docker compose up` never delete stored data. Do not add `-v` to `docker compose down`: that
deletes the database, the disk buffer and the dashboard settings.

## What has been proven

On 2026-12-23 the stack was run on a Raspberry Pi 5 (arm64, Debian 12, Docker 28.3.2, Compose 2.38.2):

- Worked: the collector image built on the Pi, the stack came up, the collector logged in to the broker and reported
  `online`. Messages buffered on disk while the broker could not be reached at first were sent afterwards, with 0
  dropped and 0 refused.
- Worked with the built-in simulator as the Modbus device: telemetry arrived with quality `good`, the deadband kept
  unchanged tags out of the messages, and the buffer showed 0 queued, 0 dropped and 0 refused.

The version with the ingest service, InfluxDB storage and Mosquitto 2.1 runs on the same Raspberry Pi 5 since
2026-12-28, and the dashboard since 2026-12-31. What the first long run showed, and what it did not:

- The log of 24 hours (30 to 31 December 2026) shows no crash of the stack. The ingest service stored messages all the
  time, rejected none, and saw no repeated event.
- For most or all of that time the simulated device was **missing**: the collector could not find it from the first
  minutes of the log on. So this shows that the stack keeps running, and keeps reporting `comm_fail`, while a device is
  unreachable. It does not show 24 hours of good readings.
- With the simulator back, the dashboard on the Pi shows all six demo tags with quality `good`.
- On 31 December 2026 a real energy meter was read over HTTP JSON for the first time, next to the simulator, with
  quality `good`.
- **Still not proven:** a long run with a device that answers, a real Modbus device, and a power cut.

## Known limitations

- Run on one real host only (a Raspberry Pi 5). A real Modbus device and a long run with good readings are not proven yet.
  On amd64 the full stack has run in a sandbox only.
- The broker has a password but **no TLS and no access control list**. That is acceptable only because its port
  is not published. Add TLS before publishing it or connecting a device from another machine.
- The collector's disk buffer lives in the `collector-data` volume. It is bounded, but it adds steady small writes;
  this has not been measured on a Raspberry Pi SD card. Never delete that volume while messages may still be queued.
- One host, no redundancy.
- On a Raspberry Pi, an SD card wears out under database writes: use an SSD for the Docker data. Mini PCs and
  servers with an SSD do not need this step.
- HTTP JSON has been used with one real meter, and only for a short time.
- Modbus RTU through a USB-RS485 adapter needs the `devices` and `group_add` lines in the compose file
  (commented out) and has not been tested on hardware.
- Updates are manual. Nothing restarts the stack when the repository changes.
- The ingest service uses the InfluxDB admin token from `.env`. A token that can only write to the one bucket would be
  safer and is not set up yet. Grafana also uses it until you set `INFLUXDB_READ_TOKEN`.
- InfluxDB keeps data for ever by default, so watch the disk. There is no backup routine yet.
- While ingest or InfluxDB is down, the broker keeps up to 100,000 messages and then discards the newest ones.
