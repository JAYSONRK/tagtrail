# Tag configuration (schema version 1)

One YAML file describes one site. The collector validates it at start-up and refuses to run if anything is wrong; the error lists every problem with its location. Unknown keys are rejected so typos never pass silently.

See `config/tags.example.yaml` for a complete example.

## Top level

| Key | Required | Meaning |
|---|---|---|
| `config_version` | yes | Must be `1`. |
| `site_id` | yes | Lower-case letters, digits, `_` and `-`; starts with a letter; up to 64 characters. |
| `mqtt` | no | Broker settings (below). |
| `buffer` | no | Disk buffer settings (below). |
| `ingest` | no | Ingest service settings (below). The collector ignores them. |
| `devices` | yes | At least one device. Device ids must be unique. |

## `mqtt`

| Key | Default | Meaning |
|---|---|---|
| `host` | `localhost` | Broker host. |
| `port` | `1883` | Broker port. |
| `topic_prefix` | `tagtrail/v1` | Start of every topic. |
| `client_id` | generated | MQTT client id. |

Credentials are never in this file. Set `TAGTRAIL_MQTT_USERNAME` and `TAGTRAIL_MQTT_PASSWORD` in the environment.

## `buffer`

The collector keeps every message on disk until the broker has acknowledged it (store-and-forward). Not used with `--dry-run`.

| Key | Default | Meaning |
|---|---|---|
| `enabled` | `true` | `false` sends directly to MQTT; messages are then dropped and counted while the broker is down. |
| `path` | `data/buffer.sqlite3` | Queue file, relative to the working folder. In the Docker image this is `/app/data/buffer.sqlite3` (a volume). Only one collector may use a file at a time. |
| `max_readings` | `200000` | Most readings kept. When full, the oldest are dropped and counted. Roughly 50 to 100 MB at the default. |
| `max_events` | `50000` | Most events kept. When full, new events are refused and counted; stored ones are never dropped. |
| `status_interval_s` | `30` | How often the buffer counters are published. |

If the file cannot be opened (no permission, damaged, or in use by another collector), the collector refuses to start with a clear message.

## `ingest`

| Key | Default | Meaning |
|---|---|---|
| `state_path` | `data/ingest.sqlite3` | File with the ids of events already stored. Not used with `--dry-run`. |
| `max_event_ids` | `100000` | How many of the newest event ids are kept to recognise repeats. |
| `registry_path` | `data/registry.sqlite3` | File with the known sites, devices and tags. |

The ingest service uses the `mqtt` section too, with its own fixed client id `tagtrail-ingest-{site_id}`.

## `devices[]`

| Key | Default | Meaning |
|---|---|---|
| `id` | required | Same naming rule as `site_id`. |
| `protocol` | required | `modbus_tcp` or `modbus_rtu` (serial; not tested on real hardware yet). |
| `host`, `port` | `port: 502` | TCP only. `host` is required for `modbus_tcp`. |
| `serial_port`, `baudrate`, `parity`, `stopbits` | `9600`, `N`, `1` | RTU only. `serial_port` is required for `modbus_rtu`. |
| `unit_id` | `1` | Modbus unit (slave) id, 1 to 247. |
| `poll_interval_s` | `5` | Seconds between polls. |
| `timeout_s` | `2` | Seconds to wait for an answer. |
| `retries` | `1` | Extra attempts per request, 0 to 5. |
| `heartbeat_s` | `60` | Publish each tag at least this often. |
| `tags` | required | At least one tag. Tag names must be unique within the device. |

## `tags[]`

| Key | Default | Meaning |
|---|---|---|
| `name` | required | Same naming rule as `site_id`. |
| `address` | required | Register address, 0 to 65535, as the device manual lists it (zero-based, as sent on the wire). |
| `register_type` | `holding` | `holding` or `input`. |
| `data_type` | `uint16` | `uint16`, `int16`, `uint32`, `int32` or `float32`. 32-bit types use two registers. |
| `word_order` | `big` | For 32-bit types: `big` means the register at `address` holds the high word. |
| `scale`, `offset` | `1`, `0` | Engineering value = raw * scale + offset. `scale` must not be 0. |
| `unit` | empty | Shown with the value, for example `degC`. |
| `eng_min`, `eng_max` | none | Valid range. A value outside it is published with quality `out_of_range` (never clipped). `eng_min` must be less than `eng_max`. |
| `deadband` | `0` | Smallest change worth publishing again. `0` means any change. |
| `heartbeat_s` | device value | Overrides the device heartbeat for this tag. |

## Address numbering

Manufacturers often document registers with a leading `4` (for example `40001`) and count from 1. tagtrail wants the plain zero-based address: `40001` is address `0` of the holding registers. If a value looks wrong, check this first.
