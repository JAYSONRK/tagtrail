# Tag configuration (schema version 1)

One YAML file describes one site. The collector validates it at start-up and refuses to run if anything is wrong; the error lists every problem with its location. Unknown keys are rejected so typos never pass silently.

See `config/tags.example.yaml` for a complete example (Modbus) and `config/tags.http-json.example.yaml` for an HTTP device.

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
| `protocol` | required | `modbus_tcp`, `modbus_rtu` (serial; not tested on real hardware yet) or `http_json` (below). |
| `url` | none | `http_json` only, and required there. |
| `host`, `port` | `port: 502` | Modbus TCP only. `host` is required for `modbus_tcp`. |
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
| `address` | required for Modbus | Register address, 0 to 65535, as the device manual lists it (zero-based, as sent on the wire). |
| `register_type` | `holding` | `holding` or `input`. |
| `data_type` | `uint16` | `uint16`, `int16`, `uint32`, `int32` or `float32`. 32-bit types use two registers. |
| `word_order` | `big` | For 32-bit types: `big` means the register at `address` holds the high word. |
| `path`, `valid_path` | none | `http_json` only (below). `path` is required there. |
| `scale`, `offset` | `1`, `0` | Engineering value = raw * scale + offset. `scale` must not be 0. |
| `unit` | empty | Shown with the value, for example `degC`. |
| `eng_min`, `eng_max` | none | Valid range. A value outside it is published with quality `out_of_range` (never clipped). `eng_min` must be less than `eng_max`. |
| `deadband` | `0` | Smallest change worth publishing again. `0` means any change. |
| `heartbeat_s` | device value | Overrides the device heartbeat for this tag. |

The four register settings (`address` to `word_order`) are for Modbus only.

## HTTP JSON devices

Many meters and gateways answer a plain web request with a JSON document. With `protocol: http_json` the collector sends one `GET` to `url` per poll and takes every tag from that one answer. Scaling, ranges, deadband, quality, events and the disk buffer work exactly as for Modbus.

```yaml
  - id: energy-meter
    protocol: http_json
    url: http://192.0.2.20/status
    poll_interval_s: 10
    tags:
      - name: power
        path: emeters[0].power
        valid_path: emeters[0].is_valid
        unit: W
        deadband: 5
```

| Key | Meaning |
|---|---|
| `url` | `http://` or `https://` address. A user name, a password, `?` and `#` are refused. |
| `path` | Where the number is: object keys joined by dots, list positions in brackets, counted from 0. Keys that contain a dot, a bracket or a space cannot be used. |
| `valid_path` | Optional: a field that must be exactly `true`, for devices that say whether a value can be trusted. Otherwise the reading is `comm_fail`. Use it when the device has such a field, because an invalid value is often sent as 0. |

- **Choose a page that only shows values.** On many devices a `GET` can also switch or restart something. Refusing `?` blocks commands such as `/relay/0?turn=on`, but tagtrail cannot know what a plain address such as `/reboot` does. Open the URL in a browser first.
- No connection gives the event `device.unreachable` and `comm_fail` readings. An answer that is not usable (an error status, a redirect, no JSON, too slow, larger than 256 KB) gives `comm_fail` for every tag. A missing path, or a value that is not a number, gives `comm_fail` for that tag only.
- `timeout_s` applies to each step (connecting, waiting for the answer, receiving it), and `retries` repeats the whole request.
- Devices that need a login are not supported. `https://` works only with a certificate that the collector's system trusts.

## Address numbering

Manufacturers often document registers with a leading `4` (for example `40001`) and count from 1. tagtrail wants the plain zero-based address: `40001` is address `0` of the holding registers. If a value looks wrong, check this first.
