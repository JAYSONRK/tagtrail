"""HTTP JSON devices against a small fake device: values, bad answers, loss and recovery."""

import asyncio
import copy
import json
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from tagtrail.collector.http_json import MAX_BODY_BYTES, SourceError, find, read_tag
from tagtrail.collector.logic import Quality
from tagtrail.collector.runner import HttpJsonPoller, run_collector
from tagtrail.collector.sinks import MemorySink
from tagtrail.config import ConfigError, DeviceConfig, SiteConfig, load_site_config

EXAMPLE = Path(__file__).resolve().parents[1] / "config" / "tags.http-json.example.yaml"
# Invented values in the shape the example config expects.
ANSWER = {
    "uptime": 5,
    "relays": [{"ison": False}],
    "emeters": [
        {
            "power": 120.5,
            "reactive": 30.25,
            "pf": 0.97,
            "voltage": 231.4,
            "is_valid": True,
            "total": 12345.6,
        },
        {"power": 0.0, "is_valid": False},
    ],
}


class FakeDevice:
    """Answers GET with `body`; everything it was asked for is in `requests`."""

    def __init__(self, port=0):
        self.body = json.dumps(ANSWER).encode()
        self.status = 200
        self.headers = {}
        self.delay_s = 0.0
        self.byte_delay_s = 0.0
        self.requests = []
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def handle_one_request(self):
                try:
                    super().handle_one_request()
                except OSError:
                    pass  # the collector gave up first

            def do_GET(self):
                fake.requests.append((self.command, self.path))
                time.sleep(fake.delay_s)
                self.send_response(fake.status)
                for key, value in ({"Content-Length": len(fake.body)} | fake.headers).items():
                    self.send_header(key, str(value))
                self.end_headers()
                if not fake.byte_delay_s:
                    self.wfile.write(fake.body)
                    return
                for i in range(len(fake.body)):
                    self.wfile.write(fake.body[i : i + 1])
                    time.sleep(fake.byte_delay_s)

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
        self.server.daemon_threads = True
        self.server.block_on_close = False
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, args=(0.02,), daemon=True).start()

    def stop(self):
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture
def fake():
    device = FakeDevice()
    yield device
    device.stop()


def config(port, tags=None, **changes) -> DeviceConfig:
    data = {
        "id": "meter",
        "protocol": "http_json",
        "url": f"http://127.0.0.1:{port}/status",
        "poll_interval_s": 0.1,
        "timeout_s": 0.4,
        "retries": 0,
        "tags": tags
        or [
            {"name": "power", "path": "emeters[0].power", "valid_path": "emeters[0].is_valid"},
            {"name": "energy", "path": "emeters[0].total", "scale": 0.001, "unit": "kWh"},
        ],
    }
    return DeviceConfig.model_validate({**data, **changes})


async def poll(device: DeviceConfig):
    poller = HttpJsonPoller("s", device, MemorySink(), "tagtrail/v1")
    try:
        return {r.tag: r for r in await poller.poll_once()}, poller._unreachable
    finally:
        await poller.close()


# -- reading ------------------------------------------------------------------------------


async def test_one_get_serves_all_tags(fake):
    readings, unreachable = await poll(config(fake.port))
    assert (readings["power"].value, readings["power"].quality) == (120.5, Quality.GOOD)
    assert (readings["energy"].value, readings["energy"].unit) == (12.3456, "kWh")
    assert not unreachable
    assert fake.requests == [("GET", "/status")]


async def test_the_example_config_reads_the_documented_shape(fake):
    device = load_site_config(EXAMPLE).devices[0]
    url = f"http://127.0.0.1:{fake.port}/status"
    readings, _ = await poll(device.model_copy(update={"url": url}))
    assert len(readings) == 5
    assert all(r.quality is Quality.GOOD for r in readings.values())


async def test_invalid_channel_is_comm_fail_not_zero(fake):
    tags = [
        {"name": "ch2", "path": "emeters[1].power", "valid_path": "emeters[1].is_valid"},
        {"name": "ch1", "path": "emeters[0].power", "valid_path": "emeters[0].is_valid"},
    ]
    readings, unreachable = await poll(config(fake.port, tags))
    assert (readings["ch2"].value, readings["ch2"].quality) == (None, Quality.COMM_FAIL)
    assert readings["ch1"].quality is Quality.GOOD  # one bad tag does not spoil the others
    assert not unreachable


async def test_out_of_range_keeps_the_value(fake):
    tags = [{"name": "power", "path": "emeters[0].power", "eng_max": 100}]
    readings, _ = await poll(config(fake.port, tags))
    assert (readings["power"].value, readings["power"].quality) == (120.5, Quality.OUT_OF_RANGE)


@pytest.mark.parametrize(
    "value", ["true", "null", '"12"', "[]", "{}", "1" + "0" * 400], ids=lambda v: v[:6]
)
def test_only_numbers_are_values(value):
    tag = config(1, [{"name": "t", "path": "x"}]).tags[0]
    with pytest.raises(SourceError):
        read_tag(tag, json.loads(f'{{"x": {value}}}'))


@pytest.mark.parametrize("flag", [False, None, 1, "true"])
def test_valid_path_must_be_exactly_true(flag):
    tag = config(1, [{"name": "t", "path": "x", "valid_path": "ok"}]).tags[0]
    with pytest.raises(SourceError):
        read_tag(tag, {"x": 1, "ok": flag})


def test_find():
    document = {"a": [{"b": 1}, [2, 3]], "em:0": {"c-d": 4}}
    assert find(document, "a[0].b") == 1
    assert find(document, "a[1][1]") == 3
    assert find(document, "em:0.c-d") == 4
    assert find([{"x": 5}], "[0].x") == 5
    for path in ("a[2]", "a.b", "a[0].x", "em:0[0]", "nope"):
        with pytest.raises(SourceError):
            find(document, path)


# -- bad answers: the device is there, so comm_fail but no "unreachable" --------------------


@pytest.mark.parametrize(
    "changes",
    [
        {"status": 500},
        {"status": 401},
        {"status": 302, "headers": {"Location": "/other"}},
        {"body": b"<html>login</html>"},
        {"body": b""},
        {"body": b"[" * 100_000},
        {"body": b'{"a": "' + b"x" * MAX_BODY_BYTES + b'"}'},
        {"headers": {"Content-Length": 99_999}},
        {"delay_s": 0.8},
        {"byte_delay_s": 0.05},
    ],
    ids=["500", "401", "redirect", "html", "empty", "deep", "huge", "cut", "slow", "trickle"],
)
async def test_bad_answers_are_comm_fail(fake, changes):
    for name, value in changes.items():
        setattr(fake, name, value)
    started = time.monotonic()
    readings, unreachable = await poll(config(fake.port))
    assert time.monotonic() - started < 2
    assert {(r.value, r.quality) for r in readings.values()} == {(None, Quality.COMM_FAIL)}
    assert not unreachable
    assert fake.requests == [("GET", "/status")]  # a redirect is not followed


async def test_retry_helps_once(fake):
    good, fake.body = fake.body, b"oops"
    device = config(fake.port, retries=1, timeout_s=1)
    fake.delay_s = 0.1

    async def repair():
        while len(fake.requests) < 2:
            await asyncio.sleep(0.01)
        fake.body = good

    (readings, _), _ = await asyncio.gather(poll(device), repair())
    assert readings["power"].quality is Quality.GOOD


async def test_no_connection_is_unreachable():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))  # bound but not listening
        readings, unreachable = await poll(config(s.getsockname()[1]))
    assert all(r.quality is Quality.COMM_FAIL for r in readings.values())
    assert unreachable


async def test_proxy_settings_are_ignored(fake, monkeypatch):
    monkeypatch.setenv("http_proxy", "http://127.0.0.1:9")
    readings, _ = await poll(config(fake.port))
    assert readings["power"].quality is Quality.GOOD


# -- the whole collector --------------------------------------------------------------------


async def test_lost_and_back_gives_the_same_events_as_modbus(fake):
    site = SiteConfig(config_version=1, site_id="s", devices=[config(fake.port)])
    sink, stop = MemorySink(), asyncio.Event()

    def events():
        return [json.loads(p)["type"] for t, p in sink.messages if t.endswith("/event")]

    async def wait_for(count):
        deadline = time.monotonic() + 5
        while len(events()) < count:
            assert time.monotonic() < deadline, events()
            await asyncio.sleep(0.02)

    task = asyncio.create_task(run_collector(site, sink, stop))
    await wait_for(1)
    fake.stop()
    await wait_for(2)
    again = FakeDevice(fake.port)
    await wait_for(3)
    stop.set()
    await task
    again.stop()
    assert events() == ["device.reachable", "device.unreachable", "device.reachable"]
    readings = [json.loads(p)["readings"] for t, p in sink.messages if t.endswith("/telemetry")]
    power = [(r["value"], r["quality"]) for m in readings for r in m if r["tag"] == "power"]
    assert power == [(120.5, "good"), (None, "comm_fail"), (120.5, "good")]


# -- config ---------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "url",
    [
        None,
        "",
        "192.0.2.20/status",
        "ftp://192.0.2.20/status",
        "http:///status",
        "http://192.0.2.20:x/status",
        "http://192.0.2.20/a b",
        "http://192.0.2.20/a\r\nX: y",
        "http://user:secret@192.0.2.20/status",
        "http://192.0.2.20/relay/0?turn=on",
        "http://192.0.2.20/status#x",
    ],
)
def test_bad_urls_are_refused(url):
    with pytest.raises(ValueError, match="url"):
        config(1, url=url)


def write_example(tmp_path, old, new):
    text = EXAMPLE.read_text(encoding="utf-8")
    assert old in text
    path = tmp_path / "tags.yaml"
    path.write_text(text.replace(old, new, 1), encoding="utf-8")
    return path


def test_a_refused_url_is_not_repeated_in_the_message(tmp_path):
    path = write_example(tmp_path, "http://192.0.2.20", "http://user:secret@192.0.2.20")
    with pytest.raises(ConfigError) as error:
        load_site_config(path)
    assert "secret" not in str(error.value)


@pytest.mark.parametrize(
    "tag",
    [
        {"name": "t"},
        {"name": "t", "path": "a..b"},
        {"name": "t", "path": "a[x]"},
        {"name": "t", "path": "a", "address": 1},
        {"name": "t", "path": "a", "data_type": "int16"},
    ],
)
def test_bad_http_tags_are_refused(tag):
    with pytest.raises(ValueError):
        config(1, [tag])


def test_settings_of_the_other_protocol_are_refused():
    with pytest.raises(ValueError, match="unit_id"):
        config(1, unit_id=3)
    modbus = {"id": "m", "protocol": "modbus_tcp", "host": "h", "tags": [{"name": "t"}]}
    with pytest.raises(ValueError, match="address is required"):
        DeviceConfig.model_validate(modbus)
    for extra in ({"path": "a"}, {"valid_path": "a"}):
        bad = copy.deepcopy(modbus)
        bad["tags"][0] |= {"address": 0} | extra
        with pytest.raises(ValueError, match="does not use"):
            DeviceConfig.model_validate(bad)
