from pathlib import Path

import pytest

from tagtrail.config import ConfigError, load_site_config

CONFIG_DIR = Path(__file__).resolve().parents[1] / "config"

VALID = """
config_version: 1
site_id: test-site
devices:
  - id: dev-1
    protocol: modbus_tcp
    host: 127.0.0.1
    tags:
      - name: temp
        address: 0
"""


def write(tmp_path: Path, text: str) -> Path:
    path = tmp_path / "tags.yaml"
    path.write_text(text, encoding="utf-8")
    return path


@pytest.mark.parametrize("name", ["tags.example.yaml", "tags.compose.yaml"])
def test_shipped_configs_are_valid(name):
    site = load_site_config(CONFIG_DIR / name)
    assert site.site_id == "demo-site"
    assert len(site.devices[0].tags) == 6


def test_http_json_example_is_valid():
    site = load_site_config(CONFIG_DIR / "tags.http-json.example.yaml")
    assert [d.protocol for d in site.devices] == ["http_json"]


def test_minimal_config_gets_defaults(tmp_path):
    site = load_site_config(write(tmp_path, VALID))
    device = site.devices[0]
    assert device.port == 502
    assert device.poll_interval_s == 5.0
    assert device.tags[0].scale == 1.0
    assert site.mqtt.topic_prefix == "tagtrail/v1"


def test_missing_file(tmp_path):
    with pytest.raises(ConfigError, match="cannot read"):
        load_site_config(tmp_path / "nope.yaml")


def test_invalid_yaml(tmp_path):
    with pytest.raises(ConfigError, match="invalid YAML"):
        load_site_config(write(tmp_path, "a: [unclosed"))


def test_top_level_must_be_mapping(tmp_path):
    with pytest.raises(ConfigError, match="mapping"):
        load_site_config(write(tmp_path, "- just\n- a list\n"))


def test_unknown_key_is_rejected(tmp_path):
    text = VALID.replace("site_id: test-site", "site_id: test-site\nsite_name: oops")
    with pytest.raises(ConfigError, match="site_name"):
        load_site_config(write(tmp_path, text))


def test_wrong_config_version(tmp_path):
    with pytest.raises(ConfigError, match="config_version"):
        load_site_config(write(tmp_path, VALID.replace("config_version: 1", "config_version: 2")))


def test_duplicate_tag_names(tmp_path):
    text = VALID + "      - name: temp\n        address: 1\n"
    with pytest.raises(ConfigError, match="duplicate tag names"):
        load_site_config(write(tmp_path, text))


def test_duplicate_device_ids(tmp_path):
    second = """
  - id: dev-1
    protocol: modbus_tcp
    host: 127.0.0.2
    tags:
      - name: other
        address: 0
"""
    with pytest.raises(ConfigError, match="duplicate device ids"):
        load_site_config(write(tmp_path, VALID + second))


def test_tcp_requires_host(tmp_path):
    with pytest.raises(ConfigError, match="host is required"):
        load_site_config(write(tmp_path, VALID.replace("    host: 127.0.0.1\n", "")))


def test_rtu_requires_serial_port(tmp_path):
    text = VALID.replace("modbus_tcp", "modbus_rtu").replace("    host: 127.0.0.1\n", "")
    with pytest.raises(ConfigError, match="serial_port is required"):
        load_site_config(write(tmp_path, text))


def test_range_must_be_ordered(tmp_path):
    text = VALID + "        eng_min: 10\n        eng_max: 5\n"
    with pytest.raises(ConfigError, match="eng_min must be less than eng_max"):
        load_site_config(write(tmp_path, text))


def test_zero_scale_is_rejected(tmp_path):
    with pytest.raises(ConfigError, match="scale must not be 0"):
        load_site_config(write(tmp_path, VALID + "        scale: 0\n"))


def test_register_range_must_fit(tmp_path):
    text = VALID.replace("address: 0", "address: 65535\n        data_type: uint32")
    with pytest.raises(ConfigError, match="runs past 65535"):
        load_site_config(write(tmp_path, text))


def test_bad_names_are_rejected(tmp_path):
    with pytest.raises(ConfigError, match="site_id"):
        load_site_config(write(tmp_path, VALID.replace("test-site", "Bad Site")))
