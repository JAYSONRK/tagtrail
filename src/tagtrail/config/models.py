"""Configuration models. Unknown keys are rejected so typos never pass silently."""

from __future__ import annotations

from enum import Enum
from typing import Literal
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, model_validator

# Lower-case letters, digits, underscore and hyphen; starts with a letter.
NAME_PATTERN = r"^[a-z][a-z0-9_-]{0,63}$"

# Object keys joined by dots, with list positions in brackets: emeters[0].power
JSON_PATH_PATTERN = r"^([^.\[\]\s]+|\[[0-9]+\])(\[[0-9]+\]|\.[^.\[\]\s]+)*$"

# Settings that mean nothing to an http_json device. Setting one is a mistake, not a detail.
_MODBUS_DEVICE_KEYS = {
    "host",
    "port",
    "serial_port",
    "baudrate",
    "parity",
    "stopbits",
    "unit_id",
}
_MODBUS_TAG_KEYS = {"address", "register_type", "data_type", "word_order"}
_JSON_TAG_KEYS = {"path", "valid_path"}


class DataType(str, Enum):
    UINT16 = "uint16"
    INT16 = "int16"
    UINT32 = "uint32"
    INT32 = "int32"
    FLOAT32 = "float32"

    @property
    def words(self) -> int:
        """Number of 16-bit registers this type occupies."""
        return 1 if self in (DataType.UINT16, DataType.INT16) else 2


class RegisterType(str, Enum):
    HOLDING = "holding"
    INPUT = "input"


class WordOrder(str, Enum):
    """For 32-bit values: which register holds the high word."""

    BIG = "big"
    LITTLE = "little"


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class TagConfig(_Strict):
    name: str = Field(pattern=NAME_PATTERN)
    address: int | None = Field(None, ge=0, le=65535)  # Modbus only, required there
    register_type: RegisterType = RegisterType.HOLDING
    data_type: DataType = DataType.UINT16
    word_order: WordOrder = WordOrder.BIG
    path: str | None = Field(None, pattern=JSON_PATH_PATTERN)  # http_json only, required there
    valid_path: str | None = Field(None, pattern=JSON_PATH_PATTERN)
    scale: float = 1.0
    offset: float = 0.0
    unit: str = ""
    eng_min: float | None = None
    eng_max: float | None = None
    deadband: float = Field(0.0, ge=0)
    heartbeat_s: float | None = Field(None, gt=0)

    @model_validator(mode="after")
    def _check(self) -> TagConfig:
        if self.scale == 0:
            raise ValueError("scale must not be 0")
        if self.eng_min is not None and self.eng_max is not None and self.eng_min >= self.eng_max:
            raise ValueError("eng_min must be less than eng_max")
        if self.address is not None and self.address + self.data_type.words > 65536:
            raise ValueError("address range runs past 65535")
        return self


class DeviceConfig(_Strict):
    id: str = Field(pattern=NAME_PATTERN)
    protocol: Literal["modbus_tcp", "modbus_rtu", "http_json"]
    url: str | None = None  # http_json only
    host: str | None = None
    port: int = Field(502, ge=1, le=65535)
    serial_port: str | None = None
    baudrate: int = Field(9600, gt=0)
    parity: Literal["N", "E", "O"] = "N"
    stopbits: Literal[1, 2] = 1
    unit_id: int = Field(1, ge=1, le=247)
    poll_interval_s: float = Field(5.0, gt=0)
    timeout_s: float = Field(2.0, gt=0)
    retries: int = Field(1, ge=0, le=5)
    heartbeat_s: float = Field(60.0, gt=0)
    tags: list[TagConfig] = Field(min_length=1)

    @model_validator(mode="after")
    def _check(self) -> DeviceConfig:
        if self.protocol == "modbus_tcp" and not self.host:
            raise ValueError("host is required for modbus_tcp")
        if self.protocol == "modbus_rtu" and not self.serial_port:
            raise ValueError("serial_port is required for modbus_rtu")
        if self.protocol == "http_json":
            _check_url(self.url)
            _reject_keys("http_json", self, _MODBUS_DEVICE_KEYS)
        else:
            _reject_keys(self.protocol, self, {"url"})
        for tag in self.tags:
            if self.protocol == "http_json":
                if tag.path is None:
                    raise ValueError(f"tag {tag.name}: path is required for http_json")
                _reject_keys(f"tag {tag.name}: http_json", tag, _MODBUS_TAG_KEYS)
            else:
                if tag.address is None:
                    raise ValueError(f"tag {tag.name}: address is required for {self.protocol}")
                _reject_keys(f"tag {tag.name}: {self.protocol}", tag, _JSON_TAG_KEYS)
        names = [t.name for t in self.tags]
        duplicates = sorted({n for n in names if names.count(n) > 1})
        if duplicates:
            raise ValueError(f"duplicate tag names: {', '.join(duplicates)}")
        return self


def _reject_keys(where: str, model: BaseModel, keys: set[str]) -> None:
    unused = sorted(keys & model.model_fields_set)
    if unused:
        raise ValueError(f"{where} does not use: {', '.join(unused)}")


def _check_url(url: str | None) -> None:
    """The messages never repeat the URL: a rejected one may hold a password."""
    if not url:
        raise ValueError("url is required for http_json")
    try:
        parts = urlsplit(url)
        valid = parts.scheme in ("http", "https") and parts.hostname and parts.port != 0
    except ValueError:  # e.g. a port that is not a number
        valid = False
    if not valid or not url.isascii() or not url.isprintable() or " " in url:
        raise ValueError("url must look like http://192.0.2.20/status")
    if parts.username is not None or parts.password is not None:
        raise ValueError("url must not contain a user name or password")
    if "?" in url or "#" in url:
        # Many devices take commands in GET parameters (for example ?turn=on).
        raise ValueError("url must not contain '?' or '#': tagtrail only reads")


class MqttConfig(_Strict):
    host: str = "localhost"
    port: int = Field(1883, ge=1, le=65535)
    topic_prefix: str = "tagtrail/v1"
    client_id: str | None = None


class BufferConfig(_Strict):
    """Disk buffer (store-and-forward) between the collector and the broker."""

    enabled: bool = True
    path: str = Field("data/buffer.sqlite3", min_length=1)
    max_readings: int = Field(200_000, ge=1)
    max_events: int = Field(50_000, ge=1)
    status_interval_s: float = Field(30.0, gt=0)


class IngestConfig(_Strict):
    """Ingest service. The collector ignores this section."""

    state_path: str = Field("data/ingest.sqlite3", min_length=1)
    max_event_ids: int = Field(100_000, ge=1)
    registry_path: str = Field("data/registry.sqlite3", min_length=1)


class SiteConfig(_Strict):
    config_version: Literal[1]
    site_id: str = Field(pattern=NAME_PATTERN)
    mqtt: MqttConfig = Field(default_factory=MqttConfig)
    buffer: BufferConfig = Field(default_factory=BufferConfig)
    ingest: IngestConfig = Field(default_factory=IngestConfig)
    devices: list[DeviceConfig] = Field(min_length=1)

    @model_validator(mode="after")
    def _check(self) -> SiteConfig:
        ids = [d.id for d in self.devices]
        duplicates = sorted({i for i in ids if ids.count(i) > 1})
        if duplicates:
            raise ValueError(f"duplicate device ids: {', '.join(duplicates)}")
        return self
