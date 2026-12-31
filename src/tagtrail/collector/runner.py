"""Polls devices and publishes readings. Read-only: nothing is ever written to a device."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import Callable
from datetime import datetime, timezone
from typing import Any

from pymodbus.client import AsyncModbusSerialClient, AsyncModbusTcpClient
from pymodbus.exceptions import ModbusException

from tagtrail.collector.events import DEVICE_REACHABLE, DEVICE_UNREACHABLE, EventPublisher
from tagtrail.collector.http_json import HttpJsonSource, SourceError, SourceUnreachable, read_tag
from tagtrail.collector.logic import (
    DeadbandFilter,
    Reading,
    build_payload,
    comm_fail_reading,
    make_reading,
    telemetry_topic,
)
from tagtrail.collector.sinks import Sink
from tagtrail.config import DeviceConfig, RegisterType, SiteConfig, TagConfig

log = logging.getLogger(__name__)

ModbusClient = AsyncModbusTcpClient | AsyncModbusSerialClient

RESTART_DELAY_S = 5.0


class ReadError(Exception):
    """A device answered with an error or an unusable response."""


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def make_client(device: DeviceConfig) -> ModbusClient:
    """Create the pymodbus client. We reconnect ourselves on every poll, so the library's
    own reconnect is switched off (reconnect_delay=0)."""
    if device.protocol == "modbus_tcp":
        assert device.host is not None
        return AsyncModbusTcpClient(
            device.host,
            port=device.port,
            timeout=device.timeout_s,
            retries=device.retries,
            reconnect_delay=0,
        )
    assert device.serial_port is not None
    return AsyncModbusSerialClient(
        device.serial_port,
        baudrate=device.baudrate,
        bytesize=8,
        parity=device.parity,
        stopbits=device.stopbits,
        timeout=device.timeout_s,
        retries=device.retries,
        reconnect_delay=0,
    )


class DevicePoller:
    """Polls one device on a fixed interval and publishes what changed."""

    def __init__(
        self,
        site_id: str,
        device: DeviceConfig,
        sink: Sink,
        topic_prefix: str,
        *,
        events: EventPublisher | None = None,
        deadband: DeadbandFilter | None = None,
        clock: Callable[[], datetime] = _utcnow,
        monotonic: Callable[[], float] = time.monotonic,
        client_factory: Callable[[DeviceConfig], ModbusClient] = make_client,
    ) -> None:
        self.site_id = site_id
        self.device = device
        self._sink = sink
        self._events = events
        self._topic = telemetry_topic(topic_prefix, site_id, device.id)
        self._filter = deadband or DeadbandFilter()
        self._clock = clock
        self._monotonic = monotonic
        self._client_factory = client_factory
        self._client: ModbusClient | None = None
        self._tags: dict[str, TagConfig] = {t.name: t for t in device.tags}
        self._unreachable = False
        self._reported_unreachable: bool | None = None  # nothing reported yet
        self._failing: set[str] = set()
        self.failed_publishes = 0

    async def poll_once(self) -> list[Reading]:
        """Read every tag once. Failures become comm_fail readings; this never raises."""
        connected = await self._ensure_connected()
        readings: list[Reading] = []
        for tag in self.device.tags:
            if not connected:
                readings.append(comm_fail_reading(tag))
                continue
            try:
                registers = await self._read_registers(tag)
            except (ReadError, ModbusException, OSError, asyncio.TimeoutError) as exc:
                self._note_failure(tag.name, exc)
                readings.append(comm_fail_reading(tag))
                continue
            self._note_recovery(tag.name)
            readings.append(make_reading(tag, registers))
        return readings

    async def run(self, stop: asyncio.Event) -> None:
        interval = self.device.poll_interval_s
        next_poll = self._monotonic()
        try:
            while not stop.is_set():
                ts = self._clock()
                readings = await self.poll_once()
                await self._report_reachability(ts)
                await self._publish(ts, readings)
                next_poll += interval
                delay = next_poll - self._monotonic()
                if delay < 0:
                    log.warning(
                        "poll_overrun device=%s interval_s=%s late_s=%.2f",
                        self.device.id,
                        interval,
                        -delay,
                    )
                    next_poll = self._monotonic()
                    delay = 0.0
                try:
                    await asyncio.wait_for(stop.wait(), timeout=delay)
                except asyncio.TimeoutError:
                    pass
        finally:
            await self.close()

    async def close(self) -> None:
        client, self._client = self._client, None
        if client is not None:
            client.close()

    async def _ensure_connected(self) -> bool:
        if self._client is None:
            self._client = self._client_factory(self.device)
        if self._client.connected:
            self._set_reachable(True, "")
            return True
        try:
            await self._client.connect()
        except (OSError, ModbusException, asyncio.TimeoutError) as exc:
            self._set_reachable(False, str(exc))
            return False
        ok = bool(self._client.connected)
        self._set_reachable(ok, "connection refused or timed out")
        return ok

    async def _read_registers(self, tag: TagConfig) -> list[int]:
        assert self._client is not None and tag.address is not None
        read = (
            self._client.read_holding_registers
            if tag.register_type is RegisterType.HOLDING
            else self._client.read_input_registers
        )
        response = await read(tag.address, count=tag.data_type.words, device_id=self.device.unit_id)
        if response.isError():
            raise ReadError(str(response))
        return list(response.registers)

    async def _publish(self, ts: datetime, readings: list[Reading]) -> None:
        now = self._monotonic()
        selected = [
            r
            for r in readings
            if self._filter.should_publish(
                self.device.id,
                r,
                self._tags[r.tag].deadband,
                self._tags[r.tag].heartbeat_s or self.device.heartbeat_s,
                now,
            )
        ]
        if not selected:
            return
        payload = build_payload(self.site_id, self.device.id, ts, selected)
        message = json.dumps(payload, separators=(",", ":"))
        try:
            accepted = await self._sink.publish(self._topic, message)
        except Exception:  # noqa: BLE001 - one bad publish must not stop the poller
            log.exception("publish_error device=%s", self.device.id)
            accepted = False
        if not accepted:
            self.failed_publishes += 1
            # Publish these tags again on the next poll instead of waiting for a change.
            self._filter.forget(self.device.id, [r.tag for r in selected])

    async def _report_reachability(self, ts: datetime) -> None:
        """Emit one event after the first poll, then one each time the state changes.

        The first one is sent even when all is well: a consumer that last heard "unreachable"
        before a collector restart would otherwise never learn that the device is back.
        A refused event is not repeated, so the refused counter equals the events lost.
        """
        if self._events is None or self._unreachable == self._reported_unreachable:
            return
        self._reported_unreachable = self._unreachable
        await self._events.emit(
            self.device.id, DEVICE_UNREACHABLE if self._unreachable else DEVICE_REACHABLE, ts
        )

    def _set_reachable(self, reachable: bool, detail: str) -> None:
        if reachable and self._unreachable:
            log.info("device_reachable device=%s", self.device.id)
        elif not reachable and not self._unreachable:
            log.warning("device_unreachable device=%s detail=%s", self.device.id, detail)
        self._unreachable = not reachable

    def _note_failure(self, tag: str, exc: Exception) -> None:
        if tag not in self._failing:
            self._failing.add(tag)
            log.warning("read_failed device=%s tag=%s error=%s", self.device.id, tag, exc)

    def _note_recovery(self, tag: str) -> None:
        if tag in self._failing:
            self._failing.discard(tag)
            log.info("read_recovered device=%s tag=%s", self.device.id, tag)


class HttpJsonPoller(DevicePoller):
    """Same life cycle as a Modbus device; only the reading differs. One request serves all tags."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._source = HttpJsonSource(self.device)

    async def poll_once(self) -> list[Reading]:
        try:
            document = await self._source.fetch()
        except SourceUnreachable as exc:
            self._set_reachable(False, str(exc))
            return [comm_fail_reading(tag) for tag in self.device.tags]
        except SourceError as exc:  # it answered, but not with anything usable
            self._set_reachable(True, "")
            return [self._failed(tag, exc) for tag in self.device.tags]
        self._set_reachable(True, "")
        readings = []
        for tag in self.device.tags:
            try:
                reading = read_tag(tag, document)
            except SourceError as exc:
                reading = self._failed(tag, exc)
            else:
                self._note_recovery(tag.name)
            readings.append(reading)
        return readings

    def _failed(self, tag: TagConfig, exc: Exception) -> Reading:
        self._note_failure(tag.name, exc)
        return comm_fail_reading(tag)

    async def close(self) -> None:
        self._source.close()


async def _run_supervised(poller: DevicePoller, stop: asyncio.Event) -> None:
    """Keep one device's poller alive: an unexpected error restarts it, others are unaffected."""
    while not stop.is_set():
        try:
            await poller.run(stop)
        except Exception:  # noqa: BLE001 - fail softly
            log.exception("poller_crashed device=%s restarting", poller.device.id)
            try:
                await asyncio.wait_for(stop.wait(), timeout=RESTART_DELAY_S)
            except asyncio.TimeoutError:
                pass


_POLLERS: dict[str, type[DevicePoller]] = {
    "modbus_tcp": DevicePoller,
    "modbus_rtu": DevicePoller,
    "http_json": HttpJsonPoller,
}


async def run_collector(site: SiteConfig, sink: Sink, stop: asyncio.Event) -> None:
    """Run one poller per device until `stop` is set."""
    await sink.start()
    try:
        events = EventPublisher(site.site_id, sink, site.mqtt.topic_prefix)
        pollers = [
            _POLLERS[device.protocol](
                site.site_id, device, sink, site.mqtt.topic_prefix, events=events
            )
            for device in site.devices
        ]
        await asyncio.gather(*(_run_supervised(p, stop) for p in pollers))
    finally:
        await sink.stop()
