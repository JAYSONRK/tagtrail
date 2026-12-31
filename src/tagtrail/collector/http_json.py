"""Reads devices that answer an HTTP GET with a JSON document (standard library only).

One request per poll serves every tag, so all values belong to the same moment. Redirects are
not followed and proxy settings are ignored: only the configured address is ever contacted.
"""

from __future__ import annotations

import asyncio
import http.client
import json
import re
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any
from urllib.parse import urlsplit

from tagtrail.collector.logic import Reading, grade_value
from tagtrail.config import DeviceConfig, TagConfig

MAX_BODY_BYTES = 262_144

_PATH_STEP = re.compile(r"\[([0-9]+)\]|([^.\[\]]+)")


class SourceError(Exception):
    """The device answered, but not with a usable value. The text never contains the answer."""


class SourceUnreachable(SourceError):
    """No connection to the device."""


class HttpJsonSource:
    def __init__(self, device: DeviceConfig) -> None:
        assert device.url is not None
        url = urlsplit(device.url)
        self._https = url.scheme == "https"
        self._host, self._port = url.hostname, url.port
        self._target = url.path or "/"
        self._timeout_s = device.timeout_s
        self._attempts = 1 + device.retries
        self._executor: ThreadPoolExecutor | None = None

    async def fetch(self) -> Any:
        """The decoded JSON document. Raises SourceUnreachable or SourceError."""
        if self._executor is None:
            # A thread of its own: a device that hangs must not hold up the disk buffer or
            # other devices, which share the default threads.
            self._executor = ThreadPoolExecutor(1, thread_name_prefix="http-json")
        return await asyncio.get_running_loop().run_in_executor(self._executor, self._fetch)

    def close(self) -> None:
        executor, self._executor = self._executor, None
        if executor is not None:
            executor.shutdown(wait=False, cancel_futures=True)

    def _fetch(self) -> Any:
        for attempt in range(1, self._attempts + 1):
            try:
                return self._get()
            except SourceError:
                if attempt == self._attempts:
                    raise
        raise AssertionError("unreachable")

    def _get(self) -> Any:
        connection_class = (
            http.client.HTTPSConnection if self._https else http.client.HTTPConnection
        )
        connection = connection_class(self._host, self._port, timeout=self._timeout_s)
        try:
            try:
                connection.connect()
            except OSError as exc:
                raise SourceUnreachable(f"no connection: {exc}") from exc
            try:
                headers = {"Accept": "application/json", "Connection": "close"}
                connection.request("GET", self._target, headers=headers)
                response = connection.getresponse()
                if response.status != 200:
                    raise SourceError(f"HTTP status {response.status}")
                body = self._read_body(response)
            except (OSError, http.client.HTTPException) as exc:
                raise SourceError(f"no complete answer: {type(exc).__name__}") from exc
        finally:
            connection.close()
        try:
            return json.loads(body)
        except (ValueError, RecursionError):
            raise SourceError("the answer is not valid JSON") from None

    def _read_body(self, response: http.client.HTTPResponse) -> bytes:
        """Limited in size and in total time: the socket timeout alone restarts with each byte."""
        deadline = time.monotonic() + self._timeout_s
        body = b""
        while chunk := response.read1(65536):
            body += chunk
            if len(body) > MAX_BODY_BYTES:
                raise SourceError(f"the answer is larger than {MAX_BODY_BYTES} bytes")
            if time.monotonic() > deadline:
                raise SourceError("the answer took too long")
        if response.length:  # read1 does not complain about a connection that was cut
            raise SourceError("the answer is incomplete")
        return body


def read_tag(tag: TagConfig, document: Any) -> Reading:
    """Raises SourceError if there is no trustworthy number at the tag's path."""
    assert tag.path is not None
    if tag.valid_path is not None and find(document, tag.valid_path) is not True:
        raise SourceError(f"{tag.valid_path} is not true")
    raw = find(document, tag.path)
    # In Python True is also a number, but a switch position is not a measurement.
    if isinstance(raw, bool) or not isinstance(raw, int | float):
        raise SourceError(f"{tag.path} is not a number")
    try:
        return grade_value(tag, float(raw))
    except OverflowError:
        raise SourceError(f"{tag.path} is too large") from None


def find(document: Any, path: str) -> Any:
    """The value at a path like emeters[0].power."""
    here = document
    for index, key in _PATH_STEP.findall(path):
        if index and isinstance(here, list) and int(index) < len(here):
            here = here[int(index)]
        elif key and isinstance(here, dict) and key in here:
            here = here[key]
        else:
            raise SourceError(f"{path} is not in the answer")
    return here
