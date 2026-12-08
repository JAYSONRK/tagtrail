"""Logging set-up shared by the command-line entry points."""

from __future__ import annotations

import logging
import time


def configure_logging(level: str = "INFO") -> None:
    """Log to stderr in UTC, one line per event, with key=value details."""
    formatter = logging.Formatter(
        fmt="%(asctime)sZ %(levelname)s %(name)s: %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )
    formatter.converter = time.gmtime
    handler = logging.StreamHandler()
    handler.setFormatter(formatter)
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(level.upper())
    # pymodbus is chatty at INFO/DEBUG; keep its warnings and errors only.
    logging.getLogger("pymodbus").setLevel(logging.WARNING)
