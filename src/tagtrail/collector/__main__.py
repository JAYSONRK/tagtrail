"""Command line: python -m tagtrail.collector --config config/tags.example.yaml --dry-run"""

from __future__ import annotations

import argparse
import asyncio
import os
import signal
import sys

from tagtrail.collector.runner import run_collector
from tagtrail.collector.sinks import MqttSink, Sink, StdoutSink
from tagtrail.config import ConfigError, SiteConfig, load_site_config
from tagtrail.logging_setup import configure_logging


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="tagtrail-collector", description=__doc__)
    parser.add_argument(
        "--config",
        default=os.environ.get("TAGTRAIL_CONFIG", "config/tags.yaml"),
        help="path to the site config file (default: $TAGTRAIL_CONFIG or config/tags.yaml)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="print messages to stdout instead of publishing to MQTT",
    )
    parser.add_argument("--log-level", default="INFO", help="DEBUG, INFO, WARNING or ERROR")
    return parser.parse_args(argv)


async def _run(site: SiteConfig, sink: Sink) -> None:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except (NotImplementedError, RuntimeError):
            pass  # e.g. Windows: Ctrl+C raises KeyboardInterrupt instead
    await run_collector(site, sink, stop)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    configure_logging(args.log_level)
    try:
        site = load_site_config(args.config)
    except ConfigError as exc:
        print(f"tagtrail: {exc}", file=sys.stderr)
        return 2
    sink: Sink
    if args.dry_run:
        sink = StdoutSink()
    else:
        sink = MqttSink(
            site.mqtt,
            site.site_id,
            username=os.environ.get("TAGTRAIL_MQTT_USERNAME") or None,
            password=os.environ.get("TAGTRAIL_MQTT_PASSWORD") or None,
        )
    try:
        asyncio.run(_run(site, sink))
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
