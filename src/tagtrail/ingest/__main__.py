"""Command line: python -m tagtrail.ingest --config config/tags.example.yaml --dry-run"""

from __future__ import annotations

import argparse
import asyncio
import os
import signal
import sys

from tagtrail.config import ConfigError, SiteConfig, load_site_config
from tagtrail.ingest.dedupe import SeenEvents
from tagtrail.ingest.service import MessageHandler, run_ingest
from tagtrail.logging_setup import configure_logging
from tagtrail.storage import StdoutStorage


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="tagtrail-ingest", description=__doc__)
    parser.add_argument(
        "--config",
        default=os.environ.get("TAGTRAIL_CONFIG", "config/tags.yaml"),
        help="path to the site config file (default: $TAGTRAIL_CONFIG or config/tags.yaml)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="print the checked records instead of storing them",
    )
    parser.add_argument("--log-level", default="INFO", help="DEBUG, INFO, WARNING or ERROR")
    return parser.parse_args(argv)


async def _dry_run(site: SiteConfig) -> None:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except (NotImplementedError, RuntimeError):
            pass  # e.g. Windows: Ctrl+C raises KeyboardInterrupt instead
    seen = SeenEvents(":memory:", site.ingest.max_event_ids)
    try:
        await run_ingest(
            site.mqtt,
            site.site_id,
            MessageHandler(site.mqtt.topic_prefix, StdoutStorage(), seen),
            stop,
            username=os.environ.get("TAGTRAIL_MQTT_USERNAME") or None,
            password=os.environ.get("TAGTRAIL_MQTT_PASSWORD") or None,
            persistent=False,
        )
    finally:
        seen.close()


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    configure_logging(args.log_level)
    try:
        site = load_site_config(args.config)
    except ConfigError as exc:
        print(f"tagtrail: {exc}", file=sys.stderr)
        return 2
    if not args.dry_run:
        # Without a real storage backend, acknowledging a message would throw it away.
        print("tagtrail: no storage backend is built yet; use --dry-run", file=sys.stderr)
        return 2
    try:
        asyncio.run(_dry_run(site))
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
