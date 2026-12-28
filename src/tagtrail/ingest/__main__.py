"""Command line: python -m tagtrail.ingest --config config/tags.example.yaml --dry-run"""

from __future__ import annotations

import argparse
import asyncio
import os
import signal
import sys
from pathlib import Path

from tagtrail.config import ConfigError, SiteConfig, load_site_config
from tagtrail.ingest.dedupe import SeenEvents, SeenEventsError
from tagtrail.ingest.service import MessageHandler, run_ingest
from tagtrail.logging_setup import configure_logging
from tagtrail.storage import StdoutStorage, Storage
from tagtrail.storage.influx import InfluxStorage
from tagtrail.storage.registry import Registry, RegistryError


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
    parser.add_argument(
        "--show-registry",
        action="store_true",
        help="print the known sites, devices and tags, then exit",
    )
    parser.add_argument(
        "--ready-file", type=Path, help="this file exists while connected (for health checks)"
    )
    parser.add_argument("--log-level", default="INFO", help="DEBUG, INFO, WARNING or ERROR")
    return parser.parse_args(argv)


def make_storage() -> Storage:
    """InfluxDB, from the environment (the token is a secret). Raises ValueError."""
    token = os.environ.get("INFLUXDB_TOKEN")
    if not token:
        raise ValueError("INFLUXDB_TOKEN is not set (or use --dry-run)")
    return InfluxStorage(
        os.environ.get("INFLUXDB_URL") or "http://localhost:8086",
        os.environ.get("INFLUXDB_ORG") or "tagtrail",
        os.environ.get("INFLUXDB_BUCKET") or "telemetry",
        token,
    )


async def _run(
    site: SiteConfig, handler: MessageHandler, *, dry_run: bool, ready_file: Path | None
) -> None:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except (NotImplementedError, RuntimeError):
            pass  # e.g. Windows: Ctrl+C raises KeyboardInterrupt instead
    await run_ingest(
        site.mqtt,
        site.site_id,
        handler,
        stop,
        username=os.environ.get("TAGTRAIL_MQTT_USERNAME") or None,
        password=os.environ.get("TAGTRAIL_MQTT_PASSWORD") or None,
        persistent=not dry_run,
        ready_file=ready_file,
    )


def _show_registry(path: str) -> int:
    if not Path(path).exists():
        print(f"tagtrail: no registry at {path} yet", file=sys.stderr)
        return 2
    registry = Registry(path)
    for e in registry.entries():
        name = f"{e.site}/{e.device}" + (f"/{e.tag} [{e.unit}]" if e.tag else "")
        print(f"{name}  first {e.first_seen}  last {e.last_seen}")
    registry.close()
    return 0


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    configure_logging(args.log_level)
    try:
        site = load_site_config(args.config)
        if args.show_registry:
            return _show_registry(site.ingest.registry_path)
        prefix = site.mqtt.topic_prefix
        if args.dry_run:
            seen = SeenEvents(":memory:", site.ingest.max_event_ids)
            handler = MessageHandler(prefix, StdoutStorage(), seen)
        else:
            storage = make_storage()
            seen = SeenEvents(site.ingest.state_path, site.ingest.max_event_ids)
            registry = Registry(site.ingest.registry_path)
            handler = MessageHandler(prefix, storage, seen, registry=registry)
    except (ConfigError, SeenEventsError, RegistryError, ValueError) as exc:
        print(f"tagtrail: {exc}", file=sys.stderr)
        return 2
    try:
        asyncio.run(_run(site, handler, dry_run=args.dry_run, ready_file=args.ready_file))
    except KeyboardInterrupt:
        pass
    finally:
        seen.close()
        if not args.dry_run:
            registry.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
