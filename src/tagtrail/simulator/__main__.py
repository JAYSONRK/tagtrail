"""Command line: python -m tagtrail.simulator --port 5020 [--fail-after 30 --fail-for 20]"""

from __future__ import annotations

import argparse
import asyncio
import logging
import signal

from tagtrail.logging_setup import configure_logging
from tagtrail.simulator.modbus_sim import ModbusSimulator, SimState

log = logging.getLogger("tagtrail.simulator")


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="tagtrail-simulator", description=__doc__)
    parser.add_argument("--host", default="127.0.0.1", help="address to listen on")
    parser.add_argument("--port", type=int, default=5020)
    parser.add_argument("--device-id", type=int, default=1, help="Modbus unit id")
    parser.add_argument("--fail-after", type=float, help="seconds after start to begin failing")
    parser.add_argument(
        "--fail-for", type=float, help="seconds the failure lasts (default: forever)"
    )
    parser.add_argument("--log-level", default="INFO")
    return parser.parse_args(argv)


async def _run(args: argparse.Namespace) -> None:
    state = SimState(fail_after_s=args.fail_after, fail_for_s=args.fail_for)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except (NotImplementedError, RuntimeError):
            pass
    async with ModbusSimulator(args.host, args.port, args.device_id, state):
        log.info(
            "simulator_listening host=%s port=%s device_id=%s", args.host, args.port, args.device_id
        )
        await stop.wait()


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    configure_logging(args.log_level)
    try:
        asyncio.run(_run(args))
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
