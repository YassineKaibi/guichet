"""Command line of the simulator: ``guichet-simulator`` (D-109).

    GUICHET_DATABASE_URL=postgresql://guichet:guichet@127.0.0.1:5432/guichet \\
        uv run guichet-simulator --gateway ws://127.0.0.1:8000/ws \\
                                 --gateway ws://127.0.0.1:8001/ws

Exit code 0 when every check of the verifier holds, 1 when one fails, 2 when
the run cannot start. The database URL carries a password and is never logged.
"""

import argparse
import asyncio
import logging
import os
import sys

from guichet_simulator.limits import DescriptorLimitError, ensure_descriptors
from guichet_simulator.run import Parameters, format_report, run_sale
from guichet_simulator.verifier import SaleNotReadyError

DATABASE_URL = "GUICHET_DATABASE_URL"

PASSED, FAILED, CANNOT_START = 0, 1, 2


def _arguments(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="guichet-simulator",
        description="Run a rush of WebSocket clients and verify the sale totals.",
    )
    parser.add_argument(
        "--gateway",
        action="append",
        required=True,
        metavar="URL",
        help="WebSocket URL of a gateway, for example ws://127.0.0.1:8000/ws; "
        "repeat it for several gateways",
    )
    parser.add_argument("--clients", type=int, default=5000)
    parser.add_argument("--connect-seconds", type=float, default=10.0)
    parser.add_argument("--deadline-seconds", type=float, default=120.0)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",  # D-097
        stream=sys.stdout,
    )
    arguments = _arguments(argv)
    database_url = os.environ.get(DATABASE_URL, "").strip()
    if not database_url:
        print(f"{DATABASE_URL} is not set", file=sys.stderr)
        return CANNOT_START
    if arguments.clients < 1:
        print("--clients must be 1 or more", file=sys.stderr)
        return CANNOT_START
    try:
        ensure_descriptors(arguments.clients)
    except DescriptorLimitError as error:
        print(error, file=sys.stderr)
        return CANNOT_START
    parameters = Parameters(
        urls=arguments.gateway,
        clients=arguments.clients,
        connect_seconds=arguments.connect_seconds,
        deadline_seconds=arguments.deadline_seconds,
    )
    try:
        run = asyncio.run(run_sale(parameters, database_url))
    except (SaleNotReadyError, OSError) as error:
        print(f"cannot start: {error}", file=sys.stderr)
        return CANNOT_START
    print(format_report(run))
    return PASSED if run.verdict.passed else FAILED


if __name__ == "__main__":
    sys.exit(main())
