"""Start the worker: ``guichet-worker`` or ``python -m guichet_worker`` (D-092).

Exit codes: 0 after a requested stop, 1 on a fault, 2 when a setting is missing
or wrong. systemd restarts the worker after any exit other than 0 (WP-07).
"""

import asyncio
import logging
import os
import signal
import sys

from guichet_worker.consumer import Worker
from guichet_worker.settings import Settings, SettingsError

LOG_FORMAT = "%(asctime)s %(levelname)s %(name)s %(message)s"
"""Format of every log line, written to standard output (D-031, D-097)."""

logger = logging.getLogger("guichet_worker")


def main() -> None:
    logging.basicConfig(level=logging.INFO, stream=sys.stdout, format=LOG_FORMAT)
    try:
        settings = Settings.from_environment(os.environ)
    except SettingsError as error:
        logger.error("cannot start: %s", error)
        raise SystemExit(2) from None
    try:
        asyncio.run(_serve(settings))
    except Exception:
        logger.exception("worker stopped by a fault")
        raise SystemExit(1) from None


async def _serve(settings: Settings) -> None:
    worker = Worker(settings)
    loop = asyncio.get_running_loop()
    # systemd stops a unit with SIGTERM; Ctrl-C in a terminal sends SIGINT.
    for signal_number in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(signal_number, worker.stop)
    await worker.run()


if __name__ == "__main__":
    main()
