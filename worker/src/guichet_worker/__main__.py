"""Start the worker: ``guichet-worker`` or ``python -m guichet_worker`` (D-092).

Exit codes: 0 after a requested stop, 1 on a fault, 2 when a setting is missing
or wrong. systemd restarts the worker after any exit other than 0 (WP-07).
"""

import asyncio
import logging
import os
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
        asyncio.run(Worker(settings).run())
    except Exception:
        logger.exception("worker stopped by a fault")
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
