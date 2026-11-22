"""Configuration of the worker, read from the environment (D-056, D-073).

``GUICHET_AMQP_URL`` and ``GUICHET_DATABASE_URL`` are required.
``GUICHET_TX_DELAY_SECONDS`` is optional and defaults to 0: it holds each
transaction open for the zombie worker scenario only (D-069, D-095).

The URLs carry passwords, so they are left out of the ``repr`` and never logged.
"""

import math
from collections.abc import Mapping
from dataclasses import dataclass, field

AMQP_URL = "GUICHET_AMQP_URL"
DATABASE_URL = "GUICHET_DATABASE_URL"
TX_DELAY_SECONDS = "GUICHET_TX_DELAY_SECONDS"


class SettingsError(ValueError):
    """A variable is missing or has a value the worker cannot use."""


@dataclass(frozen=True)
class Settings:
    amqp_url: str = field(repr=False)
    database_url: str = field(repr=False)
    tx_delay_seconds: float = 0.0

    @classmethod
    def from_environment(cls, environ: Mapping[str, str]) -> "Settings":
        """Read the settings, or raise ``SettingsError`` naming the variable."""
        return cls(
            amqp_url=_required(environ, AMQP_URL),
            database_url=_required(environ, DATABASE_URL),
            tx_delay_seconds=_delay(environ.get(TX_DELAY_SECONDS, "")),
        )


def _required(environ: Mapping[str, str], name: str) -> str:
    value = environ.get(name, "").strip()
    if not value:
        raise SettingsError(f"{name} is not set")
    return value


def _delay(text: str) -> float:
    # Unset and empty both mean no delay, so a systemd drop-in can clear it.
    if not text.strip():
        return 0.0
    try:
        value = float(text)
    except ValueError:
        raise SettingsError(
            f"{TX_DELAY_SECONDS} is not a number of seconds: {text!r}"
        ) from None
    if not math.isfinite(value) or value < 0:
        raise SettingsError(
            f"{TX_DELAY_SECONDS} must be a number of seconds of 0 or more: {text!r}"
        )
    return value
