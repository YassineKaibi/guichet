"""Configuration of the gateway, read from the environment (D-104).

``GUICHET_AMQP_URL`` and ``GUICHET_DATABASE_URL`` are required. The database
URL names the read-only role of the gateways (D-027, INV-9).
``GUICHET_GATEWAY_NAME`` is optional: it names the reply queue
``replies.<name>`` and defaults to the short host name, ``app1`` or ``app2`` on
the VMs. Two gateways on one developer machine set it to tell them apart.

The URLs carry passwords, so they are left out of the ``repr`` and never logged.
"""

import socket
from collections.abc import Mapping
from dataclasses import dataclass, field

from guichet_common.queues import reply_queue_name

AMQP_URL = "GUICHET_AMQP_URL"
DATABASE_URL = "GUICHET_DATABASE_URL"
GATEWAY_NAME = "GUICHET_GATEWAY_NAME"


class SettingsError(ValueError):
    """A variable is missing or has a value the gateway cannot use."""


@dataclass(frozen=True)
class Settings:
    amqp_url: str = field(repr=False)
    database_url: str = field(repr=False)
    gateway_name: str

    @property
    def reply_queue(self) -> str:
        """Name of this gateway's reply queue (D-054)."""
        return reply_queue_name(self.gateway_name)

    @classmethod
    def from_environment(
        cls, environ: Mapping[str, str], *, host_name: str | None = None
    ) -> "Settings":
        """Read the settings, or raise ``SettingsError`` naming the variable.

        ``host_name`` replaces the machine's host name, for the tests.
        """
        name = environ.get(GATEWAY_NAME, "").strip()
        if not name:
            name = (host_name or socket.gethostname()).split(".")[0]
        if not name:
            raise SettingsError(f"{GATEWAY_NAME} is not set and the host has no name")
        return cls(
            amqp_url=_required(environ, AMQP_URL),
            database_url=_required(environ, DATABASE_URL),
            gateway_name=name,
        )


def _required(environ: Mapping[str, str], name: str) -> str:
    value = environ.get(name, "").strip()
    if not value:
        raise SettingsError(f"{name} is not set")
    return value
