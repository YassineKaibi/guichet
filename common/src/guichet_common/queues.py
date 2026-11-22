"""Queue names, queue arguments and consumer settings (D-005, D-054, D-055).

Every gateway and every worker declares the purchase queue with these values.
RabbitMQ refuses a declaration whose arguments differ from the existing queue,
so they are defined here once (INV-4, R-21).
"""

from typing import Any

PURCHASE_QUEUE = "purchases"
"""Name of the purchase queue (D-054)."""

PURCHASE_QUEUE_DURABLE = True
"""The purchase queue survives a broker restart (D-029)."""

PREFETCH_COUNT = 1
"""Workers hold one unacknowledged purchase message at a time (INV-4)."""

REPLY_QUEUE_PREFIX = "replies."
"""Reply queues are named ``replies.`` followed by the gateway's host name."""

REPLY_QUEUE_EXCLUSIVE = True
"""A reply queue belongs to its gateway's connection and is deleted with it (D-055)."""


def purchase_queue_arguments() -> dict[str, Any]:
    """Arguments of the purchase queue: quorum, single active consumer.

    The delivery limit is left at the RabbitMQ default (D-055). A new dict is
    returned on each call, so a caller cannot change the shared value. The
    value type is ``Any`` because the AMQP client types the table as its own
    union, and a ``dict`` of a narrower type is not accepted in its place.
    """
    return {"x-queue-type": "quorum", "x-single-active-consumer": True}


def reply_queue_name(host_name: str) -> str:
    """Name of the reply queue of the gateway running on ``host_name``."""
    if not host_name or host_name != host_name.strip():
        raise ValueError(f"not a host name: {host_name!r}")
    return f"{REPLY_QUEUE_PREFIX}{host_name}"
