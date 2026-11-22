"""The purchase transaction: where the sale is decided (INV-1, INV-2, D-006).

One transaction per order id:

1. Look for the order. If it exists, return its stored result and change nothing
   (a redelivered or duplicate message, D-056).
2. Wait ``delay_seconds``, for the zombie worker scenario only (D-069, D-095).
3. Take one ticket with a single conditional update: it changes the row only if
   a ticket remains. That decides the result.
4. Insert the order with its result, then commit.

Safety comes from PostgreSQL, also when two workers run this at once (zombie
worker, R-6). The conditional update is atomic, so two orders never take the
same last ticket (INV-1). The order id is the primary key, so a second insert of
the same id fails and its whole transaction rolls back, decrement included; the
stored result is then read and returned (INV-2).
"""

import asyncio
from dataclasses import dataclass
from uuid import UUID

import asyncpg
from guichet_common.messages import Result

_FIND_ORDER = "SELECT result FROM orders WHERE order_id = $1"
_TAKE_ONE_TICKET = (
    "UPDATE stock SET remaining = remaining - 1 WHERE remaining > 0 RETURNING remaining"
)
_INSERT_ORDER = "INSERT INTO orders (order_id, result) VALUES ($1, $2)"


@dataclass(frozen=True)
class Decision:
    """The result of an order, and whether it was already stored before this run."""

    result: Result
    stored: bool


async def decide(
    connection: asyncpg.Connection, order_id: UUID, *, delay_seconds: float = 0.0
) -> Decision:
    """Decide the order in one committed transaction and return its result."""
    try:
        async with connection.transaction():
            stored = await connection.fetchval(_FIND_ORDER, order_id)
            if stored is not None:
                return Decision(_as_result(stored), stored=True)
            if delay_seconds > 0:
                await asyncio.sleep(delay_seconds)
            taken = await connection.fetchval(_TAKE_ONE_TICKET)
            result: Result = "confirmed" if taken is not None else "rejected"
            await connection.execute(_INSERT_ORDER, order_id, result)
        return Decision(result, stored=False)
    except asyncpg.UniqueViolationError:
        # Another transaction committed this order id first. Ours rolled back.
        stored = await connection.fetchval(_FIND_ORDER, order_id)
        if stored is None:
            raise
        return Decision(_as_result(stored), stored=True)


def _as_result(value: object) -> Result:
    if value == "confirmed":
        return "confirmed"
    if value == "rejected":
        return "rejected"
    raise ValueError(f"unknown result in orders: {value!r}")
