"""Reads from PostgreSQL, with the read-only role of the gateways (D-027, INV-9).

The gateway never writes. Its role can only read (WP-07), and every session of
its pool is also opened read-only, so a write is refused even if the role were
wrong (D-104). Three reads: the result of one order (``status`` query, D-010),
the results of the orders this gateway waits on (D-057, D-102), and the stock
row (D-101).
"""

import logging
from typing import NamedTuple, cast
from uuid import UUID

import asyncpg
from guichet_common.messages import Result

logger = logging.getLogger(__name__)

POOL_MAX_SIZE = 5
"""At most this many connections to PostgreSQL per gateway (D-104)."""

READ_ONLY_SESSION = {"default_transaction_read_only": "on"}
"""Session setting of every pool connection (D-104)."""

UNREACHABLE = (
    OSError,
    asyncpg.PostgresConnectionError,
    asyncpg.InterfaceError,
    asyncpg.exceptions.OperatorInterventionError,
)
"""Errors that mean PostgreSQL cannot be reached or dropped the connection."""


class StockRow(NamedTuple):
    total: int
    remaining: int


class Database:
    """A small pool of read-only sessions."""

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    @classmethod
    async def open(cls, url: str) -> "Database":
        """Open the pool. Raises if PostgreSQL cannot be reached (D-103)."""
        pool = await asyncpg.create_pool(
            url,
            min_size=1,
            max_size=POOL_MAX_SIZE,
            server_settings=READ_ONLY_SESSION,
        )
        logger.info("connected to the database, read-only sessions")
        return cls(pool)

    async def close(self) -> None:
        await self._pool.close()

    async def result_of(self, order_id: UUID) -> Result | None:
        """The stored result of one order, or ``None`` when it has no row yet."""
        value = await self._pool.fetchval(
            "SELECT result FROM orders WHERE order_id = $1", order_id
        )
        return cast(Result | None, value)

    async def results_of(self, order_ids: list[UUID]) -> dict[UUID, Result]:
        """The stored results of the orders that have a row, in one query."""
        rows = await self._pool.fetch(
            "SELECT order_id, result FROM orders WHERE order_id = ANY($1::uuid[])",
            order_ids,
        )
        return {row["order_id"]: cast(Result, row["result"]) for row in rows}

    async def stock(self) -> StockRow | None:
        """The stock row, or ``None`` before a sale is loaded."""
        row = await self._pool.fetchrow("SELECT total, remaining FROM stock")
        if row is None:
            return None
        return StockRow(total=row["total"], remaining=row["remaining"])
