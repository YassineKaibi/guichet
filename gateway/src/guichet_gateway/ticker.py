"""Once per second: read the stock, and look up every waited order (D-101, D-102).

- The stock row is kept in memory and served by ``GET /stock``, so viewers of
  the page cost no database query (D-101).
- Every order an open socket waits on (after ``queued`` or after ``pending``)
  is looked up in one query. Each one found is pushed as ``outcome`` and no
  longer watched (D-057, D-102). This also delivers an outcome that was lost
  on AMQP, for example while the reply queue was declared again after a broker
  reconnection.
"""

import asyncio
import logging

import asyncpg

from guichet_gateway.database import UNREACHABLE, Database, StockRow
from guichet_gateway.routing import Routes

logger = logging.getLogger(__name__)

TICK_SECONDS = 1.0
"""Delay between two reads of the stock and of the waited orders (D-057, D-101)."""

_DATABASE_TROUBLE = (*UNREACHABLE, asyncpg.PostgresError)


class Ticker:
    def __init__(self, database: Database, routes: Routes) -> None:
        self._database = database
        self._routes = routes
        self.stock: StockRow | None = None
        """Last stock read, ``None`` before the first successful read (D-103)."""
        self._database_ok = True

    async def run(self) -> None:
        """Tick once per second until cancelled. The first tick is the caller's."""
        while True:
            await asyncio.sleep(TICK_SECONDS)
            try:
                await self.tick()
            except Exception:
                # The watch must keep running for every waiting client: a
                # failed tick is logged with its trace and tried again.
                logger.exception("tick failed, next one in %s s", TICK_SECONDS)

    async def tick(self) -> None:
        try:
            self.stock = await self._database.stock()
            waited = self._routes.waited()
            results = await self._database.results_of(waited) if waited else {}
        except _DATABASE_TROUBLE as error:
            if self._database_ok:
                logger.error(
                    "database unreachable, stock and waited orders not read: error=%r",
                    error,
                )
            self._database_ok = False
            return
        if not self._database_ok:
            logger.info("database reachable again")
            self._database_ok = True
        for order_id, result in results.items():
            await self._routes.deliver(order_id, result, source="database")
