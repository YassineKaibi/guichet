"""The purchase transaction on PostgreSQL 17, alone and run concurrently (INV-1, INV-2)."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Sequence
from typing import TYPE_CHECKING
from uuid import UUID, uuid4

import asyncpg
import pytest
import pytest_asyncio
from guichet_common.messages import Result
from guichet_worker.transaction import Decision, decide

if TYPE_CHECKING:
    # pytest imports test files without packages, so the fixture types are
    # imported for the type checker only.
    from worker.tests.conftest import Sale

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


@pytest_asyncio.fixture
async def two_connections(
    sale: Sale,
) -> AsyncIterator[tuple[asyncpg.Connection, asyncpg.Connection]]:
    """Two connections, as two workers would hold (zombie worker, R-6)."""
    first = await sale.connect()
    second = await sale.connect()
    try:
        yield first, second
    finally:
        await first.close()
        await second.close()


async def _decide_all(
    connection: asyncpg.Connection, order_ids: Sequence[UUID]
) -> list[Result]:
    return [(await decide(connection, order_id)).result for order_id in order_ids]


async def test_confirms_while_stock_remains(sale: Sale) -> None:
    connection = await sale.connect()
    try:
        decision = await decide(connection, uuid4())
    finally:
        await connection.close()
    assert decision == Decision("confirmed", stored=False)
    totals = await sale.totals()
    assert (totals.confirmed, totals.rejected, totals.remaining) == (1, 0, 99)


async def test_rejects_when_stock_is_zero(sale: Sale) -> None:
    await sale.set_stock(0)
    connection = await sale.connect()
    try:
        decision = await decide(connection, uuid4())
    finally:
        await connection.close()
    assert decision == Decision("rejected", stored=False)
    totals = await sale.totals()
    assert (totals.confirmed, totals.rejected, totals.remaining) == (0, 1, 0)


async def test_last_ticket_goes_to_exactly_one_of_two_orders(
    sale: Sale, two_connections: tuple[asyncpg.Connection, asyncpg.Connection]
) -> None:
    await sale.set_stock(1)
    first, second = two_connections
    results = await asyncio.gather(decide(first, uuid4()), decide(second, uuid4()))
    assert sorted(decision.result for decision in results) == [
        "confirmed",
        "rejected",
    ]
    totals = await sale.totals()
    assert (totals.confirmed, totals.rejected, totals.remaining) == (1, 1, 0)


async def test_150_orders_for_100_tickets_give_100_confirmed(sale: Sale) -> None:
    connection = await sale.connect()
    try:
        results = await _decide_all(connection, [uuid4() for _ in range(150)])
    finally:
        await connection.close()
    # First come, first served: the first 100 are the confirmed ones.
    assert results == ["confirmed"] * 100 + ["rejected"] * 50
    totals = await sale.totals()
    assert totals.confirmed == 100
    assert totals.rejected == 50
    assert totals.orders == totals.distinct_order_ids == 150
    assert totals.remaining == 0


async def test_duplicate_order_id_sold_once(sale: Sale) -> None:
    order_id = uuid4()
    connection = await sale.connect()
    try:
        first = await decide(connection, order_id)
        again = await decide(connection, order_id)
    finally:
        await connection.close()
    assert first == Decision("confirmed", stored=False)
    assert again == Decision("confirmed", stored=True)
    totals = await sale.totals()
    assert (totals.orders, totals.remaining) == (1, 99)


async def test_two_concurrent_transactions_same_order_id_sell_once(
    sale: Sale, two_connections: tuple[asyncpg.Connection, asyncpg.Connection]
) -> None:
    order_id = uuid4()
    first, second = two_connections
    # The delay holds both transactions past the look-up before either inserts,
    # so both try to sell: the primary key lets only one commit.
    results = await asyncio.gather(
        decide(first, order_id, delay_seconds=0.2),
        decide(second, order_id, delay_seconds=0.2),
    )
    assert sorted(decision.stored for decision in results) == [False, True]
    assert {decision.result for decision in results} == {"confirmed"}
    totals = await sale.totals()
    assert (totals.orders, totals.confirmed, totals.remaining) == (1, 1, 99)


async def test_two_concurrent_transactions_never_oversell(
    sale: Sale, two_connections: tuple[asyncpg.Connection, asyncpg.Connection]
) -> None:
    await sale.set_stock(50)
    first, second = two_connections
    await asyncio.gather(
        _decide_all(first, [uuid4() for _ in range(100)]),
        _decide_all(second, [uuid4() for _ in range(100)]),
    )
    totals = await sale.totals()
    assert totals.confirmed == 50
    assert totals.rejected == 150
    assert totals.orders == totals.distinct_order_ids == 200
    assert totals.remaining == 0


async def test_delayed_transaction_loses_to_the_standby_on_the_order_id(
    sale: Sale, two_connections: tuple[asyncpg.Connection, asyncpg.Connection]
) -> None:
    # D-095: the delay sits after the look-up and before the decrement. The
    # delayed worker (the zombie) has looked the order up; the standby commits
    # the same order meanwhile; the zombie then fails on the order id and
    # returns the stored result, and its decrement is rolled back.
    order_id = uuid4()
    zombie, standby = two_connections
    zombie_run = asyncio.create_task(decide(zombie, order_id, delay_seconds=1.0))
    await asyncio.sleep(0.3)
    assert await decide(standby, order_id) == Decision("confirmed", stored=False)
    assert await zombie_run == Decision("confirmed", stored=True)
    totals = await sale.totals()
    assert (totals.orders, totals.remaining) == (1, 99)
