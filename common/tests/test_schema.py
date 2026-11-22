"""schema.sql loads on PostgreSQL 17 and its constraints refuse what INV-1 and INV-2 forbid."""

from collections.abc import AsyncIterator
from uuid import uuid4

import asyncpg
import pytest
import pytest_asyncio
from guichet_common.sql import schema_sql

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


@pytest_asyncio.fixture
async def database(
    empty_database: asyncpg.Connection,
) -> AsyncIterator[asyncpg.Connection]:
    """A new database with schema.sql loaded."""
    await empty_database.execute(schema_sql())
    yield empty_database


async def test_schema_loads_on_empty_database(
    empty_database: asyncpg.Connection,
) -> None:
    await empty_database.execute(schema_sql())
    tables = await empty_database.fetch(
        "SELECT table_name, column_name FROM information_schema.columns"
        " WHERE table_schema = 'public' ORDER BY table_name, ordinal_position"
    )
    assert [(row["table_name"], row["column_name"]) for row in tables] == [
        ("orders", "order_id"),
        ("orders", "result"),
        ("orders", "created_at"),
        ("stock", "total"),
        ("stock", "remaining"),
    ]


async def test_schema_loads_twice_without_change(
    database: asyncpg.Connection,
) -> None:
    await database.execute("INSERT INTO stock VALUES (100, 100)")
    await database.execute(schema_sql())
    assert await database.fetchval("SELECT remaining FROM stock") == 100


async def test_stock_cannot_go_below_zero(database: asyncpg.Connection) -> None:
    await database.execute("INSERT INTO stock VALUES (100, 0)")
    with pytest.raises(asyncpg.CheckViolationError) as refused:
        await database.execute("UPDATE stock SET remaining = remaining - 1")
    assert refused.value.constraint_name == "stock_remaining_in_range"
    assert await database.fetchval("SELECT remaining FROM stock") == 0


async def test_stock_cannot_exceed_total(database: asyncpg.Connection) -> None:
    await database.execute("INSERT INTO stock VALUES (100, 100)")
    with pytest.raises(asyncpg.CheckViolationError) as refused:
        await database.execute("UPDATE stock SET remaining = remaining + 1")
    assert refused.value.constraint_name == "stock_remaining_in_range"


async def test_total_cannot_be_negative(database: asyncpg.Connection) -> None:
    with pytest.raises(asyncpg.CheckViolationError) as refused:
        await database.execute("INSERT INTO stock VALUES (-1, 0)")
    assert refused.value.constraint_name == "stock_remaining_in_range"


async def test_stock_table_holds_one_row(database: asyncpg.Connection) -> None:
    await database.execute("INSERT INTO stock VALUES (100, 100)")
    with pytest.raises(asyncpg.UniqueViolationError) as refused:
        await database.execute("INSERT INTO stock VALUES (100, 100)")
    assert refused.value.constraint_name == "stock_one_row"
    assert await database.fetchval("SELECT count(*) FROM stock") == 1


async def test_same_order_id_cannot_be_inserted_twice(
    database: asyncpg.Connection,
) -> None:
    order_id = uuid4()
    insert = "INSERT INTO orders (order_id, result) VALUES ($1, $2)"
    await database.execute(insert, order_id, "confirmed")
    for result in ("confirmed", "rejected"):
        with pytest.raises(asyncpg.UniqueViolationError) as refused:
            await database.execute(insert, order_id, result)
        assert refused.value.constraint_name == "orders_pkey"
    rows = await database.fetch("SELECT result FROM orders")
    assert [row["result"] for row in rows] == ["confirmed"]


async def test_order_result_is_confirmed_or_rejected(
    database: asyncpg.Connection,
) -> None:
    insert = "INSERT INTO orders (order_id, result) VALUES ($1, $2)"
    for result in ("confirmed", "rejected"):
        await database.execute(insert, uuid4(), result)
    for result in ("pending", "CONFIRMED", ""):
        with pytest.raises(asyncpg.CheckViolationError) as refused:
            await database.execute(insert, uuid4(), result)
        assert refused.value.constraint_name == "orders_result_known"


async def test_order_creation_time_is_set_by_the_database(
    database: asyncpg.Connection,
) -> None:
    await database.execute(
        "INSERT INTO orders (order_id, result) VALUES ($1, 'rejected')", uuid4()
    )
    created_at = await database.fetchval("SELECT created_at FROM orders")
    assert created_at is not None
    assert created_at.tzinfo is not None
