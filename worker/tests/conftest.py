"""Fixtures of the worker tests: a fresh sale database per test (05, "Fixtures")."""

from collections.abc import AsyncIterator
from dataclasses import dataclass
from urllib.parse import urlsplit
from uuid import uuid4

import asyncpg
import pytest_asyncio
from guichet_common.sql import schema_sql


@dataclass(frozen=True)
class Totals:
    """What the database says about a sale."""

    confirmed: int
    rejected: int
    orders: int
    distinct_order_ids: int
    remaining: int


@dataclass(frozen=True)
class Sale:
    """A database of its own, with the schema loaded and a stock set."""

    url: str

    async def connect(self) -> asyncpg.Connection:
        return await asyncpg.connect(self.url)

    async def set_stock(self, stock: int) -> None:
        connection = await self.connect()
        try:
            async with connection.transaction():
                await connection.execute("TRUNCATE orders")
                await connection.execute("DELETE FROM stock")
                await connection.execute(
                    "INSERT INTO stock (total, remaining) VALUES ($1, $1)", stock
                )
        finally:
            await connection.close()

    async def totals(self) -> Totals:
        connection = await self.connect()
        try:
            row = await connection.fetchrow(
                """
                SELECT
                    count(*) FILTER (WHERE result = 'confirmed') AS confirmed,
                    count(*) FILTER (WHERE result = 'rejected') AS rejected,
                    count(*) AS orders,
                    count(DISTINCT order_id) AS distinct_order_ids,
                    (SELECT remaining FROM stock) AS remaining
                FROM orders
                """
            )
        finally:
            await connection.close()
        assert row is not None
        return Totals(**dict(row))


@pytest_asyncio.fixture
async def sale(postgres_url: str) -> AsyncIterator[Sale]:
    """A new database on the session PostgreSQL 17, with a stock of 100."""
    name = f"test_{uuid4().hex}"
    admin = await asyncpg.connect(postgres_url)
    try:
        await admin.execute(f'CREATE DATABASE "{name}"')
        sale = Sale(urlsplit(postgres_url)._replace(path=f"/{name}").geturl())
        connection = await sale.connect()
        try:
            await connection.execute(schema_sql())
        finally:
            await connection.close()
        await sale.set_stock(100)
        yield sale
        # A worker under test may still hold a connection.
        await admin.execute(f'DROP DATABASE "{name}" WITH (FORCE)')
    finally:
        await admin.close()
