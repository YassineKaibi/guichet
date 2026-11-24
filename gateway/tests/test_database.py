"""The gateway never writes to the database (INV-9, D-027, D-104)."""

from __future__ import annotations

from typing import TYPE_CHECKING
from urllib.parse import urlsplit
from uuid import uuid4

import asyncpg
import pytest
from guichet_gateway.database import Database

if TYPE_CHECKING:
    from gateway.tests.conftest import Sale

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

TEST_ROLE = "gateway_test_reader"
"""A role for this test only; the deployed role names are WP-07's (D-106)."""

TEST_PASSWORD = "guichet"  # dummy value that protects nothing (D-053)


async def _reader_url(sale: Sale) -> str:
    """A URL of the sale's database with a role that may only read."""
    connection = await sale.connect()
    try:
        try:
            await connection.execute(
                f"CREATE ROLE {TEST_ROLE} LOGIN PASSWORD '{TEST_PASSWORD}'"
            )
        except asyncpg.DuplicateObjectError:
            pass  # created by an earlier test of the session
        database = urlsplit(sale.url).path.lstrip("/")
        await connection.execute(
            f'GRANT CONNECT ON DATABASE "{database}" TO {TEST_ROLE}'
        )
        await connection.execute(f"GRANT SELECT ON stock, orders TO {TEST_ROLE}")
    finally:
        await connection.close()
    parts = urlsplit(sale.url)
    host = parts.netloc.rpartition("@")[2]
    return parts._replace(netloc=f"{TEST_ROLE}:{TEST_PASSWORD}@{host}").geturl()


async def test_gateway_role_cannot_write(sale: Sale) -> None:
    connection = await asyncpg.connect(await _reader_url(sale))
    try:
        assert await connection.fetchval("SELECT remaining FROM stock") == 100
        with pytest.raises(asyncpg.InsufficientPrivilegeError):
            await connection.execute(
                "INSERT INTO orders (order_id, result) VALUES ($1, 'confirmed')",
                uuid4(),
            )
        with pytest.raises(asyncpg.InsufficientPrivilegeError):
            await connection.execute("UPDATE stock SET remaining = remaining - 1")
    finally:
        await connection.close()
    assert await sale.remaining() == 100


async def test_gateway_sessions_are_read_only(sale: Sale) -> None:
    # The sale's owner could write; the gateway's sessions still refuse (D-104).
    database = await Database.open(sale.url)
    try:
        assert (await database.stock()) == (100, 100)
        with pytest.raises(asyncpg.ReadOnlySQLTransactionError):
            await database._pool.execute("UPDATE stock SET remaining = remaining - 1")
        with pytest.raises(asyncpg.ReadOnlySQLTransactionError):
            await database._pool.execute(
                "INSERT INTO orders (order_id, result) VALUES ($1, 'confirmed')",
                uuid4(),
            )
    finally:
        await database.close()
    assert await sale.remaining() == 100
