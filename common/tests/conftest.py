"""Fixtures of the common tests: a fresh database per test (05, "Fixtures")."""

from collections.abc import AsyncIterator
from uuid import uuid4

import asyncpg
import pytest_asyncio


@pytest_asyncio.fixture
async def empty_database(postgres_url: str) -> AsyncIterator[asyncpg.Connection]:
    """A connection to a new, empty database on the session PostgreSQL 17."""
    name = f"test_{uuid4().hex}"
    admin = await asyncpg.connect(postgres_url)
    try:
        await admin.execute(f'CREATE DATABASE "{name}"')
        connection = await asyncpg.connect(postgres_url, database=name)
        try:
            yield connection
        finally:
            await connection.close()
        await admin.execute(f'DROP DATABASE "{name}"')
    finally:
        await admin.close()
