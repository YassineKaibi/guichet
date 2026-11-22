"""The container fixtures start a real RabbitMQ and a real PostgreSQL 17 (D-081)."""

import aio_pika
import asyncpg
import pytest

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def test_rabbitmq_container_accepts_connection(rabbitmq_url: str) -> None:
    connection = await aio_pika.connect(rabbitmq_url)
    try:
        channel = await connection.channel()
        queue = await channel.declare_queue(exclusive=True)
        assert queue.name
    finally:
        await connection.close()


async def test_postgres_container_accepts_connection(postgres_url: str) -> None:
    connection = await asyncpg.connect(postgres_url)
    try:
        version_num = await connection.fetchval("SHOW server_version_num")
        assert int(version_num) // 10000 == 17
    finally:
        await connection.close()
