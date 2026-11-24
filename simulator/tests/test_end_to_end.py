"""A small sale end to end: two gateway processes and the real worker (D-114).

The gateways run with the flags of D-099, as in the gateway tests (D-108). The
worker runs in the test's event loop. RabbitMQ and PostgreSQL come from
Testcontainers.
"""

import asyncio
import os
import signal
import socket
import sys
from collections.abc import AsyncIterator
from pathlib import Path
from urllib.parse import urlsplit
from uuid import uuid4

import aio_pika
import asyncpg
import pytest
import pytest_asyncio
from guichet_common.queues import PURCHASE_QUEUE
from guichet_common.sql import schema_sql
from guichet_simulator.run import Parameters, run_sale
from guichet_worker.consumer import Worker
from guichet_worker.settings import Settings as WorkerSettings

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


@pytest_asyncio.fixture
async def sale_url(postgres_url: str) -> AsyncIterator[str]:
    """A new database with the schema and a stock of 10."""
    name = f"test_{uuid4().hex}"
    admin = await asyncpg.connect(postgres_url)
    try:
        await admin.execute(f'CREATE DATABASE "{name}"')
        url = urlsplit(postgres_url)._replace(path=f"/{name}").geturl()
        connection = await asyncpg.connect(url)
        try:
            await connection.execute(schema_sql())
            await connection.execute(
                "INSERT INTO stock (total, remaining) VALUES (10, 10)"
            )
        finally:
            await connection.close()
        yield url
        await admin.execute(f'DROP DATABASE "{name}" WITH (FORCE)')
    finally:
        await admin.close()


@pytest_asyncio.fixture
async def empty_broker(rabbitmq_url: str) -> AsyncIterator[str]:
    """The session RabbitMQ with no purchase queue, before and after."""

    async def delete() -> None:
        connection = await aio_pika.connect(rabbitmq_url)
        async with connection, connection.channel() as channel:
            await channel.queue_delete(PURCHASE_QUEUE)

    await delete()
    yield rabbitmq_url
    await delete()


def _free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port: int = probe.getsockname()[1]
        return port


async def _gateway(
    name: str, amqp_url: str, database_url: str, log: Path
) -> tuple[asyncio.subprocess.Process, str]:
    port = _free_port()
    environ = {
        **os.environ,
        "GUICHET_AMQP_URL": amqp_url,
        "GUICHET_DATABASE_URL": database_url,
        "GUICHET_GATEWAY_NAME": name,
    }
    with log.open("wb") as output:
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "uvicorn",
            "guichet_gateway.app:app",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--workers",
            "1",
            "--ws-ping-interval",
            "20",
            "--ws-ping-timeout",
            "20",
            env=environ,
            stdout=output,
            stderr=asyncio.subprocess.STDOUT,
        )
    async with asyncio.timeout(30):
        while "Application startup complete" not in log.read_text(errors="replace"):
            assert process.returncode is None, log.read_text(errors="replace")
            await asyncio.sleep(0.05)
    return process, f"ws://127.0.0.1:{port}/ws"


async def test_small_sale_end_to_end(
    sale_url: str, empty_broker: str, tmp_path: Path
) -> None:
    worker = Worker(WorkerSettings(amqp_url=empty_broker, database_url=sale_url))
    worker_task = asyncio.create_task(worker.run())
    processes: list[asyncio.subprocess.Process] = []
    try:
        async with asyncio.timeout(15):
            await worker.consuming.wait()
        urls = []
        for name in ("app1", "app2"):
            process, url = await _gateway(
                name, empty_broker, sale_url, tmp_path / f"{name}.log"
            )
            processes.append(process)
            urls.append(url)

        run = await run_sale(
            Parameters(urls=urls, clients=50, connect_seconds=1, deadline_seconds=60),
            sale_url,
        )
    finally:
        for process in processes:
            process.send_signal(signal.SIGKILL)
            await process.wait()
        worker.stop()
        await asyncio.wait_for(worker_task, 15)

    verdict = run.verdict
    assert (verdict.confirmed, verdict.rejected) == (10, 40)
    assert (verdict.duplicates, verdict.unanswered_total, verdict.mismatches) == (
        0,
        0,
        0,
    )
    assert (verdict.database_confirmed, verdict.remaining) == (10, 0)
    assert verdict.passed
