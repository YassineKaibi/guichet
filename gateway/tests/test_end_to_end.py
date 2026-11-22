"""The Done line of WP-04, end to end with the real worker (D-107).

Gateways run as processes started with the flags of D-099 where one is killed
or its exit code is read (D-108).
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest

if TYPE_CHECKING:
    from gateway.tests.conftest import (
        Broker,
        Clients,
        HttpGet,
        Sale,
        SpawnGateway,
        StartGateway,
        StartWorker,
    )

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

STARTUP_FAILURE = 3
"""Exit code of uvicorn when the application's startup fails (D-103)."""


async def test_client_buys_and_receives_queued_then_outcome(
    start_gateway: StartGateway,
    start_worker: StartWorker,
    connect: Clients,
    sale: Sale,
) -> None:
    await start_worker()
    gateway = await start_gateway()
    client = await connect(gateway.ws_url)
    order_id = uuid4()

    await client.purchase(order_id)

    assert await client.receive() == {"type": "queued", "order_id": str(order_id)}
    assert await client.receive() == {
        "type": "outcome",
        "order_id": str(order_id),
        "result": "confirmed",
    }
    assert await sale.remaining() == 99


async def test_client_reconnects_to_the_other_gateway_after_a_kill(
    spawn_gateway: SpawnGateway,
    start_worker: StartWorker,
    connect: Clients,
    sale: Sale,
) -> None:
    app1 = await spawn_gateway("app1")
    app2 = await spawn_gateway("app2")
    order_id = uuid4()

    # No worker yet: the order stays in the queue after "queued".
    first = await connect(app1.ws_url)
    await first.purchase(order_id)
    assert await first.receive() == {"type": "queued", "order_id": str(order_id)}

    await app1.kill()

    # The client reconnects, through the other gateway, and asks (D-010).
    second = await connect(app2.ws_url)
    await second.status(order_id)
    assert await second.receive() == {
        "type": "status",
        "order_id": str(order_id),
        "state": "pending",
    }

    # The worker decides. Its outcome goes to replies.app1, which died with
    # app1; app2 reads it from the database and pushes it (D-057, D-102).
    await start_worker()
    assert await second.receive(timeout=15) == {
        "type": "outcome",
        "order_id": str(order_id),
        "result": "confirmed",
    }
    assert await sale.remaining() == 99


async def test_stock_follows_the_sale(
    start_gateway: StartGateway,
    start_worker: StartWorker,
    connect: Clients,
    sale: Sale,
    http_get: HttpGet,
) -> None:
    await sale.set_stock(3)
    await start_worker()
    gateway = await start_gateway()
    client = await connect(gateway.ws_url)

    async def remaining() -> int:
        stock = (await http_get(f"{gateway.http_url}/stock")).json()
        assert stock["total"] == 3
        value = stock["remaining"]
        assert isinstance(value, int)
        return value

    seen = [await remaining()]
    for expected, result in [(2, "confirmed"), (1, "confirmed"), (0, "confirmed")] + [
        (0, "rejected")
    ]:
        order_id = uuid4()
        await client.purchase(order_id)
        assert (await client.receive())["type"] == "queued"
        assert (await client.receive())["result"] == result
        async with asyncio.timeout(10):
            while (value := await remaining()) != expected:
                await asyncio.sleep(0.1)
        seen.append(value)

    assert seen == [3, 2, 1, 0, 0]


async def test_second_gateway_with_the_same_name_fails_to_start(
    start_gateway: StartGateway, spawn_gateway: SpawnGateway
) -> None:
    await start_gateway("app1")

    twin = await spawn_gateway("app1", wait_ready=False)

    assert await twin.exit_code() == STARTUP_FAILURE
    assert "RESOURCE_LOCKED" in twin.output()


async def test_gateway_exits_non_zero_without_broker_or_database(
    spawn_gateway: SpawnGateway, broker: Broker, sale: Sale
) -> None:
    nowhere_amqp = "amqp://guichet:guichet@127.0.0.1:1/"
    nowhere_database = "postgresql://guichet:guichet@127.0.0.1:1/guichet"

    without_broker = await spawn_gateway(amqp_url=nowhere_amqp, wait_ready=False)
    without_database = await spawn_gateway(
        "app2", database_url=nowhere_database, wait_ready=False
    )

    assert await without_broker.exit_code() == STARTUP_FAILURE
    assert await without_database.exit_code() == STARTUP_FAILURE
