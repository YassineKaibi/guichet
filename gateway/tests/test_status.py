"""Status queries and the watch of waited orders (D-010, D-057, D-102, D-103)."""

from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import uuid4

import pytest

if TYPE_CHECKING:
    from gateway.tests.conftest import Clients, MakeRelay, Sale, StartGateway

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def test_status_of_a_recorded_order_is_read_from_postgresql(
    start_gateway: StartGateway, connect: Clients, sale: Sale
) -> None:
    gateway = await start_gateway()
    client = await connect(gateway.ws_url)
    confirmed, rejected = uuid4(), uuid4()
    await sale.record(confirmed, "confirmed")
    await sale.record(rejected, "rejected")

    await client.status(confirmed)
    assert await client.receive() == {
        "type": "status",
        "order_id": str(confirmed),
        "state": "confirmed",
    }
    await client.status(rejected)
    assert (await client.receive())["state"] == "rejected"


async def test_status_of_an_unknown_order_is_pending(
    start_gateway: StartGateway, connect: Clients
) -> None:
    gateway = await start_gateway()
    client = await connect(gateway.ws_url)
    order_id = uuid4()

    await client.status(order_id)

    assert await client.receive() == {
        "type": "status",
        "order_id": str(order_id),
        "state": "pending",
    }


async def test_pending_order_gets_its_outcome_when_the_row_appears(
    start_gateway: StartGateway, connect: Clients, sale: Sale
) -> None:
    gateway = await start_gateway()
    client = await connect(gateway.ws_url)
    order_id = uuid4()
    await client.status(order_id)
    assert (await client.receive())["state"] == "pending"

    # The worker commits it; the outcome went to another gateway's queue.
    await sale.record(order_id, "confirmed")

    assert await client.receive(timeout=5) == {
        "type": "outcome",
        "order_id": str(order_id),
        "result": "confirmed",
    }
    # Pushed once, then no longer watched.
    assert await client.nothing_within(2.5)


async def test_lost_outcome_is_recovered_by_the_watch(
    start_gateway: StartGateway, connect: Clients, sale: Sale
) -> None:
    gateway = await start_gateway()
    client = await connect(gateway.ws_url)
    order_id = uuid4()
    await client.purchase(order_id)
    assert (await client.receive())["type"] == "queued"

    # Committed, but its outcome never comes on the reply queue (D-102).
    await sale.record(order_id, "rejected")

    assert await client.receive(timeout=5) == {
        "type": "outcome",
        "order_id": str(order_id),
        "result": "rejected",
    }


async def test_status_while_the_database_is_down_answers_pending(
    start_gateway: StartGateway, connect: Clients, sale: Sale, relay: MakeRelay
) -> None:
    to_database = await relay(sale.url)
    gateway = await start_gateway(database_url=to_database.url(sale.url))
    client = await connect(gateway.ws_url)
    order_id = uuid4()
    await sale.record(order_id, "confirmed")

    await to_database.cut()
    await client.status(order_id)
    assert await client.receive(timeout=10) == {
        "type": "status",
        "order_id": str(order_id),
        "state": "pending",
    }

    # When the database answers again, the watch pushes the stored outcome.
    await to_database.start()
    assert await client.receive(timeout=15) == {
        "type": "outcome",
        "order_id": str(order_id),
        "result": "confirmed",
    }
