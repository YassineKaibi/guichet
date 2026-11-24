"""A purchase is "queued" only after the broker confirmed it (INV-5, D-029, D-103)."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING
from uuid import uuid4

import aio_pika
import pytest

if TYPE_CHECKING:
    # pytest imports test files without packages, so the fixture types are
    # imported for the type checker only.
    from gateway.tests.conftest import Broker, Clients, MakeRelay, StartGateway

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def test_queued_waits_for_the_broker_confirm(
    start_gateway: StartGateway, connect: Clients, broker: Broker, relay: MakeRelay
) -> None:
    to_broker = await relay(broker.url)
    gateway = await start_gateway(amqp_url=to_broker.url(broker.url))
    client = await connect(gateway.ws_url)
    order_id = uuid4()

    to_broker.hold()
    await client.purchase(order_id)
    # The purchase reaches the broker, but its confirm is held: no "queued".
    async with asyncio.timeout(15):
        while await broker.ready_count() == 0:
            await asyncio.sleep(0.05)
    assert await broker.ready_count() == 1
    assert await client.nothing_within(1.5)

    to_broker.release()
    assert await client.receive() == {"type": "queued", "order_id": str(order_id)}


async def test_purchase_message_has_the_contract_properties(
    start_gateway: StartGateway, connect: Clients, broker: Broker
) -> None:
    gateway = await start_gateway("app1")
    client = await connect(gateway.ws_url)
    order_id = uuid4()

    await client.purchase(order_id)
    assert (await client.receive())["type"] == "queued"

    (message,) = await broker.take_purchases()
    assert message.body == f'{{"order_id":"{order_id}"}}'.encode()
    assert message.delivery_mode == aio_pika.DeliveryMode.PERSISTENT
    assert message.content_type == "application/json"
    assert message.message_id == str(order_id)
    assert message.correlation_id == str(order_id)
    assert message.reply_to == "replies.app1"


async def test_unroutable_purchase_gives_publish_failed(
    start_gateway: StartGateway, connect: Clients, broker: Broker
) -> None:
    gateway = await start_gateway()
    client = await connect(gateway.ws_url)
    await broker.delete_purchase_queue()
    order_id = uuid4()

    await client.purchase(order_id)

    reply = await client.receive()
    assert reply["type"] == "error"
    assert reply["code"] == "publish_failed"
    assert reply["order_id"] == str(order_id)


async def test_unconfirmed_publish_gives_publish_failed(
    start_gateway: StartGateway, connect: Clients, broker: Broker, relay: MakeRelay
) -> None:
    to_broker = await relay(broker.url)
    gateway = await start_gateway(
        amqp_url=to_broker.url(broker.url), confirm_timeout=1.0
    )
    client = await connect(gateway.ws_url)
    order_id = uuid4()

    to_broker.hold()
    await client.purchase(order_id)

    reply = await client.receive(timeout=5)
    assert reply["type"] == "error"
    assert reply["code"] == "publish_failed"
    assert reply["order_id"] == str(order_id)
    to_broker.release()


async def test_broker_unreachable_gives_publish_failed(
    start_gateway: StartGateway, connect: Clients, broker: Broker, relay: MakeRelay
) -> None:
    to_broker = await relay(broker.url)
    gateway = await start_gateway(
        amqp_url=to_broker.url(broker.url), confirm_timeout=2.0
    )
    client = await connect(gateway.ws_url)
    await to_broker.cut()

    for _ in range(2):
        order_id = uuid4()
        await client.purchase(order_id)
        reply = await client.receive(timeout=10)
        assert reply["type"] == "error"
        assert reply["code"] == "publish_failed"
        assert reply["order_id"] == str(order_id)
