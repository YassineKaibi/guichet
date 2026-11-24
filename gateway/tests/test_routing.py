"""Outcomes reach the socket that waits for them, and only that one (D-106)."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING
from uuid import UUID, uuid4

import pytest

if TYPE_CHECKING:
    from gateway.tests.conftest import Broker, Client, Clients, StartGateway

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def _queued(client: Client) -> UUID:
    order_id = uuid4()
    await client.purchase(order_id)
    assert await client.receive() == {"type": "queued", "order_id": str(order_id)}
    return order_id


async def test_outcome_reaches_the_websocket_of_its_order(
    start_gateway: StartGateway, connect: Clients, broker: Broker
) -> None:
    gateway = await start_gateway()
    first = await connect(gateway.ws_url)
    second = await connect(gateway.ws_url)
    first_order = await _queued(first)
    second_order = await _queued(second)

    # The worker answers in any order; each outcome finds its own socket.
    await broker.publish_outcome(gateway.reply_queue, uuid4(), "confirmed")
    await broker.publish_outcome(gateway.reply_queue, second_order, "rejected")
    await broker.publish_outcome(gateway.reply_queue, first_order, "confirmed")

    assert await second.receive() == {
        "type": "outcome",
        "order_id": str(second_order),
        "result": "rejected",
    }
    assert await first.receive() == {
        "type": "outcome",
        "order_id": str(first_order),
        "result": "confirmed",
    }


async def test_duplicate_outcome_is_ignored(
    start_gateway: StartGateway, connect: Clients, broker: Broker
) -> None:
    gateway = await start_gateway()
    client = await connect(gateway.ws_url)
    order_id = await _queued(client)

    for _ in range(2):
        await broker.publish_outcome(gateway.reply_queue, order_id, "confirmed")

    assert (await client.receive())["type"] == "outcome"
    assert await client.nothing_within(1.5)
    # The gateway still serves this client.
    await _queued(client)


async def test_outcome_for_a_closed_websocket_is_dropped(
    start_gateway: StartGateway, connect: Clients, broker: Broker
) -> None:
    gateway = await start_gateway()
    gone = await connect(gateway.ws_url)
    order_id = await _queued(gone)
    await gone.close()

    await broker.publish_outcome(gateway.reply_queue, order_id, "confirmed")

    other = await connect(gateway.ws_url)
    other_order = await _queued(other)
    await broker.publish_outcome(gateway.reply_queue, other_order, "rejected")
    assert (await other.receive())["order_id"] == str(other_order)


async def test_resent_purchase_routes_the_outcome_to_the_open_socket(
    start_gateway: StartGateway, connect: Clients, broker: Broker
) -> None:
    gateway = await start_gateway()
    first = await connect(gateway.ws_url)
    order_id = await _queued(first)

    # The client resends the same order id from a new socket (D-007).
    retry = await connect(gateway.ws_url)
    await retry.purchase(order_id)
    assert (await retry.receive())["type"] == "queued"

    await broker.publish_outcome(gateway.reply_queue, order_id, "confirmed")

    assert (await retry.receive())["type"] == "outcome"
    assert await first.nothing_within(1.0)


async def test_malformed_frames_get_invalid_message(
    start_gateway: StartGateway, connect: Clients
) -> None:
    gateway = await start_gateway()
    client = await connect(gateway.ws_url)
    bystander = await connect(gateway.ws_url)
    order_id = str(uuid4())
    frames: list[str | bytes] = [
        "not json",
        json.dumps({"type": "refund", "order_id": order_id}),
        json.dumps({"type": "purchase"}),
        json.dumps({"type": "purchase", "order_id": "not-a-uuid"}),
        json.dumps({"type": "status", "order_id": order_id, "extra": 1}),
        json.dumps(["purchase", order_id]),
    ]

    for frame in frames:
        await client.send(frame)
        reply = await client.receive()
        assert reply["type"] == "error", frame
        assert reply["code"] == "invalid_message", frame

    # The order id is given back when the frame carries a valid one (D-054).
    await client.send(json.dumps({"type": "refund", "order_id": order_id}))
    assert (await client.receive())["order_id"] == order_id

    # The socket stays open, and the other client is not affected.
    await _queued(client)
    await _queued(bystander)


async def test_two_gateways_use_distinct_reply_queues(
    start_gateway: StartGateway, connect: Clients, broker: Broker
) -> None:
    app1 = await start_gateway("app1")
    app2 = await start_gateway("app2")
    on_app1 = await connect(app1.ws_url)
    on_app2 = await connect(app2.ws_url)
    order_1 = await _queued(on_app1)
    order_2 = await _queued(on_app2)

    # Each purchase names its own gateway's reply queue (D-009).
    reply_to = {message.reply_to for message in await broker.take_purchases(2)}
    assert reply_to == {"replies.app1", "replies.app2"}

    # And each outcome comes back through it.
    await broker.publish_outcome("replies.app2", order_2, "confirmed")
    await broker.publish_outcome("replies.app1", order_1, "rejected")
    assert (await on_app2.receive())["order_id"] == str(order_2)
    assert (await on_app1.receive())["order_id"] == str(order_1)
