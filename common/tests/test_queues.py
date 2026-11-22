"""Queue names and arguments from guichet_common, checked alone and on RabbitMQ 4.0 (INV-4, R-21)."""

from collections.abc import AsyncIterator
from typing import Any

import aio_pika
import aio_pika.abc
import aio_pika.exceptions
import aiormq.exceptions
import pytest
import pytest_asyncio
from guichet_common.queues import (
    PREFETCH_COUNT,
    PURCHASE_QUEUE,
    PURCHASE_QUEUE_DURABLE,
    REPLY_QUEUE_EXCLUSIVE,
    purchase_queue_arguments,
    reply_queue_name,
)


def test_purchase_queue_is_quorum_with_single_active_consumer() -> None:
    assert PURCHASE_QUEUE == "purchases"
    assert PURCHASE_QUEUE_DURABLE is True
    assert purchase_queue_arguments() == {
        "x-queue-type": "quorum",
        "x-single-active-consumer": True,
    }


def test_purchase_queue_keeps_the_default_delivery_limit() -> None:
    assert "x-delivery-limit" not in purchase_queue_arguments()


def test_purchase_queue_arguments_cannot_be_changed_by_a_caller() -> None:
    purchase_queue_arguments()["x-single-active-consumer"] = False
    assert purchase_queue_arguments()["x-single-active-consumer"] is True


def test_prefetch_is_one() -> None:
    assert PREFETCH_COUNT == 1


def test_reply_queue_is_named_after_the_host() -> None:
    assert reply_queue_name("app1") == "replies.app1"
    assert reply_queue_name("app2") == "replies.app2"


@pytest.mark.parametrize("host_name", ["", " app1", "app1\n"])
def test_reply_queue_name_refuses_a_blank_host(host_name: str) -> None:
    with pytest.raises(ValueError):
        reply_queue_name(host_name)


@pytest_asyncio.fixture
async def connection(
    rabbitmq_url: str,
) -> AsyncIterator[aio_pika.abc.AbstractRobustConnection]:
    connection = await aio_pika.connect_robust(rabbitmq_url)
    try:
        yield connection
    finally:
        await connection.close()


async def _declare_purchase_queue(
    connection: aio_pika.abc.AbstractConnection, arguments: dict[str, Any]
) -> None:
    async with connection.channel() as channel:
        await channel.declare_queue(
            PURCHASE_QUEUE, durable=PURCHASE_QUEUE_DURABLE, arguments=arguments
        )


@pytest.mark.integration
@pytest.mark.asyncio
async def test_queue_arguments_are_declared_identically(
    rabbitmq_url: str, connection: aio_pika.abc.AbstractRobustConnection
) -> None:
    # Two processes, a gateway and a worker, declare the queue from guichet_common.
    second = await aio_pika.connect(rabbitmq_url)
    try:
        await _declare_purchase_queue(connection, purchase_queue_arguments())
        await _declare_purchase_queue(second, purchase_queue_arguments())

        # A process with other arguments is refused at start (R-21).
        for changed in (
            {**purchase_queue_arguments(), "x-single-active-consumer": False},
            {**purchase_queue_arguments(), "x-queue-type": "classic"},
            {"x-queue-type": "quorum"},
        ):
            with pytest.raises(aio_pika.exceptions.ChannelPreconditionFailed):
                await _declare_purchase_queue(second, changed)
    finally:
        await second.close()
        async with connection.channel() as channel:
            await channel.queue_delete(PURCHASE_QUEUE)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_reply_queue_is_exclusive_and_deleted_with_its_gateway(
    rabbitmq_url: str, connection: aio_pika.abc.AbstractRobustConnection
) -> None:
    name = reply_queue_name("app1")
    gateway = await aio_pika.connect(rabbitmq_url)
    gateway_channel = await gateway.channel()
    await gateway_channel.declare_queue(name, exclusive=REPLY_QUEUE_EXCLUSIVE)

    # No other connection can use the queue of a living gateway (INV-6).
    # aio-pika does not re-export this exception of its AMQP library, aiormq.
    with pytest.raises(aiormq.exceptions.ChannelLockedResource):
        async with connection.channel() as channel:
            await channel.declare_queue(name, exclusive=REPLY_QUEUE_EXCLUSIVE)

    # When the gateway disconnects, its reply queue is gone (D-055).
    await gateway.close()
    with pytest.raises(aio_pika.exceptions.ChannelNotFoundEntity):
        async with connection.channel() as channel:
            await channel.declare_queue(name, passive=True)
