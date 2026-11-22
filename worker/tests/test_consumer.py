"""The worker consumes the purchase queue as decided (INV-4, D-016, D-093)."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import TYPE_CHECKING
from uuid import UUID, uuid4

import aio_pika
import aio_pika.exceptions
import aiormq
import pytest
from guichet_common.queues import (
    PURCHASE_QUEUE,
    PURCHASE_QUEUE_DURABLE,
    purchase_queue_arguments,
)
from guichet_worker.consumer import HEARTBEAT_SECONDS, Event, connect_broker

if TYPE_CHECKING:
    # pytest imports test files without packages, so the fixture types are
    # imported for the type checker only.
    from worker.tests.conftest import Broker, Recorder, Sale, StartWorker, Until

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def test_prefetch_is_one_and_queue_is_single_active_consumer(
    broker: Broker,
    start_worker: StartWorker,
    recorder: Callable[[str], Recorder],
    until: Until,
) -> None:
    # The worker holds the first purchase at "received" until the test lets go.
    release = asyncio.Event()
    record = recorder("worker")

    async def hold_first(event: Event, order_id: UUID) -> None:
        await record(event, order_id)
        if event == "received" and record.count("received") == 1:
            await release.wait()

    await start_worker(observer=hold_first)
    await broker.publish(uuid4())
    await broker.publish(uuid4())
    await until(lambda: record.count("received") == 1)

    # Prefetch 1: while the worker holds one message, the second stays in the
    # queue instead of being pushed to the worker (INV-4).
    assert await broker.ready_count() == 1
    assert await broker.consumer_count() == 1

    # The worker declared the queue with the arguments from guichet_common:
    # the same declaration is accepted, one without single active consumer is
    # refused by RabbitMQ.
    async with await aio_pika.connect(broker.url) as other:
        async with other.channel() as channel:
            await channel.declare_queue(
                PURCHASE_QUEUE,
                durable=PURCHASE_QUEUE_DURABLE,
                arguments=purchase_queue_arguments(),
            )
        with pytest.raises(aio_pika.exceptions.ChannelPreconditionFailed):
            async with other.channel() as channel:
                await channel.declare_queue(
                    PURCHASE_QUEUE,
                    durable=PURCHASE_QUEUE_DURABLE,
                    arguments={
                        **purchase_queue_arguments(),
                        "x-single-active-consumer": False,
                    },
                )

    release.set()
    await until(lambda: record.count("acknowledged") == 2)
    assert await broker.ready_count() == 0


async def test_worker_connects_with_a_heartbeat_of_10_seconds(broker: Broker) -> None:
    connection = await connect_broker(broker.url)
    try:
        assert connection.transport is not None
        underlying = connection.transport.connection
        assert isinstance(underlying, aiormq.Connection)
        assert underlying.heartbeat_timeout == 10
        assert HEARTBEAT_SECONDS == 10  # D-016
    finally:
        await connection.close()


async def test_worker_processes_purchases_in_order_and_acknowledges_them(
    sale: Sale,
    broker: Broker,
    start_worker: StartWorker,
    recorder: Callable[[str], Recorder],
    until: Until,
) -> None:
    await sale.set_stock(2)
    record = recorder("worker")
    await start_worker(observer=record)
    order_ids = [uuid4() for _ in range(3)]
    for order_id in order_ids:
        await broker.publish(order_id)

    await until(lambda: record.count("acknowledged") == 3)
    received = [order_id for event, order_id in record.events if event == "received"]
    assert received == order_ids  # first in, first out (D-005)
    totals = await sale.totals()
    assert (totals.confirmed, totals.rejected, totals.remaining) == (2, 1, 0)
    assert await broker.ready_count() == 0
