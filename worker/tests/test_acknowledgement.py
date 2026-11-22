"""Acknowledgement after the commit, redelivery and outages (INV-2, INV-3, D-056)."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from typing import TYPE_CHECKING
from uuid import UUID, uuid4

import pytest
from guichet_common.messages import OutcomeMessage
from guichet_common.queues import reply_queue_name
from guichet_worker.consumer import Event

if TYPE_CHECKING:
    # pytest imports test files without packages, so the fixture types are
    # imported for the type checker only.
    from worker.tests.conftest import (
        Broker,
        MakeRelay,
        Recorder,
        Sale,
        StartWorker,
        Until,
    )

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def test_ack_is_sent_after_commit(
    sale: Sale,
    broker: Broker,
    start_worker: StartWorker,
    recorder: Callable[[str], Recorder],
    until: Until,
) -> None:
    first, second = uuid4(), uuid4()
    record = recorder("worker")
    seen_at_commit: list[tuple[int, int]] = []

    async def check_at_commit(event: Event, order_id: UUID) -> None:
        await record(event, order_id)
        if event == "committed" and order_id == first:
            # Seen from outside the worker, at the moment it reports the commit:
            # the order is in the database, and the purchase is not acknowledged
            # yet, since prefetch 1 still keeps the second message in the queue.
            totals = await sale.totals()
            seen_at_commit.append((totals.orders, await broker.ready_count()))

    await broker.declare_purchase_queue()
    await broker.publish(first)
    await broker.publish(second)
    await start_worker(observer=check_at_commit)

    await until(lambda: record.count("acknowledged") == 2)
    assert seen_at_commit == [(1, 1)]
    assert record.steps(first) == ["received", "committed", "acknowledged"]


async def test_message_is_redelivered_when_worker_dies_before_ack(
    sale: Sale,
    broker: Broker,
    start_worker: StartWorker,
    recorder: Callable[[str], Recorder],
    relay: MakeRelay,
    until: Until,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO, logger="guichet_worker")
    replies = await broker.reply_queue(reply_queue_name("app1"))
    link = await relay(broker.url)
    active, standby = recorder("active"), recorder("standby")

    async def die_after_commit(event: Event, order_id: UUID) -> None:
        await active(event, order_id)
        if event == "committed":
            # The active worker loses the broker between commit and
            # acknowledgement. The pause lets its client see the dead socket.
            await link.cut()
            await asyncio.sleep(0.5)

    # The first consumer is the active one (single active consumer).
    await start_worker(observer=die_after_commit, amqp_url=link.url(broker.url))
    await start_worker(observer=standby)
    order_id = uuid4()
    await broker.publish(order_id, reply_to=replies.name)

    # The broker gives the unacknowledged message to the standby, and the
    # active worker's publish and acknowledgement fail.
    await until(lambda: standby.count("acknowledged") == 1)
    await until(lambda: "broker connection lost after the commit" in caplog.text)
    assert active.steps(order_id) == ["received", "committed"]
    assert standby.steps(order_id) == [
        "received",
        "committed",
        "published",
        "acknowledged",
    ]
    assert f"order_id={order_id} correlation_id={order_id} redelivered=True" in (
        caplog.text
    )

    # One ticket sold, and the standby published the stored outcome.
    totals = await sale.totals()
    assert (totals.orders, totals.confirmed, totals.remaining) == (1, 1, 99)
    outcome = await broker.next_message(replies)
    assert OutcomeMessage.model_validate_json(outcome.body) == OutcomeMessage(
        order_id=order_id, result="confirmed"
    )


async def test_redelivery_publishes_the_stored_outcome(
    sale: Sale,
    broker: Broker,
    start_worker: StartWorker,
    recorder: Callable[[str], Recorder],
    until: Until,
) -> None:
    # The order was decided before: rejected, although tickets remain now.
    order_id = uuid4()
    connection = await sale.connect()
    try:
        await connection.execute(
            "INSERT INTO orders (order_id, result) VALUES ($1, 'rejected')", order_id
        )
    finally:
        await connection.close()
    replies = await broker.reply_queue(reply_queue_name("app1"))
    record = recorder("worker")
    await start_worker(observer=record)

    await broker.publish(order_id, reply_to=replies.name)

    outcome = await broker.next_message(replies)
    assert OutcomeMessage.model_validate_json(outcome.body) == OutcomeMessage(
        order_id=order_id, result="rejected"
    )
    await until(lambda: record.count("acknowledged") == 1)
    totals = await sale.totals()
    assert (totals.orders, totals.rejected, totals.remaining) == (1, 1, 100)


async def test_database_outage_leaves_message_unacknowledged(
    sale: Sale,
    broker: Broker,
    start_worker: StartWorker,
    recorder: Callable[[str], Recorder],
    relay: MakeRelay,
    until: Until,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO, logger="guichet_worker")
    database = await relay(sale.url)
    record = recorder("worker")
    await start_worker(observer=record, database_url=database.url(sale.url))

    # PostgreSQL goes away: its connection drops and new ones are refused.
    await database.cut()
    order_id = uuid4()
    await broker.publish(order_id)
    await until(lambda: record.count("received") == 1)
    await asyncio.sleep(2.5)
    assert record.steps(order_id) == ["received"]
    assert caplog.text.count("retry in 1.0 s") >= 2
    assert (await sale.totals()).orders == 0

    # PostgreSQL comes back: the same delivery is processed, once.
    await database.start()
    await until(lambda: record.count("acknowledged") == 1)
    assert record.steps(order_id) == ["received", "committed", "acknowledged"]
    totals = await sale.totals()
    assert (totals.orders, totals.remaining) == (1, 99)
    assert await broker.ready_count() == 0


async def test_worker_reconnects_after_losing_the_broker(
    sale: Sale,
    broker: Broker,
    start_worker: StartWorker,
    recorder: Callable[[str], Recorder],
    relay: MakeRelay,
    until: Until,
) -> None:
    link = await relay(broker.url)
    record = recorder("worker")
    await start_worker(observer=record, amqp_url=link.url(broker.url))

    # The broker connection drops, then the broker can be reached again (D-093).
    await link.cut()
    await asyncio.sleep(0.5)
    await link.start()
    order_id = uuid4()
    await broker.publish(order_id)

    await until(lambda: record.count("acknowledged") == 1, timeout=30)
    assert (await sale.totals()).orders == 1
