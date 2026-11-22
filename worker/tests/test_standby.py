"""Two workers: one active, one standby that takes over (INV-4, D-005)."""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest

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


async def test_only_one_worker_receives_messages_at_a_time(
    sale: Sale,
    broker: Broker,
    start_worker: StartWorker,
    recorder: Callable[[str], Recorder],
    until: Until,
) -> None:
    active, standby = recorder("active"), recorder("standby")
    await start_worker(observer=active)
    await start_worker(observer=standby)
    # Both are registered (start_worker waits for each consume-ok), but
    # RabbitMQ 4.0 counts only the active consumer of a single active consumer
    # queue in its declare-ok. The standby is waiting.
    assert await broker.consumer_count() == 1

    for _ in range(20):
        await broker.publish(uuid4())
    await until(lambda: active.count("acknowledged") == 20)

    # Single active consumer: the standby received nothing.
    assert standby.events == []
    assert (await sale.totals()).orders == 20


async def test_standby_takes_over_when_active_connection_closes(
    sale: Sale,
    broker: Broker,
    start_worker: StartWorker,
    recorder: Callable[[str], Recorder],
    relay: MakeRelay,
    until: Until,
) -> None:
    link = await relay(broker.url)
    active, standby = recorder("active"), recorder("standby")
    await start_worker(observer=active, amqp_url=link.url(broker.url))
    await start_worker(observer=standby)

    before = [uuid4() for _ in range(5)]
    for order_id in before:
        await broker.publish(order_id)
    await until(lambda: active.count("acknowledged") == 5)
    assert standby.events == []

    # The active worker's connection closes: the broker makes the standby active.
    await link.cut()
    after = [uuid4() for _ in range(5)]
    for order_id in after:
        await broker.publish(order_id)
    await until(lambda: standby.count("acknowledged") == 5)

    assert [o for event, o in active.events if event == "acknowledged"] == before
    assert [o for event, o in standby.events if event == "acknowledged"] == after
    totals = await sale.totals()
    assert totals.orders == totals.distinct_order_ids == 10
    assert totals.remaining == 90
