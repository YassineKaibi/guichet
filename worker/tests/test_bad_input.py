"""Messages that cannot be processed or answered do not block the worker (D-056, D-098)."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest
from guichet_common.messages import OutcomeMessage
from guichet_common.queues import reply_queue_name

if TYPE_CHECKING:
    # pytest imports test files without packages, so the fixture types are
    # imported for the type checker only.
    from worker.tests.conftest import Broker, Recorder, Sale, StartWorker, Until

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

MALFORMED_BODIES = [
    b"not json",
    b"{}",
    b'{"order_id": "not-a-uuid"}',
    b'{"order_id": "0b7e2a4c-5f1d-4c7a-9a43-2f3c1d9e8b10", "extra": 1}',
]


async def test_malformed_message_does_not_block_the_queue(
    sale: Sale,
    broker: Broker,
    start_worker: StartWorker,
    recorder: Callable[[str], Recorder],
    until: Until,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO, logger="guichet_worker")
    record = recorder("worker")
    await start_worker(observer=record)
    for body in MALFORMED_BODIES:
        await broker.publish(uuid4(), body=body)
    valid = uuid4()
    await broker.publish(valid)

    await until(lambda: record.count("acknowledged") == 1)
    assert record.steps(valid) == ["received", "committed", "acknowledged"]
    assert caplog.text.count("malformed purchase message rejected") == len(
        MALFORMED_BODIES
    )
    # Rejected without requeue: none of them comes back.
    await asyncio.sleep(0.5)
    assert await broker.ready_count() == 0
    assert record.count("received") == 1
    totals = await sale.totals()
    assert (totals.orders, totals.remaining) == (1, 99)


async def test_missing_reply_queue_does_not_block_the_worker(
    sale: Sale,
    broker: Broker,
    start_worker: StartWorker,
    recorder: Callable[[str], Recorder],
    until: Until,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO, logger="guichet_worker")
    record = recorder("worker")
    await start_worker(observer=record)
    # The gateway app2 died: its reply queue went with its connection (D-055).
    gone, alive = uuid4(), uuid4()
    replies = await broker.reply_queue(reply_queue_name("app1"))
    await broker.publish(gone, reply_to=reply_queue_name("app2"))
    await broker.publish(alive, reply_to=replies.name)

    outcome = await broker.next_message(replies)
    assert OutcomeMessage.model_validate_json(outcome.body).order_id == alive
    await until(lambda: record.count("acknowledged") == 2)
    assert record.steps(gone) == ["received", "committed", "acknowledged"]
    assert (
        f"outcome returned, reply queue replies.app2 does not exist: "
        f"order_id={gone} correlation_id={gone}"
    ) in caplog.text
    totals = await sale.totals()
    assert (totals.orders, totals.confirmed) == (2, 2)
