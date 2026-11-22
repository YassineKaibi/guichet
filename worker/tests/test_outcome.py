"""The worker sends each outcome to the gateway that asked (D-009, D-054)."""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING
from uuid import uuid4

import aio_pika
import pytest
from guichet_common.messages import CONTENT_TYPE, OutcomeMessage
from guichet_common.queues import reply_queue_name

if TYPE_CHECKING:
    # pytest imports test files without packages, so the fixture types are
    # imported for the type checker only.
    from worker.tests.conftest import Broker, Recorder, Sale, StartWorker, Until

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def test_outcome_goes_to_reply_to_with_correlation_id(
    sale: Sale,
    broker: Broker,
    start_worker: StartWorker,
    recorder: Callable[[str], Recorder],
    until: Until,
) -> None:
    await sale.set_stock(1)
    replies = await broker.reply_queue(reply_queue_name("app1"))
    record = recorder("worker")
    await start_worker(observer=record)
    confirmed, rejected = uuid4(), uuid4()
    await broker.publish(confirmed, reply_to=replies.name)
    await broker.publish(rejected, reply_to=replies.name)

    expected = [
        OutcomeMessage(order_id=confirmed, result="confirmed"),
        OutcomeMessage(order_id=rejected, result="rejected"),
    ]
    for wanted in expected:
        outcome = await broker.next_message(replies)
        assert OutcomeMessage.model_validate_json(outcome.body) == wanted
        assert outcome.correlation_id == str(wanted.order_id)
        assert outcome.content_type == CONTENT_TYPE
        assert outcome.delivery_mode == aio_pika.DeliveryMode.NOT_PERSISTENT

    # The outcome is published after the commit and before the acknowledgement.
    await until(lambda: record.count("acknowledged") == 2)
    assert record.steps(confirmed) == [
        "received",
        "committed",
        "published",
        "acknowledged",
    ]
