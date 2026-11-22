"""The gateway's side of RabbitMQ: publish purchases, consume outcomes (D-009).

- The connection is the reconnecting one of aio-pika, with a heartbeat of 10 s
  (D-016, D-103). After a reconnection, aio-pika declares the reply queue again
  and consumes it again.
- The purchase queue is declared with the values of ``guichet_common.queues``,
  exactly as the workers declare it (INV-4, R-21).
- The reply queue ``replies.<name>`` is exclusive to this connection (D-055).
  A second gateway with the same name cannot declare it and fails to start.
- A purchase is published persistent and ``mandatory`` on a channel with
  publisher confirms. It counts as queued only when the broker confirmed it
  (INV-5, D-029). A returned, refused, unconfirmed or unsendable publish raises
  ``PublishFailed`` (D-103).
"""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from uuid import UUID

import aio_pika
import aio_pika.abc
import aiormq.exceptions
from guichet_common.messages import CONTENT_TYPE, OutcomeMessage, PurchaseMessage
from guichet_common.queues import (
    PURCHASE_QUEUE,
    PURCHASE_QUEUE_DURABLE,
    REPLY_QUEUE_EXCLUSIVE,
    purchase_queue_arguments,
)
from pydantic import ValidationError

logger = logging.getLogger(__name__)

HEARTBEAT_SECONDS = 10
"""RabbitMQ heartbeat timeout (D-016)."""

CONFIRM_TIMEOUT_SECONDS = 10.0
"""How long a purchase waits for the broker's confirm (D-103)."""

type OutcomeHandler = Callable[[OutcomeMessage, str | None], Awaitable[None]]
"""Called with each outcome of the reply queue and its correlation id."""


class PublishFailed(Exception):
    """The broker did not confirm the purchase: it is not queued (D-103)."""


class Broker:
    """One connection, one channel with confirms, one reply queue."""

    def __init__(
        self,
        url: str,
        reply_queue: str,
        on_outcome: OutcomeHandler,
        *,
        confirm_timeout: float = CONFIRM_TIMEOUT_SECONDS,
    ) -> None:
        self._url = url
        self.reply_queue = reply_queue
        self._on_outcome = on_outcome
        self._confirm_timeout = confirm_timeout
        self._connection: aio_pika.abc.AbstractRobustConnection | None = None
        self._channel: aio_pika.abc.AbstractChannel | None = None

    async def open(self) -> None:
        """Connect, declare both queues, consume the reply queue.

        Raises if RabbitMQ cannot be reached or the reply queue is already
        held by another gateway (D-103).
        """
        connection = await aio_pika.connect_robust(
            self._url, heartbeat=HEARTBEAT_SECONDS
        )
        try:
            # A returned publish raises, instead of looking confirmed (D-103).
            channel = await connection.channel(
                publisher_confirms=True, on_return_raises=True
            )
            await channel.declare_queue(
                PURCHASE_QUEUE,
                durable=PURCHASE_QUEUE_DURABLE,
                arguments=purchase_queue_arguments(),
            )
            queue = await channel.declare_queue(
                self.reply_queue, exclusive=REPLY_QUEUE_EXCLUSIVE
            )
            # Outcomes are not persistent and a lost one is recovered from the
            # database (D-102), so they are taken without acknowledgement.
            await queue.consume(self._on_reply, no_ack=True)
        except BaseException:
            await connection.close()
            raise
        self._connection = connection
        self._channel = channel
        logger.info(
            "connected to the broker, consuming reply queue %s", self.reply_queue
        )

    async def close(self) -> None:
        if self._connection is not None:
            await self._connection.close()
            self._connection = None
            self._channel = None

    async def publish_purchase(self, order_id: UUID) -> None:
        """Publish one purchase and wait for the confirm, or raise ``PublishFailed``."""
        channel = self._channel
        if channel is None:
            raise PublishFailed("the gateway is not connected to the broker")
        message = aio_pika.Message(
            body=PurchaseMessage(order_id=order_id).to_json().encode(),
            content_type=CONTENT_TYPE,
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            message_id=str(order_id),
            correlation_id=str(order_id),
            reply_to=self.reply_queue,
        )
        try:
            # The timeout also covers a publish that waits for a reconnection.
            async with asyncio.timeout(self._confirm_timeout):
                await channel.default_exchange.publish(
                    message, routing_key=PURCHASE_QUEUE, mandatory=True
                )
        except aiormq.exceptions.PublishError:
            raise PublishFailed(
                f"the broker returned the purchase: no queue {PURCHASE_QUEUE}"
            ) from None
        except aiormq.exceptions.DeliveryError:
            raise PublishFailed("the broker refused the purchase") from None
        except TimeoutError:
            raise PublishFailed(
                f"the broker did not confirm within {self._confirm_timeout:g} s"
            ) from None
        except (
            aiormq.exceptions.AMQPError,
            aiormq.exceptions.ChannelInvalidStateError,
            OSError,
        ) as error:
            raise PublishFailed(f"the broker cannot be reached: {error!r}") from None

    async def _on_reply(self, message: aio_pika.abc.AbstractIncomingMessage) -> None:
        try:
            outcome = OutcomeMessage.model_validate_json(message.body)
        except ValidationError:
            logger.warning(
                "malformed outcome dropped: correlation_id=%s body=%r",
                message.correlation_id,
                message.body[:200],
            )
            return
        try:
            await self._on_outcome(outcome, message.correlation_id)
        except Exception:
            # One outcome that cannot be routed must not stop the consumer of
            # every other one. The client still gets it from the database (D-102).
            logger.exception(
                "outcome not routed: order_id=%s correlation_id=%s",
                outcome.order_id,
                message.correlation_id,
            )
