"""The worker: consume the purchase queue, decide, commit, acknowledge (D-003).

Main loop (PLAN-03):

1. Connect to PostgreSQL, then to RabbitMQ with a heartbeat of 10 s (D-016),
   with the reconnecting connection of aio-pika (D-093).
2. Set the prefetch to 1, declare the purchase queue with the arguments from
   ``guichet_common.queues``, consume it with manual acknowledgement (INV-4).
3. For each purchase message: run the transaction, commit, publish the outcome
   to ``reply_to``, then acknowledge (INV-3, D-009, D-056).

Both workers run the same code. The queue has single active consumer, so the
broker delivers to one of them; the other waits as standby and needs no
special code (D-005).

The broker's client runs each delivery callback as a task of the channel and
cancels it when the channel closes. A transaction must not be cut that way:
the callback only hands the message to the worker's own processing task, which
finishes what it started even when the broker connection is lost (D-093).
"""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from typing import Literal
from uuid import UUID

import aio_pika
import aio_pika.abc
import aiormq.abc
import aiormq.exceptions
import asyncpg
from guichet_common.messages import (
    CONTENT_TYPE,
    OutcomeMessage,
    PurchaseMessage,
    Result,
)
from guichet_common.queues import (
    PREFETCH_COUNT,
    PURCHASE_QUEUE,
    PURCHASE_QUEUE_DURABLE,
    purchase_queue_arguments,
)
from pydantic import ValidationError

from guichet_worker.settings import TX_DELAY_SECONDS, Settings
from guichet_worker.transaction import Decision, decide

logger = logging.getLogger(__name__)

HEARTBEAT_SECONDS = 10
"""RabbitMQ heartbeat timeout (D-016)."""

DATABASE_RETRY_SECONDS = 1.0
"""Delay between two attempts while PostgreSQL is unreachable (D-056)."""

type Event = Literal["received", "committed", "published", "acknowledged"]
type Observer = Callable[[Event, UUID], Awaitable[None]]
"""Called at each step of a purchase. Tests use it to see the order of steps."""

# Errors that mean PostgreSQL cannot be reached or dropped the connection.
# Any other database error is a fault: it stops the worker (05, error handling).
_DATABASE_UNREACHABLE = (
    OSError,
    asyncpg.PostgresConnectionError,
    asyncpg.InterfaceError,
    asyncpg.exceptions.OperatorInterventionError,
)

# Errors of a publish or an acknowledgement on a channel that is gone.
_BROKER_GONE = (
    aiormq.exceptions.AMQPError,
    aiormq.exceptions.ChannelInvalidStateError,
)


async def connect_broker(url: str) -> aio_pika.abc.AbstractRobustConnection:
    """Connect to RabbitMQ with a heartbeat of 10 s, reconnecting after a loss."""
    connection = await aio_pika.connect_robust(url, heartbeat=HEARTBEAT_SECONDS)
    logger.info("connected to the broker")
    return connection


class _Stopping(Exception):
    """A stop was requested while the worker waited for PostgreSQL."""


class Worker:
    """One worker process: active or standby, as the broker decides."""

    def __init__(self, settings: Settings, *, observer: Observer | None = None):
        self._settings = settings
        self._observer = observer
        self._stop = asyncio.Event()
        self._deliveries: asyncio.Queue[aio_pika.abc.AbstractIncomingMessage] = (
            asyncio.Queue()
        )
        self._database: asyncpg.Connection | None = None
        self.consuming = asyncio.Event()
        """Set once the worker is registered as a consumer of the purchase queue."""

    def stop(self) -> None:
        """Ask the worker to stop (``SIGTERM``). ``run`` then returns.

        The worker stops taking purchases, finishes and acknowledges the one in
        hand, closes both connections and returns. A purchase waiting for an
        unreachable PostgreSQL is left unacknowledged, so the broker gives it to
        the standby.
        """
        self._stop.set()

    async def run(self) -> None:
        """Run until ``stop`` is called. A fault is raised to the caller."""
        if self._settings.tx_delay_seconds > 0:
            logger.warning(
                "%s is %s: every transaction is held open that long, "
                "for the zombie worker scenario only (D-069)",
                TX_DELAY_SECONDS,
                self._settings.tx_delay_seconds,
            )
        try:
            self._database = await self._connect_database()
        except _Stopping:
            logger.info("worker stopped before connecting to the database")
            return
        connection = await connect_broker(self._settings.amqp_url)
        try:
            # Publisher confirms tell the worker when an outcome found no
            # reply queue (D-098).
            channel = await connection.channel(publisher_confirms=True)
            await channel.set_qos(prefetch_count=PREFETCH_COUNT)
            queue = await channel.declare_queue(
                PURCHASE_QUEUE,
                durable=PURCHASE_QUEUE_DURABLE,
                arguments=purchase_queue_arguments(),
            )
            consumer_tag = await queue.consume(self._deliveries.put, no_ack=False)
            logger.info(
                "consuming %s with prefetch %d, active or standby as the broker decides",
                PURCHASE_QUEUE,
                PREFETCH_COUNT,
            )
            self.consuming.set()
            await self._process_until_stopped(connection, queue, consumer_tag)
        finally:
            await connection.close()
            await self._close_database()
        logger.info("worker stopped")

    async def _process_until_stopped(
        self,
        connection: aio_pika.abc.AbstractRobustConnection,
        queue: aio_pika.abc.AbstractQueue,
        consumer_tag: str,
    ) -> None:
        processor = asyncio.create_task(self._process_deliveries())
        stopping = asyncio.create_task(self._stop.wait())
        try:
            await asyncio.wait(
                {processor, stopping}, return_when=asyncio.FIRST_COMPLETED
            )
            if processor.done():
                processor.result()  # Raises the fault that ended processing.
                return
            logger.info("stop requested: no new purchase is taken")
            # While the broker is unreachable no delivery can arrive, and a
            # cancel would wait for the reconnection.
            if connection.connected.is_set():
                try:
                    await queue.cancel(consumer_tag)
                except _BROKER_GONE as error:
                    logger.warning("broker connection lost while stopping: %r", error)
            # Finish the purchase in hand, and one the broker sent before the
            # cancel took effect.
            finishing = asyncio.create_task(self._deliveries.join())
            await asyncio.wait(
                {processor, finishing}, return_when=asyncio.FIRST_COMPLETED
            )
            finishing.cancel()
            if processor.done():
                processor.result()
        finally:
            processor.cancel()
            stopping.cancel()

    async def _process_deliveries(self) -> None:
        while True:
            message = await self._deliveries.get()
            try:
                await self._handle(message)
            finally:
                self._deliveries.task_done()

    async def _handle(self, message: aio_pika.abc.AbstractIncomingMessage) -> None:
        try:
            purchase = PurchaseMessage.model_validate_json(message.body)
        except ValidationError as error:
            await self._reject_malformed(message, error)
            return
        order_id = purchase.order_id
        correlation_id = message.correlation_id
        logger.info(
            "purchase received: order_id=%s correlation_id=%s redelivered=%s",
            order_id,
            correlation_id,
            message.redelivered,
        )
        await self._notify("received", order_id)

        try:
            decision = await self._decide(order_id)
        except _Stopping:
            logger.warning(
                "stopping while the database is unreachable, the purchase is "
                "left unacknowledged for the standby: order_id=%s correlation_id=%s",
                order_id,
                correlation_id,
            )
            return
        if decision.stored:
            logger.info(
                "order already decided, stored result kept: order_id=%s result=%s",
                order_id,
                decision.result,
            )
        else:
            logger.info(
                "order committed: order_id=%s result=%s", order_id, decision.result
            )
        await self._notify("committed", order_id)

        try:
            await self._publish_outcome(message, order_id, decision.result)
            await message.ack()
        except _BROKER_GONE as error:
            # The commit holds. The broker redelivers the message, and the
            # transaction then finds the stored result, which is published
            # again (zombie case, D-056, D-093).
            logger.warning(
                "broker connection lost after the commit, the message will be "
                "redelivered: order_id=%s correlation_id=%s error=%r",
                order_id,
                correlation_id,
                error,
            )
            return
        logger.info(
            "purchase acknowledged: order_id=%s correlation_id=%s",
            order_id,
            correlation_id,
        )
        await self._notify("acknowledged", order_id)

    async def _reject_malformed(
        self, message: aio_pika.abc.AbstractIncomingMessage, error: ValidationError
    ) -> None:
        """Drop a message that can never be processed, so it does not block the queue.

        Rejected without requeue, with no dead-letter queue (D-056).
        """
        logger.error(
            "malformed purchase message rejected without requeue: "
            "message_id=%s correlation_id=%s body=%r errors=%s",
            message.message_id,
            message.correlation_id,
            message.body[:200],
            "; ".join(detail["msg"] for detail in error.errors()),
        )
        try:
            await message.reject(requeue=False)
        except _BROKER_GONE as gone:
            logger.warning(
                "broker connection lost before the malformed message was "
                "rejected, it will be redelivered: correlation_id=%s error=%r",
                message.correlation_id,
                gone,
            )

    async def _publish_outcome(
        self,
        message: aio_pika.abc.AbstractIncomingMessage,
        order_id: UUID,
        result: Result,
    ) -> None:
        """Send the outcome to the gateway that published the purchase (D-009)."""
        if not message.reply_to:
            logger.warning(
                "purchase without reply_to, outcome not published: "
                "order_id=%s correlation_id=%s",
                order_id,
                message.correlation_id,
            )
            return
        outcome = aio_pika.Message(
            body=OutcomeMessage(order_id=order_id, result=result).to_json().encode(),
            content_type=CONTENT_TYPE,
            correlation_id=message.correlation_id,
            # A lost outcome is recovered by the status query (D-010, D-054).
            delivery_mode=aio_pika.DeliveryMode.NOT_PERSISTENT,
        )
        # Published on the channel the purchase came from. If that channel is
        # gone this fails at once, instead of waiting for a reconnection; the
        # redelivery publishes it again. Mandatory, and confirmed: RabbitMQ
        # returns an outcome whose reply queue is gone (D-094, D-098).
        try:
            confirmation = await message.channel.basic_publish(
                outcome.body,
                routing_key=message.reply_to,
                properties=outcome.properties,
                mandatory=True,
            )
        except aiormq.exceptions.DeliveryError as error:
            # The broker refused the outcome but the channel is alive. The
            # purchase is still acknowledged, or it would block the queue.
            logger.warning(
                "outcome refused by the broker: order_id=%s correlation_id=%s "
                "reply_to=%s error=%r",
                order_id,
                message.correlation_id,
                message.reply_to,
                error,
            )
            return
        if isinstance(confirmation, aiormq.abc.DeliveredMessage):
            # Its gateway is gone. The outcome is in the database, and the
            # client reads it with a status query after reconnecting (D-010).
            logger.warning(
                "outcome returned, reply queue %s does not exist: "
                "order_id=%s correlation_id=%s",
                message.reply_to,
                order_id,
                message.correlation_id,
            )
            return
        logger.info(
            "outcome published: order_id=%s correlation_id=%s reply_to=%s result=%s",
            order_id,
            message.correlation_id,
            message.reply_to,
            result,
        )
        await self._notify("published", order_id)

    async def _decide(self, order_id: UUID) -> Decision:
        """Run the transaction, retrying every 1 s while PostgreSQL is unreachable.

        The message stays unacknowledged meanwhile, so nothing is lost and the
        broker does not count a redelivery against the delivery limit (D-056).
        """
        while True:
            if self._database is None or self._database.is_closed():
                self._database = await self._connect_database()
            try:
                return await decide(
                    self._database,
                    order_id,
                    delay_seconds=self._settings.tx_delay_seconds,
                )
            except _DATABASE_UNREACHABLE as error:
                logger.warning(
                    "database unreachable, purchase kept unacknowledged, "
                    "retry in %s s: order_id=%s error=%r",
                    DATABASE_RETRY_SECONDS,
                    order_id,
                    error,
                )
                self._database.terminate()
                self._database = None
                await self._pause_before_retry()

    async def _connect_database(self) -> asyncpg.Connection:
        while True:
            try:
                connection = await asyncpg.connect(self._settings.database_url)
            except _DATABASE_UNREACHABLE as error:
                logger.warning(
                    "database unreachable, retry in %s s: error=%r",
                    DATABASE_RETRY_SECONDS,
                    error,
                )
                await self._pause_before_retry()
            else:
                logger.info("connected to the database")
                return connection

    async def _pause_before_retry(self) -> None:
        """Wait 1 s before the next attempt. Raises ``_Stopping`` on a stop."""
        try:
            await asyncio.wait_for(self._stop.wait(), DATABASE_RETRY_SECONDS)
        except TimeoutError:
            return
        raise _Stopping

    async def _close_database(self) -> None:
        if self._database is not None and not self._database.is_closed():
            await self._database.close()
        self._database = None

    async def _notify(self, event: Event, order_id: UUID) -> None:
        if self._observer is not None:
            await self._observer(event, order_id)
