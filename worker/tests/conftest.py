"""Fixtures of the worker tests (05, "Fixtures").

Each test gets a sale database of its own and a broker without a purchase
queue. Workers run inside the test's event loop, so a test can observe the
steps of each purchase and cut a worker's connections at a chosen step.
"""

import asyncio
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass
from typing import Protocol
from urllib.parse import urlsplit
from uuid import UUID, uuid4

import aio_pika
import aio_pika.abc
import asyncpg
import pytest
import pytest_asyncio
from guichet_common.messages import CONTENT_TYPE, PurchaseMessage
from guichet_common.queues import (
    PURCHASE_QUEUE,
    PURCHASE_QUEUE_DURABLE,
    REPLY_QUEUE_EXCLUSIVE,
    purchase_queue_arguments,
)
from guichet_common.sql import schema_sql
from guichet_worker.consumer import Event, Observer, Worker
from guichet_worker.settings import Settings


@dataclass(frozen=True)
class Totals:
    """What the database says about a sale."""

    confirmed: int
    rejected: int
    orders: int
    distinct_order_ids: int
    remaining: int


@dataclass(frozen=True)
class Sale:
    """A database of its own, with the schema loaded and a stock set."""

    url: str

    async def connect(self) -> asyncpg.Connection:
        return await asyncpg.connect(self.url)

    async def set_stock(self, stock: int) -> None:
        connection = await self.connect()
        try:
            async with connection.transaction():
                await connection.execute("TRUNCATE orders")
                await connection.execute("DELETE FROM stock")
                await connection.execute(
                    "INSERT INTO stock (total, remaining) VALUES ($1, $1)", stock
                )
        finally:
            await connection.close()

    async def totals(self) -> Totals:
        connection = await self.connect()
        try:
            row = await connection.fetchrow(
                """
                SELECT
                    count(*) FILTER (WHERE result = 'confirmed') AS confirmed,
                    count(*) FILTER (WHERE result = 'rejected') AS rejected,
                    count(*) AS orders,
                    count(DISTINCT order_id) AS distinct_order_ids,
                    (SELECT remaining FROM stock) AS remaining
                FROM orders
                """
            )
        finally:
            await connection.close()
        assert row is not None
        return Totals(**dict(row))


@pytest_asyncio.fixture
async def sale(postgres_url: str) -> AsyncIterator[Sale]:
    """A new database on the session PostgreSQL 17, with a stock of 100."""
    name = f"test_{uuid4().hex}"
    admin = await asyncpg.connect(postgres_url)
    try:
        await admin.execute(f'CREATE DATABASE "{name}"')
        sale = Sale(urlsplit(postgres_url)._replace(path=f"/{name}").geturl())
        connection = await sale.connect()
        try:
            await connection.execute(schema_sql())
        finally:
            await connection.close()
        await sale.set_stock(100)
        yield sale
        # A worker under test may still hold a connection.
        await admin.execute(f'DROP DATABASE "{name}" WITH (FORCE)')
    finally:
        await admin.close()


# Broker side of the tests.


@dataclass(frozen=True)
class Broker:
    """The session RabbitMQ, seen as a gateway would see it."""

    url: str
    channel: aio_pika.abc.AbstractChannel

    async def publish(
        self,
        order_id: UUID,
        *,
        reply_to: str | None = None,
        body: bytes | None = None,
    ) -> None:
        """Publish a purchase message as a gateway does (docs/contract.md)."""
        message = aio_pika.Message(
            body=PurchaseMessage(order_id=order_id).to_json().encode()
            if body is None
            else body,
            content_type=CONTENT_TYPE,
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            message_id=str(order_id),
            correlation_id=str(order_id),
            reply_to=reply_to,
        )
        await self.channel.default_exchange.publish(message, routing_key=PURCHASE_QUEUE)

    async def declare_purchase_queue(self) -> None:
        """Declare the queue as every process does, so a publish is not dropped."""
        await self.channel.declare_queue(
            PURCHASE_QUEUE,
            durable=PURCHASE_QUEUE_DURABLE,
            arguments=purchase_queue_arguments(),
        )

    async def ready_count(self) -> int:
        """Messages in the purchase queue that no worker holds."""
        queue = await self.channel.declare_queue(PURCHASE_QUEUE, passive=True)
        count = queue.declaration_result.message_count
        assert count is not None
        return count

    async def consumer_count(self) -> int:
        queue = await self.channel.declare_queue(PURCHASE_QUEUE, passive=True)
        count = queue.declaration_result.consumer_count
        assert count is not None
        return count

    async def next_message(
        self, queue: aio_pika.abc.AbstractQueue, timeout: float = 15.0
    ) -> aio_pika.abc.AbstractIncomingMessage:
        """The next message of ``queue``, acknowledged on receipt."""
        async with asyncio.timeout(timeout):
            while True:
                message = await queue.get(no_ack=True, fail=False)
                if message is not None:
                    return message
                await asyncio.sleep(0.02)

    async def reply_queue(self, name: str) -> aio_pika.abc.AbstractQueue:
        """An exclusive reply queue, as a gateway declares it (D-055)."""
        return await self.channel.declare_queue(name, exclusive=REPLY_QUEUE_EXCLUSIVE)


async def _delete_purchase_queue(connection: aio_pika.abc.AbstractConnection) -> None:
    async with connection.channel() as channel:
        await channel.queue_delete(PURCHASE_QUEUE)


@pytest_asyncio.fixture
async def broker(rabbitmq_url: str) -> AsyncIterator[Broker]:
    """The session RabbitMQ with no purchase queue: each test starts empty."""
    connection = await aio_pika.connect(rabbitmq_url)
    try:
        await _delete_purchase_queue(connection)
        channel = await connection.channel()
        yield Broker(rabbitmq_url, channel)
        await _delete_purchase_queue(connection)
    finally:
        await connection.close()


# Workers run in the test's event loop.


class Recorder:
    """An observer that records the steps of every purchase, in order."""

    def __init__(self, name: str = "worker") -> None:
        self.name = name
        self.events: list[tuple[Event, UUID]] = []

    async def __call__(self, event: Event, order_id: UUID) -> None:
        self.events.append((event, order_id))

    def steps(self, order_id: UUID) -> list[Event]:
        return [event for event, seen in self.events if seen == order_id]

    def count(self, event: Event) -> int:
        return sum(1 for seen, _ in self.events if seen == event)


async def _until(check: Callable[[], bool], timeout: float = 15.0) -> None:
    async with asyncio.timeout(timeout):
        while not check():
            await asyncio.sleep(0.02)


class Until(Protocol):
    async def __call__(self, check: Callable[[], bool], timeout: float = 15.0) -> None:
        """Wait until ``check`` holds. Fails the test after ``timeout`` seconds."""


# Test files are imported without packages, so they cannot import from this
# file at run time. The helpers they call are given as fixtures.


@pytest.fixture
def until() -> Until:
    return _until


@pytest.fixture
def recorder() -> Callable[[str], Recorder]:
    """Make a new recorder, one per worker."""
    return Recorder


@dataclass(frozen=True)
class RunningWorker:
    worker: Worker
    task: asyncio.Task[None]

    async def stop(self, timeout: float = 15.0) -> None:
        self.worker.stop()
        await asyncio.wait_for(self.task, timeout)


class StartWorker(Protocol):
    async def __call__(
        self,
        *,
        observer: Observer | None = None,
        amqp_url: str | None = None,
        database_url: str | None = None,
        tx_delay_seconds: float = 0.0,
    ) -> RunningWorker: ...


@pytest_asyncio.fixture
async def start_worker(sale: Sale, broker: Broker) -> AsyncIterator[StartWorker]:
    """Start workers on the test's sale and broker. All are stopped at the end."""
    running: list[RunningWorker] = []

    async def start(
        *,
        observer: Observer | None = None,
        amqp_url: str | None = None,
        database_url: str | None = None,
        tx_delay_seconds: float = 0.0,
    ) -> RunningWorker:
        settings = Settings(
            amqp_url=amqp_url or broker.url,
            database_url=database_url or sale.url,
            tx_delay_seconds=tx_delay_seconds,
        )
        worker = Worker(settings, observer=observer)
        task = asyncio.create_task(worker.run())
        started = RunningWorker(worker, task)
        running.append(started)
        consuming = asyncio.create_task(worker.consuming.wait())
        await asyncio.wait(
            {task, consuming}, timeout=15, return_when=asyncio.FIRST_COMPLETED
        )
        consuming.cancel()
        if task.done():
            task.result()
        assert worker.consuming.is_set(), "the worker did not start consuming"
        return started

    yield start
    for each in running:
        each.worker.stop()
    for each in running:
        try:
            await asyncio.wait_for(each.task, 15)
        except TimeoutError:
            each.task.cancel()


# A TCP relay, to cut a worker from the broker or the database for real.


class Relay:
    """Forwards TCP connections to a server, until the test cuts it."""

    def __init__(self, host: str, port: int) -> None:
        self._target = (host, port)
        self._server: asyncio.Server | None = None
        self._writers: set[asyncio.StreamWriter] = set()
        self.port = 0

    @property
    def is_cut(self) -> bool:
        return self._server is None

    def url(self, url: str) -> str:
        """``url`` with its address replaced by the relay's."""
        parts = urlsplit(url)
        account = parts.netloc.rpartition("@")[0]
        return parts._replace(netloc=f"{account}@127.0.0.1:{self.port}").geturl()

    async def start(self) -> None:
        """Listen, on the same port as before after a cut."""
        self._server = await asyncio.start_server(self._forward, "127.0.0.1", self.port)
        self.port = self._server.sockets[0].getsockname()[1]

    async def cut(self) -> None:
        """Refuse new connections and drop the open ones, as a dead server would."""
        server = self._server
        assert server is not None
        server.close()
        self._server = None
        for writer in list(self._writers):
            writer.transport.abort()
        await server.wait_closed()

    async def _forward(
        self, client_reader: asyncio.StreamReader, client_writer: asyncio.StreamWriter
    ) -> None:
        try:
            server_reader, server_writer = await asyncio.open_connection(*self._target)
        except OSError:
            client_writer.transport.abort()
            return
        self._writers.update({client_writer, server_writer})
        try:
            await asyncio.gather(
                _pipe(client_reader, server_writer), _pipe(server_reader, client_writer)
            )
        finally:
            self._writers.difference_update({client_writer, server_writer})


async def _pipe(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
        while data := await reader.read(65536):
            writer.write(data)
            await writer.drain()
    except OSError:
        pass
    finally:
        writer.transport.abort()


class MakeRelay(Protocol):
    async def __call__(self, url: str) -> Relay: ...


@pytest_asyncio.fixture
async def relay() -> AsyncIterator[MakeRelay]:
    """Start a relay to the server of a URL. Every relay is cut at the end."""
    relays: list[Relay] = []

    async def make(url: str) -> Relay:
        parts = urlsplit(url)
        assert parts.hostname is not None and parts.port is not None
        started = Relay(parts.hostname, parts.port)
        await started.start()
        relays.append(started)
        return started

    yield make
    for each in relays:
        if not each.is_cut:
            await each.cut()
