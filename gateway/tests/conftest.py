"""Fixtures of the gateway tests (05, "Fixtures"; D-106, D-108).

Each test gets a sale database of its own and a broker without a purchase
queue. Gateways run as a real uvicorn server inside the test's event loop, or
as a separate process started with the D-099 flags when a test must kill one
or read its exit code. Clients are ``websockets`` clients. The real worker of
WP-03 runs in the test's event loop for the end-to-end tests.

Test files are imported without packages, so they cannot import from this
file at run time. The helpers they call are given as fixtures.
"""

import asyncio
import json
import os
import signal
import socket
import sys
import urllib.error
import urllib.request
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol
from urllib.parse import urlsplit
from uuid import UUID, uuid4

import aio_pika
import aio_pika.abc
import asyncpg
import pytest
import pytest_asyncio
import uvicorn
import websockets
from guichet_common.messages import CONTENT_TYPE, OutcomeMessage, Result
from guichet_common.queues import PURCHASE_QUEUE
from guichet_common.sql import schema_sql
from guichet_gateway.app import create_app
from guichet_gateway.broker import CONFIRM_TIMEOUT_SECONDS
from guichet_gateway.settings import Settings
from guichet_worker.consumer import Worker
from guichet_worker.settings import Settings as WorkerSettings
from websockets.asyncio.client import ClientConnection

UVICORN_FLAGS = [
    "--workers",
    "1",
    "--ws-ping-interval",
    "20",
    "--ws-ping-timeout",
    "20",
]
"""The flags of the D-099 command, after the host and the port."""

# Database side of the tests.


@dataclass(frozen=True)
class Sale:
    """A database of its own, with the schema loaded and a stock set."""

    url: str

    async def connect(self) -> asyncpg.Connection:
        return await asyncpg.connect(self.url)

    async def execute(self, query: str, *args: object) -> None:
        connection = await self.connect()
        try:
            await connection.execute(query, *args)
        finally:
            await connection.close()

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

    async def record(self, order_id: UUID, result: Result) -> None:
        """Write an order as a worker would have committed it."""
        await self.execute(
            "INSERT INTO orders (order_id, result) VALUES ($1, $2)", order_id, result
        )

    async def remaining(self) -> int:
        connection = await self.connect()
        try:
            value = await connection.fetchval("SELECT remaining FROM stock")
        finally:
            await connection.close()
        assert isinstance(value, int)
        return value


@pytest_asyncio.fixture
async def sale(postgres_url: str) -> AsyncIterator[Sale]:
    """A new database on the session PostgreSQL 17, with a stock of 100."""
    name = f"test_{uuid4().hex}"
    admin = await asyncpg.connect(postgres_url)
    try:
        await admin.execute(f'CREATE DATABASE "{name}"')
        sale = Sale(urlsplit(postgres_url)._replace(path=f"/{name}").geturl())
        await sale.execute(schema_sql())
        await sale.set_stock(100)
        yield sale
        # A gateway under test may still hold a connection.
        await admin.execute(f'DROP DATABASE "{name}" WITH (FORCE)')
    finally:
        await admin.close()


# Broker side of the tests.


@dataclass(frozen=True)
class Broker:
    """The session RabbitMQ, seen by the test."""

    url: str
    channel: aio_pika.abc.AbstractChannel

    async def publish_outcome(
        self, reply_queue: str, order_id: UUID, result: Result
    ) -> None:
        """Publish an outcome as the worker does (docs/contract.md)."""
        message = aio_pika.Message(
            body=OutcomeMessage(order_id=order_id, result=result).to_json().encode(),
            content_type=CONTENT_TYPE,
            correlation_id=str(order_id),
        )
        await self.channel.default_exchange.publish(message, routing_key=reply_queue)

    async def ready_count(self) -> int:
        """Messages waiting in the purchase queue."""
        queue = await self.channel.declare_queue(PURCHASE_QUEUE, passive=True)
        count = queue.declaration_result.message_count
        assert count is not None
        return count

    async def delete_purchase_queue(self) -> None:
        await self.channel.queue_delete(PURCHASE_QUEUE)

    async def take_purchases(
        self, count: int = 1, timeout: float = 15.0
    ) -> list[aio_pika.abc.AbstractIncomingMessage]:
        """The next ``count`` purchase messages, taken by one consumer of the test.

        RabbitMQ refuses ``basic.get`` on a quorum queue with single active
        consumer, so the test consumes it like a worker would. One consumer
        takes them all: the broker may push several at once.
        """
        queue = await self.channel.declare_queue(PURCHASE_QUEUE, passive=True)
        box: asyncio.Queue[aio_pika.abc.AbstractIncomingMessage] = asyncio.Queue()
        tag = await queue.consume(box.put, no_ack=True)
        try:
            async with asyncio.timeout(timeout):
                return [await box.get() for _ in range(count)]
        finally:
            await queue.cancel(tag)


@pytest_asyncio.fixture
async def broker(rabbitmq_url: str) -> AsyncIterator[Broker]:
    """The session RabbitMQ with no purchase queue: each test starts empty."""
    connection = await aio_pika.connect(rabbitmq_url)
    try:
        async with connection.channel() as channel:
            await channel.queue_delete(PURCHASE_QUEUE)
        channel = await connection.channel()
        yield Broker(rabbitmq_url, channel)
        async with connection.channel() as cleanup:
            await cleanup.queue_delete(PURCHASE_QUEUE)
    finally:
        await connection.close()


# Gateways in the test's event loop.


@dataclass
class RunningGateway:
    name: str
    server: uvicorn.Server
    task: asyncio.Task[None]
    port: int

    @property
    def ws_url(self) -> str:
        return f"ws://127.0.0.1:{self.port}/ws"

    @property
    def http_url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    @property
    def reply_queue(self) -> str:
        return f"replies.{self.name}"

    async def stop(self) -> None:
        self.server.should_exit = True
        await asyncio.wait_for(self.task, 15)


class StartGateway(Protocol):
    async def __call__(
        self,
        name: str = "app1",
        *,
        amqp_url: str | None = None,
        database_url: str | None = None,
        confirm_timeout: float = CONFIRM_TIMEOUT_SECONDS,
    ) -> RunningGateway: ...


@pytest_asyncio.fixture
async def start_gateway(sale: Sale, broker: Broker) -> AsyncIterator[StartGateway]:
    """Start gateways on the test's sale and broker. All are stopped at the end."""
    running: list[RunningGateway] = []

    async def start(
        name: str = "app1",
        *,
        amqp_url: str | None = None,
        database_url: str | None = None,
        confirm_timeout: float = CONFIRM_TIMEOUT_SECONDS,
    ) -> RunningGateway:
        settings = Settings(
            amqp_url=amqp_url or broker.url,
            database_url=database_url or sale.url,
            gateway_name=name,
        )
        app = create_app(lambda: settings, confirm_timeout=confirm_timeout)
        config = uvicorn.Config(
            app,
            host="127.0.0.1",
            port=0,
            lifespan="on",
            ws_ping_interval=20,
            ws_ping_timeout=20,
            log_config=None,
        )
        server = uvicorn.Server(config)
        task = asyncio.create_task(server.serve())
        async with asyncio.timeout(15):
            while not server.started:
                if task.done():
                    task.result()
                    raise AssertionError(f"gateway {name} did not start")
                await asyncio.sleep(0.02)
        port = server.servers[0].sockets[0].getsockname()[1]
        started = RunningGateway(name, server, task, port)
        running.append(started)
        return started

    yield start
    for each in running:
        each.server.should_exit = True
    for each in running:
        try:
            await asyncio.wait_for(each.task, 15)
        except TimeoutError:
            each.task.cancel()


# Gateways as separate processes, started with the flags of D-099 (D-108).


@dataclass
class GatewayProcess:
    name: str
    process: asyncio.subprocess.Process
    port: int
    log: Path

    @property
    def ws_url(self) -> str:
        return f"ws://127.0.0.1:{self.port}/ws"

    def output(self) -> str:
        return self.log.read_text(encoding="utf-8", errors="replace")

    async def kill(self) -> None:
        """``SIGKILL``: the process dies without closing anything."""
        self.process.send_signal(signal.SIGKILL)
        await self.process.wait()

    async def exit_code(self, timeout: float = 30.0) -> int:
        return await asyncio.wait_for(self.process.wait(), timeout)


def _free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port: int = probe.getsockname()[1]
        return port


class SpawnGateway(Protocol):
    async def __call__(
        self,
        name: str = "app1",
        *,
        amqp_url: str | None = None,
        database_url: str | None = None,
        wait_ready: bool = True,
    ) -> GatewayProcess: ...


@pytest_asyncio.fixture
async def spawn_gateway(
    sale: Sale, broker: Broker, tmp_path: Path
) -> AsyncIterator[SpawnGateway]:
    """Start gateway processes. Every one still running is killed at the end."""
    spawned: list[GatewayProcess] = []

    async def spawn(
        name: str = "app1",
        *,
        amqp_url: str | None = None,
        database_url: str | None = None,
        wait_ready: bool = True,
    ) -> GatewayProcess:
        port = _free_port()
        log = tmp_path / f"gateway-{name}-{port}.log"
        environ = {
            **os.environ,
            "GUICHET_AMQP_URL": amqp_url or broker.url,
            "GUICHET_DATABASE_URL": database_url or sale.url,
            "GUICHET_GATEWAY_NAME": name,
        }
        with log.open("wb") as output:
            process = await asyncio.create_subprocess_exec(
                sys.executable,
                "-m",
                "uvicorn",
                "guichet_gateway.app:app",
                "--host",
                "127.0.0.1",
                "--port",
                str(port),
                *UVICORN_FLAGS,
                env=environ,
                stdout=output,
                stderr=asyncio.subprocess.STDOUT,
            )
        started = GatewayProcess(name, process, port, log)
        spawned.append(started)
        if wait_ready:
            async with asyncio.timeout(30):
                while "Application startup complete" not in started.output():
                    if process.returncode is not None:
                        raise AssertionError(
                            f"gateway {name} exited:\n{started.output()}"
                        )
                    await asyncio.sleep(0.05)
        return started

    yield spawn
    for each in spawned:
        if each.process.returncode is None:
            each.process.send_signal(signal.SIGKILL)
            await each.process.wait()


# WebSocket and HTTP clients.


class Client:
    """One WebSocket client of the contract."""

    def __init__(self, connection: ClientConnection) -> None:
        self.connection = connection

    async def send(self, message: dict[str, Any] | str | bytes) -> None:
        if isinstance(message, dict):
            message = json.dumps(message)
        await self.connection.send(message)

    async def purchase(self, order_id: UUID) -> None:
        await self.send({"type": "purchase", "order_id": str(order_id)})

    async def status(self, order_id: UUID) -> None:
        await self.send({"type": "status", "order_id": str(order_id)})

    async def receive(self, timeout: float = 15.0) -> dict[str, Any]:
        frame = await asyncio.wait_for(self.connection.recv(), timeout)
        message: dict[str, Any] = json.loads(frame)
        return message

    async def nothing_within(self, seconds: float) -> bool:
        """``True`` when no frame arrives within ``seconds``."""
        try:
            frame = await asyncio.wait_for(self.connection.recv(), seconds)
        except TimeoutError:
            return True
        raise AssertionError(f"unexpected frame: {frame!r}")

    async def close(self) -> None:
        await self.connection.close()


@dataclass
class Clients:
    opened: list[Client] = field(default_factory=list)

    async def __call__(self, url: str) -> Client:
        client = Client(await websockets.connect(url, open_timeout=15))
        self.opened.append(client)
        return client


@pytest_asyncio.fixture
async def connect() -> AsyncIterator[Clients]:
    """Open WebSocket clients. All are closed at the end."""
    clients = Clients()
    yield clients
    for each in clients.opened:
        await each.close()


@dataclass(frozen=True)
class HttpAnswer:
    status: int
    content_type: str
    body: bytes

    def json(self) -> Any:
        return json.loads(self.body)


def _get(url: str) -> HttpAnswer:
    try:
        with urllib.request.urlopen(url, timeout=15) as answer:
            return HttpAnswer(
                answer.status, answer.headers.get_content_type(), answer.read()
            )
    except urllib.error.HTTPError as error:
        return HttpAnswer(error.code, error.headers.get_content_type(), error.read())


class HttpGet(Protocol):
    async def __call__(self, url: str) -> HttpAnswer: ...


@pytest.fixture
def http_get() -> HttpGet:
    async def get(url: str) -> HttpAnswer:
        return await asyncio.to_thread(_get, url)

    return get


# The real worker of WP-03, for the end-to-end tests.


@dataclass(frozen=True)
class RunningWorker:
    worker: Worker
    task: asyncio.Task[None]

    async def stop(self) -> None:
        self.worker.stop()
        await asyncio.wait_for(self.task, 15)


class StartWorker(Protocol):
    async def __call__(self) -> RunningWorker: ...


@pytest_asyncio.fixture
async def start_worker(sale: Sale, broker: Broker) -> AsyncIterator[StartWorker]:
    running: list[RunningWorker] = []

    async def start() -> RunningWorker:
        worker = Worker(WorkerSettings(amqp_url=broker.url, database_url=sale.url))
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


# Waiting on a condition.


async def _until(check: Callable[[], bool], timeout: float = 15.0) -> None:
    async with asyncio.timeout(timeout):
        while not check():
            await asyncio.sleep(0.02)


class Until(Protocol):
    async def __call__(self, check: Callable[[], bool], timeout: float = 15.0) -> None:
        """Wait until ``check`` holds. Fails the test after ``timeout`` seconds."""


@pytest.fixture
def until() -> Until:
    return _until


# A TCP relay, copied from the worker tests (D-108), with a hold of the
# server's answers: it cuts a gateway from the broker or the database, or
# keeps the broker's confirms from reaching it.


class Relay:
    """Forwards TCP connections to a server, until the test cuts it."""

    def __init__(self, host: str, port: int) -> None:
        self._target = (host, port)
        self._server: asyncio.Server | None = None
        self._writers: set[asyncio.StreamWriter] = set()
        self._answers_flow = asyncio.Event()
        self._answers_flow.set()
        self.port = 0

    @property
    def is_cut(self) -> bool:
        return self._server is None

    def url(self, url: str) -> str:
        """``url`` with its address replaced by the relay's."""
        parts = urlsplit(url)
        account = parts.netloc.rpartition("@")[0]
        return parts._replace(netloc=f"{account}@127.0.0.1:{self.port}").geturl()

    def hold(self) -> None:
        """Keep what the server sends from reaching the client, until ``release``."""
        self._answers_flow.clear()

    def release(self) -> None:
        self._answers_flow.set()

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
                _pipe(client_reader, server_writer, None),
                _pipe(server_reader, client_writer, self._answers_flow),
            )
        finally:
            self._writers.difference_update({client_writer, server_writer})


async def _pipe(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    flow: asyncio.Event | None,
) -> None:
    try:
        while data := await reader.read(65536):
            if flow is not None:
                await flow.wait()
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
        each.release()
        if not each.is_cut:
            await each.cut()
