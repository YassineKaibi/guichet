"""One simulated client, following the client side of the contract (D-110).

The client generates its order id (D-007), connects during the connection
phase, waits for the burst, sends ``purchase`` and waits for its outcome. When
its socket closes it reconnects to the next gateway and asks for the status of
its order (D-010), or sends the purchase again with the same order id if it
was never told ``queued``. It ends in exactly one state: ``confirmed``,
``rejected``, or unanswered with a reason. It never gives up silently.
"""

import asyncio
import logging
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Literal
from uuid import UUID, uuid4

from guichet_common.messages import (
    ErrorReply,
    OutcomeReply,
    PurchaseRequest,
    QueuedReply,
    Result,
    StatusQuery,
    StatusReply,
    parse_gateway_message,
)
from pydantic import ValidationError
from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed, InvalidHandshake

logger = logging.getLogger(__name__)

type Unanswered = Literal["no_connection", "deadline", "invalid_message"]
"""Why a client ended without an outcome (D-110)."""

GIVE_UP_AFTER_SECONDS = 30.0
"""A client stops trying to connect this long after the connection phase."""

RETRY_DELAY_SECONDS = 1.0
"""Wait before a reconnection, a connection retry or a purchase retry."""


@dataclass
class Rush:
    """What every client of one run shares: the gateways, the phases, the burst."""

    urls: Sequence[str]
    clients: int
    connect_seconds: float
    deadline_seconds: float
    give_up_after: float = GIVE_UP_AFTER_SECONDS
    retry_delay: float = RETRY_DELAY_SECONDS
    started_at: float = 0.0
    burst_at: float | None = None
    arrived: int = 0
    go: asyncio.Event = field(default_factory=asyncio.Event)

    def start(self) -> None:
        self.started_at = asyncio.get_running_loop().time()

    @property
    def connect_until(self) -> float:
        return self.started_at + self.connect_seconds + self.give_up_after

    @property
    def deadline_at(self) -> float:
        assert self.burst_at is not None, "the deadline starts with the burst"
        return self.burst_at + self.deadline_seconds

    def slot(self, index: int) -> float:
        """When client ``index`` makes its first connection attempt."""
        return self.started_at + index * self.connect_seconds / max(self.clients, 1)

    def arrive(self) -> None:
        """A client is connected or gave up. The last one starts the burst."""
        self.arrived += 1
        if self.arrived >= self.clients and not self.go.is_set():
            self.burst_at = asyncio.get_running_loop().time()
            self.go.set()


@dataclass
class ClientResult:
    """Everything one client saw, in loop time."""

    order_id: UUID
    result: Result | None = None
    unanswered: Unanswered | None = None
    connected_at: float | None = None
    queued_at: float | None = None
    outcome_at: float | None = None
    failed_connects: int = 0
    reconnections: int = 0
    publish_failed: int = 0


class Client:
    def __init__(self, rush: Rush, index: int, order_id: UUID | None = None):
        self._rush = rush
        self._url = index
        self._index = index
        self._queued = False
        self._arrived = False
        self.result = ClientResult(order_id or uuid4())

    async def run(self) -> ClientResult:
        try:
            await self._run()
        finally:
            if not self._arrived:
                self._arrive()
        return self.result

    def _arrive(self) -> None:
        self._arrived = True
        self._rush.arrive()

    def _now(self) -> float:
        return asyncio.get_running_loop().time()

    async def _run(self) -> None:
        rush = self._rush
        await asyncio.sleep(max(0.0, rush.slot(self._index) - self._now()))
        connection = await self._connect(rush.connect_until)
        self._arrive()
        if connection is None:
            self._give_up("no_connection")
            return
        self.result.connected_at = self._now()
        await rush.go.wait()
        deadline = rush.deadline_at
        try:
            while True:
                if connection is None:
                    await self._sleep_until(deadline, rush.retry_delay)
                    self._url += 1
                    connection = await self._connect(deadline)
                    if connection is None:
                        raise TimeoutError
                    self.result.reconnections += 1
                try:
                    async with connection:
                        if await self._exchange(connection, deadline):
                            return
                except ConnectionClosed:
                    logger.debug("order %s: socket closed", self.result.order_id)
                connection = None
        except TimeoutError:
            self._give_up("deadline")

    async def _connect(self, deadline: float) -> ClientConnection | None:
        """A connection to the current gateway, retried until ``deadline``."""
        while True:
            urls = self._rush.urls
            url = urls[self._url % len(urls)]
            try:
                async with asyncio.timeout_at(deadline):
                    return await connect(url)
            except (OSError, InvalidHandshake, TimeoutError) as error:
                if self._now() >= deadline:
                    return None
                self.result.failed_connects += 1
                logger.debug("connection to %s failed: %r", url, error)
            if self._now() + self._rush.retry_delay >= deadline:
                return None
            await asyncio.sleep(self._rush.retry_delay)
            self._url += 1

    async def _exchange(self, connection: ClientConnection, deadline: float) -> bool:
        """Ask, then read answers until an outcome. True when the client is done."""
        order_id = self.result.order_id
        first = StatusQuery if self._queued else PurchaseRequest
        await connection.send(first(order_id=order_id).to_json())
        while True:
            async with asyncio.timeout_at(deadline):
                frame = await connection.recv()
            try:
                message = parse_gateway_message(frame)
            except ValidationError:
                logger.error("order %s: invalid frame %r", order_id, frame)
                self._give_up("invalid_message")
                return True
            match message:
                case QueuedReply():
                    if not self._queued:
                        self._queued = True
                        self.result.queued_at = self._now()
                case OutcomeReply(result=result):
                    self._decide(result)
                    return True
                case StatusReply(state="pending"):
                    pass
                case StatusReply(state="confirmed" | "rejected" as state):
                    self._decide(state)
                    return True
                case ErrorReply(code="publish_failed"):
                    self.result.publish_failed += 1
                    await self._sleep_until(deadline, self._rush.retry_delay)
                    await connection.send(PurchaseRequest(order_id=order_id).to_json())
                case ErrorReply(code=code, message=text):
                    logger.error("order %s: error %s: %s", order_id, code, text)
                    self._give_up("invalid_message")
                    return True

    async def _sleep_until(self, deadline: float, seconds: float) -> None:
        if self._now() + seconds >= deadline:
            raise TimeoutError
        await asyncio.sleep(seconds)

    def _decide(self, result: Result) -> None:
        self.result.result = result
        self.result.outcome_at = self._now()

    def _give_up(self, reason: Unanswered) -> None:
        self.result.unanswered = reason
        logger.warning("order %s: unanswered (%s)", self.result.order_id, reason)


async def run_client(
    rush: Rush, index: int, order_id: UUID | None = None
) -> ClientResult:
    """Run client ``index`` of ``rush`` to its end."""
    return await Client(rush, index, order_id).run()
