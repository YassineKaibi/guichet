"""Which open WebSocket waits for which order (D-106).

The table maps an order id to the socket that last sent ``purchase`` or
``status`` for it. An outcome, from the reply queue or found in the database
(D-102), goes to that socket and the entry is removed. With no entry (a
duplicate outcome, a client that is gone, an order of another gateway) the
outcome is logged and dropped: it never raises (PLAN-03, D-056).

Each socket sends under its own lock. The gateway registers an order and sends
``queued`` while holding that lock, so an outcome that arrives meanwhile waits
and the client always reads ``queued`` before ``outcome``.
"""

import asyncio
import itertools
import logging
from collections.abc import Awaitable, Callable
from uuid import UUID

from guichet_common.messages import (
    ErrorReply,
    OutcomeReply,
    QueuedReply,
    Result,
    StatusReply,
)
from starlette.websockets import WebSocketDisconnect, WebSocketDisconnected

logger = logging.getLogger(__name__)

type Reply = QueuedReply | OutcomeReply | StatusReply | ErrorReply

CLOSED_SOCKET_ERRORS = (WebSocketDisconnect, WebSocketDisconnected, OSError)
"""What a send to a socket that has just closed raises."""

_numbers = itertools.count(1)


class ClientSocket:
    """One open WebSocket, seen by the routing table."""

    def __init__(self, send_text: Callable[[str], Awaitable[None]]) -> None:
        self._send_text = send_text
        self.lock = asyncio.Lock()
        self.number = next(_numbers)
        """Shown in the logs, to follow one connection."""
        self.waiting: set[UUID] = set()
        """Orders whose entry may point to this socket."""
        self.closed = False

    async def send(self, reply: Reply) -> bool:
        """Send under the lock. ``False`` when the socket is already closed."""
        async with self.lock:
            return await self.send_locked(reply)

    async def send_locked(self, reply: Reply) -> bool:
        """Send while the caller holds ``lock``."""
        if self.closed:
            return False
        try:
            await self._send_text(reply.to_json())
        except CLOSED_SOCKET_ERRORS:
            self.closed = True
            return False
        return True


class Routes:
    """The table of waited orders of one gateway."""

    def __init__(self) -> None:
        self._sockets: dict[UUID, ClientSocket] = {}

    def __len__(self) -> int:
        return len(self._sockets)

    def waited(self) -> list[UUID]:
        """Every order an open socket waits on (D-102)."""
        return list(self._sockets)

    async def wait_and_send(
        self, order_id: UUID, client: ClientSocket, reply: Reply
    ) -> bool:
        """Make ``client`` the socket of ``order_id``, then send ``reply``.

        Both happen under the socket's lock, so an outcome for this order is
        sent after ``reply``, never before.
        """
        async with client.lock:
            self._sockets[order_id] = client
            client.waiting.add(order_id)
            return await client.send_locked(reply)

    async def deliver(
        self,
        order_id: UUID,
        result: Result,
        *,
        source: str,
        correlation_id: str | None = None,
    ) -> bool:
        """Send the outcome to the socket waiting for it, if there is one."""
        client = self._sockets.pop(order_id, None)
        if client is None:
            logger.info(
                "outcome dropped, no socket waits for it: order_id=%s "
                "correlation_id=%s source=%s",
                order_id,
                correlation_id,
                source,
            )
            return False
        client.waiting.discard(order_id)
        sent = await client.send(OutcomeReply(order_id=order_id, result=result))
        if sent:
            logger.info(
                "outcome sent: order_id=%s correlation_id=%s result=%s "
                "source=%s socket=%d",
                order_id,
                correlation_id,
                result,
                source,
                client.number,
            )
        else:
            logger.info(
                "outcome dropped, socket closed: order_id=%s correlation_id=%s "
                "source=%s socket=%d",
                order_id,
                correlation_id,
                source,
                client.number,
            )
        return sent

    def forget(self, client: ClientSocket) -> None:
        """Remove the entries of a socket that closed."""
        client.closed = True
        for order_id in client.waiting:
            if self._sockets.get(order_id) is client:
                del self._sockets[order_id]
        client.waiting.clear()
