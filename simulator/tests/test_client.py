"""One client against a small server in the test playing the gateway (D-114)."""

import json
from collections.abc import Awaitable, Callable
from uuid import uuid4

import pytest
from guichet_simulator.client import Rush, run_client
from websockets.asyncio.server import ServerConnection, serve

pytestmark = pytest.mark.asyncio

type Handler = Callable[[ServerConnection], Awaitable[None]]


def _rush(url: str, deadline: float = 5.0) -> Rush:
    rush = Rush(
        urls=[url],
        clients=1,
        connect_seconds=0,
        deadline_seconds=deadline,
        retry_delay=0.05,
    )
    rush.start()
    return rush


async def test_client_without_outcome_is_unanswered_at_the_deadline() -> None:
    async def queued_then_silent(socket: ServerConnection) -> None:
        request = json.loads(await socket.recv())
        await socket.send(
            json.dumps({"type": "queued", "order_id": request["order_id"]})
        )
        await socket.wait_closed()

    async with serve(queued_then_silent, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        result = await run_client(_rush(f"ws://127.0.0.1:{port}", deadline=0.5), 0)

    assert result.queued_at is not None
    assert result.result is None
    assert result.unanswered == "deadline"


async def test_client_cut_after_queued_reconnects_and_reads_its_outcome_by_status() -> (
    None
):
    seen: list[dict[str, str]] = []

    async def gateway(socket: ServerConnection) -> None:
        request = json.loads(await socket.recv())
        seen.append(request)
        order_id = request["order_id"]
        if request["type"] == "purchase":
            await socket.send(json.dumps({"type": "queued", "order_id": order_id}))
            return  # the gateway dies: the socket closes without an outcome
        await socket.send(
            json.dumps({"type": "status", "order_id": order_id, "state": "confirmed"})
        )

    order_id = uuid4()
    async with serve(gateway, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        result = await run_client(_rush(f"ws://127.0.0.1:{port}"), 0, order_id)

    assert [message["type"] for message in seen] == ["purchase", "status"]
    assert {message["order_id"] for message in seen} == {str(order_id)}
    assert result.reconnections == 1
    assert result.result == "confirmed"
    assert result.unanswered is None
