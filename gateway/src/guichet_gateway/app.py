"""The gateway application, served by uvicorn as one process (D-003, INV-6).

Run it with the command of D-099, every graded setting on the command line::

    uv run uvicorn guichet_gateway.app:app --host 127.0.0.1 --port 8000 \\
        --workers 1 --ws-ping-interval 20 --ws-ping-timeout 20

At start the gateway opens its read-only database pool and its broker
connection. If either cannot be reached, or a setting is missing, the startup
fails and uvicorn exits with a non-zero code, so systemd restarts it (D-103).

Endpoints (D-100): ``GET /`` the page (D-105), ``GET /stock`` the stock kept by
the ticker (D-101), 503 before its first read (D-103), and the WebSocket
``/ws`` (docs/contract.md):

- ``purchase``: publish, wait for the broker's confirm, then ``queued``
  (INV-5); without a confirm, ``error`` ``publish_failed``.
- ``status``: the stored result read from PostgreSQL, or ``pending`` and the
  order is watched until its row appears (D-057, D-102). With the database
  unreachable, also ``pending`` (D-103).
- Any frame the contract refuses: ``error`` ``invalid_message``, and the socket
  stays open.
"""

import asyncio
import json
import logging
import os
import sys
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from importlib.resources import files
from uuid import UUID

from fastapi import FastAPI, Request, Response, WebSocket
from fastapi.responses import HTMLResponse
from guichet_common.messages import (
    ErrorReply,
    OutcomeMessage,
    PurchaseRequest,
    QueuedReply,
    StatusReply,
    StockReply,
    parse_client_message,
)
from pydantic import ValidationError

from guichet_gateway.broker import CONFIRM_TIMEOUT_SECONDS, Broker, PublishFailed
from guichet_gateway.database import UNREACHABLE, Database
from guichet_gateway.routing import ClientSocket, Routes
from guichet_gateway.settings import Settings, SettingsError
from guichet_gateway.ticker import Ticker

LOG_FORMAT = "%(asctime)s %(levelname)s %(name)s %(message)s"
"""Format of every log line, written to standard output (D-031, D-097)."""

logger = logging.getLogger("guichet_gateway")

NO_STORE = {"Cache-Control": "no-store"}
"""The stock changes every second: no cache may keep it."""


@dataclass
class Gateway:
    """What one running gateway holds."""

    settings: Settings
    database: Database
    broker: Broker
    routes: Routes
    ticker: Ticker

    async def handle(self, client: ClientSocket, frame: str | bytes) -> None:
        """Answer one frame of a client."""
        try:
            request = parse_client_message(frame)
        except ValidationError:
            await self._refuse(client, frame)
            return
        if isinstance(request, PurchaseRequest):
            await self._purchase(client, request.order_id)
        else:
            await self._status(client, request.order_id)

    async def _purchase(self, client: ClientSocket, order_id: UUID) -> None:
        try:
            await self.broker.publish_purchase(order_id)
        except PublishFailed as error:
            logger.warning(
                "purchase not queued: order_id=%s correlation_id=%s cause=%s",
                order_id,
                order_id,
                error,
            )
            await client.send(
                ErrorReply(order_id=order_id, code="publish_failed", message=str(error))
            )
            return
        # Only now, after the broker's confirm, is the order queued (INV-5).
        await self.routes.wait_and_send(
            order_id, client, QueuedReply(order_id=order_id)
        )
        logger.info(
            "purchase queued: order_id=%s correlation_id=%s socket=%d",
            order_id,
            order_id,
            client.number,
        )

    async def _status(self, client: ClientSocket, order_id: UUID) -> None:
        try:
            result = await self.database.result_of(order_id)
        except UNREACHABLE as error:
            # The order is watched: its outcome is pushed when the database
            # answers again (D-103).
            logger.error(
                "status read failed, answered pending: order_id=%s error=%r",
                order_id,
                error,
            )
            result = None
        if result is not None:
            await client.send(StatusReply(order_id=order_id, state=result))
            logger.info("status sent: order_id=%s state=%s", order_id, result)
            return
        await self.routes.wait_and_send(
            order_id, client, StatusReply(order_id=order_id, state="pending")
        )
        logger.info("status sent: order_id=%s state=pending", order_id)

    async def _refuse(self, client: ClientSocket, frame: str | bytes) -> None:
        try:
            data = json.loads(frame)
        except ValueError:
            order_id, message = None, "the frame is not JSON"
        else:
            order_id = _order_id_in(data)
            message = "the frame is not a purchase or status message of the contract"
        logger.info(
            "frame refused: order_id=%s socket=%d reason=%s",
            order_id,
            client.number,
            message,
        )
        await client.send(
            ErrorReply(order_id=order_id, code="invalid_message", message=message)
        )

    async def on_outcome(
        self, outcome: OutcomeMessage, correlation_id: str | None
    ) -> None:
        """An outcome from the reply queue."""
        await self.routes.deliver(
            outcome.order_id,
            outcome.result,
            source="reply queue",
            correlation_id=correlation_id,
        )


def _order_id_in(data: object) -> UUID | None:
    """The order id of a refused frame, when it carries a valid one (D-054)."""
    if not isinstance(data, dict):
        return None
    value = data.get("order_id")
    if not isinstance(value, str):
        return None
    try:
        return UUID(value)
    except ValueError:
        return None


def create_app(
    load_settings: Callable[[], Settings] | None = None,
    *,
    confirm_timeout: float = CONFIRM_TIMEOUT_SECONDS,
) -> FastAPI:
    """Build the application. Tests give their own settings and confirm timeout."""

    def from_environment() -> Settings:
        return Settings.from_environment(os.environ)

    load = load_settings or from_environment

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        # Under uvicorn, only uvicorn's own loggers have a handler. In the
        # tests, pytest's handlers are already there and this does nothing.
        logging.basicConfig(level=logging.INFO, stream=sys.stdout, format=LOG_FORMAT)
        try:
            settings = load()
        except SettingsError as error:
            logger.error("cannot start: %s", error)
            raise
        database = await Database.open(settings.database_url)
        try:
            routes = Routes()
            ticker = Ticker(database, routes)
            gateway: Gateway | None = None

            async def on_outcome(
                outcome: OutcomeMessage, correlation_id: str | None
            ) -> None:
                if gateway is not None:
                    await gateway.on_outcome(outcome, correlation_id)

            broker = Broker(
                settings.amqp_url,
                settings.reply_queue,
                on_outcome,
                confirm_timeout=confirm_timeout,
            )
            await broker.open()
            try:
                gateway = Gateway(settings, database, broker, routes, ticker)
                app.state.gateway = gateway
                # The stock is read once before the first request is served.
                await ticker.tick()
                ticking = asyncio.create_task(ticker.run())
                logger.info(
                    "gateway %s ready, reply queue %s",
                    settings.gateway_name,
                    settings.reply_queue,
                )
                try:
                    yield
                finally:
                    ticking.cancel()
                    with suppress(asyncio.CancelledError):
                        await ticking
            finally:
                await broker.close()
        finally:
            await database.close()
        logger.info("gateway %s stopped", settings.gateway_name)

    app = FastAPI(title="guichet gateway", lifespan=lifespan)
    page = (
        files("guichet_gateway")
        .joinpath("static/index.html")
        .read_text(encoding="utf-8")
    )

    @app.get("/", response_class=HTMLResponse)
    async def page_endpoint() -> HTMLResponse:
        return HTMLResponse(page)

    @app.get("/stock")
    async def stock_endpoint(request: Request) -> Response:
        gateway: Gateway = request.app.state.gateway
        stock = gateway.ticker.stock
        if stock is None:
            return Response(
                "the stock has not been read yet\n",
                status_code=503,
                media_type="text/plain",
                headers=NO_STORE,
            )
        reply = StockReply(total=stock.total, remaining=stock.remaining)
        return Response(
            reply.to_json(), media_type="application/json", headers=NO_STORE
        )

    @app.websocket("/ws")
    async def websocket_endpoint(websocket: WebSocket) -> None:
        gateway: Gateway = websocket.app.state.gateway
        await websocket.accept()
        client = ClientSocket(websocket.send_text)
        logger.info("socket %d open", client.number)
        try:
            while True:
                message = await websocket.receive()
                if message["type"] == "websocket.disconnect":
                    break
                frame = message.get("text")
                if frame is None:
                    frame = message.get("bytes") or b""
                await gateway.handle(client, frame)
        finally:
            gateway.routes.forget(client)
            logger.info("socket %d closed", client.number)

    return app


app = create_app()
"""The application of the D-099 command, configured from the environment."""
