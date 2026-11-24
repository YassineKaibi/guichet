"""Message models of the contract, on WebSocket and on AMQP (D-028, D-054).

The contract document is ``docs/contract.md``. Every message is one JSON object
in UTF-8. A message that fails validation raises ``pydantic.ValidationError``
and is never processed: that covers text that is not JSON, an unknown ``type``,
a missing or extra field, and an order id that is not a UUID.
"""

from typing import Annotated, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, NonNegativeInt, TypeAdapter

CONTENT_TYPE = "application/json"
"""``content_type`` of every AMQP message (D-054)."""

type Result = Literal["confirmed", "rejected"]
"""Outcome of an order (D-054)."""

type State = Literal["confirmed", "rejected", "pending"]
"""State of an order in a ``status`` reply. ``pending``: no row yet (D-057)."""

type ErrorCode = Literal["invalid_message", "publish_failed"]
"""Code of an ``error`` message (D-091)."""


class _Message(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    def to_json(self) -> str:
        """Encode as one JSON object, leaving out fields that are not known."""
        return self.model_dump_json(exclude_none=True)


# WebSocket, client to gateway.


class PurchaseRequest(_Message):
    """Ask for one ticket."""

    type: Literal["purchase"] = "purchase"
    order_id: UUID


class StatusQuery(_Message):
    """Ask for the state of an order, after a reconnection (D-010)."""

    type: Literal["status"] = "status"
    order_id: UUID


# WebSocket, gateway to client.


class QueuedReply(_Message):
    """The broker confirmed the publish (D-029, INV-5). Not an outcome."""

    type: Literal["queued"] = "queued"
    order_id: UUID


class OutcomeReply(_Message):
    """Final answer for an order."""

    type: Literal["outcome"] = "outcome"
    order_id: UUID
    result: Result


class StatusReply(_Message):
    """Answer to a ``status`` query, read from PostgreSQL (D-010, D-057)."""

    type: Literal["status"] = "status"
    order_id: UUID
    state: State


class ErrorReply(_Message):
    """The request could not be accepted (D-091)."""

    type: Literal["error"] = "error"
    order_id: UUID | None = None
    code: ErrorCode
    message: str


type ClientMessage = Annotated[
    PurchaseRequest | StatusQuery, Field(discriminator="type")
]
type GatewayMessage = Annotated[
    QueuedReply | OutcomeReply | StatusReply | ErrorReply,
    Field(discriminator="type"),
]

_client_message: TypeAdapter[ClientMessage] = TypeAdapter(ClientMessage)
_gateway_message: TypeAdapter[GatewayMessage] = TypeAdapter(GatewayMessage)


def parse_client_message(data: str | bytes) -> PurchaseRequest | StatusQuery:
    """Decode a WebSocket frame sent by a client. Raises ``ValidationError``."""
    return _client_message.validate_json(data)


def parse_gateway_message(
    data: str | bytes,
) -> QueuedReply | OutcomeReply | StatusReply | ErrorReply:
    """Decode a WebSocket frame sent by a gateway. Raises ``ValidationError``."""
    return _gateway_message.validate_json(data)


# HTTP, gateway to client.


class StockReply(_Message):
    """Body of ``GET /stock``: the stock last read by the gateway (D-100, D-101)."""

    total: NonNegativeInt
    remaining: NonNegativeInt


# AMQP bodies, between gateway and worker. Properties are in docs/contract.md.


class PurchaseMessage(_Message):
    """Body of a purchase message, published to the purchase queue."""

    order_id: UUID


class OutcomeMessage(_Message):
    """Body of an outcome message, published to the gateway's reply queue."""

    order_id: UUID
    result: Result
