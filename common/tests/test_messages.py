"""The message models agree with docs/contract.md and refuse what the contract refuses."""

import re
from collections.abc import Callable
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from guichet_common.messages import (
    ErrorReply,
    OutcomeMessage,
    OutcomeReply,
    PurchaseMessage,
    PurchaseRequest,
    QueuedReply,
    StatusQuery,
    StatusReply,
    StockReply,
    parse_client_message,
    parse_gateway_message,
)
from pydantic import BaseModel, ValidationError

CONTRACT = Path(__file__).resolve().parents[2] / "docs" / "contract.md"
EXAMPLE = re.compile(r"<!-- example: (\S+) -->\n```json\n(.*?)\n```", re.DOTALL)

PARSERS: dict[str, Callable[[str], BaseModel]] = {
    "client": parse_client_message,
    "gateway": parse_gateway_message,
    "http-stock": StockReply.model_validate_json,
    "amqp-purchase": PurchaseMessage.model_validate_json,
    "amqp-outcome": OutcomeMessage.model_validate_json,
}

# Every model must have at least one example in the contract.
MODELS_BY_SET: dict[str, set[type[BaseModel]]] = {
    "client": {PurchaseRequest, StatusQuery},
    "gateway": {QueuedReply, OutcomeReply, StatusReply, ErrorReply},
    "http-stock": {StockReply},
    "amqp-purchase": {PurchaseMessage},
    "amqp-outcome": {OutcomeMessage},
}

ORDER_ID = "0b7e2a4c-5f1d-4c7a-9a43-2f3c1d9e8b10"


def contract_examples() -> list[tuple[str, str]]:
    text = CONTRACT.read_text(encoding="utf-8")
    examples = [(m.group(1), m.group(2)) for m in EXAMPLE.finditer(text)]
    # A JSON block without its marker line would escape the test.
    assert len(examples) == text.count("```json"), "a JSON example has no marker"
    return examples


def test_every_contract_example_matches_its_model() -> None:
    seen: dict[str, set[type[BaseModel]]] = {name: set() for name in PARSERS}
    for model_set, example in contract_examples():
        assert model_set in PARSERS, f"unknown example set {model_set!r}"
        message = PARSERS[model_set](example)
        seen[model_set].add(type(message))
    assert seen == MODELS_BY_SET


def test_purchase_roundtrip_keeps_order_id() -> None:
    order_id = uuid4()
    decoded = parse_client_message(PurchaseRequest(order_id=order_id).to_json())
    assert isinstance(decoded, PurchaseRequest)
    assert decoded.order_id == order_id


def test_every_gateway_message_roundtrips() -> None:
    order_id = uuid4()
    messages: list[QueuedReply | OutcomeReply | StatusReply | ErrorReply] = [
        QueuedReply(order_id=order_id),
        OutcomeReply(order_id=order_id, result="rejected"),
        StatusReply(order_id=order_id, state="pending"),
        ErrorReply(order_id=order_id, code="publish_failed", message="no confirm"),
        ErrorReply(code="invalid_message", message="not JSON"),
    ]
    for message in messages:
        assert parse_gateway_message(message.to_json()) == message


def test_error_without_order_id_leaves_the_field_out() -> None:
    encoded = ErrorReply(code="invalid_message", message="not JSON").to_json()
    assert "order_id" not in encoded


@pytest.mark.parametrize(
    "order_id", ["", "abc", "0b7e2a4c-5f1d-4c7a-9a43", "12345", "null"]
)
def test_order_id_must_be_a_uuid(order_id: str) -> None:
    with pytest.raises(ValidationError):
        parse_client_message(f'{{"type": "purchase", "order_id": "{order_id}"}}')


@pytest.mark.parametrize("message_type", ["queued", "outcome", "error", "buy", ""])
def test_unknown_message_type_is_refused(message_type: str) -> None:
    frame = f'{{"type": "{message_type}", "order_id": "{ORDER_ID}"}}'
    with pytest.raises(ValidationError):
        parse_client_message(frame)


def test_gateway_parser_refuses_a_client_message() -> None:
    with pytest.raises(ValidationError):
        parse_gateway_message(f'{{"type": "purchase", "order_id": "{ORDER_ID}"}}')


@pytest.mark.parametrize(
    "frame",
    [
        '{"type": "purchase"}',
        '{"type": "status"}',
        f'{{"order_id": "{ORDER_ID}"}}',
    ],
)
def test_missing_field_is_refused(frame: str) -> None:
    with pytest.raises(ValidationError):
        parse_client_message(frame)


def test_extra_field_is_refused() -> None:
    frame = f'{{"type": "purchase", "order_id": "{ORDER_ID}", "quantity": 2}}'
    with pytest.raises(ValidationError):
        parse_client_message(frame)


@pytest.mark.parametrize(
    "frame", ["not json", "", "{", "[]", '"purchase"', "42", b"\xff\xfe"]
)
def test_non_json_frame_is_refused(frame: str | bytes) -> None:
    # Only ValidationError may escape: the gateway catches it and answers error.
    with pytest.raises(ValidationError):
        parse_client_message(frame)


def test_result_accepts_only_the_two_outcomes() -> None:
    for result in ("confirmed", "rejected"):
        OutcomeMessage.model_validate({"order_id": ORDER_ID, "result": result})
        OutcomeReply.model_validate({"order_id": ORDER_ID, "result": result})
    for result in ("pending", "CONFIRMED", "sold", ""):
        with pytest.raises(ValidationError):
            OutcomeMessage.model_validate({"order_id": ORDER_ID, "result": result})
        with pytest.raises(ValidationError):
            OutcomeReply.model_validate({"order_id": ORDER_ID, "result": result})


def test_status_state_accepts_only_the_three_states() -> None:
    for state in ("confirmed", "rejected", "pending"):
        StatusReply.model_validate({"order_id": ORDER_ID, "state": state})
    with pytest.raises(ValidationError):
        StatusReply.model_validate({"order_id": ORDER_ID, "state": "queued"})


def test_error_code_accepts_only_the_two_codes() -> None:
    for code in ("invalid_message", "publish_failed"):
        ErrorReply.model_validate({"code": code, "message": "m"})
    with pytest.raises(ValidationError):
        ErrorReply.model_validate({"code": "timeout", "message": "m"})


def test_amqp_purchase_body_holds_only_the_order_id() -> None:
    body = PurchaseMessage(order_id=UUID(ORDER_ID)).to_json()
    assert body == f'{{"order_id":"{ORDER_ID}"}}'
    with pytest.raises(ValidationError):
        PurchaseMessage.model_validate_json(
            f'{{"type": "purchase", "order_id": "{ORDER_ID}"}}'
        )


def test_stock_reply_roundtrips() -> None:
    stock = StockReply(total=100, remaining=42)
    assert stock.to_json() == '{"total":100,"remaining":42}'
    assert StockReply.model_validate_json(stock.to_json()) == stock


@pytest.mark.parametrize(
    "body",
    [
        '{"total": 100}',
        '{"total": 100, "remaining": -1}',
        '{"total": -1, "remaining": 0}',
        '{"total": 100, "remaining": 42, "extra": 1}',
        '{"total": 100, "remaining": 4.5}',
    ],
)
def test_stock_reply_refuses_what_the_contract_refuses(body: str) -> None:
    with pytest.raises(ValidationError):
        StockReply.model_validate_json(body)
