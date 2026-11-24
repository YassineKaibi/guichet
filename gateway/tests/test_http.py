"""The page and the stock endpoint (D-067, D-100, D-101, D-103, D-105)."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

import pytest

if TYPE_CHECKING:
    from gateway.tests.conftest import HttpGet, Sale, StartGateway

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def test_stock_is_503_before_the_first_read(
    start_gateway: StartGateway, sale: Sale, http_get: HttpGet
) -> None:
    await sale.execute("DELETE FROM stock")
    gateway = await start_gateway()

    answer = await http_get(f"{gateway.http_url}/stock")

    assert answer.status == 503


async def test_stock_serves_the_value_kept_by_the_ticker(
    start_gateway: StartGateway, sale: Sale, http_get: HttpGet
) -> None:
    gateway = await start_gateway()
    answer = await http_get(f"{gateway.http_url}/stock")
    assert answer.status == 200
    assert answer.content_type == "application/json"
    assert answer.json() == {"total": 100, "remaining": 100}

    # A change in the database shows within about a second (D-101).
    await sale.execute("UPDATE stock SET remaining = 58")
    async with asyncio.timeout(10):
        while (await http_get(f"{gateway.http_url}/stock")).json()["remaining"] != 58:
            await asyncio.sleep(0.1)


async def test_page_is_served(start_gateway: StartGateway, http_get: HttpGet) -> None:
    gateway = await start_gateway()

    answer = await http_get(f"{gateway.http_url}/")

    assert answer.status == 200
    assert answer.content_type == "text/html"
    page = answer.body.decode("utf-8")
    assert '"/ws"' in page
    assert '"/stock"' in page
    assert "Acheter un billet" in page
    assert "localStorage" in page
    # Self-contained: no script, style or font from elsewhere (D-105).
    assert "http://" not in page
    assert "https://" not in page
