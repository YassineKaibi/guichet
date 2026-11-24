"""The verifier: counts the clients' results and compares them with the database (D-112).

The database is the truth (R-25). The counting is pure, so it is tested without
containers; ``read_sale`` takes the snapshot it counts against, with one
read-only transaction, so the read-only role of the gateways is enough.
"""

from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass, field
from uuid import UUID

import asyncpg
from guichet_common.messages import Result

from guichet_simulator.client import ClientResult


class SaleNotReadyError(RuntimeError):
    """The sale has no stock row, or was not reset before the run."""


@dataclass(frozen=True)
class SaleSnapshot:
    """``stock`` and ``orders`` as read in one transaction."""

    total: int
    remaining: int
    orders: dict[UUID, Result]
    rows: int


@dataclass(frozen=True)
class Check:
    name: str
    passed: bool


@dataclass(frozen=True)
class Verdict:
    clients: int
    confirmed: int
    rejected: int
    unanswered: Counter[str]
    duplicates: int
    mismatches: int
    database_confirmed: int
    database_rejected: int
    other_orders: int
    total: int
    remaining: int
    checks: list[Check] = field(default_factory=list)

    @property
    def unanswered_total(self) -> int:
        return sum(self.unanswered.values())

    @property
    def passed(self) -> bool:
        return all(check.passed for check in self.checks)


def verify(results: Sequence[ClientResult], sale: SaleSnapshot) -> Verdict:
    """Count ``results`` and check them against ``sale``."""
    confirmed = [r.order_id for r in results if r.result == "confirmed"]
    rejected = sum(1 for r in results if r.result == "rejected")
    unanswered: Counter[str] = Counter(
        r.unanswered for r in results if r.unanswered is not None
    )
    duplicates = len(confirmed) - len(set(confirmed)) + sale.rows - len(sale.orders)
    mismatches = sum(
        1
        for r in results
        if r.result is not None and sale.orders.get(r.order_id) != r.result
    )
    sent = {r.order_id for r in results}
    database = Counter(sale.orders.values())
    in_database = database["confirmed"]
    unanswered_total = sum(unanswered.values())
    checks = [
        Check("unanswered is 0", unanswered_total == 0),
        Check("duplicates is 0", duplicates == 0),
        Check("every client result matches the database", mismatches == 0),
        Check(
            "confirmed in the database at most the stock (INV-1)",
            in_database <= sale.total,
        ),
        Check(
            "confirmed in the database equals total minus remaining",
            in_database == sale.total - sale.remaining,
        ),
        Check(
            "confirmed in the database equals the smaller of the stock and the orders",
            in_database == min(sale.total, len(sale.orders)),
        ),
    ]
    return Verdict(
        clients=len(results),
        confirmed=len(confirmed),
        rejected=rejected,
        unanswered=unanswered,
        duplicates=duplicates,
        mismatches=mismatches,
        database_confirmed=in_database,
        database_rejected=database["rejected"],
        other_orders=len(set(sale.orders) - sent),
        total=sale.total,
        remaining=sale.remaining,
        checks=checks,
    )


async def read_sale(database_url: str) -> SaleSnapshot:
    """Read ``stock`` and every order in one read-only repeatable read transaction."""
    connection = await asyncpg.connect(database_url)
    try:
        async with connection.transaction(isolation="repeatable_read", readonly=True):
            stock = await connection.fetchrow("SELECT total, remaining FROM stock")
            rows = await connection.fetch("SELECT order_id, result FROM orders")
    finally:
        await connection.close()
    if stock is None:
        raise SaleNotReadyError("the stock table has no row: reset the sale first")
    return SaleSnapshot(
        total=stock["total"],
        remaining=stock["remaining"],
        orders={row["order_id"]: row["result"] for row in rows},
        rows=len(rows),
    )


async def check_sale_is_reset(database_url: str) -> SaleSnapshot:
    """The sale before the run. Raises ``SaleNotReadyError`` when it is not reset."""
    sale = await read_sale(database_url)
    if sale.rows:
        raise SaleNotReadyError(
            f"orders already holds {sale.rows} rows: reset the sale first (reset.sql)"
        )
    return sale
