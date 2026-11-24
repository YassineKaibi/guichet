"""The verifier's counting and the descriptor check, without containers."""

from uuid import uuid4

import pytest
from guichet_simulator.client import ClientResult
from guichet_simulator.limits import DescriptorLimitError, ensure_descriptors
from guichet_simulator.verifier import SaleSnapshot, verify


def test_verifier_counts_results_and_a_duplicate_confirmed_order_id() -> None:
    sold, twice, refused, lost = uuid4(), uuid4(), uuid4(), uuid4()
    jury = uuid4()
    results = [
        ClientResult(sold, result="confirmed"),
        ClientResult(twice, result="confirmed"),
        ClientResult(twice, result="confirmed"),
        ClientResult(refused, result="rejected"),
        ClientResult(lost, unanswered="deadline"),
    ]
    sale = SaleSnapshot(
        total=3,
        remaining=0,
        orders={
            sold: "confirmed",
            twice: "confirmed",
            refused: "rejected",
            jury: "confirmed",
        },
        rows=4,
    )

    verdict = verify(results, sale)

    assert (verdict.confirmed, verdict.rejected) == (3, 1)
    assert verdict.duplicates == 1
    assert verdict.unanswered == {"deadline": 1}
    assert verdict.mismatches == 0
    assert (verdict.database_confirmed, verdict.database_rejected) == (3, 1)
    assert verdict.other_orders == 1
    failed = {check.name for check in verdict.checks if not check.passed}
    assert failed == {"unanswered is 0", "duplicates is 0"}
    assert not verdict.passed

    clean = verify(
        [
            ClientResult(sold, result="confirmed"),
            ClientResult(refused, result="rejected"),
        ],
        SaleSnapshot(1, 0, {sold: "confirmed", refused: "rejected"}, 2),
    )
    assert clean.passed


def test_simulator_refuses_to_start_below_the_descriptor_limit() -> None:
    raised: list[tuple[int, int]] = []

    with pytest.raises(DescriptorLimitError, match="ulimit -n 16384"):
        ensure_descriptors(5000, get=lambda: (1024, 4096), set=raised.append)
    assert raised == []

    assert (
        ensure_descriptors(5000, get=lambda: (1024, 524288), set=raised.append) == 5100
    )
    assert raised == [(5100, 524288)]
