"""One run: connection phase, burst, wait, verify, report (D-065, D-110, D-112)."""

import asyncio
import logging
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass

from guichet_simulator.client import ClientResult, Rush, run_client
from guichet_simulator.verifier import (
    SaleSnapshot,
    Verdict,
    check_sale_is_reset,
    read_sale,
    verify,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Parameters:
    urls: Sequence[str]
    clients: int
    connect_seconds: float
    deadline_seconds: float


@dataclass(frozen=True)
class RunResult:
    parameters: Parameters
    before: SaleSnapshot
    rush: Rush
    results: list[ClientResult]
    finished_at: float
    verdict: Verdict


async def run_sale(parameters: Parameters, database_url: str) -> RunResult:
    """Run the sale. Raises ``SaleNotReadyError`` when it was not reset."""
    before = await check_sale_is_reset(database_url)
    rush = Rush(
        urls=parameters.urls,
        clients=parameters.clients,
        connect_seconds=parameters.connect_seconds,
        deadline_seconds=parameters.deadline_seconds,
    )
    rush.start()
    logger.info(
        "%d clients connect over %.0f s to %s",
        parameters.clients,
        parameters.connect_seconds,
        ", ".join(parameters.urls),
    )
    tasks = [
        asyncio.create_task(run_client(rush, i)) for i in range(parameters.clients)
    ]
    await rush.go.wait()
    logger.info("burst: %d clients send their purchase", parameters.clients)
    results = list(await asyncio.gather(*tasks))
    finished_at = asyncio.get_running_loop().time()
    verdict = verify(results, await read_sale(database_url))
    return RunResult(parameters, before, rush, results, finished_at, verdict)


def _span(times: list[float], origin: float) -> str:
    return f"{max(times) - origin:.2f} s" if times else "none"


def format_report(run: RunResult) -> str:
    """The run report, plain text (D-112)."""
    p, rush, results, v = run.parameters, run.rush, run.results, run.verdict
    burst = rush.burst_at if rush.burst_at is not None else rush.started_at
    connected = [r.connected_at for r in results if r.connected_at is not None]
    queued = [r.queued_at for r in results if r.queued_at is not None]
    outcomes = [r.outcome_at for r in results if r.outcome_at is not None]
    unanswered = ", ".join(f"{k} {n}" for k, n in sorted(v.unanswered.items()))
    by_url = Counter(p.urls[i % len(p.urls)] for i in range(p.clients))
    rate = len(outcomes) / (max(outcomes) - burst) if outcomes else 0.0
    lines = [
        "guichet run report",
        "",
        "Parameters",
        f"  clients            {p.clients}",
        f"  gateways           {', '.join(f'{u} ({n})' for u, n in by_url.items())}",
        f"  connection phase   {p.connect_seconds:g} s",
        f"  deadline           {p.deadline_seconds:g} s after the burst",
        f"  stock at start     {run.before.total}",
        "",
        "Timings",
        (
            f"  connected          {len(connected)} of {p.clients}, "
            f"last after {_span(connected, rush.started_at)}"
        ),
        f"  failed connection attempts  {sum(r.failed_connects for r in results)}",
        f"  burst to last queued        {_span(queued, burst)}",
        f"  burst to last outcome       {_span(outcomes, burst)}",
        f"  outcomes per second         {rate:.0f}",
        f"  whole run                   {run.finished_at - rush.started_at:.2f} s",
        f"  reconnections               {sum(r.reconnections for r in results)}",
        f"  publish_failed retries      {sum(r.publish_failed for r in results)}",
        "",
        "Verifier",
        f"  confirmed          {v.confirmed}",
        f"  rejected           {v.rejected}",
        f"  duplicates         {v.duplicates}",
        f"  unanswered         {v.unanswered_total}"
        + (f" ({unanswered})" if unanswered else ""),
        f"  mismatches         {v.mismatches}",
        (
            "  database           "
            f"{v.database_confirmed} confirmed, {v.database_rejected} rejected, "
            f"{v.other_orders} not from the simulator; "
            f"total {v.total}, remaining {v.remaining}"
        ),
        "",
    ]
    lines += [f"  [{'ok' if c.passed else 'FAILED'}] {c.name}" for c in v.checks]
    lines += ["", "PASSED" if v.passed else "FAILED"]
    return "\n".join(lines)
