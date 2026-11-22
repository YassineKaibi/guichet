"""The worker as a process: clean stop on SIGTERM and exit codes (PLAN-03)."""

from __future__ import annotations

import asyncio
import os
import signal
import sys
from collections.abc import Callable
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest

if TYPE_CHECKING:
    # pytest imports test files without packages, so the fixture types are
    # imported for the type checker only.
    from worker.tests.conftest import (
        Broker,
        MakeRelay,
        Recorder,
        Sale,
        StartWorker,
        Until,
    )


def _environment(**settings: str) -> dict[str, str]:
    environ = {k: v for k, v in os.environ.items() if not k.startswith("GUICHET_")}
    return {**environ, **settings}


class WorkerProcess:
    """``python -m guichet_worker`` with its standard output collected."""

    def __init__(self, process: asyncio.subprocess.Process) -> None:
        self.process = process
        self.lines: list[str] = []
        self._reader = asyncio.create_task(self._read())

    async def _read(self) -> None:
        assert self.process.stdout is not None
        async for line in self.process.stdout:
            self.lines.append(line.decode())

    @property
    def output(self) -> str:
        return "".join(self.lines)

    async def wait_for_line(self, text: str, timeout: float = 15.0) -> None:
        async with asyncio.timeout(timeout):
            while text not in self.output:
                assert self.process.returncode is None, self.output
                await asyncio.sleep(0.02)

    async def exit_code(self, timeout: float = 15.0) -> int:
        code = await asyncio.wait_for(self.process.wait(), timeout)
        await self._reader
        return code


async def _start(environ: dict[str, str]) -> WorkerProcess:
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "guichet_worker",
        env=environ,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )
    return WorkerProcess(process)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_sigterm_finishes_the_current_message(sale: Sale, broker: Broker) -> None:
    worker = await _start(
        _environment(GUICHET_AMQP_URL=broker.url, GUICHET_DATABASE_URL=sale.url)
    )
    try:
        await worker.wait_for_line("consuming purchases")

        # The test holds the stock row, so the worker's transaction waits on it.
        lock = await sale.connect()
        transaction = lock.transaction()
        await transaction.start()
        await lock.execute("SELECT * FROM stock FOR UPDATE")
        order_id = uuid4()
        await broker.publish(order_id)
        async with asyncio.timeout(15):
            while not await lock.fetchval(
                "SELECT count(*) FROM pg_stat_activity "
                "WHERE datname = current_database() AND wait_event_type = 'Lock'"
            ):
                await asyncio.sleep(0.02)

        # Stopped during the transaction: the worker does not exit yet.
        worker.process.send_signal(signal.SIGTERM)
        await worker.wait_for_line("stop requested")
        await asyncio.sleep(0.5)
        assert worker.process.returncode is None
        await transaction.rollback()
        await lock.close()

        # It commits, acknowledges, and exits with code 0.
        assert await worker.exit_code() == 0
    finally:
        if worker.process.returncode is None:
            worker.process.kill()
            await worker.process.wait()
    output = worker.output
    assert f"order committed: order_id={order_id} result=confirmed" in output
    assert f"purchase acknowledged: order_id={order_id}" in output
    assert "worker stopped" in output
    totals = await sale.totals()
    assert (totals.orders, totals.remaining) == (1, 99)
    assert await broker.ready_count() == 0
    assert await broker.consumer_count() == 0


@pytest.mark.integration
@pytest.mark.asyncio
async def test_stop_during_database_outage_leaves_the_message_for_the_standby(
    broker: Broker,
    sale: Sale,
    start_worker: StartWorker,
    recorder: Callable[[str], Recorder],
    relay: MakeRelay,
    until: Until,
) -> None:
    database = await relay(sale.url)
    record = recorder("worker")
    running = await start_worker(observer=record, database_url=database.url(sale.url))
    await database.cut()
    await broker.publish(uuid4())
    await until(lambda: record.count("received") == 1)

    # The stop does not wait for PostgreSQL: the message goes back to the queue.
    await running.stop(timeout=5)
    assert record.count("acknowledged") == 0
    async with asyncio.timeout(15):
        while await broker.ready_count() != 1:
            await asyncio.sleep(0.02)


@pytest.mark.asyncio
async def test_missing_setting_exits_with_code_2() -> None:
    worker = await _start(_environment())
    assert await worker.exit_code() == 2
    assert "cannot start: GUICHET_AMQP_URL is not set" in worker.output
