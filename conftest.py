"""Session fixtures that start RabbitMQ and PostgreSQL with Testcontainers (D-081).

One broker and one database per test session. Tests that use them are marked
``integration`` and need a container runtime.
"""

from collections.abc import Callable, Iterator
from typing import NoReturn

import pytest
from docker.errors import DockerException
from testcontainers.community.postgres import PostgresContainer
from testcontainers.community.rabbitmq import RabbitMqContainer
from testcontainers.core.container import DockerContainer

RABBITMQ_IMAGE = "rabbitmq:4.0.5-management"  # D-051
POSTGRES_IMAGE = "postgres:17"  # D-082

# Dummy values that protect nothing (D-053, D-083).
DUMMY_USER = "guichet"
DUMMY_PASSWORD = "guichet"
DUMMY_DATABASE = "guichet"


def _fail_without_runtime(error: Exception) -> NoReturn:
    pytest.fail(
        "No container runtime is reachable, so RabbitMQ and PostgreSQL cannot "
        "start. Start Docker, or skip these tests with "
        '`uv run pytest -m "not integration"`. '
        f"Cause: {error}",
        pytrace=False,
    )


def _started[C: DockerContainer](make: Callable[[], C]) -> C:
    """Create and start a container, failing at once when no runtime is reachable."""
    try:
        return make().start()
    except DockerException as error:
        cause = error
    # Outside the except block, so pytest shows the message without the chained trace.
    _fail_without_runtime(cause)


@pytest.fixture(scope="session")
def rabbitmq_url() -> Iterator[str]:
    """AMQP URL of a RabbitMQ broker running the deployed series."""
    container = _started(
        lambda: RabbitMqContainer(
            RABBITMQ_IMAGE, username=DUMMY_USER, password=DUMMY_PASSWORD
        )
    )
    try:
        host = container.get_container_host_ip()
        port = container.get_exposed_port(container.port)
        yield f"amqp://{DUMMY_USER}:{DUMMY_PASSWORD}@{host}:{port}/"
    finally:
        container.stop()


@pytest.fixture(scope="session")
def postgres_url() -> Iterator[str]:
    """PostgreSQL URL of a PostgreSQL 17 server with an empty database."""
    container = _started(
        lambda: PostgresContainer(
            POSTGRES_IMAGE,
            username=DUMMY_USER,
            password=DUMMY_PASSWORD,
            dbname=DUMMY_DATABASE,
            driver=None,
        )
    )
    try:
        yield container.get_connection_url()
    finally:
        container.stop()
