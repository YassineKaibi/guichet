"""reset.sql, run by the real psql, resets a sale and fails without changing anything (D-068, D-090).

psql is not installed on the developer machine, so it runs inside a PostgreSQL
17 container of its own, where the two SQL files are copied.
"""

import io
import tarfile
from collections.abc import Iterator
from uuid import uuid4

import pytest
from docker.errors import DockerException
from guichet_common.sql import reset_sql, schema_sql
from testcontainers.community.postgres import PostgresContainer

pytestmark = pytest.mark.integration

POSTGRES_IMAGE = "postgres:17"  # D-082, the same image as the root conftest.py
USER = "guichet"  # dummy values that protect nothing (D-053, D-083)


class Psql:
    def __init__(self, container: PostgresContainer) -> None:
        self._container = container

    def run(self, *arguments: str) -> tuple[int, str]:
        """Run psql in the container; return its exit code and its output."""
        command = ["psql", "-X", "-q", "-At", "-U", USER, "-d", USER, *arguments]
        exit_code, output = self._container.exec(command)
        assert exit_code is not None and isinstance(output, bytes)
        return exit_code, output.decode()

    def query(self, sql: str) -> str:
        exit_code, output = self.run("-c", sql)
        assert exit_code == 0, output
        return output.strip()


def _sql_files() -> bytes:
    archive = io.BytesIO()
    with tarfile.open(fileobj=archive, mode="w") as tar:
        for name, text in (("schema.sql", schema_sql()), ("reset.sql", reset_sql())):
            data = text.encode()
            info = tarfile.TarInfo(name)
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    return archive.getvalue()


@pytest.fixture(scope="module")
def psql_container() -> Iterator[PostgresContainer]:
    container = PostgresContainer(
        POSTGRES_IMAGE, username=USER, password=USER, dbname=USER, driver=None
    )
    try:
        container.start()
    except DockerException as error:
        pytest.fail(f"No container runtime is reachable: {error}", pytrace=False)
    try:
        container.get_wrapped_container().put_archive("/tmp", _sql_files())
        yield container
    finally:
        container.stop()


@pytest.fixture
def psql(psql_container: PostgresContainer) -> Psql:
    """psql on a database where schema.sql was just loaded, with a sale in progress."""
    client = Psql(psql_container)
    client.query("DROP TABLE IF EXISTS orders, stock")
    exit_code, output = client.run("-v", "ON_ERROR_STOP=1", "-f", "/tmp/schema.sql")
    assert exit_code == 0, output
    client.query("INSERT INTO stock VALUES (100, 98)")
    for result in ("confirmed", "confirmed", "rejected"):
        client.query(f"INSERT INTO orders VALUES ('{uuid4()}', '{result}')")
    return client


def test_reset_empties_orders_and_sets_the_stock(psql: Psql) -> None:
    exit_code, output = psql.run("-v", "stock=7", "-f", "/tmp/reset.sql")
    assert exit_code == 0, output
    assert psql.query("SELECT total, remaining FROM stock") == "7|7"
    assert psql.query("SELECT count(*) FROM orders") == "0"


def test_reset_loads_the_initial_stock_on_a_new_database(psql: Psql) -> None:
    psql.query("DELETE FROM stock")
    exit_code, output = psql.run("-v", "stock=100", "-f", "/tmp/reset.sql")
    assert exit_code == 0, output
    assert psql.query("SELECT total, remaining FROM stock") == "100|100"


@pytest.mark.parametrize(
    "arguments", [(), ("-v", "stock=-1"), ("-v", "stock=abc"), ("-v", "stock=")]
)
def test_reset_without_a_valid_stock_changes_nothing(
    psql: Psql, arguments: tuple[str, ...]
) -> None:
    exit_code, output = psql.run(*arguments, "-f", "/tmp/reset.sql")
    assert exit_code != 0, output
    assert psql.query("SELECT total, remaining FROM stock") == "100|98"
    assert psql.query("SELECT count(*) FROM orders") == "3"
