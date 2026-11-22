"""SQL files shipped in the package: ``schema.sql`` and ``reset.sql`` (D-061, D-068)."""

from importlib.resources import files


def _read(name: str) -> str:
    return files("guichet_common").joinpath(name).read_text(encoding="utf-8")


def schema_sql() -> str:
    """Text of ``schema.sql``, which creates the ``stock`` and ``orders`` tables."""
    return _read("schema.sql")


def reset_sql() -> str:
    """Text of ``reset.sql``, run with ``psql -v stock=N`` to reset a sale."""
    return _read("reset.sql")
