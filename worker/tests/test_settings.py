"""Settings of the worker, read from the environment (D-056, D-073)."""

import pytest
from guichet_worker.settings import Settings, SettingsError

AMQP = "amqp://guichet:guichet@127.0.0.1:5672/"
DATABASE = "postgresql://guichet:guichet@127.0.0.1:5432/guichet"


def _environ(**extra: str) -> dict[str, str]:
    return {"GUICHET_AMQP_URL": AMQP, "GUICHET_DATABASE_URL": DATABASE, **extra}


def test_settings_come_from_the_guichet_variables() -> None:
    settings = Settings.from_environment(_environ())
    assert settings.amqp_url == AMQP
    assert settings.database_url == DATABASE


def test_transaction_delay_defaults_to_zero() -> None:
    assert Settings.from_environment(_environ()).tx_delay_seconds == 0
    empty = _environ(GUICHET_TX_DELAY_SECONDS="")
    assert Settings.from_environment(empty).tx_delay_seconds == 0


def test_transaction_delay_is_read_in_seconds() -> None:
    environ = _environ(GUICHET_TX_DELAY_SECONDS="2.5")
    assert Settings.from_environment(environ).tx_delay_seconds == 2.5


@pytest.mark.parametrize("name", ["GUICHET_AMQP_URL", "GUICHET_DATABASE_URL"])
def test_missing_url_is_refused_by_name(name: str) -> None:
    environ = _environ()
    del environ[name]
    with pytest.raises(SettingsError, match=name):
        Settings.from_environment(environ)
    with pytest.raises(SettingsError, match=name):
        Settings.from_environment({**environ, name: "  "})


@pytest.mark.parametrize("value", ["soon", "-1", "nan", "inf"])
def test_unusable_transaction_delay_is_refused(value: str) -> None:
    with pytest.raises(SettingsError, match="GUICHET_TX_DELAY_SECONDS"):
        Settings.from_environment(_environ(GUICHET_TX_DELAY_SECONDS=value))


def test_settings_never_show_the_passwords() -> None:
    assert "guichet:guichet" not in repr(Settings.from_environment(_environ()))
