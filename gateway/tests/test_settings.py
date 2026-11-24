"""Settings of the gateway, read from the environment (D-104)."""

import pytest
from guichet_gateway.settings import Settings, SettingsError

AMQP = "amqp://guichet:guichet@127.0.0.1:5672/"
DATABASE = "postgresql://guichet:guichet@127.0.0.1:5432/guichet"


def _environ(**extra: str) -> dict[str, str]:
    return {"GUICHET_AMQP_URL": AMQP, "GUICHET_DATABASE_URL": DATABASE, **extra}


def test_settings_come_from_the_guichet_variables() -> None:
    settings = Settings.from_environment(_environ(GUICHET_GATEWAY_NAME="app2"))
    assert settings.amqp_url == AMQP
    assert settings.database_url == DATABASE
    assert settings.gateway_name == "app2"
    assert settings.reply_queue == "replies.app2"


def test_gateway_name_defaults_to_the_short_host_name() -> None:
    settings = Settings.from_environment(_environ(), host_name="app1.guichet.test")
    assert settings.gateway_name == "app1"
    blank = Settings.from_environment(
        _environ(GUICHET_GATEWAY_NAME=" "), host_name="app1"
    )
    assert blank.gateway_name == "app1"


@pytest.mark.parametrize("name", ["GUICHET_AMQP_URL", "GUICHET_DATABASE_URL"])
def test_missing_url_is_refused_by_name(name: str) -> None:
    environ = _environ()
    del environ[name]
    with pytest.raises(SettingsError, match=name):
        Settings.from_environment(environ)
    with pytest.raises(SettingsError, match=name):
        Settings.from_environment({**environ, name: "  "})


def test_settings_never_show_the_passwords() -> None:
    assert "guichet:guichet" not in repr(Settings.from_environment(_environ()))
