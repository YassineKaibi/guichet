"""Smoke test of the guichet_gateway package."""

import guichet_common
import guichet_gateway


def test_gateway_package_imports() -> None:
    assert guichet_gateway.__name__ == "guichet_gateway"
    assert guichet_common.__name__ == "guichet_common"
