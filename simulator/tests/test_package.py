"""Smoke test of the guichet_simulator package."""

import guichet_common
import guichet_simulator


def test_simulator_package_imports() -> None:
    assert guichet_simulator.__name__ == "guichet_simulator"
    assert guichet_common.__name__ == "guichet_common"
