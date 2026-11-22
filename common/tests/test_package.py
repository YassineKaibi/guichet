"""Smoke test of the guichet_common package."""

import guichet_common


def test_common_package_imports() -> None:
    assert guichet_common.__name__ == "guichet_common"
