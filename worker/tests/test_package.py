"""Smoke test of the guichet_worker package."""

import guichet_common
import guichet_worker


def test_worker_package_imports() -> None:
    assert guichet_worker.__name__ == "guichet_worker"
    assert guichet_common.__name__ == "guichet_common"
