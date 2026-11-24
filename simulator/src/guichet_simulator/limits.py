"""File descriptors the run needs (D-060, D-111, R-4).

One WebSocket is one descriptor. The simulator raises its own soft limit when
the hard limit allows it, and otherwise refuses to start.
"""

import resource
from collections.abc import Callable

MARGIN = 100
"""Descriptors kept for everything that is not a client socket."""

ULIMIT_ADVICE = "ulimit -n 16384"
"""The limit of D-060, to run in the shell before the simulator."""

type GetLimit = Callable[[], tuple[int, int]]
type SetLimit = Callable[[tuple[int, int]], None]


class DescriptorLimitError(RuntimeError):
    """The hard limit is below what the run needs."""


def needed_descriptors(clients: int) -> int:
    return clients + MARGIN


def _get() -> tuple[int, int]:
    return resource.getrlimit(resource.RLIMIT_NOFILE)


def _set(limits: tuple[int, int]) -> None:
    resource.setrlimit(resource.RLIMIT_NOFILE, limits)


def ensure_descriptors(
    clients: int, *, get: GetLimit = _get, set: SetLimit = _set
) -> int:
    """Make the soft limit at least what ``clients`` need, and return it.

    Raises ``DescriptorLimitError`` naming the fix when the hard limit is too low.
    """
    needed = needed_descriptors(clients)
    soft, hard = get()
    if soft != resource.RLIM_INFINITY and soft < needed:
        if hard != resource.RLIM_INFINITY and hard < needed:
            raise DescriptorLimitError(
                f"{clients} clients need {needed} file descriptors, but the limit "
                f"is {soft} (hard limit {hard}). Raise it first: {ULIMIT_ADVICE}"
            )
        set((needed, hard))
        soft = needed
    return soft
