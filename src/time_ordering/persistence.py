
"""Persistence contract for durable logical clock state."""

from typing import Protocol


class ClockStateStore(Protocol):
    """Storage interface for a node's logical clock."""

    def load(self) -> int:
        """Return the last durably stored logical time."""
        ...

    def save(self, logical_time: int) -> None:
        """Durably save a strictly increasing logical time."""
        ...
