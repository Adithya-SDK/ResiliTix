
"""Logical and diagnostic wall clocks for ResiliTix."""

from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from math import isfinite
from threading import Lock


class LamportClock:
    """Maintain a process-local Lamport logical clock."""

    def __init__(self, initial_time: int = 0) -> None:
        self._validate_time(initial_time)
        self._time = initial_time
        self._lock = Lock()

    @staticmethod
    def _validate_time(value: int) -> None:
        if type(value) is not int:
            raise TypeError("Logical time must be an integer")
        if value < 0:
            raise ValueError("Logical time cannot be negative")

    @property
    def logical_time(self) -> int:
        """Return the current logical time."""
        with self._lock:
            return self._time

    def tick(self) -> int:
        """Increment logical time for a local or send event."""
        with self._lock:
            self._time += 1
            return self._time

    def receive(self, remote: int) -> int:
        """Update logical time after receiving a remote message."""
        self._validate_time(remote)

        with self._lock:
            self._time = max(self._time, remote) + 1
            return self._time


class SkewedWallClock:
    """Provide UTC diagnostic timestamps with simulated clock skew."""

    def __init__(
        self,
        offset_seconds: float = 0.0,
        time_source: Callable[[], datetime] | None = None,
    ) -> None:
        self._lock = Lock()
        self._time_source = (
            time_source
            if time_source is not None
            else lambda: datetime.now(timezone.utc)
        )
        self._offset_seconds = 0.0
        self.set_offset(offset_seconds)

    @property
    def offset_seconds(self) -> float:
        """Return the configured clock skew in seconds."""
        with self._lock:
            return self._offset_seconds

    def set_offset(self, offset_seconds: float) -> None:
        """Change the simulated wall-clock offset."""
        if type(offset_seconds) not in (int, float):
            raise TypeError("Clock offset must be numeric")

        if not isfinite(offset_seconds):
            raise ValueError("Clock offset must be finite")

        offset = float(offset_seconds)
        timedelta(seconds=offset)

        with self._lock:
            self._offset_seconds = offset

    def now(self) -> datetime:
        """Return the skewed diagnostic timestamp in UTC."""
        current_time = self._time_source()

        if not isinstance(current_time, datetime):
            raise TypeError("Time source must return a datetime")

        if current_time.utcoffset() is None:
            raise ValueError("Time source must be timezone-aware")

        with self._lock:
            offset = self._offset_seconds

        return current_time.astimezone(timezone.utc) + timedelta(
            seconds=offset
        )
