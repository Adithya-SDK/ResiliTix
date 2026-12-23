
"""Logical and diagnostic wall clocks for ResiliTix."""

from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from math import isfinite
from threading import Lock
from .persistence import ClockStateStore



class LamportClock:
    """Maintain a thread-safe, optionally durable logical clock."""

    def __init__(
        self,
        initial_time: int = 0,
        *,
        store: ClockStateStore | None = None,
    ) -> None:
        self._validate_time(initial_time)
        self._lock = Lock()
        self._store = store
        self._failed = False
        self._time = initial_time

        if store is not None:
            persisted_time = store.load()
            self._validate_time(persisted_time)

            if initial_time > persisted_time:
                store.save(initial_time)

            self._time = max(initial_time, persisted_time)

    @staticmethod
    def _validate_time(value: int) -> None:
        if type(value) is not int:
            raise TypeError("Logical time must be an integer")
        if value < 0:
            raise ValueError("Logical time cannot be negative")

    def _ensure_available(self) -> None:
        if self._failed:
            raise RuntimeError(
                "Clock persistence failed; reopen the clock"
            )

    def _advance(self, next_time: int) -> int:
        """Persist the next value before exposing it."""
        self._ensure_available()

        if self._store is not None:
            try:
                self._store.save(next_time)
            except Exception:
                self._failed = True
                raise

        self._time = next_time
        return self._time

    @property
    def logical_time(self) -> int:
        """Return the current logical time."""
        with self._lock:
            self._ensure_available()
            return self._time

    def tick(self) -> int:
        """Increment logical time for a local or send event."""
        with self._lock:
            return self._advance(self._time + 1)

    def receive(self, remote: int) -> int:
        """Update logical time after receiving a remote message."""
        self._validate_time(remote)

        with self._lock:
            return self._advance(
                max(self._time, remote) + 1
            )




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
