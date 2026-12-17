
"""Thread-safe logical clock for distributed event ordering."""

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
