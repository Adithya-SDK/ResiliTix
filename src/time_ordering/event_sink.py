
"""Common interface for collecting diagnostic events."""

from threading import Lock
from typing import Protocol

from .events import EventRecord


class EventSink(Protocol):
    """Interface implemented by event collectors."""

    def emit(self, event: EventRecord) -> None:
        ...


class InMemoryEventSink:
    """Thread-safe event collector for testing and integration."""

    def __init__(self) -> None:
        self._events: list[EventRecord] = []
        self._lock = Lock()

    def emit(self, event: EventRecord) -> None:
        if not isinstance(event, EventRecord):
            raise TypeError("Expected an EventRecord")

        with self._lock:
            self._events.append(event)

    def snapshot(self) -> list[EventRecord]:
        """Return a copy of the collected events."""

        with self._lock:
            return list(self._events)
