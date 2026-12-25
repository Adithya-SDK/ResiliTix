
import time

from collections.abc import Callable
from threading import Lock

from .clock import LamportClock, SkewedWallClock
from .events import EventRecord
from .event_sink import EventSink


class EventRecorder:
    """Create structured events using a node's clocks."""

    def __init__(
        self,
        node_id: str,
        clock: LamportClock,
        wall_clock: SkewedWallClock,
        sink: EventSink,
        monotonic_source: Callable[[], float] = time.monotonic,
    ) -> None:

        if not isinstance(node_id, str) or not node_id.strip():
            raise ValueError("Invalid node ID")

        self.node_id = node_id
        self.clock = clock
        self.wall_clock = wall_clock
        self.sink = sink

        self._monotonic = monotonic_source
        self._started_at = self._monotonic()
        self._sequence = 0
        self._lock = Lock()

    def record(
        self,
        event_type: str,
        correlation_id: str | None = None,
        *,
        remote_time: int | None = None,
        request_id: str | None = None,
        log_index: int | None = None,
        term: int | None = None,
    ) -> EventRecord:
        """Record a local event or a received remote event."""

        if not isinstance(event_type, str) or not event_type.strip():
            raise ValueError("Invalid event type")

        if correlation_id is not None:
            if (
                not isinstance(correlation_id, str)
                or not correlation_id.strip()
            ):
                raise ValueError("Invalid correlation ID")

        if request_id is not None:
            if (
                not isinstance(request_id, str)
                or not request_id.strip()
            ):
                raise ValueError("Invalid request ID")

        if log_index is not None:
            if type(log_index) is not int or log_index < 1:
                raise ValueError("Invalid log index")

        if term is not None:
            if type(term) is not int or term < 0:
                raise ValueError("Invalid Raft term")

        with self._lock:
            if remote_time is None:
                logical_time = self.clock.tick()
            else:
                logical_time = self.clock.receive(remote_time)

            self._sequence += 1

            event = EventRecord(
                event_type=event_type,
                node_id=self.node_id,
                logical_time=logical_time,
                wall_time=self.wall_clock.now(),
                event_sequence=self._sequence,
                skew_offset_seconds=self.wall_clock.offset_seconds,
                monotonic_elapsed_seconds=(
                    self._monotonic() - self._started_at
                ),
                correlation_id=correlation_id,
                request_id=request_id,
                log_index=log_index,
                term=term,
            )

            self.sink.emit(event)

            return event
