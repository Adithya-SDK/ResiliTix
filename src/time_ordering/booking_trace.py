
from threading import RLock

from .recorder import EventRecorder


class BookingTracer:
    """Trace booking requests, commits and ordered application."""

    def __init__(
        self,
        storage,
        recorder: EventRecorder,
    ) -> None:
        self.storage = storage
        self.recorder = recorder
        self._lock = RLock()

    def record_request(
        self,
        command: dict,
        *,
        correlation_id: str | None = None,
    ):
        """Record an incoming booking or cancellation request."""

        operation = command.get("operation")
        request_id = command.get("request_id")

        if operation not in ("book", "cancel"):
            raise ValueError("Unsupported booking operation")

        if not isinstance(request_id, str) or not request_id.strip():
            raise ValueError("Invalid request ID")

        event_type = (
            "booking_requested"
            if operation == "book"
            else "cancellation_requested"
        )

        with self._lock:
            return self.recorder.record(
                event_type,
                correlation_id,
                request_id=request_id,
            )

    def save_commit(
        self,
        index: int,
        *,
        correlation_id: str | None = None,
    ):
        """Record newly committed booking commands."""

        with self._lock:
            previous = self.storage.load_metadata()["commit_index"]

            self.storage.save_commit(index)

            current = self.storage.load_metadata()["commit_index"]

            for log_index in range(previous + 1, current + 1):
                entry = self.storage.get_entry(log_index)

                if entry is None:
                    raise RuntimeError("Missing committed entry")

                command = entry["command"]
                operation = command.get("operation")

                if operation not in ("book", "cancel"):
                    continue

                event_type = (
                    "booking_committed"
                    if operation == "book"
                    else "cancellation_committed"
                )

                self.recorder.record(
                    event_type,
                    correlation_id,
                    request_id=command["request_id"],
                    log_index=log_index,
                    term=entry["term"],
                )

    def apply_next_entry(
        self,
        *,
        through=None,
        correlation_id: str | None = None,
    ):
        """Trace an entry after its database transaction commits."""

        with self._lock:
            entry = self.storage.apply_next_entry(
                through=through,
            )

            if entry is None:
                return None

            operation = entry["operation"]

            if operation not in ("book", "cancel"):
                return entry

            prefix = (
                "booking"
                if operation == "book"
                else "cancellation"
            )

            metadata = {
                "request_id": entry["request_id"],
                "log_index": entry["index"],
                "term": entry["term"],
            }

            self.recorder.record(
                f"{prefix}_applied",
                correlation_id,
                **metadata,
            )

            result = entry["result"]

            if result.get("error") == "request_id_conflict":
                event_type = "request_id_conflict"
            elif result.get("ok") is True:
                event_type = f"{prefix}_result_success"
            else:
                event_type = f"{prefix}_result_rejected"

            self.recorder.record(
                event_type,
                correlation_id,
                **metadata,
            )

            return entry

    def apply_committed(
        self,
        *,
        correlation_id: str | None = None,
    ):
        """Apply committed entries in log-index order."""

        with self._lock:
            target = self.storage.load_metadata()["commit_index"]
            results = []

            while True:
                entry = self.apply_next_entry(
                    through=target,
                    correlation_id=correlation_id,
                )

                if entry is None:
                    return results

                results.append(entry)

