
"""Structured event records for distributed event tracing."""

import json
from dataclasses import dataclass, asdict
from datetime import datetime, timezone
from math import isfinite


@dataclass(frozen=True, slots=True)
class EventRecord:
    """Represent a structured diagnostic event."""

    event_type: str
    node_id: str
    logical_time: int
    wall_time: datetime
    event_sequence: int
    skew_offset_seconds: float
    monotonic_elapsed_seconds: float
    correlation_id: str | None = None
    request_id: str | None = None
    log_index: int | None = None
    term: int | None = None

    def __post_init__(self) -> None:
        for name in ("event_type", "node_id"):
            value = getattr(self, name)

            if not isinstance(value, str):
                raise TypeError(f"{name} must be a string")

            if not value.strip():
                raise ValueError(f"{name} cannot be empty")

        for name in ("logical_time", "event_sequence"):
            value = getattr(self, name)

            if type(value) is not int:
                raise TypeError(f"{name} must be an integer")

            if value < 0:
                raise ValueError(f"{name} cannot be negative")

        if not isinstance(self.wall_time, datetime):
            raise TypeError("wall_time must be a datetime")

        if self.wall_time.utcoffset() is None:
            raise ValueError("wall_time must be timezone-aware")

        for name in (
            "skew_offset_seconds",
            "monotonic_elapsed_seconds",
        ):
            value = getattr(self, name)

            if type(value) not in (int, float):
                raise TypeError(f"{name} must be numeric")

            if not isfinite(value):
                raise ValueError(f"{name} must be finite")

        if self.monotonic_elapsed_seconds < 0:
            raise ValueError("Monotonic elapsed time cannot be negative")

        if self.correlation_id is not None:
            if not isinstance(self.correlation_id, str):
                raise TypeError("correlation_id must be a string")

            if not self.correlation_id.strip():
                raise ValueError("correlation_id cannot be empty")

        object.__setattr__(
            self,
            "wall_time",
            self.wall_time.astimezone(timezone.utc),
        )
        if self.request_id is not None:
            if (
                not isinstance(self.request_id, str)
                or not self.request_id.strip()
            ):
                raise ValueError("Invalid request ID")

        if self.log_index is not None:
            if type(self.log_index) is not int or self.log_index < 1:
                raise ValueError("Invalid log index")

        if self.term is not None:
            if type(self.term) is not int or self.term < 0:
                raise ValueError("Invalid Raft term")

    def to_dict(self) -> dict:
        """Convert the event into a serializable dictionary."""
        record = asdict(self)
        record["wall_time"] = self.wall_time.isoformat()
        return record

    def to_json(self) -> str:
        """Serialize the event into a JSON string."""
        return json.dumps(self.to_dict(), allow_nan=False)
