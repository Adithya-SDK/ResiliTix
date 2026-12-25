
"""Logical clock propagation and event tracing for peer RPC messages."""

from collections.abc import Callable
from uuid import uuid4

from .clock import LamportClock
from .recorder import EventRecorder


class RpcClock:
    """Attach and receive logical timestamps on RPC messages."""

    MAX_REMOTE_TIME = 2**63 - 2

    def __init__(
        self,
        clock: LamportClock,
        recorder: EventRecorder | None = None,
    ) -> None:
        if recorder is not None and recorder.clock is not clock:
            raise ValueError(
                "RPC adapter and recorder must share the same clock"
            )

        self.clock = clock
        self.recorder = recorder

    def _advance(
        self,
        event_type: str,
        correlation_id: str,
        remote_time: int | None = None,
    ) -> int:
        """Advance logical time and optionally record the event."""

        if self.recorder is not None:
            event = self.recorder.record(
                event_type,
                correlation_id,
                remote_time=remote_time,
            )
            return event.logical_time

        if remote_time is None:
            return self.clock.tick()

        return self.clock.receive(remote_time)

    @staticmethod
    def _validate_correlation_id(value: str) -> None:
        if not isinstance(value, str) or not value.strip():
            raise ValueError(
                "Correlation ID must be a non-empty string"
            )

    @classmethod
    def _validate_metadata(cls, message: dict) -> None:
        if not isinstance(message, dict):
            raise TypeError("RPC message must be a dictionary")

        if "logical_time" not in message:
            raise ValueError("Missing logical time")

        logical_time = message["logical_time"]

        if type(logical_time) is not int:
            raise TypeError("Logical time must be an integer")

        if not 0 <= logical_time <= cls.MAX_REMOTE_TIME:
            raise ValueError("Invalid remote logical time")

        if "correlation_id" not in message:
            raise ValueError("Missing correlation ID")

        cls._validate_correlation_id(
            message["correlation_id"]
        )

    def stamp_request(
        self,
        payload: dict,
        correlation_id: str | None = None,
    ) -> dict:
        """Create an outgoing request with clock metadata."""

        if not isinstance(payload, dict):
            raise TypeError("Payload must be a dictionary")

        if correlation_id is None:
            correlation_id = uuid4().hex

        self._validate_correlation_id(correlation_id)

        logical_time = self._advance(
            "rpc_request_sent",
            correlation_id,
        )

        return {
            **payload,
            "logical_time": logical_time,
            "correlation_id": correlation_id,
        }

    def receive_request(self, request: dict) -> int:
        """Receive a valid request and record its arrival."""

        self._validate_metadata(request)

        return self._advance(
            "rpc_request_received",
            request["correlation_id"],
            request["logical_time"],
        )

    def stamp_response(
        self,
        payload: dict,
        request: dict,
    ) -> dict:
        """Create a response linked to its original request."""

        if not isinstance(payload, dict):
            raise TypeError("Payload must be a dictionary")

        self._validate_metadata(request)

        correlation_id = request["correlation_id"]

        logical_time = self._advance(
            "rpc_response_sent",
            correlation_id,
        )

        return {
            **payload,
            "logical_time": logical_time,
            "correlation_id": correlation_id,
        }

    def receive_response(
        self,
        response: dict,
        request: dict,
    ) -> int:
        """Receive a response matching an outgoing request."""

        self._validate_metadata(request)
        self._validate_metadata(response)

        if (
            response["correlation_id"]
            != request["correlation_id"]
        ):
            raise ValueError("RPC correlation ID mismatch")

        return self._advance(
            "rpc_response_received",
            response["correlation_id"],
            response["logical_time"],
        )

    def send(
        self,
        transport,
        peer: str,
        path: str,
        payload: dict,
    ):
        """Send a timestamped RPC using the existing transport."""

        request = self.stamp_request(payload)

        result = transport.send(
            peer,
            path,
            request,
        )

        if result.ok:
            self.receive_response(
                result.data,
                request,
            )

        return result

    def handle_request(
        self,
        request: dict,
        handler: Callable[[dict], dict],
    ) -> dict:
        """Process an incoming RPC and timestamp its response."""

        self.receive_request(request)

        response = handler(dict(request))

        return self.stamp_response(
            response,
            request,
        )
