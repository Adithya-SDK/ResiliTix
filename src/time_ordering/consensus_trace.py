
"""Event tracing adapter for Raft consensus operations."""

from contextlib import nullcontext

from .recorder import EventRecorder


class ConsensusTracer:
    """Record consensus events without changing Raft decisions."""

    def __init__(self, node, recorder: EventRecorder):
        if node.node_id != recorder.node_id:
            raise ValueError("Node and recorder IDs must match")

        self.node = node
        self.recorder = recorder

    def _state_guard(self):
        lock = getattr(self.node, "state_lock", None)
        return lock if lock is not None else nullcontext()

    def _record_role_change(self, previous, correlation_id):
        if previous != self.node.state:
            self.recorder.record(
                "role_changed",
                correlation_id,
            )

    def start_election(self, *, correlation_id=None):
        with self._state_guard():
            previous = self.node.state

            result = self.node.start_election()

            self.recorder.record(
                "election_started",
                correlation_id,
            )

            self._record_role_change(
                previous,
                correlation_id,
            )

            return result

    def request_vote(
        self,
        candidate_id,
        candidate_term,
        candidate_last_log_index=0,
        candidate_last_log_term=0,
        *,
        correlation_id=None,
    ):
        with self._state_guard():
            previous = self.node.state

            granted = self.node.request_vote(
                candidate_id,
                candidate_term,
                candidate_last_log_index,
                candidate_last_log_term,
            )

            self.recorder.record(
                "vote_granted" if granted else "vote_rejected",
                correlation_id,
            )

            self._record_role_change(
                previous,
                correlation_id,
            )

            return granted

    def receive_vote_response(
        self,
        voter_id,
        response_term,
        vote_granted,
        election_term,
        *,
        correlation_id=None,
    ):
        with self._state_guard():
            previous = self.node.state

            result = self.node.receive_vote_response(
                voter_id,
                response_term,
                vote_granted,
                election_term,
            )

            self.recorder.record(
                "vote_response_processed",
                correlation_id,
            )

            self._record_role_change(
                previous,
                correlation_id,
            )

            return result
