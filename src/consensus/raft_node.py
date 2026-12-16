
from dataclasses import dataclass
from enum import Enum


class NodeState(str, Enum):
    FOLLOWER = "follower"
    CANDIDATE = "candidate"
    LEADER = "leader"


@dataclass
class RaftNode:
    node_id: str
    state: NodeState = NodeState.FOLLOWER
    current_term: int = 0
    voted_for: str | None = None

    # Information about this node's latest log entry
    last_log_index: int = 0
    last_log_term: int = 0

    def request_vote(
        self,
        candidate_id: str,
        candidate_term: int,
        candidate_last_log_index: int = 0,
        candidate_last_log_term: int = 0
    ) -> bool:

        # Reject candidates with older terms
        if candidate_term < self.current_term:
            return False

        # Update term if candidate has a newer term
        if candidate_term > self.current_term:
            self.current_term = candidate_term
            self.voted_for = None
            self.state = NodeState.FOLLOWER

        # Check whether the candidate's log is up to date
        log_is_up_to_date = (
            candidate_last_log_term > self.last_log_term
            or (
                candidate_last_log_term == self.last_log_term
                and candidate_last_log_index >= self.last_log_index
            )
        )

        if not log_is_up_to_date:
            return False

        # Vote if we haven't voted for another candidate
        if self.voted_for is None or self.voted_for == candidate_id:
            self.voted_for = candidate_id
            return True

        return False

    def start_election(self):
        # Increase the election term
        self.current_term += 1

        # Change state to Candidate
        self.state = NodeState.CANDIDATE

        # Vote for itself
        self.voted_for = self.node_id
