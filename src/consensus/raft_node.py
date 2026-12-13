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

    def request_vote(self, candidate_id: str, candidate_term: int) -> bool:

        # Reject candidates with older terms
        if candidate_term < self.current_term:
            return False

        # Update term if candidate has a newer term
        if candidate_term > self.current_term:
            self.current_term = candidate_term
            self.voted_for = None
            self.state = NodeState.FOLLOWER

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
