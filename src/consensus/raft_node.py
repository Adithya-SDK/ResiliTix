
from dataclasses import dataclass
from enum import Enum

from src.replication.storage import Storage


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

    # Storage adapter
    storage: Storage | None = None

    def __post_init__(self):
        if self.storage is not None:
            metadata = self.storage.load_metadata()

            self.current_term = metadata["current_term"]
            self.voted_for = metadata["voted_for"]

            self.last_log_index, self.last_log_term = (
                self.storage.last_log()
            )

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

        # Save a newer term before updating local state
        if candidate_term > self.current_term:
            if self.storage is not None:
                self.storage.save_term_vote(candidate_term, None)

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

            # Persist the vote before granting it
            if self.storage is not None:
                self.storage.save_term_vote(
                    self.current_term,
                    candidate_id
                )

            self.voted_for = candidate_id
            return True

        return False

    def start_election(self):
        new_term = self.current_term + 1

        # Persist the new term and self-vote first
        if self.storage is not None:
            self.storage.save_term_vote(new_term, self.node_id)

        self.current_term = new_term
        self.state = NodeState.CANDIDATE
        self.voted_for = self.node_id
