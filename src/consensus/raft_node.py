
from dataclasses import dataclass, field
from enum import Enum
from threading import RLock
from functools import wraps

from src.replication.storage import Storage
def synchronized(method):
    @wraps(method)
    def wrapper(self, *args, **kwargs):
        with self.state_lock:
            return method(self, *args, **kwargs)
    return wrapper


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
    # Votes received during the current election
    votes_received: set[str] = field(default_factory=set)
    # Protect shared Raft state
    state_lock: RLock = field(
        default_factory=RLock,
        init=False,
        repr=False,
        compare=False
    )

    def __post_init__(self):
        if self.storage is not None:
            metadata = self.storage.load_metadata()

            self.current_term = metadata["current_term"]
            self.voted_for = metadata["voted_for"]

            self.last_log_index, self.last_log_term = (
                self.storage.last_log()
            )
    @synchronized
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
    @synchronized
    def start_election(self):
        new_term = self.current_term + 1

        # Persist the new term and self-vote first
        if self.storage is not None:
            self.storage.save_term_vote(new_term, self.node_id)

        self.current_term = new_term
        self.state = NodeState.CANDIDATE
        self.voted_for = self.node_id

        # Start counting votes with our own vote
        self.votes_received = {self.node_id}
    @synchronized
    def receive_vote_response(
        self,
        voter_id: str,
        response_term: int,
        vote_granted: bool,
        election_term: int
    ):
        # A higher term means another node is ahead of us
        if response_term > self.current_term:
            if self.storage is not None:
                self.storage.save_term_vote(response_term, None)

            self.current_term = response_term
            self.voted_for = None
            self.state = NodeState.FOLLOWER
            self.votes_received.clear()
            return

        # Ignore responses from outdated elections
        if election_term != self.current_term:
            return

        # Only candidates can collect election votes
        if self.state != NodeState.CANDIDATE:
            return

        # Ignore rejected votes and outdated responses
        if response_term < self.current_term or not vote_granted:
            return

        # Add the voter's ID to the set
        self.votes_received.add(voter_id)

        # Three votes are required in our five-node system
        if len(self.votes_received) >= 3:
            self.state = NodeState.LEADER

    @synchronized
    def append_entries(
        self,
        leader_id,
        leader_term,
        prev_log_index,
        prev_log_term,
        entries,
        leader_commit
    ):
        # Validate the leader information
        if not isinstance(leader_id, str) or not leader_id.strip():
            return False

        if leader_id == self.node_id:
            return False

        # Validate numeric fields (bool is not accepted as an integer)
        values = (leader_term, prev_log_index, prev_log_term, leader_commit)
        if any(type(value) is not int or value < 0 for value in values):
            return False

        if not isinstance(entries, (list, tuple)):
            return False

        if self.storage is None:
            return False

        # Reject an outdated leader
        if leader_term < self.current_term:
            return False

        # Adopt a newer term and persist it before appending
        if leader_term > self.current_term:
            self.storage.save_term_vote(leader_term, None)
            self.current_term = leader_term
            self.voted_for = None

        # A valid leader message makes this node a follower
        self.state = NodeState.FOLLOWER
        self.votes_received.clear()

        try:
            # Check the previous log entry and append safely.
            # Both prefix values are always supplied, even for heartbeats.
            matched = self.storage.append_entries(
                list(entries),
                prev_log_index=prev_log_index,
                prev_log_term=prev_log_term
            )
        except (ValueError, TypeError):
            return False

        # Refresh the cached last-log information
        self.last_log_index, self.last_log_term = self.storage.last_log()

        # Advance commitment only through the confirmed prefix
        metadata = self.storage.load_metadata()
        commit_index = metadata["commit_index"]
        new_commit = min(leader_commit, matched)

        if new_commit > commit_index:
            self.storage.save_commit(new_commit)

        self.storage.apply_committed()

        return True
