
from dataclasses import dataclass, field
from enum import Enum
from threading import RLock, Condition
from functools import wraps
import time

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

    # Highest replicated log index on each node
    match_index: dict[str, int] = field(default_factory=dict)

    # Protect shared Raft state
    state_lock: RLock = field(
        default_factory=RLock,
        init=False,
        repr=False,
        compare=False
    )
    commit_condition: Condition = field(
        default_factory=Condition,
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
    def submit_command(self, command):
        if self.state != NodeState.LEADER:
            return None

        if self.storage is None:
            return None

        if not isinstance(command, dict):
            return None

        if not command or command.get("operation") == "noop":
            return None

        new_index = self.last_log_index + 1
        new_term = self.current_term

        entry = {
            "index": new_index,
            "term": new_term,
            "command": command
        }

        self.storage.append_entries([entry])

        self.last_log_index, self.last_log_term = (
            self.storage.last_log()
        )

        self.match_index[self.node_id] = self.last_log_index

        return {
            "index": new_index,
            "term": new_term
        }

    def wait_for_commit(self, index, term, timeout=5.0):
        if type(index) is not int or index < 1:
            return False

        if type(term) is not int or term < 0:
            return False

        if timeout is None or timeout < 0:
            return False

        deadline = time.monotonic() + timeout

        while True:
            with self.state_lock:
                if self.current_term != term:
                    return False

                if self.state != NodeState.LEADER:
                    return False

                if self.storage is None:
                    return False

                metadata = self.storage.load_metadata()

                if (
                    metadata["commit_index"] >= index
                    and metadata["last_applied"] >= index
                ):
                    return True

            remaining = deadline - time.monotonic()

            if remaining <= 0:
                return False

            with self.commit_condition:
                self.commit_condition.wait(
                    timeout=min(remaining, 0.1)
                )

    @synchronized
    def request_vote(
        self,
        candidate_id: str,
        candidate_term: int,
        candidate_last_log_index: int = 0,
        candidate_last_log_term: int = 0
    ) -> bool:

        if candidate_id not in {
            "node1", "node2", "node3", "node4", "node5"
        }:
            return False

        if candidate_term < self.current_term:
            return False

        if candidate_term > self.current_term:
            if self.storage is not None:
                self.storage.save_term_vote(candidate_term, None)

            self.current_term = candidate_term
            self.voted_for = None
            self.state = NodeState.FOLLOWER
            self.match_index.clear()

        log_is_up_to_date = (
            candidate_last_log_term > self.last_log_term
            or (
                candidate_last_log_term == self.last_log_term
                and candidate_last_log_index >= self.last_log_index
            )
        )

        if not log_is_up_to_date:
            return False

        if self.voted_for is None or self.voted_for == candidate_id:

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

        if self.storage is not None:
            self.storage.save_term_vote(new_term, self.node_id)

        self.current_term = new_term
        self.state = NodeState.CANDIDATE
        self.voted_for = self.node_id

        self.votes_received = {self.node_id}
        self.match_index.clear()

    @synchronized
    def receive_vote_response(
        self,
        voter_id: str,
        response_term: int,
        vote_granted: bool,
        election_term: int
    ):

        if response_term > self.current_term:
            if self.storage is not None:
                self.storage.save_term_vote(response_term, None)

            self.current_term = response_term
            self.voted_for = None
            self.state = NodeState.FOLLOWER
            self.votes_received.clear()
            self.match_index.clear()
            return

        if election_term != self.current_term:
            return

        if self.state != NodeState.CANDIDATE:
            return

        if response_term < self.current_term or not vote_granted:
            return

        # Only accept votes from the five known nodes
        if voter_id not in {
            "node1", "node2", "node3", "node4", "node5"
        }:
            return

        if voter_id == self.node_id:
            return

        # A set prevents counting the same vote more than once
        self.votes_received.add(voter_id)

        # Three votes are required in our five-node system
        if len(self.votes_received) >= 3:
            self.state = NodeState.LEADER

            self.match_index = {
                "node1": 0,
                "node2": 0,
                "node3": 0,
                "node4": 0,
                "node5": 0
            }

            # Append a no-op entry using the current term
            if self.storage is not None:
                new_index = self.last_log_index + 1

                noop_entry = {
                    "index": new_index,
                    "term": self.current_term,
                    "command": {"operation": "noop"}
                }

                try:
                    self.storage.append_entries([noop_entry])
                except (ValueError, TypeError):
                    self.state = NodeState.FOLLOWER
                    self.match_index.clear()
                    raise

                # Refresh cached log information
                self.last_log_index, self.last_log_term = (
                    self.storage.last_log()
                )

            # The leader counts its own copy as replicated
            self.match_index[self.node_id] = self.last_log_index

    @synchronized
    def acknowledge_replication(
        self,
        follower_id: str,
        response_term: int,
        replicated_index: int
    ) -> bool:

        # A higher term means this leader must step down
        if response_term > self.current_term:
            if self.storage is not None:
                self.storage.save_term_vote(response_term, None)

            self.current_term = response_term
            self.voted_for = None
            self.state = NodeState.FOLLOWER
            self.votes_received.clear()
            self.match_index.clear()
            return False

        if self.state != NodeState.LEADER:
            return False

        if response_term != self.current_term:
            return False

        if follower_id not in self.match_index:
            return False

        if follower_id == self.node_id:
            return False

        if type(replicated_index) is not int:
            return False

        if replicated_index < 0 or replicated_index > self.last_log_index:
            return False

        if self.storage is None:
            return False

        # Update the follower's highest replicated index
        self.match_index[follower_id] = max(
            self.match_index[follower_id],
            replicated_index
        )

        # Refresh the leader's own replicated index
        self.match_index[self.node_id] = self.last_log_index

        metadata = self.storage.load_metadata()
        commit_index = metadata["commit_index"]

        # Check entries from newest to oldest
        for index in range(self.last_log_index, commit_index, -1):

            entry = self.storage.get_entry(index)

            if entry is None:
                continue

            # Only a current-term entry can advance commitment directly
            if entry["term"] != self.current_term:
                continue

            # Count the leader and followers that have this entry
            replicated_count = sum(
                1 for match in self.match_index.values()
                if match >= index
            )

            # Majority of five nodes
            if replicated_count >= 3:
                self.storage.save_commit(index)
                self.storage.apply_committed()
                return True

        return False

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

        if not isinstance(leader_id, str) or not leader_id.strip():
            return False

        if leader_id == self.node_id:
            return False

        values = (
            leader_term,
            prev_log_index,
            prev_log_term,
            leader_commit
        )

        if any(type(value) is not int or value < 0 for value in values):
            return False

        if not isinstance(entries, (list, tuple)):
            return False

        if self.storage is None:
            return False

        if leader_term < self.current_term:
            return False

        if leader_term > self.current_term:
            self.storage.save_term_vote(leader_term, None)
            self.current_term = leader_term
            self.voted_for = None

        self.state = NodeState.FOLLOWER
        self.votes_received.clear()
        self.match_index.clear()

        try:
            matched = self.storage.append_entries(
                list(entries),
                prev_log_index=prev_log_index,
                prev_log_term=prev_log_term
            )
        except (ValueError, TypeError):
            return False

        self.last_log_index, self.last_log_term = self.storage.last_log()

        metadata = self.storage.load_metadata()
        commit_index = metadata["commit_index"]

        new_commit = min(leader_commit, matched)

        if new_commit > commit_index:
            self.storage.save_commit(new_commit)

        self.storage.apply_committed()

        return True
