from src.replication.storage import Storage
from src.consensus.raft_node import RaftNode, NodeState


def test_new_node_starts_as_follower():
    node = RaftNode(node_id="node1")

    assert node.node_id == "node1"
    assert node.state == NodeState.FOLLOWER
    assert node.current_term == 0
    assert node.voted_for is None

def test_node_votes_for_candidate():
    node = RaftNode(node_id="node2")

    result = node.request_vote("node1", 1)

    assert result is True
    assert node.current_term == 1
    assert node.voted_for == "node1"


def test_node_rejects_second_candidate():
    node = RaftNode(node_id="node2")

    node.request_vote("node1", 1)
    result = node.request_vote("node3", 1)

    assert result is False
    assert node.voted_for == "node1"

def test_node_starts_election():
    node = RaftNode(node_id="node1")

    node.start_election()

    assert node.state == NodeState.CANDIDATE
    assert node.current_term == 1
    assert node.voted_for == "node1"


def test_rejects_candidate_with_older_log_term():
    node = RaftNode(node_id="node2")
    node.last_log_index = 5
    node.last_log_term = 3

    result = node.request_vote("node1", 2, 5, 2)

    assert result is False


def test_rejects_candidate_with_shorter_log():
    node = RaftNode(node_id="node2")
    node.last_log_index = 5
    node.last_log_term = 3

    result = node.request_vote("node1", 2, 4, 3)

    assert result is False


def test_accepts_candidate_with_newer_log_term():
    node = RaftNode(node_id="node2")
    node.last_log_index = 5
    node.last_log_term = 3

    result = node.request_vote("node1", 2, 2, 4)

    assert result is True

def test_accepts_candidate_with_same_log():
    node = RaftNode(node_id="node2")
    node.last_log_index = 5
    node.last_log_term = 3

    result = node.request_vote("node1", 2, 5, 3)

    assert result is True


def test_node_cannot_vote_twice_after_restart(tmp_path):
    db_path = tmp_path / "raft_test.db"

    # First instance votes for node2
    storage1 = Storage(db_path)
    node1 = RaftNode(node_id="node1", storage=storage1)

    assert node1.request_vote("node2", 1) is True

    # Simulate restart by creating a new node using the same database
    storage2 = Storage(db_path)
    restarted_node = RaftNode(node_id="node1", storage=storage2)

    # It must remember its previous vote
    assert restarted_node.current_term == 1
    assert restarted_node.voted_for == "node2"

    # It must reject a different candidate in the same term
    assert restarted_node.request_vote("node3", 1) is False


def test_two_votes_do_not_elect_leader():
    node = RaftNode(node_id="node1")
    node.start_election()

    node.receive_vote_response("node2", 1, True, 1)

    assert len(node.votes_received) == 2
    assert node.state == NodeState.CANDIDATE


def test_three_votes_elect_leader():
    node = RaftNode(node_id="node1")
    node.start_election()

    node.receive_vote_response("node2", 1, True, 1)
    node.receive_vote_response("node3", 1, True, 1)

    assert len(node.votes_received) == 3
    assert node.state == NodeState.LEADER


def test_duplicate_vote_counts_only_once():
    node = RaftNode(node_id="node1")
    node.start_election()

    node.receive_vote_response("node2", 1, True, 1)
    node.receive_vote_response("node2", 1, True, 1)

    assert len(node.votes_received) == 2
    assert node.state == NodeState.CANDIDATE


def test_ignores_outdated_election_response():
    node = RaftNode(node_id="node1")
    node.start_election()

    node.receive_vote_response("node2", 1, True, 0)

    assert len(node.votes_received) == 1
    assert node.state == NodeState.CANDIDATE


def test_steps_down_when_higher_term_received():
    node = RaftNode(node_id="node1")
    node.start_election()

    node.receive_vote_response("node2", 2, True, 1)

    assert node.current_term == 2
    assert node.state == NodeState.FOLLOWER
    assert node.voted_for is None
    assert len(node.votes_received) == 0

def test_ignores_vote_response_with_stale_term():
    node = RaftNode(node_id="node1")
    node.start_election()

    # Response comes from an older term
    node.receive_vote_response("node2", 0, True, 1)

    # The old response must not count
    assert len(node.votes_received) == 1
    assert node.state == NodeState.CANDIDATE
    assert node.current_term == 1

def test_old_term_entry_cannot_advance_commit_index(tmp_path):
    storage = Storage(tmp_path / "raft.db")
    storage.save_term_vote(2, "node1")

    storage.append_entries([
        {
            "index": 1,
            "term": 1,
            "command": {"operation": "noop"}
        }
    ])

    node = RaftNode(node_id="node1", storage=storage)
    node.state = NodeState.LEADER
    node.match_index = {
        "node1": 1,
        "node2": 0,
        "node3": 0,
        "node4": 0,
        "node5": 0
    }

    node.acknowledge_replication("node2", 2, 1)
    node.acknowledge_replication("node3", 2, 1)

    metadata = storage.load_metadata()

    assert metadata["commit_index"] == 0

def test_leader_appends_current_term_noop_after_election(tmp_path):
    storage = Storage(tmp_path / "noop_test.db")
    node = RaftNode(node_id="node1", storage=storage)

    node.start_election()

    node.receive_vote_response("node2", 1, True, 1)
    node.receive_vote_response("node3", 1, True, 1)

    assert node.state == NodeState.LEADER
    assert node.last_log_index == 1
    assert node.last_log_term == 1

    entry = storage.get_entry(1)

    assert entry["term"] == 1
    assert entry["command"]["operation"] == "noop"

def test_noop_commits_only_after_majority_replication(tmp_path):
    storage = Storage(tmp_path / "noop_commit_test.db")
    node = RaftNode(node_id="node1", storage=storage)

    node.start_election()

    node.receive_vote_response("node2", 1, True, 1)
    node.receive_vote_response("node3", 1, True, 1)

    # Leader alone has only one copy
    metadata = storage.load_metadata()
    assert metadata["commit_index"] == 0

    # Two copies: leader + node2
    result = node.acknowledge_replication("node2", 1, 1)

    assert result is False
    assert storage.load_metadata()["commit_index"] == 0

    # Three copies: leader + node2 + node3
    result = node.acknowledge_replication("node3", 1, 1)

    assert result is True
    assert storage.load_metadata()["commit_index"] == 1