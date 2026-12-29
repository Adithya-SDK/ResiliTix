
import sqlite3

from src.replication.storage import Storage
from src.consensus.raft_node import RaftNode, NodeState


def valid_booking_command(request_id="proposal-r1"):
    return {
        "request_id": request_id,
        "operation": "book",
        "event_id": "E1",
        "seat_id": "A1",
        "customer_id": "C1",
        "booking_id": "B1",
    }


def prepare_booking_storage(db_path):
    storage = Storage(db_path)

    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "INSERT INTO seats (event_id, seat_id) VALUES (?, ?)",
            ("E1", "A1")
        )

    return storage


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

    storage1 = Storage(db_path)
    node1 = RaftNode(node_id="node1", storage=storage1)

    assert node1.request_vote("node2", 1) is True

    storage2 = Storage(db_path)
    restarted_node = RaftNode(node_id="node1", storage=storage2)

    assert restarted_node.current_term == 1
    assert restarted_node.voted_for == "node2"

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

    node.receive_vote_response("node2", 0, True, 1)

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

    assert storage.load_metadata()["commit_index"] == 0

    result = node.acknowledge_replication("node2", 1, 1)

    assert result is False
    assert storage.load_metadata()["commit_index"] == 0

    result = node.acknowledge_replication("node3", 1, 1)

    assert result is True
    assert storage.load_metadata()["commit_index"] == 1


def test_follower_cannot_submit_command(tmp_path):
    storage = Storage(tmp_path / "proposal_follower.db")
    node = RaftNode(node_id="node1", storage=storage)

    result = node.submit_command(valid_booking_command())

    assert result is None
    assert node.last_log_index == 0


def test_leader_can_submit_command(tmp_path):
    storage = Storage(tmp_path / "proposal_leader.db")
    node = RaftNode(node_id="node1", storage=storage)

    node.start_election()
    node.receive_vote_response("node2", 1, True, 1)
    node.receive_vote_response("node3", 1, True, 1)

    result = node.submit_command(valid_booking_command())

    assert result == {"index": 2, "term": 1}

    entry = storage.get_entry(2)

    assert entry["term"] == 1
    assert entry["command"]["operation"] == "book"


def test_proposal_waits_for_majority(tmp_path):
    db_path = tmp_path / "proposal_majority.db"
    storage = prepare_booking_storage(db_path)
    node = RaftNode(node_id="node1", storage=storage)

    node.start_election()
    node.receive_vote_response("node2", 1, True, 1)
    node.receive_vote_response("node3", 1, True, 1)

    result = node.submit_command(valid_booking_command())

    index = result["index"]
    term = result["term"]

    node.acknowledge_replication("node2", term, index)

    assert node.wait_for_commit(index, term, timeout=0.1) is False

    node.acknowledge_replication("node3", term, index)

    assert node.wait_for_commit(index, term, timeout=1) is True


def test_wait_for_commit_times_out(tmp_path):
    storage = Storage(tmp_path / "proposal_timeout.db")
    node = RaftNode(node_id="node1", storage=storage)

    node.start_election()
    node.receive_vote_response("node2", 1, True, 1)
    node.receive_vote_response("node3", 1, True, 1)

    result = node.submit_command(valid_booking_command("proposal-timeout"))

    assert node.wait_for_commit(
        result["index"],
        result["term"],
        timeout=0.1
    ) is False
