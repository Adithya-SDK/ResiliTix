
from src.replication.storage import Storage
from src.consensus.raft_node import RaftNode, NodeState


def make_node(tmp_path):
    storage = Storage(tmp_path / "raft.db")
    storage.save_term_vote(2, None)
    return RaftNode(node_id="node2", storage=storage)


def test_rejects_old_leader_term(tmp_path):
    node = make_node(tmp_path)

    result = node.append_entries(
        "node1", 1, 0, 0, [], 0
    )

    assert result is False


def test_accepts_valid_empty_heartbeat(tmp_path):
    node = make_node(tmp_path)

    result = node.append_entries(
        "node1", 2, 0, 0, [], 0
    )

    assert result is True
    assert node.state == NodeState.FOLLOWER


def test_rejects_wrong_log_prefix(tmp_path):
    node = make_node(tmp_path)

    result = node.append_entries(
        "node1", 2, 1, 1, [], 0
    )

    assert result is False


def test_accepts_matching_log_prefix(tmp_path):
    node = make_node(tmp_path)
    node.storage.append_entries([
        {"index": 1, "term": 1, "command": {"operation": "noop"}}
    ])

    result = node.append_entries(
        "node1", 2, 1, 1, [], 0
    )

    assert result is True


def test_committed_noop_is_applied(tmp_path):
    node = make_node(tmp_path)

    entries = [
        {
            "index": 1,
            "term": 2,
            "command": {"operation": "noop"}
        }
    ]

    result = node.append_entries(
        "node1", 2, 0, 0, entries, 1
    )

    assert result is True

    metadata = node.storage.load_metadata()
    assert metadata["commit_index"] == 1
    assert metadata["last_applied"] == 1


def test_uncommitted_entry_is_not_applied(tmp_path):
    node = make_node(tmp_path)

    entries = [
        {
            "index": 1,
            "term": 2,
            "command": {"operation": "noop"}
        }
    ]

    result = node.append_entries(
        "node1", 2, 0, 0, entries, 0
    )

    assert result is True

    metadata = node.storage.load_metadata()
    assert metadata["commit_index"] == 0
    assert metadata["last_applied"] == 0