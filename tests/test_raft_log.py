from src.replication.storage import Storage
from src.consensus.raft_node import RaftNode, NodeState


def entry(index, term, operation="noop"):
    return {
        "index": index,
        "term": term,
        "command": {"operation": operation}
    }


def test_conflicting_uncommitted_suffix_is_replaced(tmp_path):
    storage = Storage(tmp_path / "raft.db")
    storage.save_term_vote(1, None)
    storage.append_entries([
        entry(1, 1),
        entry(2, 1),
        entry(3, 1)
    ])

    node = RaftNode(node_id="node2", storage=storage)

    result = node.append_entries(
        "node1", 2, 1, 1, [entry(2, 2)], 0
    )

    assert result is True
    assert storage.get_entry(1) == entry(1, 1)
    assert storage.get_entry(2) == entry(2, 2)
    assert storage.get_entry(3) is None


def test_stale_leader_is_rejected(tmp_path):
    storage = Storage(tmp_path / "raft.db")
    storage.save_term_vote(1, None)
    storage.save_term_vote(3, None)

    node = RaftNode(node_id="node2", storage=storage)

    result = node.append_entries(
        "node1", 2, 0, 0, [], 0
    )

    assert result is False
    assert node.current_term == 3


def test_delayed_old_term_replication_response_is_ignored(tmp_path):
    storage = Storage(tmp_path / "raft.db")
    storage.save_term_vote(1, None)
    storage.save_term_vote(3, None)
    storage.append_entries([entry(1, 3)])

    node = RaftNode(node_id="node1", storage=storage)
    node.state = NodeState.LEADER
    node.match_index = {
        "node1": 1,
        "node2": 0,
        "node3": 0,
        "node4": 0,
        "node5": 0
    }

    result = node.acknowledge_replication("node2", 2, 1)

    assert result is False
    assert node.state == NodeState.LEADER
    assert node.match_index["node2"] == 0
    assert storage.load_metadata()["commit_index"] == 0


def test_committed_entry_cannot_be_overwritten(tmp_path):
    storage = Storage(tmp_path / "raft.db")
    storage.save_term_vote(1, None)
    storage.append_entries([entry(1, 1)])
    storage.save_commit(1)

    node = RaftNode(node_id="node2", storage=storage)

    result = node.append_entries(
        "node1", 2, 0, 0, [entry(1, 2)], 1
    )

    assert result is False
    assert storage.get_entry(1) == entry(1, 1)
    assert storage.load_metadata()["commit_index"] == 1
