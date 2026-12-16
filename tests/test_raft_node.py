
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
