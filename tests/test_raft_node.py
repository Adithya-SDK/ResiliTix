
from src.consensus.raft_node import RaftNode, NodeState


def test_new_node_starts_as_follower():
    node = RaftNode(node_id="node1")

    assert node.node_id == "node1"
    assert node.state == NodeState.FOLLOWER
    assert node.current_term == 0
    assert node.voted_for is None
