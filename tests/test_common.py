from src.common.constants import NODE_IDS, NODE_COUNT, QUORUM_SIZE
from src.common.models import NodeRole, Operation


def test_node_count():
    assert NODE_COUNT == 5


def test_unique_node_ids():
    assert len(set(NODE_IDS)) == NODE_COUNT


def test_quorum_size():
    assert QUORUM_SIZE == 3


def test_node_roles():
    assert NodeRole.FOLLOWER.value == "follower"
    assert NodeRole.CANDIDATE.value == "candidate"
    assert NodeRole.LEADER.value == "leader"


def test_operations():
    assert Operation.BOOK.value == "book"
    assert Operation.CANCEL.value == "cancel"
    assert Operation.READ.value == "read"
    assert Operation.NOOP.value == "noop"