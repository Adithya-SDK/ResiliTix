import random

from src.consensus.raft_node import RaftNode, NodeState
from src.fault_tolerance.detector import FailureDetector
from src.fault_tolerance.runtime import FaultRuntime


class FakeClock:
    now = 0.0

    def __call__(self):
        return self.now


def make():
    clock = FakeClock()
    node = RaftNode("node1")

    detector = FailureDetector(
        clock=clock,
        rng=random.Random(1),
    )

    heartbeats = []

    runtime = FaultRuntime(
        detector=detector,
        is_leader=lambda: node.state == NodeState.LEADER,
        send_heartbeats=lambda: heartbeats.append(node.current_term),
        start_election=node.start_election,
        clock=clock,
    )

    return clock, node, detector, runtime, heartbeats


def test_timeout_triggers_raft_election():
    clock, node, detector, runtime, _ = make()

    clock.now = detector.deadline
    runtime.step()

    assert node.state == NodeState.CANDIDATE
    assert node.current_term == 1
    assert node.voted_for == "node1"


def test_elected_leader_schedules_heartbeats():
    clock, node, detector, runtime, heartbeats = make()

    clock.now = detector.deadline
    runtime.step()

    node.receive_vote_response("node2", 1, True, 1)
    node.receive_vote_response("node3", 1, True, 1)

    assert node.state == NodeState.LEADER

    runtime.step()
    assert heartbeats == [1]

    runtime.step()
    assert heartbeats == [1]

    clock.now += 0.16
    runtime.step()

    assert heartbeats == [1, 1]


def test_valid_leader_contact_prevents_election():
    clock, node, detector, runtime, _ = make()

    old_deadline = detector.deadline
    clock.now = old_deadline - 0.01

    assert detector.leader_contact(0, node.current_term)

    clock.now = old_deadline
    runtime.step()

    assert node.state == NodeState.FOLLOWER
    assert node.current_term == 0


def test_stale_leader_contact_does_not_prevent_election():
    clock, node, detector, runtime, _ = make()

    node.request_vote("node2", 2)
    old_deadline = detector.deadline

    clock.now = old_deadline - 0.01

    assert not detector.leader_contact(1, node.current_term)
    assert detector.deadline == old_deadline

    clock.now = old_deadline
    runtime.step()

    assert node.state == NodeState.CANDIDATE
    assert node.current_term == 3


def test_higher_term_stops_leader_heartbeats():
    clock, node, detector, runtime, heartbeats = make()

    clock.now = detector.deadline
    runtime.step()

    node.receive_vote_response("node2", 1, True, 1)
    node.receive_vote_response("node3", 1, True, 1)

    runtime.step()
    assert heartbeats == [1]

    node.receive_vote_response("node4", 2, False, 1)

    assert node.state == NodeState.FOLLOWER
    assert node.current_term == 2

    clock.now += 0.16
    runtime.step()

    assert heartbeats == [1]
    assert detector.deadline > clock.now