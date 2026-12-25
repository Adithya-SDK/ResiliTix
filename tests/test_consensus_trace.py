
import pytest

from src.consensus.raft_node import RaftNode, NodeState

from src.time_ordering import (
    EventRecorder,
    InMemoryEventSink,
    LamportClock,
    SkewedWallClock,
    RpcClock,
)

from src.time_ordering.consensus_trace import ConsensusTracer


def make_tracer(node_id="node1"):
    node = RaftNode(node_id=node_id)
    sink = InMemoryEventSink()

    recorder = EventRecorder(
        node_id=node_id,
        clock=LamportClock(),
        wall_clock=SkewedWallClock(),
        sink=sink,
    )

    tracer = ConsensusTracer(node, recorder)

    return node, tracer, sink


def event_types(sink):
    return [
        event.event_type
        for event in sink.snapshot()
    ]


def test_election_records_events():
    node, tracer, sink = make_tracer()

    tracer.start_election()

    assert node.state == NodeState.CANDIDATE
    assert node.current_term == 1

    assert event_types(sink) == [
        "election_started",
        "role_changed",
    ]


def test_vote_granted_is_recorded():
    node, tracer, sink = make_tracer("node2")

    result = tracer.request_vote(
        "node1",
        1,
        correlation_id="vote-1",
    )

    assert result is True
    assert node.voted_for == "node1"

    event = sink.snapshot()[0]

    assert event.event_type == "vote_granted"
    assert event.correlation_id == "vote-1"


def test_vote_rejected_is_recorded():
    node, tracer, sink = make_tracer("node2")

    tracer.request_vote("node1", 1)

    result = tracer.request_vote("node3", 1)

    assert result is False

    assert event_types(sink) == [
        "vote_granted",
        "vote_rejected",
    ]


def test_leader_role_change_is_recorded():
    node, tracer, sink = make_tracer()

    tracer.start_election()

    tracer.receive_vote_response(
        "node2", 1, True, 1
    )

    tracer.receive_vote_response(
        "node3", 1, True, 1
    )

    assert node.state == NodeState.LEADER

    assert event_types(sink) == [
        "election_started",
        "role_changed",
        "vote_response_processed",
        "vote_response_processed",
        "role_changed",
    ]


def test_higher_term_role_change():
    node, tracer, sink = make_tracer()

    tracer.start_election()

    tracer.receive_vote_response(
        "node2", 2, True, 1
    )

    assert node.state == NodeState.FOLLOWER
    assert node.current_term == 2

    assert event_types(sink)[-2:] == [
        "vote_response_processed",
        "role_changed",
    ]


def test_outdated_vote_does_not_change_role():
    node, tracer, sink = make_tracer()

    tracer.start_election()

    tracer.receive_vote_response(
        "node2", 1, True, 0
    )

    assert node.state == NodeState.CANDIDATE
    assert len(node.votes_received) == 1

    assert event_types(sink).count(
        "role_changed"
    ) == 1


def test_consensus_event_order():
    node, tracer, sink = make_tracer()

    tracer.start_election()

    tracer.receive_vote_response(
        "node2", 1, True, 1
    )

    times = [
        event.logical_time
        for event in sink.snapshot()
    ]

    assert times == [1, 2, 3]


def test_node_id_mismatch_is_rejected():
    node, tracer, sink = make_tracer()

    another_node = RaftNode(node_id="node2")

    with pytest.raises(ValueError):
        ConsensusTracer(
            another_node,
            tracer.recorder,
        )


def test_rpc_and_consensus_vote_are_linked():
    node, tracer, sink = make_tracer("node2")

    sender = RpcClock(LamportClock())

    receiver = RpcClock(
        tracer.recorder.clock,
        tracer.recorder,
    )

    request = sender.stamp_request(
        {
            "candidate_id": "node1",
            "term": 1,
        },
        correlation_id="vote-rpc-1",
    )

    def handle_vote(message):
        granted = tracer.request_vote(
            message["candidate_id"],
            message["term"],
            correlation_id=message["correlation_id"],
        )

        return {"vote_granted": granted}

    response = receiver.handle_request(
        request,
        handle_vote,
    )

    sender.receive_response(response, request)

    assert response["vote_granted"] is True

    assert event_types(sink) == [
        "rpc_request_received",
        "vote_granted",
        "rpc_response_sent",
    ]

    assert {
        event.correlation_id
        for event in sink.snapshot()
    } == {"vote-rpc-1"}

    assert [
        event.logical_time
        for event in sink.snapshot()
    ] == [2, 3, 4]
