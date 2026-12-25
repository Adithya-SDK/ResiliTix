
from threading import RLock
from unittest.mock import Mock

from src.time_ordering import (
    EventRecorder,
    InMemoryEventSink,
    LamportClock,
    SkewedWallClock,
)

from src.time_ordering.consensus_trace import ConsensusTracer


def make_tracer():
    node = Mock()
    node.node_id = "node2"
    node.state = "follower"
    node.state_lock = RLock()

    metadata = {"commit_index": 0}

    node.storage.load_metadata.side_effect = (
        lambda: dict(metadata)
    )

    sink = InMemoryEventSink()

    recorder = EventRecorder(
        node_id="node2",
        clock=LamportClock(),
        wall_clock=SkewedWallClock(),
        sink=sink,
    )

    tracer = ConsensusTracer(node, recorder)

    return node, tracer, sink, metadata


def event_types(sink):
    return [
        event.event_type
        for event in sink.snapshot()
    ]


def test_accepted_append_is_recorded():
    node, tracer, sink, metadata = make_tracer()

    node.append_entries.return_value = True

    result = tracer.append_entries(
        "node1", 1, 0, 0, [], 0,
        correlation_id="append-1",
    )

    assert result is True

    assert event_types(sink) == [
        "append_received",
        "append_accepted",
    ]

    node.append_entries.assert_called_once_with(
        "node1", 1, 0, 0, [], 0
    )


def test_rejected_append_is_recorded():
    node, tracer, sink, metadata = make_tracer()

    node.append_entries.return_value = False

    result = tracer.append_entries(
        "node1", 1, 0, 0, [], 0
    )

    assert result is False

    assert event_types(sink) == [
        "append_received",
        "append_rejected",
    ]


def test_follower_commit_advancement():
    node, tracer, sink, metadata = make_tracer()

    def append(*args):
        metadata["commit_index"] = 3
        return True

    node.append_entries.side_effect = append

    tracer.append_entries(
        "node1", 1, 0, 0, [], 3,
        correlation_id="append-3",
    )

    assert event_types(sink) == [
        "append_received",
        "append_accepted",
        "commit_advanced",
    ]

    assert {
        event.correlation_id
        for event in sink.snapshot()
    } == {"append-3"}


def test_unchanged_commit_is_not_recorded():
    node, tracer, sink, metadata = make_tracer()

    metadata["commit_index"] = 3
    node.append_entries.return_value = True

    tracer.append_entries(
        "node1", 1, 0, 0, [], 3
    )

    assert "commit_advanced" not in event_types(sink)


def test_append_role_change():
    node, tracer, sink, metadata = make_tracer()

    node.state = "candidate"

    def append(*args):
        node.state = "follower"
        return True

    node.append_entries.side_effect = append

    tracer.append_entries(
        "node1", 2, 0, 0, [], 0
    )

    assert node.state == "follower"

    assert event_types(sink) == [
        "append_received",
        "append_accepted",
        "role_changed",
    ]


def test_leader_commit_advancement():
    node, tracer, sink, metadata = make_tracer()

    node.state = "leader"

    def acknowledge(*args):
        metadata["commit_index"] = 5
        return True

    node.acknowledge_replication.side_effect = acknowledge

    result = tracer.acknowledge_replication(
        "node3", 1, 5,
        correlation_id="replication-1",
    )

    assert result is True

    assert event_types(sink) == [
        "replication_response_processed",
        "commit_advanced",
    ]

    node.acknowledge_replication.assert_called_once_with(
        "node3", 1, 5
    )


def test_replication_without_commit_advancement():
    node, tracer, sink, metadata = make_tracer()

    node.acknowledge_replication.return_value = False

    result = tracer.acknowledge_replication(
        "node3", 1, 2
    )

    assert result is False

    assert event_types(sink) == [
        "replication_response_processed",
    ]


def test_replication_role_change():
    node, tracer, sink, metadata = make_tracer()

    node.state = "leader"

    def acknowledge(*args):
        node.state = "follower"
        return False

    node.acknowledge_replication.side_effect = acknowledge

    tracer.acknowledge_replication(
        "node3", 2, 0
    )

    assert event_types(sink) == [
        "replication_response_processed",
        "role_changed",
    ]


def test_replication_event_logical_order():
    node, tracer, sink, metadata = make_tracer()

    node.append_entries.return_value = True

    tracer.append_entries(
        "node1", 1, 0, 0, [], 0
    )

    assert [
        event.logical_time
        for event in sink.snapshot()
    ] == [1, 2]


def test_append_without_storage():
    node, tracer, sink, metadata = make_tracer()

    node.storage = None
    node.append_entries.return_value = False

    result = tracer.append_entries(
        "node1", 1, 0, 0, [], 0
    )

    assert result is False

    assert event_types(sink) == [
        "append_received",
        "append_rejected",
    ]
