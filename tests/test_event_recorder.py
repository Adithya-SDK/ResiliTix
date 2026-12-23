
"""Tests for common event collection and recording."""

from concurrent.futures import ThreadPoolExecutor

import pytest

from src.time_ordering import (
    EventRecorder,
    InMemoryEventSink,
    LamportClock,
    SkewedWallClock,
)


def make_recorder(node_id="node1"):
    sink = InMemoryEventSink()

    recorder = EventRecorder(
        node_id=node_id,
        clock=LamportClock(),
        wall_clock=SkewedWallClock(),
        sink=sink,
    )

    return recorder, sink


def test_record_local_event():
    recorder, sink = make_recorder()

    event = recorder.record("election_started")

    assert event.event_type == "election_started"
    assert event.node_id == "node1"
    assert event.logical_time == 1
    assert event.event_sequence == 1
    assert sink.snapshot() == [event]


@pytest.mark.parametrize(
    "event_type",
    [
        "election_started",
        "vote_requested",
        "vote_granted",
        "vote_rejected",
        "append_received",
        "commit_advanced",
        "role_changed",
    ],
)
def test_consensus_event_types(event_type):
    recorder, sink = make_recorder()

    event = recorder.record(event_type)

    assert event.event_type == event_type
    assert len(sink.snapshot()) == 1


def test_event_sequence_increases():
    recorder, sink = make_recorder()

    recorder.record("election_started")
    recorder.record("vote_granted")
    recorder.record("role_changed")

    events = sink.snapshot()

    assert [e.event_sequence for e in events] == [1, 2, 3]
    assert [e.logical_time for e in events] == [1, 2, 3]


def test_remote_event_updates_clock():
    recorder, sink = make_recorder()

    event = recorder.record(
        "rpc_request_received",
        "rpc-1",
        remote_time=20,
    )

    assert event.logical_time == 21
    assert event.correlation_id == "rpc-1"
    assert recorder.clock.logical_time == 21


def test_correlation_links_send_and_receive():
    sender, _ = make_recorder("node1")
    receiver, _ = make_recorder("node2")

    sent = sender.record(
        "rpc_request_sent",
        "rpc-123",
    )

    received = receiver.record(
        "rpc_request_received",
        sent.correlation_id,
        remote_time=sent.logical_time,
    )

    assert sent.correlation_id == received.correlation_id
    assert sent.logical_time < received.logical_time


def test_wall_clock_skew_recorded():
    recorder, _ = make_recorder()

    recorder.wall_clock.set_offset(120)

    event = recorder.record("election_started")

    assert event.skew_offset_seconds == 120
    assert event.logical_time == 1


def test_monotonic_elapsed_time():
    values = iter([100.0, 102.5])

    recorder = EventRecorder(
        node_id="node1",
        clock=LamportClock(),
        wall_clock=SkewedWallClock(),
        sink=InMemoryEventSink(),
        monotonic_source=lambda: next(values),
    )

    event = recorder.record("election_started")

    assert event.monotonic_elapsed_seconds == 2.5


def test_concurrent_event_recording():
    recorder, sink = make_recorder()

    with ThreadPoolExecutor(max_workers=8) as executor:
        list(
            executor.map(
                lambda _: recorder.record("vote_requested"),
                range(100),
            )
        )

    events = sink.snapshot()

    assert len(events) == 100

    assert [e.event_sequence for e in events] == list(
        range(1, 101)
    )

    assert [e.logical_time for e in events] == list(
        range(1, 101)
    )


def test_snapshot_does_not_modify_sink():
    recorder, sink = make_recorder()

    recorder.record("election_started")

    events = sink.snapshot()
    events.clear()

    assert len(sink.snapshot()) == 1


def test_invalid_event_type():
    recorder, sink = make_recorder()

    with pytest.raises(ValueError):
        recorder.record("")

    assert sink.snapshot() == []
    assert recorder.clock.logical_time == 0


def test_invalid_correlation_id():
    recorder, sink = make_recorder()

    with pytest.raises(ValueError):
        recorder.record("vote_requested", "")

    assert sink.snapshot() == []
    assert recorder.clock.logical_time == 0


def test_invalid_sink_input():
    sink = InMemoryEventSink()

    with pytest.raises(TypeError):
        sink.emit("not an event")
