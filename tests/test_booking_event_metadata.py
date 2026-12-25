
import json

import pytest

from src.time_ordering import (
    EventRecorder,
    InMemoryEventSink,
    LamportClock,
    SkewedWallClock,
)


def make_recorder():
    return EventRecorder(
        node_id="node1",
        clock=LamportClock(),
        wall_clock=SkewedWallClock(),
        sink=InMemoryEventSink(),
    )


def test_booking_request_metadata():
    recorder = make_recorder()

    event = recorder.record(
        "booking_requested",
        request_id="R1",
    )

    assert event.request_id == "R1"
    assert event.log_index is None
    assert event.term is None


def test_committed_booking_metadata():
    recorder = make_recorder()

    event = recorder.record(
        "booking_committed",
        request_id="R1",
        log_index=5,
        term=2,
    )

    assert event.request_id == "R1"
    assert event.log_index == 5
    assert event.term == 2


def test_booking_metadata_serialization():
    recorder = make_recorder()

    event = recorder.record(
        "booking_applied",
        correlation_id="rpc-1",
        request_id="R1",
        log_index=5,
        term=2,
    )

    data = json.loads(event.to_json())

    assert data["request_id"] == "R1"
    assert data["log_index"] == 5
    assert data["term"] == 2
    assert data["correlation_id"] == "rpc-1"


def test_existing_events_remain_supported():
    recorder = make_recorder()

    event = recorder.record("election_started")

    assert event.request_id is None
    assert event.log_index is None
    assert event.term is None


@pytest.mark.parametrize("request_id", ["", " ", 123])
def test_invalid_request_id(request_id):
    recorder = make_recorder()

    with pytest.raises(ValueError):
        recorder.record(
            "booking_requested",
            request_id=request_id,
        )

    assert recorder.clock.logical_time == 0
    assert recorder.sink.snapshot() == []


@pytest.mark.parametrize("log_index", [-1, 0, True, 1.5])
def test_invalid_log_index(log_index):
    recorder = make_recorder()

    with pytest.raises(ValueError):
        recorder.record(
            "booking_committed",
            log_index=log_index,
        )

    assert recorder.clock.logical_time == 0
    assert recorder.sink.snapshot() == []


@pytest.mark.parametrize("term", [-1, True, 1.5])
def test_invalid_term(term):
    recorder = make_recorder()

    with pytest.raises(ValueError):
        recorder.record(
            "booking_committed",
            term=term,
        )

    assert recorder.clock.logical_time == 0
    assert recorder.sink.snapshot() == []


def test_booking_lifecycle_order():
    recorder = make_recorder()

    requested = recorder.record(
        "booking_requested",
        request_id="R1",
    )

    committed = recorder.record(
        "booking_committed",
        request_id="R1",
        log_index=5,
        term=2,
    )

    applied = recorder.record(
        "booking_applied",
        request_id="R1",
        log_index=5,
        term=2,
    )

    assert [
        requested.logical_time,
        committed.logical_time,
        applied.logical_time,
    ] == [1, 2, 3]

    assert committed.log_index == applied.log_index
    assert requested.request_id == applied.request_id
    assert committed.term == applied.term
