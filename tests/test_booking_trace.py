
import sqlite3

import pytest

from src.replication.storage import Storage
from src.time_ordering import (
    BookingTracer,
    EventRecorder,
    InMemoryEventSink,
    LamportClock,
    SkewedWallClock,
)


@pytest.fixture
def setup_booking(tmp_path):
    db_path = tmp_path / "node1.db"

    storage = Storage(db_path)
    storage.save_term_vote(2, None)

    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "INSERT INTO seats (event_id, seat_id) VALUES (?, ?)",
            ("E1", "A1"),
        )

    sink = InMemoryEventSink()

    recorder = EventRecorder(
        node_id="node1",
        clock=LamportClock(),
        wall_clock=SkewedWallClock(),
        sink=sink,
    )

    tracer = BookingTracer(storage, recorder)

    return storage, tracer, sink


def booking_command(request_id="R1"):
    return {
        "operation": "book",
        "request_id": request_id,
        "event_id": "E1",
        "seat_id": "A1",
        "customer_id": "C1",
        "booking_id": "B1",
    }


def cancellation_command():
    command = booking_command("R2")
    command["operation"] = "cancel"
    return command


def append_commands(storage, *commands):
    storage.append_entries([
        {
            "index": index,
            "term": 2,
            "command": command,
        }
        for index, command in enumerate(commands, start=1)
    ])


def test_booking_request_trace(setup_booking):
    storage, tracer, sink = setup_booking

    event = tracer.record_request(booking_command())

    assert event.event_type == "booking_requested"
    assert event.request_id == "R1"
    assert event.log_index is None


def test_booking_commit_trace(setup_booking):
    storage, tracer, sink = setup_booking

    append_commands(storage, booking_command())

    tracer.save_commit(1)

    event = sink.snapshot()[0]

    assert event.event_type == "booking_committed"
    assert event.request_id == "R1"
    assert event.log_index == 1
    assert event.term == 2


def test_complete_booking_lifecycle(setup_booking):
    storage, tracer, sink = setup_booking

    command = booking_command()

    tracer.record_request(
        command,
        correlation_id="booking-1",
    )

    append_commands(storage, command)

    tracer.save_commit(
        1,
        correlation_id="booking-1",
    )

    results = tracer.apply_committed(
        correlation_id="booking-1",
    )

    events = sink.snapshot()

    assert len(results) == 1
    assert results[0]["result"]["ok"] is True

    assert [event.event_type for event in events] == [
        "booking_requested",
        "booking_committed",
        "booking_applied",
        "booking_result_success",
    ]

    assert [event.logical_time for event in events] == [
        1, 2, 3, 4
    ]

    assert all(
        event.request_id == "R1"
        for event in events
    )

    assert all(
        event.correlation_id == "booking-1"
        for event in events
    )

    assert storage.load_metadata()["last_applied"] == 1


def test_booking_and_cancellation_order(setup_booking):
    storage, tracer, sink = setup_booking

    append_commands(
        storage,
        booking_command(),
        cancellation_command(),
    )

    tracer.save_commit(2)
    results = tracer.apply_committed()

    assert len(results) == 2

    applied = [
        event
        for event in sink.snapshot()
        if event.event_type in (
            "booking_applied",
            "cancellation_applied",
        )
    ]

    assert [event.log_index for event in applied] == [1, 2]

    assert [event.request_id for event in applied] == [
        "R1", "R2"
    ]

    assert storage.load_metadata()["last_applied"] == 2


def test_repeated_commit_not_traced_twice(setup_booking):
    storage, tracer, sink = setup_booking

    append_commands(storage, booking_command())

    tracer.save_commit(1)
    tracer.save_commit(1)

    events = sink.snapshot()

    assert len(events) == 1
    assert events[0].event_type == "booking_committed"


def test_repeated_application_not_traced_twice(setup_booking):
    storage, tracer, sink = setup_booking

    append_commands(storage, booking_command())

    tracer.save_commit(1)
    tracer.apply_committed()

    previous_events = sink.snapshot()

    assert tracer.apply_committed() == []
    assert sink.snapshot() == previous_events


def test_uncommitted_booking_not_applied(setup_booking):
    storage, tracer, sink = setup_booking

    append_commands(storage, booking_command())

    assert tracer.apply_committed() == []
    assert sink.snapshot() == []

    assert storage.load_metadata()["last_applied"] == 0


def test_noop_not_recorded_as_booking(setup_booking):
    storage, tracer, sink = setup_booking

    append_commands(
        storage,
        {"operation": "noop"},
    )

    tracer.save_commit(1)
    results = tracer.apply_committed()

    assert len(results) == 1
    assert results[0]["operation"] == "noop"
    assert sink.snapshot() == []


def test_duplicate_request_result(setup_booking):
    storage, tracer, sink = setup_booking

    append_commands(
        storage,
        booking_command(),
        booking_command(),
    )

    tracer.save_commit(2)
    results = tracer.apply_committed()

    assert len(results) == 2
    assert results[0]["result"] == results[1]["result"]

    success_events = [
        event
        for event in sink.snapshot()
        if event.event_type == "booking_result_success"
    ]

    assert len(success_events) == 2

    assert [
        event.log_index for event in success_events
    ] == [1, 2]


def test_request_id_conflict_trace(setup_booking):
    storage, tracer, sink = setup_booking

    first = booking_command()
    second = booking_command()
    second["customer_id"] = "C2"

    append_commands(storage, first, second)

    tracer.save_commit(2)
    tracer.apply_committed()

    conflicts = [
        event
        for event in sink.snapshot()
        if event.event_type == "request_id_conflict"
    ]

    assert len(conflicts) == 1
    assert conflicts[0].request_id == "R1"
    assert conflicts[0].log_index == 2


def test_rejected_booking_trace(setup_booking):
    storage, tracer, sink = setup_booking

    first = booking_command()
    second = booking_command("R2")
    second["customer_id"] = "C2"
    second["booking_id"] = "B2"

    append_commands(storage, first, second)

    tracer.save_commit(2)
    results = tracer.apply_committed()

    assert results[0]["result"]["ok"] is True
    assert results[1]["result"]["ok"] is False

    rejected = [
        event
        for event in sink.snapshot()
        if event.event_type == "booking_result_rejected"
    ]

    assert len(rejected) == 1
    assert rejected[0].request_id == "R2"
    assert rejected[0].log_index == 2


def test_invalid_request_not_traced(setup_booking):
    storage, tracer, sink = setup_booking

    with pytest.raises(ValueError):
        tracer.record_request(booking_command(""))

    assert sink.snapshot() == []
    assert tracer.recorder.clock.logical_time == 0
