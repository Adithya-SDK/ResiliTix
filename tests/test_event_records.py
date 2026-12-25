
"""Unit tests for structured event records."""

import json
from datetime import datetime, timedelta, timezone

import pytest

from src.time_ordering import (
    EventRecord,
    LamportClock,
    SkewedWallClock,
)


FIXED_TIME = datetime(
    2026, 12, 18, 12, 0, 0, tzinfo=timezone.utc
)


def make_event(**overrides):
    values = {
        "event_type": "rpc_send",
        "node_id": "node-1",
        "logical_time": 5,
        "wall_time": FIXED_TIME,
        "event_sequence": 1,
        "skew_offset_seconds": 0.0,
        "monotonic_elapsed_seconds": 1.5,
        "correlation_id": "rpc-001",
    }

    values.update(overrides)
    return EventRecord(**values)


def test_event_creation():
    event = make_event()

    assert event.event_type == "rpc_send"
    assert event.node_id == "node-1"
    assert event.logical_time == 5
    assert event.event_sequence == 1


def test_dictionary_serialization():
    event = make_event()
    record = event.to_dict()

    assert record["wall_time"] == FIXED_TIME.isoformat()
    assert record["logical_time"] == 5
    assert record["correlation_id"] == "rpc-001"


def test_json_serialization():
    event = make_event()
    decoded = json.loads(event.to_json())

    assert decoded == event.to_dict()


def test_optional_correlation_id():
    event = make_event(
        event_type="local_event",
        correlation_id=None,
    )

    assert event.to_dict()["correlation_id"] is None


def test_negative_logical_time_rejected():
    with pytest.raises(ValueError):
        make_event(logical_time=-1)


def test_invalid_logical_time_rejected():
    with pytest.raises(TypeError):
        make_event(logical_time="5")


def test_negative_event_sequence_rejected():
    with pytest.raises(ValueError):
        make_event(event_sequence=-1)


def test_empty_node_id_rejected():
    with pytest.raises(ValueError):
        make_event(node_id="")


def test_empty_event_type_rejected():
    with pytest.raises(ValueError):
        make_event(event_type="")


def test_empty_correlation_id_rejected():
    with pytest.raises(ValueError):
        make_event(correlation_id="")


def test_negative_elapsed_time_rejected():
    with pytest.raises(ValueError):
        make_event(monotonic_elapsed_seconds=-1)


def test_non_finite_elapsed_time_rejected():
    with pytest.raises(ValueError):
        make_event(monotonic_elapsed_seconds=float("nan"))


def test_non_finite_skew_rejected():
    with pytest.raises(ValueError):
        make_event(skew_offset_seconds=float("inf"))


def test_naive_wall_time_rejected():
    with pytest.raises(ValueError):
        make_event(wall_time=datetime(2026, 12, 18))


def test_wall_time_normalized_to_utc():
    local_zone = timezone(timedelta(hours=5, minutes=30))

    event = make_event(
        wall_time=FIXED_TIME.astimezone(local_zone)
    )

    assert event.wall_time == FIXED_TIME
    assert event.wall_time.tzinfo == timezone.utc


def test_send_receive_correlation():
    sender_clock = LamportClock()
    receiver_clock = LamportClock()

    sent = make_event(
        node_id="node-1",
        logical_time=sender_clock.tick(),
    )

    received = make_event(
        event_type="rpc_receive",
        node_id="node-2",
        logical_time=receiver_clock.receive(sent.logical_time),
        correlation_id=sent.correlation_id,
    )

    assert received.correlation_id == sent.correlation_id
    assert received.logical_time > sent.logical_time


def test_skewed_wall_time_record():
    wall_clock = SkewedWallClock(
        offset_seconds=-120,
        time_source=lambda: FIXED_TIME,
    )

    event = make_event(
        wall_time=wall_clock.now(),
        skew_offset_seconds=wall_clock.offset_seconds,
    )

    assert event.wall_time == FIXED_TIME - timedelta(seconds=120)
    assert event.skew_offset_seconds == -120
    assert event.logical_time == 5


def test_record_contains_only_expected_metadata():
    record = make_event().to_dict()

    assert set(record) == {
        "event_type",
        "node_id",
        "logical_time",
        "wall_time",
        "event_sequence",
        "skew_offset_seconds",
        "monotonic_elapsed_seconds",
        "correlation_id",
        "request_id",
        "log_index",
        "term",
    }

    assert record["request_id"] is None
    assert record["log_index"] is None
    assert record["term"] is None
