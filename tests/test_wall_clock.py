
"""Unit tests for diagnostic wall-clock skew."""

from datetime import datetime, timedelta, timezone
from time import monotonic

import pytest

from src.time_ordering.clock import LamportClock, SkewedWallClock


FIXED_TIME = datetime(
    2026, 12, 17, 12, 0, 0, tzinfo=timezone.utc
)


def fake_time():
    return FIXED_TIME


def test_zero_offset():
    clock = SkewedWallClock(time_source=fake_time)

    assert clock.now() == FIXED_TIME
    assert clock.offset_seconds == 0.0


def test_positive_clock_skew():
    clock = SkewedWallClock(
        offset_seconds=120,
        time_source=fake_time,
    )

    assert clock.now() == FIXED_TIME + timedelta(seconds=120)


def test_negative_clock_skew():
    clock = SkewedWallClock(
        offset_seconds=-120,
        time_source=fake_time,
    )

    assert clock.now() == FIXED_TIME - timedelta(seconds=120)


def test_fractional_offset():
    clock = SkewedWallClock(
        offset_seconds=0.5,
        time_source=fake_time,
    )

    assert clock.now() == FIXED_TIME + timedelta(milliseconds=500)


def test_change_offset():
    clock = SkewedWallClock(time_source=fake_time)

    clock.set_offset(60)
    assert clock.offset_seconds == 60
    assert clock.now() == FIXED_TIME + timedelta(seconds=60)

    clock.set_offset(-30)
    assert clock.now() == FIXED_TIME - timedelta(seconds=30)


def test_reset_offset():
    clock = SkewedWallClock(
        offset_seconds=300,
        time_source=fake_time,
    )

    clock.set_offset(0)

    assert clock.now() == FIXED_TIME


def test_timestamp_is_utc():
    local_zone = timezone(timedelta(hours=5, minutes=30))

    clock = SkewedWallClock(
        time_source=lambda: FIXED_TIME.astimezone(local_zone)
    )

    assert clock.now() == FIXED_TIME
    assert clock.now().tzinfo == timezone.utc


def test_default_time_source():
    clock = SkewedWallClock()

    before = datetime.now(timezone.utc)
    timestamp = clock.now()
    after = datetime.now(timezone.utc)

    assert before <= timestamp <= after


def test_invalid_offset_rejected():
    with pytest.raises(TypeError):
        SkewedWallClock(offset_seconds="60")


def test_non_finite_offset_rejected():
    for value in (float("inf"), float("-inf"), float("nan")):
        with pytest.raises(ValueError):
            SkewedWallClock(offset_seconds=value)


def test_naive_datetime_rejected():
    clock = SkewedWallClock(
        time_source=lambda: datetime(2026, 12, 17)
    )

    with pytest.raises(ValueError):
        clock.now()


def test_skew_does_not_affect_lamport_clock():
    logical_clock = LamportClock()
    wall_clock = SkewedWallClock(time_source=fake_time)

    assert logical_clock.tick() == 1

    wall_clock.set_offset(3600)
    assert logical_clock.logical_time == 1
    assert logical_clock.tick() == 2

    wall_clock.set_offset(-3600)
    assert logical_clock.logical_time == 2
    assert logical_clock.receive(10) == 11


def test_skew_does_not_modify_monotonic_deadline():
    wall_clock = SkewedWallClock(time_source=fake_time)

    start = monotonic()
    deadline = start + 10

    wall_clock.set_offset(86400)
    assert wall_clock.now() == FIXED_TIME + timedelta(days=1)

    wall_clock.set_offset(-86400)
    assert wall_clock.now() == FIXED_TIME - timedelta(days=1)

    assert monotonic() >= start
    assert deadline == start + 10


def test_nodes_can_have_different_wall_times():
    node1 = SkewedWallClock(
        offset_seconds=120,
        time_source=fake_time,
    )

    node2 = SkewedWallClock(
        offset_seconds=-120,
        time_source=fake_time,
    )

    assert node1.now() - node2.now() == timedelta(seconds=240)
