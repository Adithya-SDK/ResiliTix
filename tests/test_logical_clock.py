
"""Unit tests for the Lamport logical clock."""

from concurrent.futures import ThreadPoolExecutor

import pytest

from src.time_ordering.clock import LamportClock


def test_initial_time():
    clock = LamportClock()
    assert clock.logical_time == 0


def test_tick_increments_clock():
    clock = LamportClock()

    assert clock.tick() == 1
    assert clock.tick() == 2
    assert clock.tick() == 3


def test_receive_higher_remote_time():
    clock = LamportClock(initial_time=2)

    assert clock.receive(10) == 11
    assert clock.logical_time == 11


def test_receive_lower_remote_time():
    clock = LamportClock(initial_time=10)

    assert clock.receive(3) == 11


def test_receive_equal_remote_time():
    clock = LamportClock(initial_time=5)

    assert clock.receive(5) == 6


def test_causal_ordering_between_nodes():
    node1 = LamportClock()
    node2 = LamportClock()

    sent_time = node1.tick()
    received_time = node2.receive(sent_time)

    assert received_time > sent_time

    reply_time = node2.tick()
    final_time = node1.receive(reply_time)

    assert final_time > reply_time


def test_clock_never_moves_backwards():
    clock = LamportClock()

    timestamps = [
        clock.tick(),
        clock.receive(20),
        clock.receive(2),
        clock.tick(),
    ]

    assert all(
        earlier < later
        for earlier, later in zip(timestamps, timestamps[1:])
    )


def test_negative_remote_time_rejected():
    clock = LamportClock()

    with pytest.raises(ValueError):
        clock.receive(-1)

    assert clock.logical_time == 0


def test_invalid_remote_time_rejected():
    clock = LamportClock()

    with pytest.raises(TypeError):
        clock.receive("10")

    assert clock.logical_time == 0


def test_negative_initial_time_rejected():
    with pytest.raises(ValueError):
        LamportClock(initial_time=-1)


def test_concurrent_ticks_are_thread_safe():
    clock = LamportClock()

    with ThreadPoolExecutor(max_workers=8) as executor:
        results = list(
            executor.map(lambda _: clock.tick(), range(1000))
        )

    assert clock.logical_time == 1000
    assert sorted(results) == list(range(1, 1001))


def test_concurrent_tick_and_receive():
    clock = LamportClock()

    def update(index):
        if index % 2 == 0:
            return clock.tick()
        return clock.receive(0)

    with ThreadPoolExecutor(max_workers=8) as executor:
        results = list(executor.map(update, range(1000)))

    assert clock.logical_time == 1000
    assert sorted(results) == list(range(1, 1001))
