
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



@pytest.mark.parametrize(
    "invalid_time",
    [True, False, 1.5, "10", None],
)
def test_invalid_initial_time_types(invalid_time):
    with pytest.raises(TypeError):
        LamportClock(initial_time=invalid_time)


@pytest.mark.parametrize(
    "invalid_time",
    [True, False, 1.5, None],
)
def test_invalid_remote_types_preserve_clock(invalid_time):
    clock = LamportClock(initial_time=7)

    with pytest.raises(TypeError):
        clock.receive(invalid_time)

    assert clock.logical_time == 7
    assert clock.tick() == 8


def test_exact_lamport_values_across_three_nodes():
    node_a = LamportClock()
    node_b = LamportClock()
    node_c = LamportClock()

    assert node_a.tick() == 1

    sent_ab = node_a.tick()
    assert sent_ab == 2

    assert node_b.receive(sent_ab) == 3

    sent_bc = node_b.tick()
    assert sent_bc == 4

    assert node_c.receive(sent_bc) == 5

    sent_ca = node_c.tick()
    assert sent_ca == 6

    assert node_a.receive(sent_ca) == 7

    assert node_a.logical_time == 7
    assert node_b.logical_time == 4
    assert node_c.logical_time == 6


def test_independent_node_clocks():
    node_a = LamportClock()
    node_b = LamportClock()

    assert node_a.tick() == 1
    assert node_b.logical_time == 0

    assert node_b.tick() == 1
    assert node_a.logical_time == 1

    assert node_a.receive(10) == 11
    assert node_b.logical_time == 1


def test_concurrent_high_remote_timestamps():
    clock = LamportClock()

    with ThreadPoolExecutor(max_workers=8) as executor:
        results = list(
            executor.map(
                lambda _: clock.receive(1000),
                range(500),
            )
        )

    assert clock.logical_time == 1500
    assert len(set(results)) == 500
    assert sorted(results) == list(range(1001, 1501))


def test_exact_mixed_event_sequence():
    clock = LamportClock(initial_time=5)

    timestamps = [
        clock.tick(),
        clock.receive(20),
        clock.receive(2),
        clock.tick(),
        clock.receive(23),
    ]


@pytest.mark.parametrize(
    "invalid_time",
    [True, False, 1.5, "10", None],
)
def test_invalid_initial_time_types(invalid_time):
    with pytest.raises(TypeError):
        LamportClock(initial_time=invalid_time)


@pytest.mark.parametrize(
    "invalid_time",
    [True, False, 1.5, None],
)
def test_invalid_remote_types_preserve_clock(invalid_time):
    clock = LamportClock(initial_time=7)

    with pytest.raises(TypeError):
        clock.receive(invalid_time)

    assert clock.logical_time == 7
    assert clock.tick() == 8


def test_exact_lamport_values_across_three_nodes():
    node_a = LamportClock()
    node_b = LamportClock()
    node_c = LamportClock()

    assert node_a.tick() == 1

    sent_ab = node_a.tick()
    assert sent_ab == 2

    assert node_b.receive(sent_ab) == 3

    sent_bc = node_b.tick()
    assert sent_bc == 4

    assert node_c.receive(sent_bc) == 5

    sent_ca = node_c.tick()
    assert sent_ca == 6

    assert node_a.receive(sent_ca) == 7

    assert node_a.logical_time == 7
    assert node_b.logical_time == 4
    assert node_c.logical_time == 6


def test_independent_node_clocks():
    node_a = LamportClock()
    node_b = LamportClock()

    assert node_a.tick() == 1
    assert node_b.logical_time == 0

    assert node_b.tick() == 1
    assert node_a.logical_time == 1

    assert node_a.receive(10) == 11
    assert node_b.logical_time == 1


def test_concurrent_high_remote_timestamps():
    clock = LamportClock()

    with ThreadPoolExecutor(max_workers=8) as executor:
        results = list(
            executor.map(
                lambda _: clock.receive(1000),
                range(500),
            )
        )

    assert clock.logical_time == 1500
    assert len(set(results)) == 500
    assert sorted(results) == list(range(1001, 1501))


def test_exact_mixed_event_sequence():
    clock = LamportClock(initial_time=5)

    timestamps = [
        clock.tick(),
        clock.receive(20),
        clock.receive(2),
        clock.tick(),
        clock.receive(23),
    ]


@pytest.mark.parametrize(
    "invalid_time",
    [True, False, 1.5, "10", None],
)
def test_invalid_initial_time_types(invalid_time):
    with pytest.raises(TypeError):
        LamportClock(initial_time=invalid_time)


@pytest.mark.parametrize(
    "invalid_time",
    [True, False, 1.5, None],
)
def test_invalid_remote_types_preserve_clock(invalid_time):
    clock = LamportClock(initial_time=7)

    with pytest.raises(TypeError):
        clock.receive(invalid_time)

    assert clock.logical_time == 7
    assert clock.tick() == 8


def test_exact_lamport_values_across_three_nodes():
    node_a = LamportClock()
    node_b = LamportClock()
    node_c = LamportClock()

    assert node_a.tick() == 1

    sent_ab = node_a.tick()
    assert sent_ab == 2

    assert node_b.receive(sent_ab) == 3

    sent_bc = node_b.tick()
    assert sent_bc == 4

    assert node_c.receive(sent_bc) == 5

    sent_ca = node_c.tick()
    assert sent_ca == 6

    assert node_a.receive(sent_ca) == 7

    assert node_a.logical_time == 7
    assert node_b.logical_time == 4
    assert node_c.logical_time == 6


def test_independent_node_clocks():
    node_a = LamportClock()
    node_b = LamportClock()

    assert node_a.tick() == 1
    assert node_b.logical_time == 0

    assert node_b.tick() == 1
    assert node_a.logical_time == 1

    assert node_a.receive(10) == 11
    assert node_b.logical_time == 1


def test_concurrent_high_remote_timestamps():
    clock = LamportClock()

    with ThreadPoolExecutor(max_workers=8) as executor:
        results = list(
            executor.map(
                lambda _: clock.receive(1000),
                range(500),
            )
        )

    assert clock.logical_time == 1500
    assert len(set(results)) == 500
    assert sorted(results) == list(range(1001, 1501))


def test_exact_mixed_event_sequence():
    clock = LamportClock(initial_time=5)

    timestamps = [
        clock.tick(),
        clock.receive(20),
        clock.receive(2),
        clock.tick(),
        clock.receive(23),
    ]

    assert timestamps == [6, 21, 22, 23, 24]
    assert clock.logical_time == 24
