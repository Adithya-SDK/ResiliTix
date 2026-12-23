
"""Tests for persistent Lamport clock behaviour."""

from concurrent.futures import ThreadPoolExecutor

import pytest

from src.time_ordering import LamportClock


class MemoryClockStore:
    """Test double for persistent clock storage."""

    def __init__(self, initial_time=0):
        self.value = initial_time

    def load(self):
        return self.value

    def save(self, logical_time):
        if logical_time <= self.value:
            raise ValueError("Logical time must increase")

        self.value = logical_time


def test_load_persisted_time():
    store = MemoryClockStore(10)
    clock = LamportClock(store=store)

    assert clock.logical_time == 10


def test_tick_persists_time():
    store = MemoryClockStore()
    clock = LamportClock(store=store)

    assert clock.tick() == 1
    assert store.value == 1


def test_receive_persists_time():
    store = MemoryClockStore()
    clock = LamportClock(store=store)

    assert clock.receive(20) == 21
    assert store.value == 21


def test_clock_reconstruction_preserves_time():
    store = MemoryClockStore()
    clock = LamportClock(store=store)

    clock.tick()
    clock.receive(10)

    reopened = LamportClock(store=store)

    assert reopened.logical_time == 11
    assert reopened.tick() == 12


def test_initial_time_does_not_reset_store():
    store = MemoryClockStore(15)
    clock = LamportClock(5, store=store)

    assert clock.logical_time == 15
    assert store.value == 15


def test_higher_initial_time_is_persisted():
    store = MemoryClockStore(5)
    clock = LamportClock(20, store=store)

    assert clock.logical_time == 20
    assert store.value == 20


@pytest.mark.parametrize("invalid", [-1, True, 1.5, "10", None])
def test_invalid_persisted_time_rejected(invalid):
    store = MemoryClockStore(invalid)

    with pytest.raises((TypeError, ValueError)):
        LamportClock(store=store)


def test_read_does_not_advance_clock():
    store = MemoryClockStore(8)
    clock = LamportClock(store=store)

    assert clock.logical_time == 8
    assert clock.logical_time == 8
    assert store.value == 8


def test_concurrent_ticks_are_persisted():
    store = MemoryClockStore()
    clock = LamportClock(store=store)

    with ThreadPoolExecutor(max_workers=8) as executor:
        results = list(
            executor.map(lambda _: clock.tick(), range(100))
        )

    assert sorted(results) == list(range(1, 101))
    assert store.value == 100
    assert clock.logical_time == 100


class FailingClockStore(MemoryClockStore):
    def save(self, logical_time):
        raise OSError("Simulated storage failure")


def test_storage_failure_disables_clock():
    store = FailingClockStore()
    clock = LamportClock(store=store)

    with pytest.raises(OSError):
        clock.tick()

    with pytest.raises(RuntimeError):
        clock.tick()

    with pytest.raises(RuntimeError):
        clock.receive(20)

    with pytest.raises(RuntimeError):
        _ = clock.logical_time


class CommitThenFailStore(MemoryClockStore):
    def save(self, logical_time):
        super().save(logical_time)
        raise OSError("Simulated uncertain commit result")


def test_reopen_after_uncertain_commit():
    store = CommitThenFailStore()
    clock = LamportClock(store=store)

    with pytest.raises(OSError):
        clock.tick()

    assert store.value == 1

    with pytest.raises(RuntimeError):
        clock.tick()

    reopened = LamportClock(store=store)

    assert reopened.logical_time == 1
