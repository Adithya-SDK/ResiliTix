
"""Tests for durable SQLite logical clock storage."""

import sqlite3
import subprocess
import sys

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing

import pytest

from src.time_ordering import LamportClock, SQLiteClockStore


def test_new_store_starts_at_zero(tmp_path):
    store = SQLiteClockStore(
        tmp_path / "node.db",
        initialize=True,
    )

    assert store.load() == 0


def test_save_and_load(tmp_path):
    store = SQLiteClockStore(
        tmp_path / "node.db",
        initialize=True,
    )

    store.save(15)

    assert store.load() == 15


def test_reopening_preserves_state(tmp_path):
    path = tmp_path / "node.db"

    store = SQLiteClockStore(path, initialize=True)
    store.save(25)

    reopened = SQLiteClockStore(path)

    assert reopened.load() == 25


def test_clock_restart_preserves_ordering(tmp_path):
    path = tmp_path / "node.db"

    clock = LamportClock(
        store=SQLiteClockStore(path, initialize=True)
    )

    assert clock.tick() == 1
    assert clock.receive(20) == 21

    reopened = LamportClock(
        store=SQLiteClockStore(path)
    )

    assert reopened.logical_time == 21
    assert reopened.tick() == 22


def test_process_restart_preserves_clock(tmp_path):
    path = tmp_path / "node.db"

    writer = """
import sys
from src.time_ordering import LamportClock, SQLiteClockStore

clock = LamportClock(
    store=SQLiteClockStore(sys.argv[1], initialize=True)
)

assert clock.receive(40) == 41
"""

    subprocess.run(
        [sys.executable, "-c", writer, str(path)],
        check=True,
    )

    reader = """
import sys
from src.time_ordering import LamportClock, SQLiteClockStore

clock = LamportClock(
    store=SQLiteClockStore(sys.argv[1])
)

assert clock.logical_time == 41
assert clock.tick() == 42
"""

    subprocess.run(
        [sys.executable, "-c", reader, str(path)],
        check=True,
    )

    assert SQLiteClockStore(path).load() == 42


def test_equal_timestamp_rejected(tmp_path):
    store = SQLiteClockStore(
        tmp_path / "node.db",
        initialize=True,
    )

    store.save(10)

    with pytest.raises(ValueError):
        store.save(10)

    assert store.load() == 10


def test_backward_timestamp_rejected(tmp_path):
    store = SQLiteClockStore(
        tmp_path / "node.db",
        initialize=True,
    )

    store.save(20)

    with pytest.raises(ValueError):
        store.save(10)

    assert store.load() == 20


@pytest.mark.parametrize(
    "invalid",
    [-1, True, 1.5, "10", None, 2**63],
)
def test_invalid_timestamp_rejected(tmp_path, invalid):
    store = SQLiteClockStore(
        tmp_path / "node.db",
        initialize=True,
    )

    with pytest.raises((TypeError, ValueError)):
        store.save(invalid)

    assert store.load() == 0


def test_missing_database_not_recreated(tmp_path):
    path = tmp_path / "missing.db"

    with pytest.raises(sqlite3.OperationalError):
        SQLiteClockStore(path)

    assert not path.exists()


def test_missing_clock_table_rejected(tmp_path):
    path = tmp_path / "node.db"

    with closing(sqlite3.connect(path)):
        pass

    with pytest.raises(sqlite3.OperationalError):
        SQLiteClockStore(path)


def test_missing_clock_row_rejected(tmp_path):
    path = tmp_path / "node.db"

    SQLiteClockStore(path, initialize=True)

    with closing(sqlite3.connect(path)) as conn:
        with conn:
            conn.execute("DELETE FROM logical_clock")

    with pytest.raises(RuntimeError):
        SQLiteClockStore(path)


def test_reinitialization_does_not_reset_clock(tmp_path):
    path = tmp_path / "node.db"

    store = SQLiteClockStore(path, initialize=True)
    store.save(50)

    with pytest.raises(sqlite3.OperationalError):
        SQLiteClockStore(path, initialize=True)

    assert SQLiteClockStore(path).load() == 50


def test_independent_node_databases(tmp_path):
    first = SQLiteClockStore(
        tmp_path / "node1.db",
        initialize=True,
    )

    second = SQLiteClockStore(
        tmp_path / "node2.db",
        initialize=True,
    )

    first.save(10)
    second.save(30)

    assert first.load() == 10
    assert second.load() == 30


def test_concurrent_clock_updates(tmp_path):
    store = SQLiteClockStore(
        tmp_path / "node.db",
        initialize=True,
    )

    clock = LamportClock(store=store)

    with ThreadPoolExecutor(max_workers=8) as executor:
        results = list(
            executor.map(
                lambda _: clock.tick(),
                range(100),
            )
        )

    assert sorted(results) == list(range(1, 101))
    assert store.load() == 100
    assert clock.logical_time == 100


def test_database_failure_disables_clock(tmp_path):
    path = tmp_path / "node.db"

    store = SQLiteClockStore(path, initialize=True)
    clock = LamportClock(store=store)

    assert clock.tick() == 1

    with closing(sqlite3.connect(path)) as conn:
        with conn:
            conn.execute("DROP TABLE logical_clock")

    with pytest.raises(sqlite3.OperationalError):
        clock.tick()

    with pytest.raises(RuntimeError):
        clock.tick()

    with pytest.raises(RuntimeError):
        _ = clock.logical_time
