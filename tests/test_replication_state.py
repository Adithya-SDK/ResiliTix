import sqlite3
from contextlib import closing

from src.replication.storage import Storage
from src.replication.state_machine import apply_request, book_seat, cancel_booking


def test_successful_booking(tmp_path):
    db_path = tmp_path / "test.db"
    Storage(db_path)

    with closing(sqlite3.connect(db_path)) as conn:
        conn.execute(
            "INSERT INTO seats (event_id, seat_id) VALUES (?, ?)",
            ("E001", "A1")
        )

        result = book_seat(conn, "E001", "A1", "C001", "B001")

        assert result is True

        seat = conn.execute(
            "SELECT customer_id, booking_id FROM seats"
        ).fetchone()

        assert seat == ("C001", "B001")

def test_double_booking(tmp_path):
    db_path = tmp_path / "test.db"
    Storage(db_path)

    with closing(sqlite3.connect(db_path)) as conn:
        conn.execute(
            "INSERT INTO seats (event_id, seat_id) VALUES (?, ?)",
            ("E001", "A1")
        )

        assert book_seat(conn, "E001", "A1", "C001", "B001")
        assert not book_seat(conn, "E001", "A1", "C002", "B002")

        assert conn.execute(
            "SELECT customer_id, booking_id FROM seats"
        ).fetchone() == ("C001", "B001")

def test_invalid_seat(tmp_path):
    db_path = tmp_path / "test.db"
    Storage(db_path)

    with closing(sqlite3.connect(db_path)) as conn:
        assert not book_seat(
            conn, "E001", "Z99", "C001", "B001"
        )

def test_successful_cancellation(tmp_path):
    db_path = tmp_path / "test.db"
    Storage(db_path)

    with closing(sqlite3.connect(db_path)) as conn:
        conn.execute(
            "INSERT INTO seats (event_id, seat_id) VALUES (?, ?)",
            ("E001", "A1")
        )

        assert book_seat(conn, "E001", "A1", "C001", "B001")
        assert cancel_booking(conn, "E001", "A1", "C001", "B001")

        assert conn.execute(
            "SELECT customer_id, booking_id FROM seats"
        ).fetchone() == (None, None)

def test_invalid_cancellation(tmp_path):
    db_path = tmp_path / "test.db"
    Storage(db_path)

    with closing(sqlite3.connect(db_path)) as conn:
        conn.execute(
            "INSERT INTO seats (event_id, seat_id) VALUES (?, ?)",
            ("E001", "A1")
        )

        assert book_seat(conn, "E001", "A1", "C001", "B001")
        assert not cancel_booking(
            conn, "E001", "A1", "C002", "B001"
        )

        assert conn.execute(
            "SELECT customer_id, booking_id FROM seats"
        ).fetchone() == ("C001", "B001")

def _create_inventory(tmp_path):
    path = tmp_path / "test.db"
    Storage(path)
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.executemany(
            "INSERT INTO seats (event_id, seat_id) VALUES (?, ?)",
            [("E001", "A1"), ("E001", "A2"), ("E002", "A1")],
        )
    return path


def _submit(path, request_id, **changes):
    command = {
        "request_id": request_id,
        "operation": "book",
        "event_id": "E001",
        "seat_id": "A1",
        "customer_id": "C001",
        "booking_id": "B001",
    }
    command.update(changes)
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        return apply_request(conn, command)


def _owner(path, event="E001", seat="A1"):
    with closing(sqlite3.connect(path)) as conn:
        return conn.execute(
            "SELECT customer_id, booking_id FROM seats "
            "WHERE event_id = ? AND seat_id = ?",
            (event, seat),
        ).fetchone()


def test_same_seat_label_at_two_events(tmp_path):
    path = _create_inventory(tmp_path)
    assert _submit(path, "R1")["ok"]
    assert _submit(
        path, "R2", event_id="E002", customer_id="C002", booking_id="B002"
    )["ok"]
    assert _submit(path, "R3", operation="cancel")["ok"]
    assert _owner(path) == (None, None)
    assert _owner(path, event="E002") == ("C002", "B002")


def test_active_booking_id_cannot_be_used_for_a_second_seat(tmp_path):
    path = _create_inventory(tmp_path)
    assert _submit(path, "R1")["ok"]
    assert not _submit(path, "R2", seat_id="A2")["ok"]
    assert _owner(path) == ("C001", "B001")
    assert _owner(path, seat="A2") == (None, None)


def test_missing_seat_failure_is_remembered_after_restart(tmp_path):
    path = _create_inventory(tmp_path)
    result = _submit(path, "R1", seat_id="Z99")
    assert result["ok"] is False
    assert _owner(path, seat="Z99") is None

    Storage(path)
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute("INSERT INTO seats (event_id, seat_id) VALUES ('E001', 'Z99')")

    assert _submit(path, "R1", seat_id="Z99") == result
    assert _owner(path, seat="Z99") == (None, None)
    assert _submit(path, "R2", seat_id="Z99")["ok"]


def test_changed_customer_conflicts_after_restart(tmp_path):
    path = _create_inventory(tmp_path)
    original = _submit(path, "R1")
    assert original["ok"]
    Storage(path)
    assert _submit(path, "R1", customer_id="C002") == {
        "ok": False, "error": "request_id_conflict"
    }
    assert _submit(path, "R1") == original
    assert _owner(path) == ("C001", "B001")


def test_old_cancellation_retry_preserves_new_owner(tmp_path):
    path = _create_inventory(tmp_path)
    assert _submit(path, "R1")["ok"]
    cancelled = _submit(path, "R2", operation="cancel")
    assert cancelled["ok"]
    assert _submit(path, "R3", customer_id="C002", booking_id="B002")["ok"]

    Storage(path)
    assert _submit(path, "R2", operation="cancel") == cancelled
    assert _owner(path) == ("C002", "B002")


def test_stale_booking_cannot_cancel_new_booking_by_same_customer(tmp_path):
    path = _create_inventory(tmp_path)
    assert _submit(path, "R1")["ok"]
    assert _submit(path, "R2", operation="cancel")["ok"]
    assert _submit(path, "R3", booking_id="B002")["ok"]
    assert not _submit(path, "R4", operation="cancel", booking_id="B001")["ok"]
    assert _owner(path) == ("C001", "B002")
