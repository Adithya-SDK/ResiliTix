import sqlite3
from contextlib import closing

from src.replication.storage import Storage
from src.replication.state_machine import book_seat, cancel_booking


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