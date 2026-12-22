import sqlite3
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from src.replication.state_machine import apply_request
from src.replication.storage import Storage


class TestIdempotency(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / "node.db"
        Storage(self.path)
        self.command = {
            "request_id": "r1",
            "operation": "book",
            "event_id": "E1",
            "seat_id": "A1",
            "customer_id": "C1",
            "booking_id": "B1",
        }
        with closing(sqlite3.connect(self.path)) as conn, conn:
            conn.executemany(
                "INSERT INTO seats (event_id, seat_id) VALUES ('E1', ?)",
                [("A1",), ("A2",)]
            )

    def run_request(self, **changes):
        with closing(sqlite3.connect(self.path)) as conn, conn:
            conn.execute("BEGIN IMMEDIATE")
            return apply_request(conn, self.command | changes)

    def snapshot(self):
        with closing(sqlite3.connect(self.path)) as conn:
            seats = conn.execute(
                "SELECT booking_id FROM seats ORDER BY seat_id"
            ).fetchall()
            count = conn.execute("SELECT COUNT(*) FROM requests").fetchone()[0]
            return [row[0] for row in seats], count

    def test_duplicate_after_restart(self):
        first = self.run_request()
        self.assertEqual(first, {"ok": True, "booking_id": "B1"})
        Storage(self.path)
        self.command = dict(reversed(list(self.command.items())))
        self.assertEqual(self.run_request(), first)
        self.assertEqual(self.snapshot(), (["B1", None], 1))

    def test_reused_id_cannot_book_another_seat(self):
        first = self.run_request()
        conflict = self.run_request(seat_id="A2", booking_id="B2")
        self.assertEqual(conflict, {"ok": False, "error": "request_id_conflict"})
        self.assertEqual(self.run_request(), first)
        self.assertEqual(self.snapshot(), (["B1", None], 1))

    def test_reused_id_cannot_cancel(self):
        self.run_request()
        self.assertEqual(self.run_request(operation="cancel")["error"],
                         "request_id_conflict")
        self.assertEqual(self.snapshot(), (["B1", None], 1))

    def test_cancel_and_retry_old_booking(self):
        original = self.run_request()
        cancel = {"operation": "cancel", "request_id": "r2"}
        result = self.run_request(**cancel)
        self.assertTrue(result["ok"])
        self.assertEqual(self.run_request(**cancel), result)
        self.assertEqual(self.run_request(), original)
        self.assertEqual(self.snapshot(), ([None, None], 2))

    def test_failed_booking_stays_failed_after_seat_freed(self):
        self.run_request()
        other = {"request_id": "r2", "booking_id": "B2", "customer_id": "C2"}
        failed = self.run_request(**other)
        self.assertFalse(failed["ok"])
        self.assertTrue(self.run_request(operation="cancel", request_id="r3")["ok"])
        self.assertEqual(self.run_request(**other), failed)
        self.assertEqual(self.snapshot(), ([None, None], 3))

    def test_rollback_removes_both_changes(self):
        with closing(sqlite3.connect(self.path)) as conn:
            conn.execute("BEGIN IMMEDIATE")
            self.assertTrue(apply_request(conn, self.command)["ok"])
            conn.rollback()
        self.assertEqual(self.snapshot(), ([None, None], 0))

    def test_record_failure_rolls_back_booking(self):
        with closing(sqlite3.connect(self.path)) as conn:
            conn.execute("""
                CREATE TRIGGER fail_record BEFORE INSERT ON requests
                BEGIN SELECT RAISE(ABORT, 'record failed'); END
            """)
        with self.assertRaises(sqlite3.IntegrityError):
            self.run_request()
        self.assertEqual(self.snapshot(), ([None, None], 0))

    def test_invalid_id(self):
        with self.assertRaises(ValueError):
            self.run_request(request_id=" ")
        self.assertEqual(self.snapshot(), ([None, None], 0))
