import json
import sqlite3
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from src.replication.storage import Storage


class TestTransactionalDurability(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / "node.db"
        self.storage = Storage(self.path)
        with closing(sqlite3.connect(self.path)) as conn, conn:
            conn.execute("INSERT INTO seats (event_id, seat_id) VALUES ('E1', 'A1')")
            conn.execute("UPDATE metadata SET current_term = 1 WHERE id = 1")

    def add_entry(self, index, request_id="R1", committed=True, **changes):
        command = {
            "request_id": request_id,
            "operation": "book",
            "event_id": "E1",
            "seat_id": "A1",
            "customer_id": "C1",
            "booking_id": "B1",
        }
        command.update(changes)
        with closing(sqlite3.connect(self.path)) as conn, conn:
            conn.execute(
                "INSERT INTO raft_log (log_index, term, command) VALUES (?, 1, ?)",
                (index, json.dumps(command)),
            )
            if committed:
                conn.execute("UPDATE metadata SET commit_index = ? WHERE id = 1", (index,))

    def snapshot(self):
        with closing(sqlite3.connect(self.path)) as conn:
            seat = conn.execute("SELECT customer_id, booking_id FROM seats").fetchone()
            records = conn.execute(
                "SELECT request_id, fingerprint, result FROM requests ORDER BY request_id"
            ).fetchall()
            applied = conn.execute("SELECT last_applied FROM metadata WHERE id = 1").fetchone()[0]
            return seat, records, applied

    def fail_before_commit(self):
        with closing(sqlite3.connect(self.path)) as conn, conn:
            conn.execute("""
                CREATE TRIGGER fail_after_progress AFTER UPDATE OF last_applied ON metadata
                BEGIN
                    SELECT RAISE(ABORT, 'simulated failure before commit');
                END
            """)

    def test_success_survives_reopen(self):
        self.add_entry(1)
        result = self.storage.apply_next_booking()
        self.assertEqual(result, {"ok": True, "booking_id": "B1"})
        reopened = Storage(self.path)
        seat, records, applied = self.snapshot()
        self.assertEqual(seat, ("C1", "B1"))
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0][0], "R1")
        self.assertEqual(json.loads(records[0][2]), result)
        self.assertEqual(applied, 1)
        self.assertIsNone(reopened.apply_next_booking())

    def test_failed_booking_rolls_back_then_retries(self):
        self.add_entry(1)
        before = self.snapshot()
        self.fail_before_commit()
        with self.assertRaisesRegex(sqlite3.IntegrityError, "simulated failure"):
            self.storage.apply_next_booking()
        reopened = Storage(self.path)
        self.assertEqual(self.snapshot(), before)
        self.assertEqual(reopened.load_metadata()["commit_index"], 1)
        with closing(sqlite3.connect(self.path)) as conn, conn:
            conn.execute("DROP TRIGGER fail_after_progress")
        self.assertTrue(reopened.apply_next_booking()["ok"])
        self.assertEqual(reopened.load_metadata()["last_applied"], 1)

    def test_failed_cancel_keeps_previous_booking_and_result(self):
        self.add_entry(1)
        self.assertTrue(self.storage.apply_next_booking()["ok"])
        self.add_entry(2, "R2", operation="cancel")
        before = self.snapshot()
        self.fail_before_commit()
        with self.assertRaisesRegex(sqlite3.IntegrityError, "simulated failure"):
            self.storage.apply_next_booking()
        self.assertEqual(self.snapshot(), before)

    def test_uncommitted_entry_waits(self):
        self.add_entry(1, committed=False)
        before = self.snapshot()
        self.assertIsNone(self.storage.apply_next_booking())
        self.assertEqual(self.snapshot(), before)

    def test_missing_entry_cannot_be_skipped(self):
        self.add_entry(2)
        before = self.snapshot()
        with self.assertRaisesRegex(RuntimeError, "Missing committed log entry 1"):
            self.storage.apply_next_booking()
        self.assertEqual(self.snapshot(), before)

    def test_duplicate_advances_progress_once_per_entry(self):
        self.add_entry(1)
        self.add_entry(2)
        first = self.storage.apply_next_booking()
        self.assertTrue(first["ok"])
        self.assertEqual(self.storage.apply_next_booking(), first)
        seat, records, applied = self.snapshot()
        self.assertEqual((seat, len(records), applied), (("C1", "B1"), 1, 2))

    def test_rejection_is_recorded_and_applied(self):
        self.add_entry(1)
        self.add_entry(2, "R2", customer_id="C2", booking_id="B2")
        self.assertTrue(self.storage.apply_next_booking()["ok"])
        self.assertFalse(self.storage.apply_next_booking()["ok"])
        seat, records, applied = self.snapshot()
        self.assertEqual((seat, len(records), applied), (("C1", "B1"), 2, 2))
        self.assertFalse(json.loads(records[1][2])["ok"])

    def test_cancellation_survives_reopen(self):
        self.add_entry(1)
        self.add_entry(2, "R2", operation="cancel")
        self.assertTrue(self.storage.apply_next_booking()["ok"])
        self.assertTrue(self.storage.apply_next_booking()["ok"])
        reopened = Storage(self.path)
        seat, records, applied = self.snapshot()
        self.assertEqual((seat, len(records), applied), ((None, None), 2, 2))
        self.assertIsNone(reopened.apply_next_booking())
