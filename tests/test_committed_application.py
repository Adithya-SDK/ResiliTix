import sqlite3
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from src.replication.storage import Storage


class TestCommittedApplication(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / "node.db"
        self.db = Storage(self.path)
        self.db.save_term_vote(2, None)
        self.sql("INSERT INTO seats (event_id, seat_id) VALUES ('E1', 'A1')")
        self.book = dict(operation="book", request_id="R1", event_id="E1",
                         seat_id="A1", customer_id="C1", booking_id="B1")
        self.cancel = dict(self.book, operation="cancel", request_id="R2")
        self.noop = {"operation": "noop"}
        self.read = {"operation": "read", "request_id": "barrier-1"}

    def sql(self, statement):
        with closing(sqlite3.connect(self.path)) as conn, conn:
            return conn.execute(statement).fetchall()

    def append(self, *commands, committed):
        self.db.append_entries([
            {"index": i, "term": 2, "command": cmd}
            for i, cmd in enumerate(commands, 1)
        ])
        self.db.save_commit(committed)

    def state(self):
        return (self.sql("SELECT booking_id FROM seats")[0][0],
                self.sql("SELECT COUNT(*) FROM requests")[0][0],
                self.db.load_metadata()["last_applied"])

    def test_noop_reopens_without_reapplication(self):
        self.append(self.noop, committed=1)
        self.assertEqual(self.db.apply_next_entry()["operation"], "noop")
        self.assertEqual(self.state(), (None, 0, 1))
        self.assertEqual(Storage(self.path).apply_committed(), [])

    def test_read_marker_survives_restart(self):
        self.append(self.book, self.read, self.cancel, committed=2)
        self.assertEqual(self.db.apply_committed()[1]["operation"], "read")
        self.assertEqual(self.state(), ("B1", 1, 2))
        self.assertEqual(Storage(self.path).apply_committed(), [])

    def test_invalid_read_cannot_be_skipped(self):
        self.read.pop("request_id")
        self.append(self.book, self.read, self.cancel, committed=3)
        with self.assertRaisesRegex(ValueError, "Invalid read barrier"):
            self.db.apply_committed()
        self.assertEqual(self.state(), ("B1", 1, 1))

    def test_recovery_stops_at_commit(self):
        self.append(self.noop, self.book, self.noop, self.cancel, committed=3)
        self.db.apply_next_entry()
        reopened = Storage(self.path)
        self.assertEqual([r["index"] for r in reopened.apply_committed()], [2, 3])
        self.assertEqual(self.state(), ("B1", 1, 3))
        reopened.save_commit(4)
        self.assertEqual([r["index"] for r in reopened.apply_committed()], [4])
        self.assertEqual(self.state(), (None, 2, 4))

    def test_failed_entry_rolls_back_and_restarts_from_previous_boundary(self):
        self.append(self.noop, self.book, self.noop, committed=3)
        self.sql("""CREATE TRIGGER fail_second AFTER UPDATE OF last_applied ON metadata
                    WHEN NEW.last_applied = 2
                    BEGIN SELECT RAISE(ABORT, 'forced'); END""")
        with self.assertRaises(sqlite3.IntegrityError):
            self.db.apply_committed()
        self.assertEqual(self.state(), (None, 0, 1))
        self.sql("DROP TRIGGER fail_second")
        rows = Storage(self.path).apply_committed()
        self.assertEqual([r["index"] for r in rows], [2, 3])
        self.assertEqual(self.state(), ("B1", 1, 3))

    def test_noop_failure_does_not_advance(self):
        self.append(self.noop, committed=1)
        self.sql("""CREATE TRIGGER fail_noop AFTER UPDATE OF last_applied ON metadata
                    BEGIN SELECT RAISE(ABORT, 'forced'); END""")
        with self.assertRaises(sqlite3.IntegrityError):
            self.db.apply_next_entry()
        self.assertEqual(self.state(), (None, 0, 0))

    def test_unknown_operation_stops_application(self):
        self.append(self.noop, self.book, committed=2)
        self.sql("""UPDATE raft_log SET command = '{"operation":"unknown"}'
                    WHERE log_index = 1""")
        with self.assertRaises(ValueError):
            self.db.apply_committed()
        self.assertEqual(self.state(), (None, 0, 0))

    def test_duplicate_and_conflict_keep_original_result(self):
        changed = dict(self.book, customer_id="C2")
        self.append(self.book, self.noop, self.book, changed, committed=4)
        rows = self.db.apply_committed()
        self.assertEqual(rows[0]["result"], rows[2]["result"])
        self.assertEqual(rows[3]["result"]["error"], "request_id_conflict")
        self.assertEqual(self.state(), ("B1", 1, 4))

    def test_two_workers_claim_one_index_once(self):
        self.append(self.book, committed=1)
        with ThreadPoolExecutor(max_workers=2) as pool:
            tasks = [pool.submit(self.db.apply_next_entry) for _ in range(2)]
            results = [task.result() for task in tasks]
        self.assertEqual(sum(r is not None for r in results), 1)
        self.assertEqual(self.state(), ("B1", 1, 1))

    def test_legacy_wrapper_does_not_stop_at_control_entries(self):
        self.append(self.noop, self.book, committed=2)
        self.assertEqual(self.db.apply_next_booking()["operation"], "noop")
        self.assertEqual(self.db.apply_next_booking(), {"ok": True, "booking_id": "B1"})
        self.assertIsNone(self.db.apply_next_booking())

    def test_matching_append_is_durable_before_application(self):
        self.append(self.noop, committed=1)
        matched = self.db.append_entries(
            [{"index": 2, "term": 2, "command": self.book}],
            prev_log_index=1, prev_log_term=2,
        )
        self.assertEqual(matched, 2)
        reopened = Storage(self.path)
        self.assertEqual(reopened.get_entry(2)["command"], self.book)
        self.assertEqual([e["index"] for e in reopened.apply_committed()], [1])
        self.assertEqual(self.state(), (None, 0, 1))
        reopened.save_commit(matched)
        self.assertTrue(reopened.apply_committed()[0]["result"]["ok"])
        self.assertEqual(self.state(), ("B1", 1, 2))

    def test_mismatch_cannot_replace_or_apply_tail(self):
        self.append(self.noop, self.book, committed=1)
        with self.assertRaisesRegex(ValueError, "Log prefix mismatch"):
            self.db.append_entries(
                [{"index": 2, "term": 2, "command": self.cancel}],
                prev_log_index=1, prev_log_term=1,
            )
        reopened = Storage(self.path)
        self.assertEqual(reopened.get_entry(2)["command"], self.book)
        self.assertEqual(reopened.load_metadata()["commit_index"], 1)
        self.assertEqual(self.state(), (None, 0, 0))

    def test_heartbeat_does_not_confirm_unmatched_tail(self):
        self.append(self.noop, self.book, committed=0)
        matched = self.db.append_entries([], prev_log_index=1, prev_log_term=2)
        self.assertEqual(matched, 1)
        self.db.save_commit(min(2, matched))
        self.assertEqual([r["index"] for r in self.db.apply_committed()], [1])
        self.assertEqual(self.state(), (None, 0, 1))
        self.assertEqual(self.db.last_log(), (2, 2))
