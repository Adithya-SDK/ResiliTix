import sqlite3
import subprocess
import sys
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from src.replication.storage import Storage


ROOT = Path(__file__).resolve().parents[1]
CRASH_WORKER = """
import os
import sys
from src.replication import storage

node = storage.Storage(sys.argv[1])
if sys.argv[2] == "before":
    original = storage.apply_request
    def interrupt(conn, command):
        original(conn, command)
        if conn.in_transaction and conn.execute("SELECT COUNT(*) FROM requests").fetchone()[0] == 1:
            os._exit(71)
        raise AssertionError("Expected an uncommitted request")
    storage.apply_request = interrupt
    node.apply_next_entry()
elif sys.argv[2] == "after":
    event = node.apply_next_entry()
    if event and event["result"]["ok"]:
        os._exit(72)
raise AssertionError("Did not reach the intended interruption point")
"""


class TestCommitRecovery(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / "node.db"
        self.db = Storage(self.path)
        self.db.save_term_vote(2, "node1")
        self.sql("INSERT INTO seats (event_id, seat_id) VALUES ('E1', 'A1')")
        self.book = dict(operation="book", request_id="R1", event_id="E1",
                         seat_id="A1", customer_id="C1", booking_id="B1")
        self.cancel = dict(self.book, operation="cancel", request_id="R2")
        self.noop = {"operation": "noop"}

    def sql(self, statement):
        with closing(sqlite3.connect(self.path)) as conn, conn:
            return conn.execute(statement).fetchall()

    def seed(self, commands, committed):
        self.db.append_entries([
            {"index": i, "term": 2, "command": command}
            for i, command in enumerate(commands, 1)
        ])
        self.db.save_commit(committed)

    def check_state(self, applied, owner, ids):
        self.assertEqual(self.db.load_metadata()["last_applied"], applied)
        self.assertEqual(self.sql("SELECT customer_id, booking_id FROM seats"), [owner])
        self.assertEqual(self.sql("SELECT request_id FROM requests ORDER BY request_id"),
                         [(key,) for key in ids])

    def interrupt(self, phase, expected):
        child = subprocess.run(
            [sys.executable, "-c", CRASH_WORKER, str(self.path), phase],
            cwd=ROOT, capture_output=True, text=True, timeout=20,
        )
        self.assertEqual(child.returncode, expected, child.stderr)
        self.db = Storage(self.path)

    def test_exit_before_commit_replays_pending_booking(self):
        self.seed([self.book], 1)
        self.interrupt("before", 71)
        self.check_state(0, (None, None), [])
        self.assertEqual(self.db.load_metadata()["commit_index"], 1)
        self.assertEqual([e["index"] for e in self.db.apply_committed()], [1])
        self.check_state(1, ("C1", "B1"), ["R1"])

    def test_exit_after_commit_resumes_at_next_index(self):
        self.seed([self.book, self.noop, self.cancel], 3)
        self.interrupt("after", 72)
        self.check_state(1, ("C1", "B1"), ["R1"])
        self.assertEqual([e["index"] for e in self.db.apply_committed()], [2, 3])
        self.check_state(3, (None, None), ["R1", "R2"])
        self.assertEqual(Storage(self.path).apply_committed(), [])

    def test_missing_middle_entry_stops_replay(self):
        self.seed([self.book, self.noop, self.cancel], 3)
        self.sql("DELETE FROM raft_log WHERE log_index = 2")
        with self.assertRaisesRegex(RuntimeError, "Missing committed log entry 2"):
            self.db.apply_committed()
        self.check_state(1, ("C1", "B1"), ["R1"])

    def test_rejected_booking_is_not_retried_after_cancellation(self):
        second = dict(self.book, request_id="R3", customer_id="C2", booking_id="B2")
        self.seed([self.book, second, self.cancel, second], 4)
        events = self.db.apply_committed()
        self.assertEqual([e["result"]["ok"] for e in events], [True, False, True, False])
        self.check_state(4, (None, None), ["R1", "R2", "R3"])

    def test_commit_extension_waits_for_next_pass(self):
        self.seed([self.book, self.cancel], 1)
        apply_one = self.db.apply_next_entry

        def advance_after_first(*, through):
            event = apply_one(through=through)
            if event and event["index"] == 1:
                Storage(self.path).save_commit(2)
            return event

        with patch.object(self.db, "apply_next_entry", side_effect=advance_after_first):
            self.assertEqual([e["index"] for e in self.db.apply_committed()], [1])
        self.check_state(1, ("C1", "B1"), ["R1"])
        self.assertEqual([e["index"] for e in self.db.apply_committed()], [2])
        self.check_state(2, (None, None), ["R1", "R2"])

    def test_different_nodes_catch_up_to_same_committed_state(self):
        self.seed([self.book, self.noop, self.cancel], 3)
        self.db.apply_committed()
        peer = Storage(self.path.with_name("peer.db"))
        peer.save_term_vote(2, "node1")
        with closing(sqlite3.connect(peer.db_path)) as conn, conn:
            conn.execute("INSERT INTO seats (event_id, seat_id) VALUES ('E1', 'A1')")
        peer.append_entries([self.db.get_entry(1)], prev_log_index=0, prev_log_term=0)
        peer.save_commit(1)
        peer.apply_committed()
        peer = Storage(peer.db_path)
        matched = peer.append_entries(
            [self.db.get_entry(2), self.db.get_entry(3)], prev_log_index=1, prev_log_term=2
        )
        peer.save_commit(matched)
        self.assertEqual([e["index"] for e in peer.apply_committed()], [2, 3])
        with closing(sqlite3.connect(peer.db_path)) as conn:
            for query in ("SELECT * FROM seats ORDER BY event_id, seat_id",
                          "SELECT * FROM requests ORDER BY request_id",
                          "SELECT commit_index, last_applied FROM metadata"):
                self.assertEqual(conn.execute(query).fetchall(), self.sql(query))
