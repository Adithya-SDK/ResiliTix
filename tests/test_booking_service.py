import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import Mock

from src.replication.service import BookingService
from src.replication.storage import Storage


class BookingServiceTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.db = Storage(Path(directory.name) / "test.db")
        self.db.save_term_vote(2, "node1")
        with closing(sqlite3.connect(self.db.db_path)) as conn, conn:
            conn.execute("INSERT INTO seats(event_id,seat_id) VALUES ('E','A1')")
        self.command = dict(operation="book", request_id="r1", event_id="E",
                            seat_id="A1", customer_id="C", booking_id="b1")
        self.node = Mock(storage=self.db)
        self.node.submit_command.side_effect = self.append
        self.node.wait_for_commit.side_effect = self.confirm
        self.service = BookingService(self.node)

    def append(self, command):
        index = self.db.last_log()[0] + 1
        self.db.append_entries([dict(index=index, term=2, command=command)])
        return dict(accepted=True, index=index, term=2, committed=False, error=None)

    def confirm(self, index, term, timeout):
        self.db.save_commit(index)
        self.db.apply_committed()
        return dict(committed=True, applied=True, error=None)

    def assert_unknown(self, result):
        self.assertEqual(result, {"ok": False, "error": "unknown_outcome"})

    def test_book_and_cancel(self):
        self.assertEqual(self.service.submit(self.command, 1.5),
                         {"ok": True, "booking_id": "b1"})
        self.node.wait_for_commit.assert_called_once_with(1, 2, 1.5)
        cancel = dict(self.command, operation="cancel", request_id="r2")
        self.assertTrue(self.service.submit(cancel)["ok"])

    def test_bad_commands_never_submitted(self):
        for bad in (None, {}, dict(self.command, operation="read"),
                    dict(self.command, seat_id=" "), dict(self.command, extra="x")):
            self.assertEqual(self.service.submit(bad)["error"], "invalid_command")
        self.node.submit_command.assert_not_called()

    def test_invalid_timeout(self):
        for timeout in (0, -1, True, float("nan"), float("inf")):
            with self.assertRaises(ValueError):
                self.service.submit(self.command, timeout)
        self.node.submit_command.assert_not_called()

    def test_follower(self):
        self.node.submit_command.side_effect = None
        self.node.submit_command.return_value = dict(accepted=False, error="not_leader")
        self.assertEqual(self.service.submit(self.command)["error"], "not_leader")
        self.node.wait_for_commit.assert_not_called()

    def test_no_majority(self):
        self.node.wait_for_commit.side_effect = None
        self.node.wait_for_commit.return_value = dict(committed=False, applied=False)
        self.assert_unknown(self.service.submit(self.command))
        self.assertEqual(self.db.load_metadata()["commit_index"], 0)

    def test_leadership_loss(self):
        self.node.wait_for_commit.side_effect = None
        self.node.wait_for_commit.return_value = dict(error="leadership_lost")
        self.assert_unknown(self.service.submit(self.command))

    def test_timeout_then_same_request(self):
        def lost_reply(*args):
            self.confirm(*args)
            raise TimeoutError

        self.node.wait_for_commit.side_effect = lost_reply
        self.assert_unknown(self.service.submit(self.command))
        self.node.wait_for_commit.side_effect = self.confirm
        self.assertTrue(self.service.submit(self.command)["ok"])
        with closing(sqlite3.connect(self.db.db_path)) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM requests").fetchone(), (1,))

    def test_committed_rejection_is_not_success(self):
        self.service.submit(self.command)
        other = dict(self.command, request_id="r2", booking_id="b2")
        self.assertEqual(self.service.submit(other), {"ok": False, "booking_id": "b2"})

    def test_reused_id_different_payload(self):
        self.service.submit(self.command)
        result = self.service.submit(dict(self.command, customer_id="other"))
        self.assertEqual(result["error"], "request_id_conflict")

    def test_commit_without_apply(self):
        def pending(index, term, timeout):
            self.db.save_commit(index)
            return dict(committed=True, applied=False)

        self.node.wait_for_commit.side_effect = pending
        self.assert_unknown(self.service.submit(self.command))

    def test_no_stale_result_when_local_apply_lags(self):
        self.service.submit(self.command)
        self.node.wait_for_commit.side_effect = None
        self.node.wait_for_commit.return_value = dict(committed=True, applied=True)
        self.assert_unknown(self.service.submit(self.command))

    def test_replaced_term(self):
        def replace(index, term, timeout):
            self.db.truncate_uncommitted(index)
            self.db.save_term_vote(3, None)
            self.db.append_entries([dict(index=index, term=3, command=self.command)])
            return self.confirm(index, 3, timeout)

        self.node.wait_for_commit.side_effect = replace
        self.assert_unknown(self.service.submit(self.command))

    def test_wrong_command(self):
        self.node.submit_command.side_effect = lambda cmd: self.append(dict(cmd, request_id="r9"))
        self.assert_unknown(self.service.submit(self.command))
