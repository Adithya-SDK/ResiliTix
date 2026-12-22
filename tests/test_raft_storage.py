import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from src.replication.storage import Storage


def entry(index, term=1, op="noop"):
    return {"index": index, "term": term, "command": {"operation": op}}


class TestRaftStorage(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / "node.db"
        self.db = Storage(self.path)
        self.db.save_term_vote(3, "node2")

    def test_restart_preserves_entries_and_metadata(self):
        entries = [entry(1), entry(2, 2), entry(3, 3)]
        self.assertEqual(self.db.append_entries(entries), 3)
        self.db.save_commit(2)
        reopened = Storage(self.path)
        self.assertEqual(reopened.last_log(), (3, 3))
        self.assertEqual([reopened.get_entry(i) for i in range(1, 4)], entries)
        self.assertEqual(reopened.load_metadata(), {
            "current_term": 3, "voted_for": "node2", "commit_index": 2, "last_applied": 0
        })

    def test_retry_keeps_longer_tail(self):
        self.db.append_entries([entry(1), entry(2)])
        self.assertEqual(self.db.append_entries([entry(1)]), 1)
        self.assertEqual(self.db.last_log(), (2, 1))

    def test_heartbeat_matches_only_confirmed_prefix(self):
        self.db.append_entries([entry(1), entry(2)])
        matched = self.db.append_entries([], prev_log_index=1, prev_log_term=1)
        self.assertEqual(matched, 1)
        self.assertEqual(self.db.last_log(), (2, 1))

    def test_missing_or_wrong_prefix_rejected(self):
        self.db.append_entries([entry(1)])
        for index, term in [(1, 2), (2, 1), (0, 1)]:
            with self.assertRaises(ValueError):
                self.db.append_entries([], prev_log_index=index, prev_log_term=term)
        self.assertEqual(self.db.last_log(), (1, 1))

    def test_gap_rolls_back_entire_batch(self):
        with self.assertRaises(ValueError):
            self.db.append_entries([entry(1), entry(3)])
        self.assertEqual(Storage(self.path).last_log(), (0, 0))

    def test_invalid_terms_and_indexes(self):
        for bad in [entry(0), entry(True), entry(1, 0), entry(1, 4), entry(1, False)]:
            with self.assertRaises(ValueError):
                self.db.append_entries([bad])
        with self.assertRaises(ValueError):
            self.db.append_entries([entry(1, 3), entry(2, 2)])
        self.assertEqual(self.db.last_log(), (0, 0))

    def test_explicit_truncation_protects_commit(self):
        self.db.append_entries([entry(1), entry(2), entry(3)])
        self.db.save_commit(2)
        for index in (1, 2):
            with self.assertRaises(ValueError):
                self.db.truncate_uncommitted(index)
        self.assertEqual(self.db.truncate_uncommitted(3), 1)
        self.assertEqual(Storage(self.path).last_log(), (2, 1))

    def test_commit_cannot_decrease_or_pass_end(self):
        self.db.append_entries([entry(1)])
        self.db.save_commit(1)
        for index in (0, 2, True):
            with self.assertRaises(ValueError):
                self.db.save_commit(index)
        self.assertEqual(self.db.load_metadata()["commit_index"], 1)

    def test_verified_conflict_replaces_only_uncommitted_suffix(self):
        self.db.append_entries([entry(1), entry(2), entry(3)])
        self.db.save_commit(1)
        self.db.append_entries([entry(2, 3)], prev_log_index=1, prev_log_term=1)
        reopened = Storage(self.path)
        self.assertEqual(reopened.get_entry(1), entry(1))
        self.assertEqual(reopened.get_entry(2), entry(2, 3))
        self.assertIsNone(reopened.get_entry(3))

    def test_failed_replacement_restores_old_suffix(self):
        self.db.append_entries([entry(1), entry(2), entry(3)])
        with self.assertRaises(ValueError):
            self.db.append_entries(
                [entry(2, 2), entry(4, 3)], prev_log_index=1, prev_log_term=1
            )
        self.assertEqual(self.db.get_entry(2), entry(2))
        self.assertEqual(self.db.get_entry(3), entry(3))

    def test_committed_conflict_rejected_even_with_valid_prefix(self):
        self.db.append_entries([entry(1)])
        self.db.save_commit(1)
        with self.assertRaises(ValueError):
            self.db.append_entries([entry(1, 2)], prev_log_index=0, prev_log_term=0)
        self.assertEqual(self.db.get_entry(1), entry(1))

    def test_unsafe_replacements_are_rejected(self):
        self.db.append_entries([entry(1)])
        with self.assertRaises(ValueError):
            self.db.append_entries([entry(1, 2)])
        with self.assertRaises(ValueError):
            self.db.append_entries([entry(1, 1, "read")], prev_log_index=0, prev_log_term=0)
        self.assertEqual(self.db.get_entry(1), entry(1))
