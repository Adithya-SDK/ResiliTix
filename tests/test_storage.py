import sqlite3
import json
from contextlib import closing

import pytest

from src.replication.storage import Storage


def test_database_tables(tmp_path):
    db_path = tmp_path / "test.db"
    Storage(db_path)

    with closing(sqlite3.connect(db_path)) as conn:
        tables = conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table'"
        ).fetchall()

    assert {row[0] for row in tables} == {
        "metadata",
        "raft_log",
        "seats",
        "requests"
    }


def test_initial_metadata(tmp_path):
    db_path = tmp_path / "test.db"
    Storage(db_path)

    with closing(sqlite3.connect(db_path)) as conn:
        result = conn.execute("SELECT * FROM metadata").fetchone()

    assert result == (1, 0, None, 0, 0)


def test_database_persistence(tmp_path):
    db_path = tmp_path / "test.db"
    Storage(db_path)

    with closing(sqlite3.connect(db_path)) as conn:
        conn.execute(
            "UPDATE metadata SET current_term = 3 WHERE id = 1"
        )
        conn.commit()

    Storage(db_path)

    with closing(sqlite3.connect(db_path)) as conn:
        result = conn.execute(
            "SELECT current_term FROM metadata WHERE id = 1"
        ).fetchone()

    assert result == (3,)


def test_load_metadata(tmp_path):
    storage = Storage(tmp_path / "test.db")

    assert storage.load_metadata() == {
        "current_term": 0,
        "voted_for": None,
        "commit_index": 0,
        "last_applied": 0
    }


def test_save_term_vote_persistence(tmp_path):
    db_path = tmp_path / "test.db"

    storage = Storage(db_path)
    storage.save_term_vote(3, "node2")

    restarted = Storage(db_path)
    metadata = restarted.load_metadata()

    assert metadata["current_term"] == 3
    assert metadata["voted_for"] == "node2"


def test_reject_invalid_vote_changes(tmp_path):
    storage = Storage(tmp_path / "test.db")
    storage.save_term_vote(3, "node2")

    with pytest.raises(ValueError):
        storage.save_term_vote(2, "node1")

    with pytest.raises(ValueError):
        storage.save_term_vote(3, "node3")

    with pytest.raises(ValueError):
        storage.save_term_vote(3, None)

    assert storage.load_metadata()["voted_for"] == "node2"

    storage.save_term_vote(4, None)

    assert storage.load_metadata()["current_term"] == 4
    assert storage.load_metadata()["voted_for"] is None


def test_empty_log(tmp_path):
    storage = Storage(tmp_path / "test.db")

    assert storage.last_log() == (0, 0)
    assert storage.get_entry(0) is None
    assert storage.get_entry(1) is None


def test_log_entry_retrieval(tmp_path):
    db_path = tmp_path / "test.db"
    storage = Storage(db_path)

    command = {"operation": "noop"}

    with closing(sqlite3.connect(db_path)) as conn:
        conn.executemany("""
            INSERT INTO raft_log (log_index, term, command)
            VALUES (?, ?, ?)
        """, [
            (1, 2, json.dumps(command)),
            (2, 3, json.dumps(command))
        ])
        conn.commit()

    assert storage.last_log() == (2, 3)

    assert storage.get_entry(1) == {
        "index": 1,
        "term": 2,
        "command": command
    }

    assert storage.get_entry(3) is None