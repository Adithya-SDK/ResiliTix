import sqlite3
from contextlib import closing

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