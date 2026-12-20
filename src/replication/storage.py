import sqlite3
import json
from contextlib import closing

from src.replication.state_machine import apply_request


class Storage:
    def __init__(self, db_path):
        self.db_path = db_path
        self.initialize()

    def initialize(self):
        with closing(sqlite3.connect(self.db_path)) as conn:
            conn.executescript("""
                CREATE TABLE IF NOT EXISTS metadata (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    current_term INTEGER NOT NULL DEFAULT 0,
                    voted_for TEXT,
                    commit_index INTEGER NOT NULL DEFAULT 0,
                    last_applied INTEGER NOT NULL DEFAULT 0
                );

                INSERT OR IGNORE INTO metadata (id)
                VALUES (1);

                CREATE TABLE IF NOT EXISTS raft_log (
                    log_index INTEGER PRIMARY KEY CHECK (log_index > 0),
                    term INTEGER NOT NULL CHECK (term >= 0),
                    command TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS seats (
                    event_id TEXT NOT NULL,
                    seat_id TEXT NOT NULL,
                    customer_id TEXT,
                    booking_id TEXT UNIQUE,
                    PRIMARY KEY (event_id, seat_id)
                );

                CREATE TABLE IF NOT EXISTS requests (
                    request_id TEXT PRIMARY KEY,
                    fingerprint TEXT NOT NULL,
                    result TEXT NOT NULL
                );
            """)
            conn.commit()

    def load_metadata(self):
        with closing(sqlite3.connect(self.db_path)) as conn:
            conn.row_factory = sqlite3.Row

            row = conn.execute("""
                SELECT current_term, voted_for,
                       commit_index, last_applied
                FROM metadata
                WHERE id = 1
            """).fetchone()

            return dict(row)

    def save_term_vote(self, term, voted_for):
        if type(term) is not int or term < 0:
            raise ValueError("Invalid term")

        if voted_for is not None and (
            not isinstance(voted_for, str) or not voted_for
        ):
            raise ValueError("Invalid candidate ID")

        with closing(sqlite3.connect(self.db_path)) as conn:
            with conn:
                conn.execute("BEGIN IMMEDIATE")

                current_term, current_vote = conn.execute("""
                    SELECT current_term, voted_for
                    FROM metadata
                    WHERE id = 1
                """).fetchone()

                if term < current_term:
                    raise ValueError("Cannot save an older term")

                if (
                    term == current_term
                    and current_vote is not None
                    and voted_for != current_vote
                ):
                    raise ValueError("Conflicting vote in same term")

                conn.execute("""
                    UPDATE metadata
                    SET current_term = ?, voted_for = ?
                    WHERE id = 1
                """, (term, voted_for))

    def last_log(self):
        with closing(sqlite3.connect(self.db_path)) as conn:
            row = conn.execute("""
                SELECT log_index, term
                FROM raft_log
                ORDER BY log_index DESC
                LIMIT 1
            """).fetchone()

            return row if row is not None else (0, 0)

    def get_entry(self, index):
        with closing(sqlite3.connect(self.db_path)) as conn:
            row = conn.execute("""
                SELECT log_index, term, command
                FROM raft_log
                WHERE log_index = ?
            """, (index,)).fetchone()

            if row is None:
                return None

            return {
                "index": row[0],
                "term": row[1],
                "command": json.loads(row[2])
            }


    def apply_next_booking(self):
        with closing(sqlite3.connect(self.db_path)) as conn, conn:
            conn.execute("BEGIN IMMEDIATE")
            committed, applied = conn.execute(
                "SELECT commit_index, last_applied FROM metadata WHERE id = 1"
            ).fetchone()

            if not 0 <= applied <= committed:
                raise RuntimeError("Invalid application progress")
            if applied == committed:
                return None

            index = applied + 1
            row = conn.execute(
                "SELECT command FROM raft_log WHERE log_index = ?", (index,)
            ).fetchone()
            if row is None:
                raise RuntimeError(f"Missing committed log entry {index}")

            command = json.loads(row[0])
            if command.get("operation") not in ("book", "cancel"):
                raise ValueError("Expected a booking or cancellation")

            result = apply_request(conn, command)
            updated = conn.execute(
                "UPDATE metadata SET last_applied = ? WHERE id = 1", (index,)
            )
            if updated.rowcount != 1:
                raise RuntimeError("Failed to advance last_applied")
            return result
