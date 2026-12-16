import sqlite3
from contextlib import closing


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