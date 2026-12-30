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
        entry = self.apply_next_entry()
        return None if entry is None else entry["result"]

    def apply_committed(self):
        target = self.load_metadata()["commit_index"]
        results = []
        while True:
            entry = self.apply_next_entry(through=target)
            if entry is None:
                return results
            results.append(entry)

    def apply_next_entry(self, *, through=None):
        if through is not None:
            self._position(through)
        with closing(sqlite3.connect(self.db_path)) as conn, conn:
            conn.execute("BEGIN IMMEDIATE")
            committed, applied = conn.execute(
                "SELECT commit_index, last_applied FROM metadata WHERE id = 1"
            ).fetchone()

            if not 0 <= applied <= committed:
                raise RuntimeError("Invalid application progress")
            if applied == committed or (through is not None and applied >= through):
                return None

            index = applied + 1
            row = conn.execute(
                "SELECT term, command FROM raft_log WHERE log_index = ?", (index,)
            ).fetchone()
            if row is None:
                raise RuntimeError(f"Missing committed log entry {index}")

            term, encoded = row
            command = json.loads(encoded)
            if not isinstance(command, dict):
                raise ValueError("Malformed log command")
            operation = command.get("operation")
            if operation in ("book", "cancel"):
                result = apply_request(conn, command)
            elif operation == "read":
                request = command.get("request_id")
                if (set(command) != {"operation", "request_id"}
                        or not isinstance(request, str) or not request.strip()):
                    raise ValueError("Invalid read barrier")
                result = {"operation": operation, "index": index}
            elif operation == "noop":
                result = {"operation": operation, "index": index}
            else:
                raise ValueError(f"Unsupported committed operation: {operation!r}")

            updated = conn.execute(
                "UPDATE metadata SET last_applied = ? WHERE id = 1", (index,)
            )
            if updated.rowcount != 1:
                raise RuntimeError("Failed to advance last_applied")
            return {
                "index": index,
                "term": term,
                "operation": operation,
                "request_id": command.get("request_id"),
                "result": result,
            }

    @staticmethod
    def _position(value, minimum=0):
        if type(value) is not int or not minimum <= value <= 2**63 - 1:
            raise ValueError("Invalid Raft index or term")
        return value

    @staticmethod
    def _progress(conn):
        term, committed, applied = conn.execute(
            "SELECT current_term, commit_index, last_applied FROM metadata WHERE id = 1"
        ).fetchone()
        end = conn.execute("SELECT COALESCE(MAX(log_index), 0) FROM raft_log").fetchone()[0]
        if not 0 <= applied <= committed <= end:
            raise RuntimeError("Inconsistent log progress")
        return term, committed, end

    def append_entries(self, entries, *, prev_log_index=None, prev_log_term=None):
        if not isinstance(entries, (list, tuple)):
            raise ValueError("Expected a sequence of log entries")
        check_prefix = prev_log_index is not None
        if check_prefix != (prev_log_term is not None):
            raise ValueError("Provide both previous index and previous term")

        with closing(sqlite3.connect(self.db_path)) as conn, conn:
            conn.execute("BEGIN IMMEDIATE")
            current, committed, end = self._progress(conn)
            if check_prefix:
                matched = self._position(prev_log_index)
                self._position(prev_log_term)
            elif entries:
                if not isinstance(entries[0], dict):
                    raise ValueError("Invalid log entry")
                matched = self._position(entries[0].get("index"), 1) - 1
            else:
                return end

            previous = (0,) if matched == 0 else conn.execute(
                "SELECT term FROM raft_log WHERE log_index = ?", (matched,)
            ).fetchone()
            if previous is None or (check_prefix and previous[0] != prev_log_term):
                raise ValueError("Log prefix mismatch")

            prior_term = previous[0]
            for entry in entries:
                if not isinstance(entry, dict):
                    raise ValueError("Invalid log entry")
                index = self._position(entry.get("index"), 1)
                term = self._position(entry.get("term"), 1)
                if index != matched + 1 or not prior_term <= term <= current:
                    raise ValueError("Non-contiguous index or invalid log term")
                command = entry.get("command")
                if not isinstance(command, dict) or command.get("operation") not in (
                    "book", "cancel", "read", "noop"
                ):
                    raise ValueError("Invalid log command")
                encoded = json.dumps(command, sort_keys=True, allow_nan=False)
                existing = conn.execute(
                    "SELECT term, command FROM raft_log WHERE log_index = ?", (index,)
                ).fetchone()
                if existing is not None and existing[0] != term:
                    if index <= committed or not check_prefix:
                        raise ValueError("Cannot replace this log entry")
                    conn.execute("DELETE FROM raft_log WHERE log_index >= ?", (index,))
                    existing = None
                if existing is None:
                    conn.execute(
                        "INSERT INTO raft_log (log_index, term, command) VALUES (?, ?, ?)",
                        (index, term, encoded),
                    )
                elif json.dumps(json.loads(existing[1]), sort_keys=True) != encoded:
                    raise ValueError("Different commands at the same index and term")
                matched, prior_term = index, term
            return matched

    def truncate_uncommitted(self, from_index):
        self._position(from_index, 1)
        with closing(sqlite3.connect(self.db_path)) as conn, conn:
            conn.execute("BEGIN IMMEDIATE")
            _, committed, end = self._progress(conn)
            if from_index <= committed:
                raise ValueError("Cannot truncate committed entries")
            if from_index > end + 1:
                raise ValueError("Index beyond log boundary")
            return conn.execute(
                "DELETE FROM raft_log WHERE log_index >= ?", (from_index,)
            ).rowcount

    def save_commit(self, index):
        self._position(index)
        with closing(sqlite3.connect(self.db_path)) as conn, conn:
            conn.execute("BEGIN IMMEDIATE")
            _, committed, end = self._progress(conn)
            if not committed <= index <= end:
                raise ValueError("Commit index cannot decrease or exceed the log")
            if index > committed:
                count = conn.execute(
                    "SELECT COUNT(*) FROM raft_log WHERE log_index > ? AND log_index <= ?",
                    (committed, index),
                ).fetchone()[0]
                if count != index - committed:
                    raise RuntimeError("Missing log entries")
                conn.execute("UPDATE metadata SET commit_index = ? WHERE id = 1", (index,))
