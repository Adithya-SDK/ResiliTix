import json
import math
import sqlite3
from contextlib import closing

from src.replication.state_machine import lookup_result, validate_command


def _error(reason):
    return {"ok": False, "error": reason}


class BookingService:
    def __init__(self, node):
        self.node = node

    def submit(self, command, timeout=3.0):
        if type(timeout) not in (int, float) or timeout <= 0 or not math.isfinite(timeout):
            raise ValueError("Timeout must be positive and finite")

        try:
            validate_command(command)
        except ValueError:
            return _error("invalid_command")
        command = command.copy()

        try:
            proposal = self.node.submit_command(command.copy())
            if proposal.get("accepted") is False:
                return _error(proposal.get("error") or "unavailable")

            index, term = proposal.get("index"), proposal.get("term")
            if proposal.get("accepted") is not True or any(
                type(n) is not int or n < 1 for n in (index, term)
            ):
                return _error("unknown_outcome")

            status = self.node.wait_for_commit(index, term, timeout)
            if (
                status.get("error") is not None
                or status.get("committed") is not True
                or status.get("applied") is not True
            ):
                return _error("unknown_outcome")

            return self._confirmed_result(index, term, command)
        except (TimeoutError, ConnectionError, sqlite3.OperationalError):
            return _error("unknown_outcome")

    def _confirmed_result(self, index, term, command):
        with closing(sqlite3.connect(self.node.storage.db_path)) as conn:
            conn.execute("BEGIN")
            row = conn.execute("""
                SELECT l.command FROM raft_log AS l
                JOIN metadata AS m ON m.id = 1
                WHERE l.log_index = ? AND l.term = ?
                  AND m.commit_index >= l.log_index
                  AND m.last_applied >= l.log_index
            """, (index, term)).fetchone()
            if row is None or json.loads(row[0]) != command:
                return _error("unknown_outcome")
            result = lookup_result(conn, command)
            return result if result is not None else _error("unknown_outcome")
