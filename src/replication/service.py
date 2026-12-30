import json
import math
import sqlite3
from contextlib import closing
from uuid import uuid4

from src.replication.state_machine import lookup_result, validate_command


def _error(reason):
    return {"ok": False, "error": reason}


class BookingService:
    def __init__(self, node, *, read_barriers=False):
        self.node = node
        self.read_barriers = read_barriers

    def submit(self, command, timeout=3.0):
        try:
            validate_command(command)
        except ValueError:
            return _error("invalid_command")
        return self._run(command.copy(), timeout)

    def read(self, view, key=None, timeout=3.0):
        if view not in ("events", "seats", "booking"):
            raise ValueError("Invalid view")
        if view != "events" and (not isinstance(key, str) or not key.strip()):
            return _error("invalid_command")
        if not self.read_barriers:
            return _error("unavailable")
        command = {"operation": "read", "request_id": uuid4().hex}
        return self._run(command, timeout, view, key)

    def _run(self, command, timeout, view=None, key=None):
        if type(timeout) not in (int, float) or timeout <= 0 or not math.isfinite(timeout):
            raise ValueError("Timeout must be positive and finite")

        node = self.node
        if not all(callable(getattr(node, name, None))
                   for name in ("submit_command", "wait_for_commit")):
            return _error("unavailable")
        uncertain = "unavailable" if view else "unknown_outcome"

        try:
            # Raft serializes proposals internally. Waiting must release its lock.
            proposal = node.submit_command(command.copy())
            if proposal is None:
                return _error("not_leader" if node.state != "leader" else "unavailable")
            if not isinstance(proposal, dict):
                return _error(uncertain)
            if proposal.get("accepted") is False:
                return _error(proposal.get("error") or "unavailable")
            index, term = proposal.get("index"), proposal.get("term")
            if (proposal.get("accepted", True) is not True or proposal.get("error")
                    or any(type(n) is not int or n < 1 for n in (index, term))):
                return _error(uncertain)

            status = node.wait_for_commit(index, term, timeout)
            if isinstance(status, dict):
                status = (status.get("error") is None
                          and status.get("committed") is True
                          and status.get("applied") is True)
            if status is not True:
                return _error(uncertain)
            if view:
                with node.state_lock:
                    if node.state != "leader" or node.current_term != term:
                        return _error("not_leader")
                    return self._snapshot(index, term, command, view, key)
            return self._snapshot(index, term, command)
        except (TimeoutError, ConnectionError, sqlite3.OperationalError):
            return _error(uncertain)

    def _snapshot(self, index, term, command, view=None, key=None):
        with closing(sqlite3.connect(self.node.storage.db_path)) as conn:
            conn.execute("BEGIN")
            row = conn.execute("""
                SELECT l.command, m.current_term FROM raft_log AS l
                JOIN metadata AS m ON m.id = 1
                WHERE l.log_index = ? AND l.term = ?
                  AND m.commit_index >= l.log_index
                  AND m.last_applied >= l.log_index
            """, (index, term)).fetchone()
            if row is None or json.loads(row[0]) != command:
                return _error("unavailable" if view else "unknown_outcome")
            if not view:
                result = lookup_result(conn, command)
                return result if result is not None else _error("unknown_outcome")
            if row[1] != term:
                return _error("unavailable")
            if view == "events":
                rows = conn.execute("SELECT DISTINCT event_id FROM seats ORDER BY event_id")
                return {"ok": True, "events": [r[0] for r in rows]}
            if view == "seats":
                seats = [{"seat_id": seat, "available": free == 1}
                         for seat, free in conn.execute(
                             "SELECT seat_id, booking_id IS NULL FROM seats "
                             "WHERE event_id=? ORDER BY seat_id", (key,))]
                if not seats:
                    return _error("not_found")
                return {"ok": True, "event_id": key, "seats": seats}
            booking = conn.execute(
                "SELECT event_id, seat_id FROM seats WHERE booking_id=?", (key,)
            ).fetchone()
            if not booking:
                return _error("not_found")
            return {"ok": True, "booking_id": key, "event_id": booking[0],
                    "seat_id": booking[1]}
