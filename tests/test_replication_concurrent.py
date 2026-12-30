import sqlite3
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier, RLock

from fastapi.testclient import TestClient

from src.common.app import create_app
from src.replication.service import BookingService
from src.replication.storage import Storage


class TestNodeAdapter:
    __test__ = False
    state = "leader"
    current_term = 1
    node_id = "node1"
    majority = True
    rendezvous = None

    def __init__(self, db):
        self.storage = db
        self.state_lock = RLock()

    def submit_command(self, command):
        with self.state_lock:
            if self.state != "leader":
                return None
            entry = dict(index=self.storage.last_log()[0] + 1, term=1)
            self.storage.append_entries([dict(entry, command=command)])
            return entry

    def wait_for_commit(self, index, term, timeout):
        if self.rendezvous:
            self.rendezvous.wait(timeout=5)
        if not self.majority:
            return False
        with self.state_lock:
            self.storage.save_commit(self.storage.last_log()[0])
            self.storage.apply_committed()
        return True


class ReplicationTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.db = Storage(Path(temp.name) / "n.db")
        self.db.save_term_vote(1, "node1")
        with closing(sqlite3.connect(self.db.db_path)) as conn, conn:
            conn.execute("INSERT INTO seats(event_id,seat_id) VALUES ('E1','A1')")
        self.node = TestNodeAdapter(self.db)
        self.service = BookingService(self.node, read_barriers=True)
        self.body = dict(request_id="r1", booking_id="b1", customer_id="c1",
                         event_id="E1", seat_id="A1")
        self.cmd = dict(self.body, operation="book")
        self.client = TestClient(create_app(self.node, read_barriers=True))
        self.addCleanup(self.client.close)

    def race(self, other):
        self.node.rendezvous = Barrier(2)
        with ThreadPoolExecutor(2) as pool:
            results = list(pool.map(self.service.submit, [self.cmd, other]))
        self.node.rendezvous = None
        return results

    def test_two_clients_one_winner(self):
        other = dict(self.cmd, customer_id="c2", booking_id="b2", request_id="r2")
        results = self.race(other)
        winners = [r["booking_id"] for r in results if r["ok"]]
        self.assertEqual(len(winners), 1)
        with closing(sqlite3.connect(self.db.db_path)) as conn:
            self.assertEqual(conn.execute("SELECT booking_id FROM seats").fetchall(),
                             [(winners[0],)])
            self.assertEqual(conn.execute("SELECT count(*) FROM requests").fetchone(), (2,))

    def test_same_id_one_effect(self):
        results = self.race(self.cmd.copy())
        self.assertEqual(results[0], results[1])
        self.assertTrue(results[0]["ok"])
        with closing(sqlite3.connect(self.db.db_path)) as conn:
            self.assertEqual(conn.execute("SELECT count(*) FROM requests").fetchone(), (1,))

    def test_same_id_changed_payload(self):
        results = self.race(dict(self.cmd, customer_id="other"))
        self.assertEqual(sum(r["ok"] for r in results), 1)
        self.assertIn({"ok": False, "error": "request_id_conflict"}, results)

    def test_isolated_leader_cannot_read(self):
        self.assertTrue(self.service.submit(self.cmd)["ok"])
        self.node.majority = False
        result = self.client.get("/events/E1/seats")
        self.assertEqual(result.status_code, 503)
        self.assertNotIn("seats", result.json())

    def test_fresh_barriers(self):
        for _ in range(2):
            self.assertEqual(self.service.read("events")["events"], ["E1"])
        self.assertNotEqual(self.db.get_entry(1)["command"], self.db.get_entry(2)["command"])

    def test_stepdown_after_commit(self):
        wait = self.node.wait_for_commit

        def stepdown(*args):
            wait(*args)
            self.node.state = "follower"
            return True

        self.node.wait_for_commit = stepdown
        self.assertEqual(self.service.read("events")["error"], "not_leader")

    def test_follower_and_unknown(self):
        self.node.state = "follower"
        self.assertEqual(self.client.post("/bookings", json=self.body).json()["error"],
                         "not_leader")
        self.node.state = "leader"
        self.node.majority = False
        result = self.client.post("/bookings", json=self.body)
        self.assertEqual(result.status_code, 503)
        self.assertEqual(result.json()["error"], "unknown_outcome")

    def test_rest_lifecycle(self):
        client = self.client
        self.assertEqual(client.get("/status").json()["node_id"], "node1")
        self.assertEqual(client.get("/events").json()["events"], ["E1"])
        self.assertEqual(client.post("/bookings", json=self.body).status_code, 200)
        self.assertFalse(client.get("/events/E1/seats").json()["seats"][0]["available"])
        self.assertEqual(client.get("/bookings/b1").json()["seat_id"], "A1")
        cancel = dict(self.body, request_id="r2")
        del cancel["booking_id"]
        self.assertEqual(client.post("/bookings/b1/cancel", json=cancel).status_code, 200)
        self.assertEqual(client.get("/bookings/b1").status_code, 404)
        self.assertTrue(client.get("/events/E1/seats").json()["seats"][0]["available"])

    def test_http_errors(self):
        self.assertEqual(self.client.post("/bookings", json={}).status_code, 422)
        self.client.post("/bookings", json=self.body)
        for request in ("r1", "r2"):
            result = self.client.post("/bookings", json=dict(self.body, request_id=request,
                                                              booking_id="b2"))
            self.assertEqual(result.status_code, 409)

    def test_barriers_off_by_default(self):
        self.assertEqual(BookingService(self.node).read("events")["error"], "unavailable")
        self.assertEqual(self.db.last_log(), (0, 0))
