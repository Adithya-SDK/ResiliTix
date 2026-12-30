"""Manual delivery harness. Run with python -m scripts.check_quorum after consensus integration."""

import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from src.common.constants import NODE_IDS
from src.consensus.raft_node import RaftNode
from src.replication.service import BookingService
from src.replication.storage import Storage


def check(folder):
    if not hasattr(RaftNode, "submit_command"):
        raise SystemExit("Requires the consensus proposal interface. No database changed.")
    nodes = []
    for name in NODE_IDS:
        db = Storage(folder / (name + ".db"))
        with closing(sqlite3.connect(db.db_path)) as conn, conn:
            conn.execute("INSERT INTO seats(event_id,seat_id) VALUES ('E1','A1')")
        nodes.append(RaftNode(node_id=name, storage=db))
    leader, *followers = nodes
    leader.start_election()
    for peer in followers[:2]:
        vote = peer.request_vote(leader.node_id, 1, 0, 0)
        leader.receive_vote_response(peer.node_id, 1, vote, 1)
    assert leader.state == "leader"
    service = BookingService(leader, read_barriers=True)

    def deliver(peer, index):
        log = [leader.storage.get_entry(i) for i in range(1, index + 1)]
        commit = leader.storage.load_metadata()["commit_index"]
        assert peer.append_entries(leader.node_id, 1, 0, 0, log, commit)
        leader.acknowledge_replication(peer.node_id, peer.current_term, index)

    def quorum(call):
        index = leader.storage.last_log()[0] + 1
        with ThreadPoolExecutor(1) as pool:
            result = pool.submit(call)
            end = time.monotonic() + 2
            while leader.storage.last_log()[0] < index:
                if time.monotonic() >= end:
                    raise TimeoutError("No new proposal")
                time.sleep(0.005)
            deliver(followers[0], index)
            assert leader.storage.load_metadata()["commit_index"] < index
            assert not result.done()
            deliver(followers[1], index)
            output = result.result(timeout=4)
            for peer in followers:
                deliver(peer, index)
            return output

    command = dict(operation="book", request_id="R", booking_id="B", customer_id="C",
                   event_id="E1", seat_id="A1")
    assert quorum(lambda: service.submit(command))["ok"]
    assert quorum(lambda: service.read("booking", "B"))["seat_id"] == "A1"
    assert service.read("seats", "E1", timeout=0.05)["ok"] is False
    for node in nodes:
        with closing(sqlite3.connect(node.storage.db_path)) as conn:
            assert conn.execute("SELECT booking_id FROM seats").fetchall() == [("B",)]
    print("PASS - five SQLite stores, quorum write, barrier read and isolated read refusal")


if __name__ == "__main__":
    with TemporaryDirectory() as folder:
        check(Path(folder))
