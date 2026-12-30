import json
import os
import sqlite3
from contextlib import closing
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict

from src.common.constants import NODE_IDS
from src.replication.service import BookingService
from src.replication.storage import Storage


class Ticket(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    request_id: str
    event_id: str
    seat_id: str
    customer_id: str


class Booking(Ticket):
    booking_id: str


def response(result):
    if result.get("ok") is True:
        return result
    error = result.get("error") or "booking_conflict"
    code = {"invalid_command": 422, "not_found": 404, "booking_conflict": 409,
            "request_id_conflict": 409}.get(error, 503)
    return JSONResponse({**result, "error": error}, status_code=code)


def create_app(node, *, read_barriers=False, diagnostics=None):
    app = FastAPI(title="ResiliTix")
    service = BookingService(node, read_barriers=read_barriers)

    @app.get("/events")
    def events():
        return response(service.read("events"))

    @app.get("/events/{event_id}/seats")
    def seats(event_id: str):
        return response(service.read("seats", event_id))

    @app.post("/bookings")
    def book(body: Booking):
        return response(service.submit(dict(body.model_dump(), operation="book")))

    @app.post("/bookings/{booking_id}/cancel")
    def cancel(booking_id: str, body: Ticket):
        return response(service.submit(dict(body.model_dump(), operation="cancel",
                                            booking_id=booking_id)))

    @app.get("/bookings/{booking_id}")
    def booking(booking_id: str):
        return response(service.read("booking", booking_id))

    @app.get("/status")
    def status():
        meta = node.storage.load_metadata()
        extra = diagnostics() if diagnostics else {}
        return dict(node_id=node.node_id, role=node.state, term=meta["current_term"],
                    leader_id=node.node_id if node.state == "leader" else extra.get("leader_id"),
                    commit_index=meta["commit_index"], applied_index=meta["last_applied"],
                    logical_time=extra.get("logical_time"), fault_state=extra.get("fault_state"),
                    ready=bool(extra.get("ready") and
                               meta["last_applied"] == meta["commit_index"]),
                    read_barriers=read_barriers)

    return app


def build_app():
    from src.consensus.raft_node import RaftNode

    node_id = os.environ["NODE_ID"]
    if node_id not in NODE_IDS:
        raise ValueError("Invalid NODE_ID")
    path = Path(os.environ["DATA_DIR"]) / (node_id + ".db")
    path.parent.mkdir(parents=True, exist_ok=True)
    storage = Storage(path)
    if os.getenv("DEMO_SEATS") == "1":
        with closing(sqlite3.connect(path)) as conn, conn:
            conn.executemany("INSERT OR IGNORE INTO seats(event_id,seat_id) VALUES (?,?)",
                             [("E1", "A1"), ("E1", "A2")])
    storage.apply_committed()
    node = RaftNode(node_id=node_id, storage=storage)
    app = create_app(node)
    addresses = json.loads(Path(os.environ["PEER_CONFIG"]).read_text(encoding="utf-8"))
    expected = {key: f"http://{key}:9000" for key in NODE_IDS}
    if addresses != expected:
        raise ValueError("Invalid peer addresses")
    app.state.peers = {k: v for k, v in addresses.items() if k != node_id}
    return app
