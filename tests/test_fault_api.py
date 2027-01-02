import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from src.fault_tolerance.api import create_fault_router
from src.fault_tolerance.controller import FaultController
from src.fault_tolerance.transport import FaultRules


@pytest.fixture
def client():
    app = FastAPI()
    controller = FaultController(FaultRules())
    app.include_router(create_fault_router(controller))

    with TestClient(app) as test_client:
        yield test_client


def test_empty_status(client):
    response = client.get("/fault/status")

    assert response.status_code == 200
    assert response.json() == {
        "blocked": [],
        "drop": [],
        "delay": [],
    }


def test_block(client):
    response = client.post("/fault/block", json={
        "src": "node1",
        "dst": "node2",
    })

    assert response.status_code == 200
    assert response.json() == {"ok": True}

    assert client.get("/fault/status").json()["blocked"] == [
        {"src": "node1", "dst": "node2"}
    ]


def test_partition(client):
    response = client.post("/fault/partition", json={
        "group_a": ["node1", "node2", "node3"],
        "group_b": ["node4", "node5"],
    })

    assert response.status_code == 200
    assert len(
        client.get("/fault/status").json()["blocked"]
    ) == 12


def test_drop(client):
    response = client.post("/fault/drop", json={
        "src": "node1",
        "dst": "node2",
        "probability": 0.5,
    })

    assert response.status_code == 200
    assert client.get("/fault/status").json()["drop"] == [
        {"src": "node1", "dst": "node2", "probability": 0.5}
    ]


def test_delay(client):
    response = client.post("/fault/delay", json={
        "src": "node1",
        "dst": "node2",
        "seconds": 0.2,
    })

    assert response.status_code == 200
    assert client.get("/fault/status").json()["delay"] == [
        {"src": "node1", "dst": "node2", "seconds": 0.2}
    ]


def test_heal(client):
    pair = {"src": "node1", "dst": "node2"}

    assert client.post(
        "/fault/block", json=pair
    ).status_code == 200

    assert client.post("/fault/drop", json={
        **pair, "probability": 0.5
    }).status_code == 200

    assert client.post("/fault/delay", json={
        **pair, "seconds": 0.2
    }).status_code == 200

    response = client.post("/fault/heal")

    assert response.status_code == 200
    assert client.get("/fault/status").json() == {
        "blocked": [],
        "drop": [],
        "delay": [],
    }


@pytest.mark.parametrize("endpoint,payload", [
    ("block", {"src": "node6", "dst": "node2"}),
    ("block", {"src": "node1", "dst": "node1"}),
    ("block", {"src": "node1"}),
    ("block", {
        "src": "node1", "dst": "node2", "extra": True
    }),
    ("partition", {
        "group_a": ["node1"],
        "group_b": ["node1", "node2"],
    }),
    ("partition", {
        "group_a": ["node1"],
        "group_b": ["node2"],
    }),
    ("drop", {
        "src": "node1", "dst": "node2",
        "probability": 1.5,
    }),
    ("drop", {
        "src": "node1", "dst": "node2",
        "probability": "0.5",
    }),
    ("delay", {
        "src": "node1", "dst": "node2",
        "seconds": -1,
    }),
    ("delay", {
        "src": "node1", "dst": "node2",
        "seconds": True,
    }),
])
def test_invalid_requests(client, endpoint, payload):
    response = client.post(
        f"/fault/{endpoint}", json=payload
    )

    assert response.status_code == 422
    assert client.get("/fault/status").json() == {
        "blocked": [],
        "drop": [],
        "delay": [],
    }
