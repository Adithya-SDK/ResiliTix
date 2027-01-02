import httpx
import pytest

from fastapi import FastAPI
from fastapi.testclient import TestClient

from src.fault_tolerance.subsystem import FaultSubsystem


def make_subsystem(**kwargs):
    return FaultSubsystem(
        node_id="node1",
        peers={"node2": "http://node2:9000"},
        is_leader=lambda: False,
        send_heartbeats=lambda: None,
        start_election=lambda: None,
        **kwargs,
    )


@pytest.fixture
def subsystem():
    instance = make_subsystem()

    yield instance

    instance.close()


def test_shared_fault_rules(subsystem):
    assert subsystem.controller.rules is subsystem.rules
    assert subsystem.transport.rules is subsystem.rules


def test_shared_failure_detector(subsystem):
    assert subsystem.runtime.detector is subsystem.detector


def test_initial_diagnostics(subsystem):
    assert subsystem.diagnostics() == {
        "fault_state": {
            "blocked": [],
            "drop": [],
            "delay": [],
        },
        "runtime_running": False,
        "runtime_error": None,
    }


def test_runtime_start_and_stop(subsystem):
    assert subsystem.start()
    assert subsystem.diagnostics()["runtime_running"]

    assert not subsystem.start()

    assert subsystem.stop()
    assert not subsystem.diagnostics()["runtime_running"]


def test_valid_leader_contact(subsystem):
    subsystem.detector.deadline = 0

    assert subsystem.leader_contact(2, 2)
    assert subsystem.detector.deadline > 0


def test_stale_leader_contact(subsystem):
    before = subsystem.detector.deadline

    assert not subsystem.leader_contact(1, 2)
    assert subsystem.detector.deadline == before


def test_application_lifespan(subsystem):
    app = FastAPI(lifespan=subsystem.lifespan)
    app.include_router(subsystem.router)

    assert not subsystem.lifecycle.running

    with TestClient(app) as client:
        assert subsystem.lifecycle.running
        assert client.get("/fault/status").status_code == 200

    assert not subsystem.lifecycle.running


def test_api_controls_transport(subsystem):
    app = FastAPI(lifespan=subsystem.lifespan)
    app.include_router(subsystem.router)

    with TestClient(app) as client:
        response = client.post(
            "/fault/block",
            json={"src": "node1", "dst": "node2"},
        )

        assert response.status_code == 200

        result = subsystem.transport.send(
            "node2", "/internal/vote", {}
        )

        assert result.status == "blocked"

        assert subsystem.diagnostics()["fault_state"][
            "blocked"
        ] == [{"src": "node1", "dst": "node2"}]


def test_owned_client_closed(subsystem):
    subsystem.close()
    assert subsystem._client.is_closed


def test_external_client_not_closed():
    with httpx.Client() as client:
        instance = make_subsystem(client=client)

        instance.close()

        assert not client.is_closed


def test_cannot_start_closed_subsystem(subsystem):
    subsystem.close()

    with pytest.raises(RuntimeError):
        subsystem.start()


def test_repeated_close(subsystem):
    subsystem.close()
    subsystem.close()

    assert not subsystem.lifecycle.running
