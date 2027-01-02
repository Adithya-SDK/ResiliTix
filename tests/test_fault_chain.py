"""Integration tests for the simulated five-node fault-control chain."""

from contextlib import ExitStack

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from scripts.faults import NODE_URLS, run_operation
from src.common.constants import NODE_IDS
from src.fault_tolerance.api import create_fault_router
from src.fault_tolerance.controller import FaultController
from src.fault_tolerance.transport import FaultRules, Transport


PARTITION = {
    "group_a": ["node1", "node2", "node3"],
    "group_b": ["node4", "node5"],
}


@pytest.fixture
def cluster():
    with ExitStack() as stack:
        rules = {}
        api_clients = {}
        transports = {}
        delivered = []

        for node in NODE_IDS:
            rules[node] = FaultRules()

            app = FastAPI()
            app.include_router(
                create_fault_router(
                    FaultController(rules[node])
                )
            )

            api_clients[node] = stack.enter_context(
                TestClient(app)
            )

        def admin_handler(request):
            node = next(
                node for node, url in NODE_URLS.items()
                if request.url.port == int(url.rsplit(":", 1)[1])
            )

            response = api_clients[node].request(
                request.method,
                request.url.path,
                content=request.content,
                headers=dict(request.headers),
            )

            return httpx.Response(
                response.status_code,
                content=response.content,
            )

        admin = stack.enter_context(
            httpx.Client(
                transport=httpx.MockTransport(admin_handler)
            )
        )

        def peer_handler(request):
            delivered.append(
                (request.url.host, request.url.path)
            )
            return httpx.Response(
                200, json={"accepted": True}
            )

        peer_client = stack.enter_context(
            httpx.Client(
                transport=httpx.MockTransport(peer_handler)
            )
        )

        for node in NODE_IDS:
            peers = {
                peer: f"http://{peer}:9000"
                for peer in NODE_IDS
                if peer != node
            }

            transports[node] = Transport(
                node, peers, rules[node],
                client=peer_client,
                sleep=lambda seconds: None,
            )

        yield admin, api_clients, transports, delivered


@pytest.mark.parametrize("path", [
    "/internal/vote",
    "/internal/append",
])
def test_partition_and_heal_chain(cluster, path):
    admin, _, transports, delivered = cluster

    result = run_operation(
        "partition", PARTITION, admin
    )
    assert result["ok"]

    status = run_operation("status", client=admin)
    assert status["ok"]

    for node in NODE_IDS:
        assert len(
            status["nodes"][node]["data"]["blocked"]
        ) == 12

    blocked = 0
    allowed = 0

    for src in NODE_IDS:
        for dst in NODE_IDS:
            if src == dst:
                continue

            result = transports[src].send(dst, path, {})

            cross_partition = (
                (src in PARTITION["group_a"])
                != (dst in PARTITION["group_a"])
            )

            if cross_partition:
                assert result.status == "blocked"
                blocked += 1
            else:
                assert result.ok
                allowed += 1

    assert blocked == 12
    assert allowed == 8
    assert len(delivered) == 8

    assert run_operation("heal", client=admin)["ok"]

    delivered.clear()

    for src in NODE_IDS:
        for dst in NODE_IDS:
            if src != dst:
                assert transports[src].send(
                    dst, path, {}
                ).ok

    assert len(delivered) == 20

    status = run_operation("status", client=admin)

    assert status["ok"]

    for node in NODE_IDS:
        assert status["nodes"][node]["data"] == {
            "blocked": [],
            "drop": [],
            "delay": [],
        }


@pytest.mark.parametrize("path", [
    "/internal/vote",
    "/internal/append",
])
def test_local_drop_and_delay_chain(cluster, path):
    admin, clients, transports, delivered = cluster

    pair = {"src": "node1", "dst": "node2"}

    response = clients["node1"].post(
        "/fault/drop",
        json={**pair, "probability": 1.0},
    )
    assert response.status_code == 200

    result = transports["node1"].send(
        "node2", path, {}
    )
    assert result.status == "dropped"
    assert delivered == []

    assert run_operation("heal", client=admin)["ok"]

    response = clients["node1"].post(
        "/fault/delay",
        json={**pair, "seconds": 1.0},
    )
    assert response.status_code == 200

    result = transports["node1"].send(
        "node2", path, {}
    )
    assert result.status == "timeout"
    assert delivered == []

    assert run_operation("heal", client=admin)["ok"]

    assert transports["node1"].send(
        "node2", path, {}
    ).ok

    assert len(delivered) == 1


def test_invalid_partition_leaves_cluster_unchanged(cluster):
    admin, _, _, _ = cluster

    result = run_operation(
        "partition",
        {
            "group_a": ["node1"],
            "group_b": ["node2"],
        },
        admin,
    )

    assert not result["ok"]

    for node in NODE_IDS:
        assert not result["nodes"][node]["ok"]

    status = run_operation("status", client=admin)
    assert status["ok"]

    for node in NODE_IDS:
        assert status["nodes"][node]["data"] == {
            "blocked": [],
            "drop": [],
            "delay": [],
        }
