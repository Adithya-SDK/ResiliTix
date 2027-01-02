import json

import httpx
import pytest

from scripts.faults import NODE_URLS, run_operation


def test_local_node_addresses():
    assert len(NODE_URLS) == 5

    for index, url in enumerate(NODE_URLS.values()):
        assert url == f"http://127.0.0.1:{8001 + index}"


def test_partition_all_nodes():
    requests = []

    def handler(request):
        requests.append(request)
        return httpx.Response(200, json={"ok": True})

    payload = {
        "group_a": ["node1", "node2", "node3"],
        "group_b": ["node4", "node5"],
    }

    with httpx.Client(
        transport=httpx.MockTransport(handler)
    ) as client:
        result = run_operation("partition", payload, client)

    assert result["ok"]
    assert len(requests) == 5

    for request in requests:
        assert request.method == "POST"
        assert request.url.path == "/fault/partition"
        assert json.loads(request.content) == payload


def test_heal_all_nodes():
    requests = []

    def handler(request):
        requests.append(request)
        return httpx.Response(200, json={"ok": True})

    with httpx.Client(
        transport=httpx.MockTransport(handler)
    ) as client:
        result = run_operation("heal", client=client)

    assert result["ok"]
    assert len(requests) == 5

    for request in requests:
        assert request.method == "POST"
        assert request.url.path == "/fault/heal"


def test_status_all_nodes():
    snapshot = {
        "blocked": [],
        "drop": [],
        "delay": [],
    }

    def handler(request):
        assert request.method == "GET"
        assert request.url.path == "/fault/status"

        return httpx.Response(200, json=snapshot)

    with httpx.Client(
        transport=httpx.MockTransport(handler)
    ) as client:
        result = run_operation("status", client=client)

    assert result["ok"]
    assert len(result["nodes"]) == 5

    for node in result["nodes"].values():
        assert node["data"] == snapshot


@pytest.mark.parametrize("failure", [
    "timeout",
    "connection",
    "http_error",
    "invalid_response",
    "not_acknowledged",
])
def test_partial_failure(failure):
    def handler(request):
        if request.url.port == 8003:
            if failure == "timeout":
                raise httpx.ReadTimeout("Timed out")

            if failure == "connection":
                raise httpx.ConnectError("Unavailable")

            if failure == "http_error":
                return httpx.Response(503)

            if failure == "invalid_response":
                return httpx.Response(200, json=[])

            return httpx.Response(200, json={"ok": False})

        return httpx.Response(200, json={"ok": True})

    with httpx.Client(
        transport=httpx.MockTransport(handler)
    ) as client:
        result = run_operation("heal", client=client)

    assert not result["ok"]
    assert len(result["nodes"]) == 5
    assert not result["nodes"]["node3"]["ok"]

    for node in ("node1", "node2", "node4", "node5"):
        assert result["nodes"][node]["ok"]


def test_invalid_operation():
    with pytest.raises(ValueError):
        run_operation("unknown")
