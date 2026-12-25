
"""Tests for logical clock propagation through peer RPCs."""

import httpx
import pytest

from src.time_ordering import (
    LamportClock,
    RpcClock,
    SQLiteClockStore,
)

from src.fault_tolerance.transport import (
    FaultRules,
    Transport,
)


def test_outgoing_request_timestamp():
    clock = LamportClock()
    rpc = RpcClock(clock)

    request = rpc.stamp_request({"term": 1})

    assert request["term"] == 1
    assert request["logical_time"] == 1
    assert request["correlation_id"]
    assert clock.logical_time == 1


def test_request_does_not_modify_original_payload():
    rpc = RpcClock(LamportClock())
    payload = {"term": 1}

    rpc.stamp_request(payload)

    assert payload == {"term": 1}


def test_unique_correlation_ids():
    rpc = RpcClock(LamportClock())

    first = rpc.stamp_request({})
    second = rpc.stamp_request({})

    assert (
        first["correlation_id"]
        != second["correlation_id"]
    )


def test_receive_request_updates_clock():
    clock = LamportClock()
    rpc = RpcClock(clock)

    request = {
        "logical_time": 10,
        "correlation_id": "rpc1",
    }

    assert rpc.receive_request(request) == 11
    assert clock.logical_time == 11


def test_response_preserves_correlation_id():
    sender = RpcClock(LamportClock())
    receiver = RpcClock(LamportClock())

    request = sender.stamp_request({"term": 1})

    receiver.receive_request(request)

    response = receiver.stamp_response(
        {"vote_granted": True},
        request,
    )

    assert response["logical_time"] == 3

    assert (
        response["correlation_id"]
        == request["correlation_id"]
    )


def test_complete_request_response_ordering():
    sender = RpcClock(LamportClock())
    receiver = RpcClock(LamportClock())

    request = sender.stamp_request({"term": 1})

    response = receiver.handle_request(
        request,
        lambda message: {"vote_granted": True},
    )

    assert request["logical_time"] == 1
    assert response["logical_time"] == 3

    assert sender.receive_response(
        response,
        request,
    ) == 4

    assert sender.clock.logical_time == 4
    assert receiver.clock.logical_time == 3


def test_mismatched_correlation_id_rejected():
    rpc = RpcClock(LamportClock())

    request = rpc.stamp_request({})

    response = {
        "logical_time": 20,
        "correlation_id": "wrong-id",
    }

    with pytest.raises(ValueError):
        rpc.receive_response(response, request)

    assert rpc.clock.logical_time == 1


@pytest.mark.parametrize(
    "message",
    [
        {},
        {"logical_time": 10},
        {"correlation_id": "rpc1"},
        {
            "logical_time": -1,
            "correlation_id": "rpc1",
        },
        {
            "logical_time": True,
            "correlation_id": "rpc1",
        },
        {
            "logical_time": "10",
            "correlation_id": "rpc1",
        },
        {
            "logical_time": 10,
            "correlation_id": "",
        },
        {
            "logical_time": 2**63,
            "correlation_id": "rpc1",
        },
    ],
)
def test_invalid_metadata_rejected(message):
    clock = LamportClock()
    rpc = RpcClock(clock)

    with pytest.raises((TypeError, ValueError)):
        rpc.receive_request(message)

    assert clock.logical_time == 0


@pytest.mark.parametrize(
    "path",
    ["/internal/vote", "/internal/append"],
)
def test_transport_request_response_propagation(path):
    import json

    sender = RpcClock(LamportClock())
    receiver = RpcClock(LamportClock())

    def handler(http_request):
        request = json.loads(http_request.content)

        response = receiver.handle_request(
            request,
            lambda message: {"term": 1, "success": True},
        )

        return httpx.Response(200, json=response)

    rules = FaultRules()

    with httpx.Client(
        transport=httpx.MockTransport(handler)
    ) as client:
        transport = Transport(
            "node1",
            {"node2": "http://node2"},
            rules,
            client=client,
        )

        result = sender.send(
            transport,
            "node2",
            path,
            {"term": 1},
        )

    assert result.ok
    assert result.data["logical_time"] == 3
    assert sender.clock.logical_time == 4
    assert receiver.clock.logical_time == 3


@pytest.mark.parametrize(
    "fault",
    ["blocked", "dropped", "timeout"],
)
def test_failed_delivery_does_not_update_receiver(fault):
    sender = RpcClock(LamportClock())
    receiver = RpcClock(LamportClock())

    def handler(request):
        pytest.fail("Message should not be delivered")

    rules = FaultRules()

    if fault == "blocked":
        rules.block("node1", "node2")
    elif fault == "dropped":
        rules.drop("node1", "node2", 1.0)
    else:
        rules.delay("node1", "node2", 5.0)

    with httpx.Client(
        transport=httpx.MockTransport(handler)
    ) as client:
        transport = Transport(
            "node1",
            {"node2": "http://node2"},
            rules,
            client=client,
            sleep=lambda seconds: None,
        )

        result = sender.send(
            transport,
            "node2",
            "/internal/vote",
            {"term": 1},
        )

    assert result.status == fault
    assert sender.clock.logical_time == 1
    assert receiver.clock.logical_time == 0


def test_persistent_rpc_clock(tmp_path):
    path = tmp_path / "node.db"

    clock = LamportClock(
        store=SQLiteClockStore(
            path,
            initialize=True,
        )
    )

    rpc = RpcClock(clock)

    request = rpc.stamp_request({"term": 1})

    response = {
        "logical_time": 10,
        "correlation_id": request["correlation_id"],
    }

    assert rpc.receive_response(
        response,
        request,
    ) == 11

    recovered = LamportClock(
        store=SQLiteClockStore(path)
    )

    assert recovered.logical_time == 11
    assert recovered.tick() == 12


def test_handler_failure_does_not_stamp_response():
    rpc = RpcClock(LamportClock())

    request = {
        "logical_time": 5,
        "correlation_id": "rpc1",
    }

    def failing_handler(message):
        raise RuntimeError("Handler failed")

    with pytest.raises(RuntimeError):
        rpc.handle_request(
            request,
            failing_handler,
        )

    assert rpc.clock.logical_time == 6
