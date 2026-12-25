
import json

import httpx
import pytest

from src.time_ordering import (
    EventRecorder,
    InMemoryEventSink,
    LamportClock,
    RpcClock,
    SkewedWallClock,
)
from src.fault_tolerance.transport import FaultRules, Transport


def make_node(node_id, sink=None):
    if sink is None:
        sink = InMemoryEventSink()

    clock = LamportClock()

    recorder = EventRecorder(
        node_id=node_id,
        clock=clock,
        wall_clock=SkewedWallClock(),
        sink=sink,
    )

    return RpcClock(clock, recorder), sink


def test_outgoing_request_is_recorded():
    rpc, sink = make_node("node1")

    request = rpc.stamp_request(
        {"term": 1},
        correlation_id="rpc-1",
    )

    event = sink.snapshot()[0]

    assert event.event_type == "rpc_request_sent"
    assert event.node_id == "node1"
    assert event.logical_time == request["logical_time"]
    assert event.correlation_id == "rpc-1"


def test_complete_rpc_trace():
    sink = InMemoryEventSink()

    sender, _ = make_node("node1", sink)
    receiver, _ = make_node("node2", sink)

    request = sender.stamp_request({"term": 1})

    receiver.receive_request(request)

    response = receiver.stamp_response(
        {"vote_granted": True},
        request,
    )

    sender.receive_response(response, request)

    events = sink.snapshot()

    assert [event.event_type for event in events] == [
        "rpc_request_sent",
        "rpc_request_received",
        "rpc_response_sent",
        "rpc_response_received",
    ]

    assert [event.logical_time for event in events] == [
        1, 2, 3, 4
    ]

    assert [event.node_id for event in events] == [
        "node1", "node2", "node2", "node1"
    ]

    assert {
        event.correlation_id for event in events
    } == {request["correlation_id"]}


def test_tracing_does_not_double_increment_clock():
    sender, _ = make_node("node1")
    receiver, _ = make_node("node2")

    request = sender.stamp_request({})

    response = receiver.handle_request(
        request,
        lambda message: {"success": True},
    )

    sender.receive_response(response, request)

    assert sender.clock.logical_time == 4
    assert receiver.clock.logical_time == 3


def test_recorder_must_share_rpc_clock():
    rpc, _ = make_node("node1")

    with pytest.raises(ValueError):
        RpcClock(LamportClock(), rpc.recorder)


def test_invalid_request_is_not_recorded():
    rpc, sink = make_node("node1")

    with pytest.raises(ValueError):
        rpc.receive_request({"term": 1})

    assert sink.snapshot() == []
    assert rpc.clock.logical_time == 0


def test_mismatched_response_is_not_recorded():
    rpc, sink = make_node("node1")

    request = rpc.stamp_request(
        {},
        correlation_id="rpc-1",
    )

    response = {
        "logical_time": 5,
        "correlation_id": "rpc-2",
    }

    with pytest.raises(ValueError):
        rpc.receive_response(response, request)

    assert len(sink.snapshot()) == 1
    assert rpc.clock.logical_time == 1


@pytest.mark.parametrize(
    "path",
    ["/internal/vote", "/internal/append"],
)
def test_rpc_trace_through_transport(path):
    sink = InMemoryEventSink()

    sender, _ = make_node("node1", sink)
    receiver, _ = make_node("node2", sink)

    def handler(http_request):
        request = json.loads(http_request.content)

        response = receiver.handle_request(
            request,
            lambda message: {"term": 1},
        )

        return httpx.Response(200, json=response)

    with httpx.Client(
        transport=httpx.MockTransport(handler)
    ) as client:

        transport = Transport(
            "node1",
            {"node2": "http://node2"},
            FaultRules(),
            client=client,
        )

        result = sender.send(
            transport,
            "node2",
            path,
            {"term": 1},
        )

    assert result.ok

    events = sink.snapshot()

    assert len(events) == 4

    assert [event.logical_time for event in events] == [
        1, 2, 3, 4
    ]

    assert len({
        event.correlation_id for event in events
    }) == 1


@pytest.mark.parametrize(
    "fault",
    ["blocked", "dropped", "timeout"],
)
def test_undelivered_rpc_records_only_send_attempt(fault):
    sink = InMemoryEventSink()

    sender, _ = make_node("node1", sink)
    receiver, _ = make_node("node2", sink)

    rules = FaultRules()

    if fault == "blocked":
        rules.block("node1", "node2")

    elif fault == "dropped":
        rules.drop("node1", "node2", 1.0)

    else:
        rules.delay("node1", "node2", 5.0)

    def handler(request):
        pytest.fail("Undelivered RPC reached receiver")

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

    events = sink.snapshot()

    assert len(events) == 1
    assert events[0].event_type == "rpc_request_sent"

    assert sender.clock.logical_time == 1
    assert receiver.clock.logical_time == 0


def test_rpc_without_recorder_still_works():
    clock = LamportClock()
    rpc = RpcClock(clock)

    request = rpc.stamp_request({"term": 1})

    assert request["logical_time"] == 1
    assert clock.logical_time == 1


def test_consensus_and_rpc_events_share_clock():
    rpc, sink = make_node("node1")

    election = rpc.recorder.record("election_started")

    request = rpc.stamp_request({"term": 1})

    assert election.logical_time == 1
    assert request["logical_time"] == 2

    assert [
        event.logical_time for event in sink.snapshot()
    ] == [1, 2]
