import httpx
import pytest

from src.fault_tolerance.transport import FaultRules, Transport


def make(handler=None):
    sent = []

    def default(request):
        sent.append(request.url.path)
        return httpx.Response(200, json={"term": 1})

    rules = FaultRules()
    client = httpx.Client(transport=httpx.MockTransport(handler or default))
    transport = Transport("node1", {"node3": "http://node3"}, rules,
                          client=client, sleep=lambda s: None)
    return rules, transport, sent


@pytest.mark.parametrize("path", ["/internal/vote", "/internal/append"])
def test_blocked_rpc_is_never_sent_until_healed(path):
    rules, transport, sent = make()
    rules.partition(["node1"], ["node3"])
    assert transport.send("node3", path, {}).status == "blocked"
    assert sent == []
    rules.heal()
    assert transport.send("node3", path, {}).ok


def test_block_is_directed():
    rules, transport, _ = make()
    rules.block("node3", "node1")
    assert transport.send("node3", "/internal/vote", {}).ok


@pytest.mark.parametrize("path", [
    "/internal/vote",
    "/internal/append",
])
def test_drop_and_long_delay(path):
    rules, transport, sent = make()

    rules.drop("node1", "node3", 1.0)
    assert transport.send("node3", path, {}).status == "dropped"
    assert sent == []

    rules.heal()

    rules.delay("node1", "node3", 5)
    assert transport.send("node3", path, {}).status == "timeout"
    assert sent == []

    rules.heal()

    assert transport.send("node3", path, {}).ok
    assert sent == [path]


def test_server_error_is_not_success():
    _, transport, _ = make(lambda request: httpx.Response(500))
    assert not transport.send("node3", "/x", {}).ok

def test_five_node_partition_and_healing():
    rules = FaultRules()

    group_a = ["node1", "node2", "node3"]
    group_b = ["node4", "node5"]
    nodes = group_a + group_b

    rules.partition(group_a, group_b)

    blocked_count = 0
    allowed_count = 0

    for src in nodes:
        for dst in nodes:
            if src == dst:
                continue

            blocked, _, _ = rules.lookup(src, dst)

            expected_blocked = (
                (src in group_a and dst in group_b)
                or
                (src in group_b and dst in group_a)
            )

            assert blocked == expected_blocked

            if blocked:
                blocked_count += 1
            else:
                allowed_count += 1

    assert blocked_count == 12
    assert allowed_count == 8

    rules.heal()

    for src in nodes:
        for dst in nodes:
            if src != dst:
                assert rules.lookup(src, dst) == (False, 0.0, 0.0)

@pytest.mark.parametrize("seconds", [
    -1,
    float("inf"),
    float("-inf"),
    float("nan"),
])
def test_invalid_delay_is_rejected(seconds):
    rules = FaultRules()

    with pytest.raises(ValueError):
        rules.delay("node1", "node3", seconds)

    assert rules.lookup("node1", "node3") == (False, 0.0, 0.0)


@pytest.mark.parametrize("seconds", [0, 0.1, 1.0])
def test_valid_delay_is_accepted(seconds):
    rules = FaultRules()

    rules.delay("node1", "node3", seconds)

    assert rules.lookup("node1", "node3") == (False, 0.0, seconds)