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


def test_drop_and_long_delay():
    rules, transport, sent = make()
    rules.drop("node1", "node3", 1.0)
    assert transport.send("node3", "/x", {}).status == "dropped"
    rules.heal()
    rules.delay("node1", "node3", 5)
    assert transport.send("node3", "/x", {}).status == "timeout"
    assert sent == []


def test_server_error_is_not_success():
    _, transport, _ = make(lambda request: httpx.Response(500))
    assert not transport.send("node3", "/x", {}).ok
