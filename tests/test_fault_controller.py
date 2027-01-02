import pytest

from src.fault_tolerance.controller import FaultController
from src.fault_tolerance.transport import FaultRules


@pytest.fixture
def controller():
    return FaultController(FaultRules())


def test_valid_block(controller):
    controller.block("node1", "node2")

    assert controller.rules.lookup("node1", "node2")[0]
    assert not controller.rules.lookup("node2", "node1")[0]


@pytest.mark.parametrize("src,dst", [
    ("node6", "node2"),
    ("node1", "node6"),
    ("node1", "node1"),
])
def test_invalid_block(controller, src, dst):
    with pytest.raises(ValueError):
        controller.block(src, dst)

    assert controller.status()["blocked"] == []


def test_valid_partition(controller):
    controller.partition(
        ["node1", "node2", "node3"],
        ["node4", "node5"],
    )

    assert len(controller.status()["blocked"]) == 12


@pytest.mark.parametrize("a,b", [
    ([], ["node1"]),
    (["node1"], ["node1", "node2"]),
    (["node1"], ["node6"]),
    (["node1", "node1"], ["node2"]),
    (["node1"], ["node2"]),
])
def test_invalid_partition(controller, a, b):
    with pytest.raises(ValueError):
        controller.partition(a, b)

    assert controller.status()["blocked"] == []


@pytest.mark.parametrize("value", [
    -0.1, 1.1, float("nan"), float("inf"), "0.5", True
])
def test_invalid_drop(controller, value):
    with pytest.raises(ValueError):
        controller.drop("node1", "node2", value)

    assert controller.status()["drop"] == []


@pytest.mark.parametrize("value", [
    -1, float("nan"), float("inf"), "1", True
])
def test_invalid_delay(controller, value):
    with pytest.raises(ValueError):
        controller.delay("node1", "node2", value)

    assert controller.status()["delay"] == []


def test_valid_drop_and_delay(controller):
    controller.drop("node1", "node2", 0.5)
    controller.delay("node1", "node2", 0.2)

    assert controller.rules.lookup(
        "node1", "node2"
    ) == (False, 0.5, 0.2)


def test_heal(controller):
    controller.block("node1", "node2")
    controller.drop("node2", "node3", 0.5)
    controller.delay("node3", "node4", 0.2)

    controller.heal()

    assert controller.status() == {
        "blocked": [],
        "drop": [],
        "delay": [],
    }
