import json

from src.fault_tolerance.transport import FaultRules


def test_empty_fault_snapshot():
    rules = FaultRules()

    assert rules.snapshot() == {
        "blocked": [],
        "drop": [],
        "delay": [],
    }


def test_snapshot_reports_active_rules():
    rules = FaultRules()

    rules.block("node1", "node2")
    rules.drop("node2", "node3", 0.5)
    rules.delay("node3", "node4", 0.2)

    snapshot = rules.snapshot()

    assert snapshot["blocked"] == [
        {"src": "node1", "dst": "node2"}
    ]
    assert snapshot["drop"] == [
        {"src": "node2", "dst": "node3", "probability": 0.5}
    ]
    assert snapshot["delay"] == [
        {"src": "node3", "dst": "node4", "seconds": 0.2}
    ]

    assert json.loads(json.dumps(snapshot)) == snapshot


def test_partition_snapshot_and_heal():
    rules = FaultRules()

    rules.partition(
        ["node1", "node2", "node3"],
        ["node4", "node5"],
    )
    rules.drop("node1", "node2", 0.5)
    rules.delay("node2", "node3", 0.2)

    assert len(rules.snapshot()["blocked"]) == 12

    rules.heal()

    assert rules.snapshot() == {
        "blocked": [],
        "drop": [],
        "delay": [],
    }


def test_snapshot_cannot_modify_internal_rules():
    rules = FaultRules()
    rules.block("node1", "node2")

    snapshot = rules.snapshot()
    snapshot["blocked"].clear()

    assert rules.lookup("node1", "node2")[0]
