import threading

import pytest

from src.fault_tolerance.detector import FailureDetector
from src.fault_tolerance.runtime import FaultRuntime
from src.fault_tolerance.lifecycle import RuntimeLifecycle
from src.fault_tolerance.subsystem import FaultSubsystem


@pytest.mark.parametrize("minimum,maximum", [
    (0.6, float("inf")),
    (float("inf"), float("inf")),
    (float("nan"), 1.0),
    (0.6, float("nan")),
    (0, 1.0),
    (-1, 1.0),
    (1.0, 0.6),
])
def test_invalid_election_timeouts(minimum, maximum):
    with pytest.raises(ValueError):
        FailureDetector(minimum, maximum)


def test_consume_timeout():
    now = [0.0]

    detector = FailureDetector(
        min_timeout=1,
        max_timeout=1,
        clock=lambda: now[0],
    )

    assert not detector.consume_timeout()

    now[0] = 1.0

    assert detector.consume_timeout()
    assert detector.deadline == 2.0
    assert not detector.consume_timeout()


def test_concurrent_timeout_consumption():
    now = [0.0]

    detector = FailureDetector(
        min_timeout=1,
        max_timeout=1,
        clock=lambda: now[0],
    )

    now[0] = 1.0

    barrier = threading.Barrier(3)
    results = []

    def consume():
        barrier.wait(timeout=2)
        results.append(detector.consume_timeout())

    threads = [
        threading.Thread(target=consume)
        for _ in range(2)
    ]

    for thread in threads:
        thread.start()

    barrier.wait(timeout=2)

    for thread in threads:
        thread.join(2)
        assert not thread.is_alive()

    assert sorted(results) == [False, True]


def test_runtime_resets_timers_on_start():
    now = [0.0]

    detector = FailureDetector(
        min_timeout=1,
        max_timeout=1,
        clock=lambda: now[0],
    )

    runtime = FaultRuntime(
        detector,
        lambda: False,
        lambda: None,
        lambda: None,
        clock=lambda: now[0],
    )

    runtime._next_heartbeat = 10
    now[0] = 5

    stop_event = threading.Event()
    stop_event.set()

    runtime.run(stop_event)

    assert runtime._next_heartbeat is None
    assert detector.deadline == 6


def test_worker_exception_captured():
    class BrokenRuntime:
        def run(self, stop_event, tick):
            raise RuntimeError("scheduler failed")

    manager = RuntimeLifecycle(BrokenRuntime())

    assert manager.start()
    assert manager.stop()

    assert not manager.running
    assert manager.last_error == (
        "RuntimeError: scheduler failed"
    )


def test_error_cleared_on_restart():
    class RecoveringRuntime:
        calls = 0

        def run(self, stop_event, tick):
            self.calls += 1

            if self.calls == 1:
                raise RuntimeError("first run failed")

            stop_event.wait()

    manager = RuntimeLifecycle(RecoveringRuntime())

    assert manager.start()
    assert manager.stop()
    assert manager.last_error is not None

    try:
        assert manager.start()
        assert manager.last_error is None
    finally:
        assert manager.stop()


def test_shutdown_allows_worker_diagnostics():
    started = threading.Event()
    checked = threading.Event()

    class DiagnosticRuntime:
        def run(self, stop_event, tick):
            started.set()
            stop_event.wait()

            assert manager.running
            checked.set()

    manager = RuntimeLifecycle(DiagnosticRuntime())

    try:
        assert manager.start()
        assert started.wait(1)
        assert manager.stop(timeout=2)
        assert checked.is_set()
    finally:
        assert manager.stop()


def test_worker_can_request_own_shutdown():
    completed = threading.Event()
    results = []

    class SelfStoppingRuntime:
        def run(self, stop_event, tick):
            results.append(manager.stop())
            results.append(stop_event.is_set())
            completed.set()

    manager = RuntimeLifecycle(SelfStoppingRuntime())

    try:
        assert manager.start()
        assert completed.wait(1)
        assert results == [False, True]
    finally:
        assert manager.stop()


def test_subsystem_reports_runtime_error():
    failed = threading.Event()

    def fail():
        failed.set()
        raise RuntimeError("heartbeat failed")

    subsystem = FaultSubsystem(
        node_id="node1",
        peers={},
        is_leader=lambda: True,
        send_heartbeats=fail,
        start_election=lambda: None,
    )

    try:
        assert subsystem.start()
        assert failed.wait(2)
        assert subsystem.stop()

        diagnostics = subsystem.diagnostics()

        assert not diagnostics["runtime_running"]
        assert diagnostics["runtime_error"] == (
            "RuntimeError: heartbeat failed"
        )
    finally:
        subsystem.close()
