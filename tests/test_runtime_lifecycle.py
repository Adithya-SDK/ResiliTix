import threading

import pytest

from src.fault_tolerance.lifecycle import RuntimeLifecycle


class FakeRuntime:
    def __init__(self):
        self.started = threading.Event()
        self.calls = 0

    def run(self, stop_event, tick):
        self.calls += 1
        self.started.set()
        stop_event.wait()


@pytest.fixture
def lifecycle():
    runtime = FakeRuntime()
    manager = RuntimeLifecycle(runtime)

    yield runtime, manager

    assert manager.stop()


def test_initially_not_running(lifecycle):
    _, manager = lifecycle
    assert not manager.running


def test_start_runtime(lifecycle):
    runtime, manager = lifecycle

    assert manager.start()
    assert runtime.started.wait(1)
    assert manager.running


def test_prevent_duplicate_start(lifecycle):
    runtime, manager = lifecycle

    assert manager.start()
    assert runtime.started.wait(1)

    assert not manager.start()
    assert runtime.calls == 1


def test_stop_runtime(lifecycle):
    runtime, manager = lifecycle

    assert manager.start()
    assert runtime.started.wait(1)

    assert manager.stop()
    assert not manager.running


def test_stop_before_start(lifecycle):
    _, manager = lifecycle

    assert manager.stop()
    assert not manager.running


def test_repeated_stop(lifecycle):
    runtime, manager = lifecycle

    assert manager.start()
    assert runtime.started.wait(1)

    assert manager.stop()
    assert manager.stop()


def test_restart_runtime(lifecycle):
    runtime, manager = lifecycle

    assert manager.start()
    assert runtime.started.wait(1)
    assert manager.stop()

    runtime.started.clear()

    assert manager.start()
    assert runtime.started.wait(1)
    assert runtime.calls == 2


def test_shutdown_timeout():
    started = threading.Event()
    release = threading.Event()

    class SlowRuntime:
        def run(self, stop_event, tick):
            started.set()
            release.wait()

    manager = RuntimeLifecycle(SlowRuntime())

    try:
        assert manager.start()
        assert started.wait(1)

        assert not manager.stop(timeout=0)
        assert manager.running
        assert not manager.start()

    finally:
        release.set()
        assert manager.stop()


@pytest.mark.parametrize("tick", [
    0, -1, float("inf"), float("nan")
])
def test_invalid_tick(tick):
    with pytest.raises(ValueError):
        RuntimeLifecycle(FakeRuntime(), tick=tick)


@pytest.mark.parametrize("timeout", [
    -1, float("inf"), float("nan")
])
def test_invalid_shutdown_timeout(lifecycle, timeout):
    _, manager = lifecycle

    with pytest.raises(ValueError):
        manager.stop(timeout)
