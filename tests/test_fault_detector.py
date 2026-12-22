import random

from src.fault_tolerance.detector import FailureDetector
from src.fault_tolerance.runtime import FaultRuntime


class FakeClock:
    now = 0.0

    def __call__(self):
        return self.now


def make(**kwargs):
    clock = FakeClock()
    return clock, FailureDetector(clock=clock, rng=random.Random(1), **kwargs)


def test_timeouts_stay_in_range():
    _, detector = make()
    for _ in range(100):
        detector.reset()
        assert 0.6 <= detector.timeout <= 1.0


def test_expires_exactly_at_deadline():
    clock, detector = make()
    clock.now = detector.deadline - 0.001
    assert not detector.expired()
    clock.now = detector.deadline
    assert detector.expired()


def test_stale_term_does_not_reset():
    _, detector = make()
    before = detector.deadline
    assert not detector.leader_contact(1, current_term=2)
    assert detector.deadline == before


def test_current_leader_contact_resets():
    clock, detector = make()
    clock.now = 0.5
    assert detector.leader_contact(2, current_term=2)
    assert detector.deadline >= 1.1


def test_runtime_heartbeats_elections_and_step_down():
    clock, detector = make()
    leader, calls = [False], []
    runtime = FaultRuntime(
        detector, lambda: leader[0], lambda: calls.append("hb"),
        lambda: calls.append("vote"), clock=clock)
    clock.now = 2
    runtime.step()
    leader[0] = True
    runtime.step()
    runtime.step()
    clock.now = 3
    runtime.step()
    leader[0] = False
    runtime.step()
    runtime.step()
    assert calls == ["vote", "hb", "hb"]
