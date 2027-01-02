"""Schedules heartbeats and elections. Consensus owns all Raft state."""

import time


class FaultRuntime:
    def __init__(self, detector, is_leader, send_heartbeats, start_election,
                 heartbeat_interval=0.15, clock=time.monotonic):
        if not 0 < heartbeat_interval < detector.min_timeout:
            raise ValueError("heartbeat must be shorter than election timeout")
        self.detector = detector
        self._is_leader = is_leader
        self._send_heartbeats = send_heartbeats
        self._start_election = start_election
        self.heartbeat_interval = heartbeat_interval
        self._clock = clock
        self._next_heartbeat = None  # None means we were not leader

    def step(self):
        """Run one scheduling pass."""
        if self._is_leader():
            now = self._clock()
            if self._next_heartbeat is None or now >= self._next_heartbeat:
                self._next_heartbeat = now + self.heartbeat_interval
                self._send_heartbeats()
            return

        if self._next_heartbeat is not None:  # just stepped down
            self._next_heartbeat = None
            self.detector.reset()
        elif self.detector.consume_timeout():
            self._start_election()

    def run(self, stop_event, tick=0.01):
        """Loop until stop_event (a threading.Event) is set."""
        self._next_heartbeat = None
        self.detector.reset()

        while not stop_event.wait(tick):
            self.step()
