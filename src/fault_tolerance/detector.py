"""Leader failure detector based on a monotonic clock."""

import math
import random
import threading
import time


class FailureDetector:
    """Suspects the leader when no valid contact arrives before a deadline."""

    def __init__(self, min_timeout=0.6, max_timeout=1.0,
                 clock=time.monotonic, rng=None):

        if (
            not math.isfinite(min_timeout)
            or not math.isfinite(max_timeout)
            or not 0 < min_timeout <= max_timeout
        ):
            raise ValueError(
                "Election timeouts must be finite and positive"
            )

        self.min_timeout = min_timeout
        self.max_timeout = max_timeout
        self._clock = clock
        self._rng = rng or random.Random()
        self._lock = threading.RLock()
        self.reset()

    def reset(self):
        """Start a new randomized deadline."""
        with self._lock:
            self.timeout = self._rng.uniform(
                self.min_timeout, self.max_timeout
            )
            self.deadline = self._clock() + self.timeout

    def expired(self):
        with self._lock:
            return self._clock() >= self.deadline

    def consume_timeout(self):
        """Atomically check expiration and reset the deadline."""
        with self._lock:
            if not self.expired():
                return False

            self.reset()
            return True

    def leader_contact(self, leader_term, current_term):
        """Reset on valid leader contact; ignore stale terms."""
        with self._lock:
            if leader_term < current_term:
                return False

            self.reset()
            return True
