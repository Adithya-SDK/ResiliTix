"""Leader failure detector based on a monotonic clock."""

import random
import time


class FailureDetector:
    """Suspects the leader when no valid contact arrives before a deadline."""

    def __init__(self, min_timeout=0.6, max_timeout=1.0,
                 clock=time.monotonic, rng=None):
        if not 0 < min_timeout <= max_timeout:
            raise ValueError("need 0 < min_timeout <= max_timeout")
        self.min_timeout = min_timeout
        self.max_timeout = max_timeout
        self._clock = clock
        self._rng = rng or random.Random()
        self.reset()

    def reset(self):
        """Start a new randomized deadline."""
        self.timeout = self._rng.uniform(self.min_timeout, self.max_timeout)
        self.deadline = self._clock() + self.timeout

    def expired(self):
        return self._clock() >= self.deadline

    def leader_contact(self, leader_term, current_term):
        """Reset on contact from a current leader; ignore stale terms."""
        if leader_term < current_term:
            return False
        self.reset()
        return True
