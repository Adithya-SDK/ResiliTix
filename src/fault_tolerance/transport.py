"""Outbound peer RPC with injectable block, drop and delay rules."""

import math
import random
import threading
import time
from dataclasses import dataclass

import httpx


@dataclass(frozen=True)
class RpcResult:
    status: str  # "ok", "blocked", "dropped", "timeout" or "error"
    data: dict | None = None

    @property
    def ok(self):
        return self.status == "ok"


class FaultRules:
    """Directed rules keyed by (source, destination)."""

    def __init__(self):
        self._lock = threading.Lock()
        self._blocked = set()
        self._drop = {}
        self._delay = {}

    def block(self, src, dst):
        with self._lock:
            self._blocked.add((src, dst))

    def partition(self, group_a, group_b):
        with self._lock:
            for a in group_a:
                for b in group_b:
                    self._blocked.add((a, b))
                    self._blocked.add((b, a))

    def drop(self, src, dst, probability):
        if not 0 <= probability <= 1:
            raise ValueError("probability must be between 0 and 1")
        with self._lock:
            self._drop[src, dst] = probability

    def delay(self, src, dst, seconds):
        if not math.isfinite(seconds) or seconds < 0:
            raise ValueError("delay must be finite and non-negative")

        with self._lock:
            self._delay[src, dst] = seconds

    def heal(self):
        with self._lock:
            self._blocked.clear()
            self._drop.clear()
            self._delay.clear()

    def snapshot(self):
        """Return a JSON-compatible snapshot of active fault rules."""
        with self._lock:
            return {
                "blocked": [
                    {"src": src, "dst": dst}
                    for src, dst in sorted(self._blocked)
                ],
                "drop": [
                    {"src": src, "dst": dst, "probability": value}
                    for (src, dst), value in sorted(self._drop.items())
                ],
                "delay": [
                    {"src": src, "dst": dst, "seconds": value}
                    for (src, dst), value in sorted(self._delay.items())
                ],
            }

    def lookup(self, src, dst):
        with self._lock:
            key = (src, dst)
            return (key in self._blocked, self._drop.get(key, 0.0),
                    self._delay.get(key, 0.0))


class Transport:
    def __init__(self, node_id, peers, rules, timeout=0.3, client=None,
                 sleep=time.sleep, rng=None):
        self.node_id = node_id
        self.peers = peers  # {"node2": "http://node2:8000", ...}
        self.rules = rules
        self.timeout = timeout
        self._client = client or httpx.Client()
        self._sleep = sleep
        self._rng = rng or random.Random()

    def send(self, peer, path, payload):
        """POST to a peer. Do not hold the consensus lock while calling."""
        blocked, drop, delay = self.rules.lookup(self.node_id, peer)
        if blocked:
            return RpcResult("blocked")
        if self._rng.random() < drop:
            return RpcResult("dropped")
        if delay >= self.timeout:
            self._sleep(self.timeout)
            return RpcResult("timeout")
        if delay:
            self._sleep(delay)
        try:
            response = self._client.post(
                self.peers[peer] + path, json=payload,
                timeout=self.timeout - delay)
            response.raise_for_status()
            data = response.json()
        except httpx.TimeoutException:
            return RpcResult("timeout")
        except (httpx.HTTPError, ValueError):
            return RpcResult("error")
        if not isinstance(data, dict):
            return RpcResult("error")
        return RpcResult("ok", data)
