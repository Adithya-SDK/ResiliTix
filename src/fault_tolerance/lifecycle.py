"""Manage the background fault-runtime scheduler."""

import math
import threading


class RuntimeLifecycle:
    def __init__(self, runtime, tick=0.01):
        if not math.isfinite(tick) or tick <= 0:
            raise ValueError("Tick must be finite and positive")

        self.runtime = runtime
        self.tick = tick
        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._thread = None

    @property
    def running(self):
        with self._lock:
            return (
                self._thread is not None
                and self._thread.is_alive()
            )

    def start(self):
        """Start one scheduler thread."""

        with self._lock:
            if (
                self._thread is not None
                and self._thread.is_alive()
            ):
                return False

            self._stop_event.clear()

            self._thread = threading.Thread(
                target=self.runtime.run,
                args=(self._stop_event, self.tick),
                name="fault-runtime",
                daemon=True,
            )

            self._thread.start()
            return True

    def stop(self, timeout=2.0):
        """Request shutdown and wait for the scheduler."""

        if not math.isfinite(timeout) or timeout < 0:
            raise ValueError(
                "Timeout must be finite and non-negative"
            )

        with self._lock:
            if self._thread is None:
                return True

            self._stop_event.set()
            self._thread.join(timeout)

            if self._thread.is_alive():
                return False

            self._thread = None
            return True
