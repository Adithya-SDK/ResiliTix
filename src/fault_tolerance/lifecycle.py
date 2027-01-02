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
        self._stopping = 0
        self._last_error = None

    @property
    def running(self):
        with self._lock:
            return (
                self._thread is not None
                and self._thread.is_alive()
            )

    @property
    def last_error(self):
        with self._lock:
            return self._last_error

    def _run(self):
        try:
            self.runtime.run(self._stop_event, self.tick)
        except Exception as exc:
            with self._lock:
                self._last_error = (
                    f"{type(exc).__name__}: {exc}"
                )
            self._stop_event.set()

    def start(self):
        """Start one scheduler thread."""

        with self._lock:
            if self._stopping:
                return False

            if (
                self._thread is not None
                and self._thread.is_alive()
            ):
                return False

            self._stop_event.clear()
            self._last_error = None

            self._thread = threading.Thread(
                target=self._run,
                name="fault-runtime",
                daemon=True,
            )

            self._thread.start()
            return True

    def stop(self, timeout=2.0):
        """Request shutdown and wait without holding the lock."""

        if not math.isfinite(timeout) or timeout < 0:
            raise ValueError(
                "Timeout must be finite and non-negative"
            )

        with self._lock:
            thread = self._thread

            if thread is None:
                return True

            self._stop_event.set()

            if thread is threading.current_thread():
                return False

            self._stopping += 1

        try:
            thread.join(timeout)

            with self._lock:
                if thread.is_alive():
                    return False

                if self._thread is thread:
                    self._thread = None

                return True
        finally:
            with self._lock:
                self._stopping -= 1
