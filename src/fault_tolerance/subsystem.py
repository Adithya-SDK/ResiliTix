"""Assemble fault-tolerance components for application integration."""

from contextlib import asynccontextmanager

import httpx

from src.fault_tolerance.api import create_fault_router
from src.fault_tolerance.controller import FaultController
from src.fault_tolerance.detector import FailureDetector
from src.fault_tolerance.lifecycle import RuntimeLifecycle
from src.fault_tolerance.runtime import FaultRuntime
from src.fault_tolerance.transport import FaultRules, Transport


class FaultSubsystem:
    def __init__(
        self,
        node_id,
        peers,
        is_leader,
        send_heartbeats,
        start_election,
        *,
        heartbeat_interval=0.15,
        min_timeout=0.6,
        max_timeout=1.0,
        rpc_timeout=0.3,
        client=None,
    ):
        self.rules = FaultRules()
        self.controller = FaultController(self.rules)

        self.detector = FailureDetector(
            min_timeout=min_timeout,
            max_timeout=max_timeout,
        )

        self.runtime = FaultRuntime(
            detector=self.detector,
            is_leader=is_leader,
            send_heartbeats=send_heartbeats,
            start_election=start_election,
            heartbeat_interval=heartbeat_interval,
        )

        self.lifecycle = RuntimeLifecycle(self.runtime)

        self._owns_client = client is None
        self._client = (
            httpx.Client(trust_env=False)
            if client is None else client
        )

        self.transport = Transport(
            node_id,
            peers,
            self.rules,
            timeout=rpc_timeout,
            client=self._client,
        )

        self.router = create_fault_router(self.controller)
        self._closed = False

    def start(self):
        if self._closed:
            raise RuntimeError("Fault subsystem is closed")

        return self.lifecycle.start()

    def stop(self, timeout=2.0):
        return self.lifecycle.stop(timeout)

    def close(self):
        if not self.stop():
            raise RuntimeError("Fault runtime failed to stop")

        if not self._closed:
            if self._owns_client:
                self._client.close()

            self._closed = True

    def leader_contact(self, leader_term, current_term):
        return self.detector.leader_contact(
            leader_term, current_term
        )

    def diagnostics(self):
        return {
            "fault_state": self.rules.snapshot(),
            "runtime_running": self.lifecycle.running,
            "runtime_error": self.lifecycle.last_error,
        }

    @asynccontextmanager
    async def lifespan(self, app):
        if not self.start():
            raise RuntimeError("Fault runtime already running")

        try:
            yield
        finally:
            self.close()
