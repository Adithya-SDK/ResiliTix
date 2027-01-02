# Fault Tolerance Integration Guide

## Current implementation

The fault-tolerance module provides:

- Randomized monotonic election deadlines.
- Heartbeat and election scheduling.
- Directed RPC blocking, delay and omission.
- Bidirectional network partitions and healing.
- Validated fault-control REST endpoints.
- Five-node fault-control CLI.
- Runtime lifecycle management.
- Scheduler failure diagnostics.
- Reusable FaultSubsystem integration component.

## Integration with consensus

Consensus remains responsible for terms, votes,
leadership, log replication and commitment.

FaultSubsystem requires three callbacks:

- is_leader: report the current leadership state.
- start_election: initiate and distribute vote requests.
- send_heartbeats: perform AppendEntries RPCs.

All outgoing peer RPCs must use the subsystem's
Transport instance.

The consensus team must revalidate role and term
before acting on timeout decisions or RPC responses.

Do not hold the consensus state lock while waiting
for network responses.

## Leader contact

Connect incoming AppendEntries handling to
FaultSubsystem.leader_contact().

Stale-term requests must not reset election deadlines.

Agree on handling valid current-term leader contact
when log reconciliation fails.

Coordinate election deadline resets with consensus
state changes and granted votes.

## Application integration

Create one FaultSubsystem instance per node.

Use the subsystem lifespan handler for scheduler
startup and shutdown, or compose it with the
application's existing lifespan.

Mount the subsystem router only in the isolated
development environment.

Use subsystem diagnostics to expose:

- fault_state
- runtime_running
- runtime_error

Runtime health alone does not establish quorum
availability or booking readiness.

## Time ordering integration

Attach logical time and correlation IDs to vote
and AppendEntries requests and responses.

The time-ordering adapter owns event recording.

Election deadlines must continue to use monotonic
time rather than diagnostic wall-clock time.

## Network configuration

The current Compose configuration maps localhost
ports 8001-8005 to container port 8000.

The peer configuration uses internal port 9000.

The team must agree on a consistent internal port
or provide a separate internal RPC listener.

Do not expose administrative endpoints publicly.

## Local fault controls

After the integrated application is running:

    python -m scripts.faults status
    python -m scripts.faults partition
    python -m scripts.faults heal

The partition command separates nodes 1-3
from nodes 4-5.

Commands report individual node results.
Cluster-wide updates are sequential, not atomic.

## Acceptance checklist

- [ ] Merge compatible team implementations.
- [ ] Agree on internal RPC port.
- [ ] Connect election and heartbeat callbacks.
- [ ] Route peer RPCs through fault-aware transport.
- [ ] Connect valid leader contact to the detector.
- [ ] Integrate logical time and correlation IDs.
- [ ] Mount fault routes with appropriate restrictions.
- [ ] Enable and verify strong read barriers.
- [ ] Build and start five Docker nodes.
- [ ] Verify leader election.
- [ ] Demonstrate leader crash during writes.
- [ ] Demonstrate 3/2 partition and healing.
- [ ] Demonstrate clock skew.
- [ ] Demonstrate failed-node restart and catch-up.
- [ ] Demonstrate concurrent booking conflicts.
- [ ] Record actual demonstration evidence.

## Verified baseline

At the January 2 review:

- 203 tests passed.
- Zero test failures.
- One existing dependency deprecation warning.
- Docker Engine 29.9.2 was reachable.

The tests include component, simulated integration
and runtime reliability tests.

Live distributed correctness has not yet been
established.

## Known limitations

- Scheduler failures are reported, not automatically
  recovered.
- Fault rules affect outbound requests.
- Delayed requests reaching the configured timeout
  are not transmitted.
- Cluster-wide fault updates are not atomic.
- Consensus-level election races require coordinated
  handling.
- Concurrent subsystem shutdown and startup require
  further validation.
- Byzantine failures are outside the fault model.
