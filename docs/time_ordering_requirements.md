
# Time and Ordering Requirements

## Purpose

The time and ordering module provides logical event ordering
and diagnostic timestamps for the five distributed nodes
of ResiliTix.

## Physical Clock

The physical clock represents actual wall-clock time.
Physical clocks on different nodes may differ because of
clock skew or clock adjustments.

Wall-clock timestamps are used for diagnostics and event
tracing, not for determining booking order.

## Lamport Logical Clock

Each node maintains its own Lamport logical clock.

The clock must support:

- tick(): Increment logical time for local and send events.
- receive(remote): Update logical time using
  max(local, remote) + 1.
- Thread-safe clock updates.
- Non-decreasing logical time within a running process.

## Causal Ordering

Lamport timestamps preserve the happened-before relationship
between causally related events.

A smaller logical timestamp does not necessarily prove that
two events are causally related.

Node IDs may be used as tie-breakers for trace display only.

## Monotonic Clock

Monotonic time must be used for elapsed-time measurements,
heartbeat scheduling and election deadlines.

Simulated wall-clock skew must not affect these deadlines.

## Consensus Log Ordering

The consensus log determines the agreed order of booking
commands across distributed nodes.

Lamport clocks alone do not prevent duplicate bookings,
resolve booking conflicts or guarantee consensus.

## Acceptance Criteria

- Physical and logical clocks have separate responsibilities.
- Logical time preserves causal ordering.
- Clock skew affects diagnostic wall time only.
- Booking decisions follow the committed consensus log.
- Lamport clocks are not treated as a conflict-prevention
  mechanism.

## Review Status

Based on the proposed shared integration contract.
Final group agreement and implementation verification
are pending.
