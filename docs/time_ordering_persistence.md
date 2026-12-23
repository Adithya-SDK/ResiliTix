# Logical Clock Persistence Requirements

## 1. Purpose

The Lamport logical clock must preserve its ordering semantics
when a ResiliTix node stops and restarts.

The current implementation maintains the logical counter in
process memory. Restarting a node may therefore reset its
logical timestamp.

## 2. Proposed Persistence Strategy

Use a durable, monotonically increasing logical counter
instead of resetting the counter after every restart.

Each node must maintain its own persistent logical clock state.

The preferred storage mechanism is the node's existing
SQLite database, subject to coordination with the replication
and storage owner.

## 3. Clock Update Rules

- Local event: increment the current logical counter by one.
- Send event: increment the counter before sending the message.
- Receive event: set the counter to max(local, remote) + 1.
- Persist the updated counter before exposing the corresponding
  timestamp to an external event.
- Reading the current counter must not increment it.

## 4. Restart Behaviour

When a node restarts:

1. Load the last durable logical counter.
2. Initialize the Lamport clock using that counter.
3. Continue incrementing from the recovered value.
4. Do not reset an existing durable counter to zero.
5. Initialize a new node at zero only when no previous state
   exists and initialization is valid.

Unused timestamps caused by a crash are acceptable.
Reusing an externally exposed timestamp is not acceptable.

## 5. Concurrency and Failure Handling

Clock updates must be protected by a consistent lock.

The logical counter must not move backwards during concurrent
local, send or receive events.

If persistence fails, the clock operation must report the
failure instead of returning an unconfirmed timestamp.

Invalid or corrupted persistent state must not silently reset
the logical counter.

Storage operations must follow an agreed lock acquisition order
to avoid deadlocks with consensus and replication operations.

## 6. Separation of Time Responsibilities

Logical time represents causal event ordering.

Diagnostic wall time may be adjusted to simulate clock skew.

Monotonic time controls election deadlines and timeout behaviour.

Consensus log indexes determine the authoritative ordering of
booking commands.

Clock persistence does not replace consensus or replication
durability guarantees.

## 7. Verification Requirements

- A restarted clock recovers its last durable counter.
- The first event after restart has a greater timestamp.
- Remote timestamps follow the Lamport receive rule.
- Concurrent updates produce unique local timestamps.
- Invalid persistent state is rejected.
- Storage failures do not expose unconfirmed timestamps.
- Separate nodes maintain independent persistent counters.
- Wall-clock skew does not affect logical clock persistence.

## 8. Integration Dependencies

The storage interface must be coordinated with Adithya.

Consensus event integration must be coordinated with Senitha.

RPC delivery and clock propagation must be coordinated with
Sadila.

Shared storage and consensus files must not be modified
independently without the agreed review process.

## 9. Current Status

This document defines proposed persistence requirements.

Durable clock implementation, storage integration and restart
verification are pending.

The shared storage interface and integration decisions require
team confirmation.
