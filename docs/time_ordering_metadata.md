
# Event and RPC Metadata Design

## Purpose

Define the metadata required for logical event ordering,
distributed event tracing and clock-skew diagnostics
in ResiliTix.

## Proposed Event Metadata

| Field | Description |
|---|---|
| node_id | Unique identifier of the originating node |
| logical_time | Lamport logical timestamp |
| event_sequence | Process-local event sequence number |
| wall_utc | Diagnostic wall-clock timestamp in UTC |
| skew_offset_seconds | Configured wall-clock offset |
| correlation_id | Identifier linking related RPC events |

## RPC Metadata

All peer RPC requests and responses must support:

- logical_time
- correlation_id

The proposed shared contract includes these fields in:

- Vote requests
- Vote responses
- Append requests
- Append responses

## Sending Messages

Before sending a peer message, increment the local Lamport
clock and attach the resulting logical timestamp.

Include a correlation ID to associate related send and
receive events.

## Receiving Messages

When receiving a valid peer message, update the local
Lamport clock using:

max(local_time, remote_time) + 1

Record the updated logical timestamp for event tracing.

## Clock Skew

Wall-clock timestamps may include a configurable skew
offset for diagnostic experiments.

Clock skew must not affect:

- Lamport clock calculations
- Monotonic election deadlines
- Heartbeat scheduling
- Consensus log ordering
- Booking decisions

## Integration Responsibilities

The time and ordering module provides clock operations
and diagnostic event metadata.

RPC transport and consensus integration require coordination
with the respective module owners.

## Acceptance Criteria

- All proposed peer RPC messages support logical_time.
- Correlation IDs support send and receive pairing.
- Event metadata identifies the originating node.
- Wall-clock skew remains diagnostic only.
- Logical timestamps are not used to resolve booking conflicts.

## Review Status

The proposed RPC metadata has been reviewed against
the shared integration contract.

Exact event field names, final group agreement and
runtime integration remain pending.
