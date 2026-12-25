
# Time and Ordering Integration Guide

## 1. Purpose

The time-ordering module provides logical clocks, diagnostic
wall clocks, persistent clock state, RPC metadata propagation
and structured event tracing for ResiliTix.

Lamport clocks establish causal ordering. Raft log indexes
determine the application order of committed booking commands.

## 2. Implemented Components

- LamportClock: thread-safe logical clock.
- SkewedWallClock: configurable diagnostic wall clock.
- SQLiteClockStore: durable logical clock persistence.
- RpcClock: request and response clock propagation.
- EventRecord: serializable structured event metadata.
- EventRecorder: common event recording interface.
- InMemoryEventSink: thread-safe in-memory event collection.
- ConsensusTracer: election, vote, append and commit tracing.
- BookingTracer: booking request, commit and application tracing.

## 3. Node Initialization

Each node should have one shared LamportClock instance.

The clock should use its own node's persistent database.

SQLiteClockStore initialization must only be performed for
a known new clock state. Existing nodes must reopen their
durable clock state without resetting the counter.

The RPC adapter and event recorder must share the same
LamportClock instance.

The wall clock must not control election or heartbeat deadlines.

## 4. Fault Tolerance Integration

Owner: Sadila

- Stamp outgoing peer requests using RpcClock.
- Process incoming logical timestamps on actual delivery.
- Stamp responses with the original correlation ID.
- Process successful received responses.
- Do not generate receive events for undelivered messages.
- Use monotonic time for scheduling and timeout calculations.
- Avoid advancing the logical clock twice for one RPC event.

## 5. Consensus Integration

Owner: Senitha

Use ConsensusTracer around the relevant Raft operations:

- start_election
- request_vote
- receive_vote_response
- append_entries
- acknowledge_replication

Record election, vote, append, commit and role-change events.

Preserve RPC correlation IDs where available.

Use the agreed node state lock for consensus mutations.
Do not hold the state lock while waiting for network responses.

The tracing adapter must not change Raft decision rules.

## 6. Replication and Booking Integration

Owner: Adithya

Use BookingTracer to record:

- Booking requests.
- Cancellation requests.
- Committed booking and cancellation commands.
- Applied booking and cancellation commands.
- Successful and rejected results.
- Request ID conflicts.

Relevant methods:

- record_request
- save_commit
- apply_next_entry
- apply_committed

Use request IDs to identify client operations.

Use log indexes and terms to compare committed and applied
operations across nodes.

All relevant storage operations must use the agreed tracing
path to avoid missing events.

Record storage-related events after database transactions
return successfully.

A successful cached response does not necessarily represent
a new seat allocation.

## 7. Event Metadata

Each event contains:

- event_type
- node_id
- logical_time
- wall_time
- event_sequence
- skew_offset_seconds
- monotonic_elapsed_seconds
- correlation_id
- request_id
- log_index
- term

The final three fields are optional and may be null for
events unrelated to booking operations.

## 8. Ordering Rules

- Logical time must increase for local events.
- Receiving a remote timestamp advances the local clock
  using the Lamport receive rule.
- Durable logical time must not reset after restart.
- Committed booking commands must be applied in log order.
- Diagnostic wall-clock skew must not change Raft decisions.
- Request IDs and correlation IDs serve different purposes.

## 9. Verification

The time-ordering branch passed 280 automated tests after
the booking tracing implementation.

The booking adapter was tested against real temporary
SQLite databases.

The tests cover booking and cancellation ordering,
duplicate requests, rejected bookings, request ID conflicts,
uncommitted commands and repeated application.

## 10. Current Limitations

- Live five-node integration is pending.
- Teammate approval of integration interfaces is pending.
- The current event sink stores events in memory.
- Event sequence numbers restart with the recorder.
- A crash between a storage commit and trace emission
  may leave a missing event.
- Trace failure handling requires a shared policy.
- All storage and consensus paths must be coordinated
  to prevent missing or duplicate trace events.

## 11. Next Steps

- Review integration interfaces with all module owners.
- Connect the adapters to the live node runtime.
- Agree on synchronization and trace failure handling.
- Implement persistent trace collection.
- Verify causal ordering across multiple nodes.
- Run the required distributed system scenarios.
