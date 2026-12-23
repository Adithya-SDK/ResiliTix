# Fault model (fault tolerance role)

| Fault | How we inject it | Expected behaviour | Demo |
|---|---|---|---|
| Crash | stop a container | majority elects a new leader | leader crash during writes |
| Omission | drop rule | RPC reports failure; caller may retry | partition / drop |
| Partition | block both directions | only the majority side (3) can commit | 3/2 partition and heal |
| Delay | delay rule | timeout; outcome treated as unknown | partition / drop |
| Clock skew | wall-clock offset | election timing unaffected (monotonic clock) | clock skew |
| Recovery | restart container, keep volume | node reloads state and catches up | restart/catch-up |

Byzantine (lying or malicious) nodes are NOT handled.

## Interfaces (proposed, needs team agreement)
- One owner of election scheduling: `FaultRuntime` (fault tolerance).
- Consensus decides terms, votes and log; it is passed in as callbacks.
- Call `leader_contact(term, current_term)` for every accepted append.
- All peer RPCs (vote and append) go through `Transport.send`.

## Failure detector limitations
- A timeout means a leader is *suspected*, not proven dead.
- A slow network or a paused process can cause false positives.
- Safety must come from terms, majority voting and the log, never from timeouts.
- Randomized timeouts make split votes less likely, not impossible.

## Simulation limitations
- Rules act on outbound requests only; replies are not filtered separately.
- A delay that reaches the timeout is never sent. A real late request could still arrive.
