/-
  The shared reconnect and replay policy.

  Both clients above a transport ask the same questions when an established
  connection is lost: whether the loss is retried at all, which attempt comes
  next, how long its wait may take, whether a pending publish still fits the
  offline writer, and in what order a replacement connection replays retained
  state.  This module answers them as total functions over the configuration and
  the counts an adapter reports, so the WebSocket and LeanIn clients decide
  those cases the way the TCP client does without each carrying its own copy.

  Nothing here opens a socket, reads a clock, samples a random source or
  performs `IO`.  The adapter supplies the facts — whether the session was
  draining, whether its carrier established verified TLS, the sampled jitter,
  the pending byte count, and whether there is pending publish data or a queued
  flush to replay — and keeps the runtime work: dialling, timers, writes,
  carrier error mapping and settlement.

  The policy is the TCP client's, not a new one.  `allowReconnect` defaults true,
  so an established loss is retried; `retryOnFailedConnect` defaults false, so
  an ordinary failed start returns to the caller; `maxReconnect` is Go's 60,
  with a negative value unlimited and `0` an empty budget; the pending publish
  threshold is Go's pre-append one, so a command is refused when the pending
  count is already at or above it and an admitted command is appended whole; and
  a replacement connection replays retained subscriptions before buffered
  publishes, then re-arms the flushes the caller queued while offline.
-/
namespace Nats
namespace Client
namespace Recovery

/-- The configuration a reconnect policy reads.

An adapter keeps these values, or embeds this structure, and passes the facts
of the moment alongside them; the policy itself is pure.

`reconnectBufferBytes` is a serialized wire-byte threshold, not a count of
commands.  `reconnectJitterTlsMs` bounds a sampled jitter on a verified TLS
carrier, where a handshake may legitimately take longer, and
`reconnectJitterMs` bounds it on a plaintext one. -/
structure Config where
  /-- Whether an established-session loss is retried.  Default true. -/
  allowReconnect : Bool := true
  /-- Whether a retry-eligible initial connection failure is retried instead
  of returned.  Default false: an ordinary `start` reports the failure. -/
  retryOnFailedConnect : Bool := false
  /-- The retry budget for one outage.  Negative means unlimited; `0` makes no
  attempt; the default is Go's 60. -/
  maxReconnect : Int := 60
  /-- The fixed wait before each retry, in milliseconds. -/
  reconnectWaitMs : Nat := 2000
  /-- The plaintext jitter bound, in milliseconds; a sample below it is added
  to the fixed wait. -/
  reconnectJitterMs : Nat := 100
  /-- The TLS jitter bound, in milliseconds. -/
  reconnectJitterTlsMs : Nat := 1000
  /-- The reconnect publish threshold in serialized wire bytes.  A command is
  refused when the pending count is already at or above it, and an admitted
  command is appended whole. -/
  reconnectBufferBytes : Nat := 8 * 1024 * 1024
  deriving Repr, BEq, DecidableEq

/-! ## An established loss -/

/-- What a lost established connection asks its adapter to do.

`reconnect` starts the first retry.  The other cases are terminal and name the
cause the adapter carries: `closeTerminal` reports the loss itself,
`closeNoServers` reports the exhausted budget (with `maxReconnect = 0` the
budget is empty before any attempt), and `closeDraining` reports that the
caller's drain was in progress.  A drain is the caller's stop in progress: the
adapter turns it into the typed reconnecting close rather than a pretended
completion, so that case precedes `allowReconnect`. -/
inductive LossDecision where
  /-- Start a retry after an established loss. -/
  | reconnect
  /-- End the client with the loss's own cause. -/
  | closeTerminal
  /-- End the client with the retry budget's exhaustion. -/
  | closeNoServers
  /-- End the client with the drain-stopped-by-reconnect cause. -/
  | closeDraining
  deriving Repr, BEq, DecidableEq

/-- Decide what an established loss asks for.

A drain in progress is terminal however the reconnect settings read.  Otherwise
`allowReconnect = false` reports the loss, an empty budget reports exhaustion,
and the remaining case starts the retry. -/
def lossDecision (config : Config) (draining : Bool) : LossDecision :=
  if draining then .closeDraining
  else if !config.allowReconnect then .closeTerminal
  else if config.maxReconnect == 0 then .closeNoServers
  else .reconnect

/-! ## Attempt accounting -/

/-- Whether the retry budget for `attemptsMade` attempts is exhausted.

A negative `maxReconnect` is unlimited.  A budget of `n` covers `n` failed
attempts, so `attemptsMade = maxReconnect` is exhausted; with `0` it is
exhausted before the first attempt. -/
def budgetExhausted (config : Config) (attemptsMade : Nat) : Bool :=
  if config.maxReconnect < 0 then
    false
  else
    attemptsMade ≥ config.maxReconnect.toNat

/-- What a failed retry attempt asks for.

`retry attempt` names the one-based attempt that is about to be announced and
made; `exhausted` reports that the budget allowed no further attempt.  Counting
in one place is what keeps the announced attempt, the budget check and the
final attempt count from disagreeing. -/
inductive AttemptDecision where
  /-- Announce and make the one-based `attempt`. -/
  | retry (attempt : Nat)
  /-- No further attempt is allowed; the outage is exhausted. -/
  | exhausted
  deriving Repr, BEq, DecidableEq

/-- Record a failed retry attempt and decide what follows it. -/
def attemptFailed (config : Config) (attemptsMade : Nat) : AttemptDecision :=
  if budgetExhausted config attemptsMade then
    .exhausted
  else
    .retry (attemptsMade + 1)

/-! ## A failed start -/

/-- What a retry-eligible initial connection failure asks for.

`retryInitial` enters the same retry lifecycle as an established loss, starting
at attempt 1; `reportFailure` returns the failure to the caller. -/
inductive InitialDecision where
  /-- Start the retry lifecycle at attempt 1. -/
  | retryInitial
  /-- Return the failure to the caller. -/
  | reportFailure
  deriving Repr, BEq, DecidableEq

/-- Decide what a failed initial connection asks for.

`retryEligible` is the adapter's classification of the failure it observed: a
dial failure is retry eligible, while a refusal the caller can only repair — a
greeting that demands a credential none was supplied for, say — is not.  The
policy applies the configuration to that fact: the retry requires
`retryOnFailedConnect` and a non-empty budget.  `allowReconnect` governs
established losses, not a start that never established anything. -/
def initialFailure (config : Config) (retryEligible : Bool) : InitialDecision :=
  if retryEligible && config.retryOnFailedConnect && config.maxReconnect != 0 then
    .retryInitial
  else
    .reportFailure

/-! ## The retry wait -/

/-- The jitter bound a retry samples below, in milliseconds.

A verified TLS carrier uses its own bound, because its replacement handshake
may legitimately take longer than a plaintext one. -/
def jitterBound (config : Config) (tls : Bool) : Nat :=
  if tls then config.reconnectJitterTlsMs else config.reconnectJitterMs

/-- The retry wait: the fixed wait plus the sampled jitter, in milliseconds.

The adapter samples the jitter below `jitterBound` for its carrier; the policy
adds it unchanged, as the TCP client does, so a sample stays the adapter's. -/
def retryDelay (config : Config) (jitter : Nat) : Nat :=
  config.reconnectWaitMs + jitter

/-- The absolute clock time a retry waits until, from `now` in milliseconds.

Defined through `retryDelay`, so a caller that reports the delay it waited and
the deadline it waited for cannot disagree about the same decision. -/
def retryDeadline (config : Config) (now jitter : Nat) : Nat :=
  now + retryDelay config jitter

/-! ## The bounded pending writer -/

/-- Whether the offline writer admits one more publish.

`admit` appends the command whole; `refuse` reports the bound.  The decision
reads the pending count only, and refuses at or above the threshold, which is
Go's pre-append rule: the command that crosses the threshold is still admitted
whole, and the next one is refused. -/
inductive PendingDecision where
  /-- Append the pending command whole. -/
  | admit
  /-- Refuse the command because the pending count is at or above the bound. -/
  | refuse
  deriving Repr, BEq, DecidableEq

/-- Decide whether the offline writer admits one more pending publish.

`pendingBytes` is the serialized wire-byte count the adapter already holds. -/
def pendingDecision (config : Config) (pendingBytes : Nat) : PendingDecision :=
  if pendingBytes ≥ config.reconnectBufferBytes then .refuse else .admit

/-! ## Replay order -/

/-- One step of a replacement connection's replay, in the order a client owes
the peer.

A retained subscription's `SUB` must reach the server before the publications
the caller made while offline, so the replacement session drops nothing for
lack of interest.  The flushes the caller queued while offline are re-armed
last, after the publishes they follow in the caller's order. -/
inductive ReplayStep where
  /-- Write every retained subscription's current-state `SUB`/`UNSUB`. -/
  | replaySubscriptions
  /-- Write the publications buffered while the client was offline. -/
  | writePendingPublishes
  /-- Re-arm the flushes the caller submitted while reconnecting. -/
  | resendQueuedFlushes
  deriving Repr, BEq, DecidableEq

/-- The ordered replay a replacement connection performs.

Subscriptions come first because the peer must know the interest before the
buffered publications arrive.  A step with nothing to send is left out rather
than kept as an empty step; the remaining steps keep their relative order. -/
def replayPlan (hasPendingPublishes : Bool) (hasQueuedFlushes : Bool) :
    List ReplayStep :=
  [.replaySubscriptions]
    ++ (if hasPendingPublishes then [.writePendingPublishes] else [])
    ++ (if hasQueuedFlushes then [.resendQueuedFlushes] else [])

end Recovery
end Client
end Nats
