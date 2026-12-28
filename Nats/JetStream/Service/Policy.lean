/-
  The service delivery policy: a bounded dedupe store, a bounded retry with a
  delay, and dead-letter publication.

  A `Policy` wraps one `Binding`'s handler and composes `Service.run`: the
  binding keeps its spec, mode, publication surface and refusal reporting, and
  the policy adds the delivery decisions.  It is a value beside the binding, not
  a field of it, so a caller builds the policy over the binding and runs it
  where the client exists.

  ## Explicit acknowledgement

  The policy requires an explicit-acknowledgement binding: `run` refuses a
  binding whose `spec.delivery.ackPolicy` is `.all`, `.none` or `.flowControl`
  as `.error (.invalidConfiguration "the delivery policy requires explicit
  acknowledgement")` before any transport call.  The per-key dedupe record and
  the retry and dead-letter decisions assume one settlement per delivery on the
  delivery's own acknowledgement reply; cumulative and dispatch-only policies
  do not offer that per-delivery settlement for the policy to account for.  A
  raw `Msg.reply` publication or `AckKind.inProgress` remains
  the documented escape hatch for a caller that needs another policy or a
  working acknowledgement the binding refuses; it is not library-managed here.

  ## Dedupe

  `Config.key` names a delivery's dedupe key; `none` means the delivery is not
  deduped.  The store records the settlement decided for a key (`.ack` or
  `.term`) before that settlement is handed to the runtime, so a later delivery
  carrying the same key is settled from the store without reaching the handler
  again.  `.nak` and `.working` are not terminal and are not recorded: the
  delivery is expected again.  Under explicit acknowledgement a handler's
  `.working` outcome passes through to the runtime as `+WPI`, a nonterminal
  settlement: the delivery stays pending, the server restarts its
  acknowledgement wait, and the redelivery carrying the same key reaches the
  handler again rather than settling from the store.  Only a later terminal
  `.ack` or `.term` — including an answer publication's `.ack` or a dead
  letter's `.term` — records the key.  A delivery with no parsed
  acknowledgement address is never recorded, because `Service.run` cannot
  settle it.

  The promise is exact: a delivery whose key was already recorded is settled
  without a second handler invocation.  Two deliveries carrying the same key
  that are in flight at the same time may both reach the handler, because the
  store lookup and the handler run are separate critical sections and the
  handler never runs inside the store's mutex.

  The store holds at most `Config.capacity` decisions, newest first, and
  `Log.record` forgets the oldest recorded decision first: order is first-in,
  first-out by record time, and a duplicate settles without touching the log,
  so it does not refresh recency.  Eviction forgets a decision; it never
  rewrites a surviving one and never re-settles a delivery that was already
  settled.  The bound and the preservation are the theorems in
  `Nats.JetStream.Service.Policy.Invariants`.

  ## Retry and dead letter

  A handler that raises is the failure report: the policy renders it with
  `toString`, exactly as the push runtime renders a raised handler.  The
  delivery's attempt count is its acknowledgement address's `delivery` field,
  which the server starts at 1 and increments on each redelivery, so no second
  counter can disagree with it and the bound survives a restart.  A `.working`
  pass-through records nothing and does not touch that count: the redelivery
  carries the server's incremented delivery count, and a later raised handler
  is bounded and dead-lettered from that same count.

  While the attempt count is below `Config.maxAttempts` the policy sleeps
  `Config.delayMs` and settles `.nak`, so the redelivery — and its settlement —
  is delayed by the configured amount.  At `Config.maxAttempts` it publishes a
  `DeadLetter` (the delivered subject, the failure text, and the attempt count)
  on `Config.deadLetter` through the binding's own `publish` surface, and then
  settles `.term`: the work was not done, so the delivery is neither
  acknowledged nor redelivered.  The publication completes before the
  settlement, so the dead letter precedes the `+TERM` on the same connection.  A
  refused dead-letter publication reports through `Binding.onRefused` and then
  raises, so the run ends through the binding's documented handler-failure rule
  and the delivery is left for a later run rather than terminated unrecorded.

  `Config.maxAttempts` counts the total deliveries, the first included, so
  `maxAttempts := 3` allows three handler invocations and two retries.  The
  sleep is spent while the delivery is pending, so `Config.delayMs` must stay
  well below the consumer's `ack_wait`.

  A delivery with no parsed acknowledgement address has nothing to settle
  against: a raised handler is re-raised unchanged, and no retry or dead letter
  is attempted.

  ## Configuration and state

  `Config.capacity` and `Config.maxAttempts` must be positive, and the binding
  must carry explicit acknowledgement: a zero capacity, a zero attempt bound, or
  a binding whose `Spec.delivery.ackPolicy` is not `.explicit` is refused as
  `.error (.invalidConfiguration …)` before any transport call.  The checks run
  in that order — capacity, then attempt bound, then the binding's
  acknowledgement policy — and `run` then calls `Service.run`, whose own mode
  validation also precedes transport.  `Store.log` and `Policy.store` are
  public: the mutable state is
  carried in the open rather than behind a private field, and `Store.size` reads
  the log's length under the same mutex without changing any decision.  Reusing
  one `Policy` across two runs preserves its dedupe memory; constructing a new
  one starts empty.

  This module imports `Model`, `Nats.JetStream.Service` and `Std.Sync.Mutex`,
  and deliberately not `Invariants`, so the shipped run path carries no proof
  dependency.  Like `Nats.JetStream.Service`, it is outside `Nats.lean`'s
  import graph.
-/
import Nats.JetStream.Service
import Nats.JetStream.Service.Policy.Model
import Nats.Msg
import Nats.Wire
import Std.Sync.Mutex

namespace Nats
namespace JetStream
namespace Service
namespace Policy

open Nats.JetStream.Ack

/-- How a policy decides dedupe, retry and dead letter for one binding.

The configuration carries no policy state: the dedupe log lives in the `Store`
the runner creates, so one configuration can describe several runs. -/
structure Config where
  /-- The most recorded decisions the dedupe store may hold; must be positive. -/
  capacity : Nat
  /-- The total deliveries an attempt is bounded by, the first included; must
  be positive. -/
  maxAttempts : Nat
  /-- The delay before a retry's negative acknowledgement, in monotonic
  milliseconds.  It must stay well below the consumer's acknowledgement wait,
  because the delay is spent while the delivery is pending. -/
  delayMs : Nat
  /-- The caller's dedupe key for a delivery; `none` means not deduped. -/
  key : Nats.Msg → Option String
  /-- The subject an exhausted delivery's dead letter is published on. -/
  deadLetter : String

/-- The dedupe store: the bounded log of decisions, behind one mutex.

The log's field is public by design: the mutable state is carried in the open,
and Lean's eliminators would expose a private field anyway.  Every operation is
one atomic critical section, and the handler never runs inside it. -/
structure Store where
  /-- The recorded decisions, newest first. -/
  log : Std.Mutex Log

namespace Store

/-- A store holding an empty log of the given capacity. -/
def new (capacity : Nat) : IO Store := do
  let log ← Std.Mutex.new ({ capacity := capacity, entries := [] } : Log)
  pure { log }

/-- The settlement recorded for a key, when the store still holds it. -/
def decided? (store : Store) (key : String) : IO (Option Outcome) :=
  store.log.atomically do
    let log ← get
    return log.lookup? key

/-- Record a key's settlement, evicting the oldest decision when the log is
full. -/
def record (store : Store) (key : String) (outcome : Outcome) : IO Unit :=
  store.log.atomically do
    set ((← get).record key outcome)

/-- The number of decisions the store holds, read under the same mutex.  This
is a read-only observation and changes no decision. -/
def size (store : Store) : IO Nat :=
  store.log.atomically do
    return (← get).entries.length

end Store

/-- One policy value: the decisions and the store they are recorded in. -/
structure Policy where
  /-- How the policy decides dedupe, retry and dead letter. -/
  config : Config
  /-- The dedupe store the policy records decisions in. -/
  store : Store

/-- A policy with an empty dedupe store of the configured capacity. -/
def new (config : Config) : IO Policy := do
  let store ← Store.new config.capacity
  pure { config, store }

/-- A delivered message's subject text, for the dead-letter payload.

A subject whose bytes are valid UTF-8 is rendered as its text.  A subject whose
bytes are not is rendered as a fixed placeholder rather than panicking or
dropping the field, so an exhausted delivery still publishes its dead letter and
the payload still names the delivery's subject field.
-/
private def subjectText (message : Nats.Msg) : String :=
  (Nats.Wire.viewText? message.subject).getD "<a subject that is not UTF-8 text>"

/-- Record a terminal settlement for a delivery that can be settled.

A deduped `.ack` and `.term` are the settlements a store preserves; `.nak` and
`.working` are not terminal, and a delivery with no parsed acknowledgement
address has no settled meaning to preserve because the runtime cannot settle it.
A delivery with no dedupe key records nothing. -/
private def recordIfTerminal (store : Store) (key? : Option String)
    (address : Option AckAddress) (outcome : Outcome) : IO Unit := do
  match key?, address with
  | some key, some _ =>
    match outcome with
    | .ack | .term => store.record key outcome
    | .nak | .working => pure ()
  | _, _ => pure ()

/-- Publish a handler's answer, then settle the delivery.

The policy publishes the answer itself, because only the publisher observes a
refusal: a refused answer reports through `Binding.onRefused`, settles `.nak`
without recording the key, and so asks for the delivery again rather than
silently deduping a result the caller never received. -/
private def publishAnswer {Client Subscription Error : Type}
    (policy : Policy) (binding : Binding Client Subscription Error) (client : Client)
    (key? : Option String) (address : Option AckAddress) (inbox : String)
    (body : Nats.Wire.Bytes) (outcome : Outcome) : IO Reply := do
  match ← binding.publish client inbox body with
  | .ok () =>
    recordIfTerminal policy.store key? address outcome
    pure (.settle outcome)
  | .error error =>
    binding.onRefused inbox error
    pure (.settle .nak)

/-- Publish the dead letter for an exhausted delivery, then settle `.term`.

The publication completes before the settlement is returned, so the dead letter
precedes the `+TERM` on the same connection.  A refused publication reports
through `Binding.onRefused` and then raises: the run ends through the binding's
documented handler-failure rule, and the delivery is left for a later run
instead of being terminated unrecorded. -/
private def publishDeadLetter {Client Subscription Error : Type}
    (policy : Policy) (binding : Binding Client Subscription Error) (client : Client)
    (message : Nats.Msg) (attempts : Nat) (failure : String) : IO Reply := do
  let letter : DeadLetter :=
    { subject := subjectText message
      failure := failure
      attempts := attempts }
  match ← binding.publish client policy.config.deadLetter letter.toJson.compress.toUTF8 with
  | .ok () => pure (.settle .term)
  | .error error =>
    binding.onRefused policy.config.deadLetter error
    throw (IO.userError "the dead letter publication was refused")

/-- Handle one delivery under the policy.

The dedupe verdict is the caller's to make before this runs; this applies the
failure policy, which is keyed on the delivery rather than on the dedupe key: a
delivery with no key is still retried and dead-lettered, only its settlement is
not recorded.  A handler that raises is the failure report.  With a parsed
acknowledgement address and attempts left, the policy delays and settles
`.nak`; at the attempt bound it publishes the dead letter and settles `.term`.
With no such address it re-raises unchanged.  A successful `.settle`, a
published answer, or a published dead letter records the delivery's key, when
there is one, before the settlement is returned to the runtime; a refused
publication raises and records nothing. -/
private def deliver {Client Subscription Error : Type}
    (policy : Policy) (binding : Binding Client Subscription Error) (client : Client)
    (message : Nats.Msg) (address : Option AckAddress) (key? : Option String) : IO Reply := do
  let attempted : Except IO.Error Reply ←
    try
      pure (.ok (← binding.handler message address))
    catch error =>
      pure (.error error)
  match attempted with
  | .ok (.settle outcome) =>
    recordIfTerminal policy.store key? address outcome
    pure (.settle outcome)
  | .ok (.answer inbox body outcome) =>
    publishAnswer policy binding client key? address inbox body outcome
  | .error error =>
    match address with
    | none => throw error
    | some parsed =>
      if parsed.delivery < policy.config.maxAttempts then
        IO.sleep policy.config.delayMs.toUInt32
        pure (.settle .nak)
      else
        let reply ←
          publishDeadLetter policy binding client message parsed.delivery (toString error)
        recordIfTerminal policy.store key? address .term
        pure reply

/-- Run the binding's consumer under the policy until the transport ends or the
pull deadline is reached.

The policy configuration is validated first, in order — a zero capacity, a zero
attempt bound, or a binding whose delivery acknowledgement policy is not
`.explicit` is an `invalidConfiguration` failure and makes no transport call —
and then `Service.run` applies the binding's own validation and runs the mode.
The non-explicit refusal carries the message `the delivery policy requires
explicit acknowledgement`.  The binding's handler is replaced by a wrapper that
consults the dedupe store, performs an answered result's publication itself,
and turns a raised handler into a delayed `.nak` or a dead letter followed by
`.term`; the spec, the mode, the publication surface and the refusal reporting
are the binding's own.

A duplicate whose key is already recorded settles with the recorded outcome and
reaches neither the handler nor the dead-letter path; the retry and dead-letter
decisions apply to every delivery, keyed or not.  A handler's `.working` outcome
under the binding's explicit acknowledgement passes through to the runtime as
`+WPI` and is not recorded in the store, so a redelivery carrying the same key
reaches the handler again; a later terminal `.ack` or `.term` records the
decision.  Retry and dead-letter attempt accounting remains the acknowledgement
address's delivery count, and a raised handler with no parsed acknowledgement
address is re-raised unchanged. -/
def run {Client Subscription Error : Type} (policy : Policy)
    (binding : Binding Client Subscription Error) (client : Client) :
    IO (Except (Failure Error) End) := do
  if policy.config.capacity = 0 then
    return .error (.invalidConfiguration "the dedupe capacity must be positive")
  if policy.config.maxAttempts = 0 then
    return .error (.invalidConfiguration "maxAttempts must be positive")
  if binding.spec.delivery.ackPolicy != .explicit then
    return .error (.invalidConfiguration
      "the delivery policy requires explicit acknowledgement")
  let handler : Handler := fun message address => do
    match policy.config.key message with
    | some key =>
      match ← policy.store.decided? key with
      | some outcome => pure (.settle outcome)
      | none => deliver policy binding client message address (some key)
    | none => deliver policy binding client message address none
  Nats.JetStream.Service.run { binding with handler := handler } client

end Policy
end Service
end JetStream
end Nats
