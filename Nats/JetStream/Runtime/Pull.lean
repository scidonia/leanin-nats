/-
  The completion-paced pull service runtime.

  A pull consumer is asked for messages with a one-shot fetch: the request names
  a batch and, when the caller waits, an expiry, and the reply inbox receives
  either deliveries or a status that ends that fetch.  `Nats.JetStream.Fetch`
  owns the request and the batch a transport returns, and
  `Nats.JetStream.Fetch.Receive` owns the counting decision inside one batch.
  This module is the loop above them: it keeps an in-flight window filled, hands
  every delivery to a caller-supplied handler, settles that delivery on the
  transport after its handler returns, and stops admitting work at the caller's
  deadline or when the transport ends.

  The loop is transport-neutral.  `Ops` is the smallest surface it drives: a
  one-shot `fetch` that returns a `Fetch.Batch`, a `settle` that publishes one
  settlement command on a delivery's acknowledgement subject, a monotonic clock
  `nowMs`, and `ended`, which reports whether the transport has ended and the
  cause it ended with.  Each transport supplies its own error type and its own
  implementation, so this module depends only on the pure delivery and fetch
  models and on the toolchain's standard library.

  One fetch is issued at a time, and only for the free capacity of the window:
  with `window` deliveries already in flight the loop issues no fetch at all,
  and a fetch that follows a completion asks for exactly the capacity that
  completion freed.  The request carries that count as `batch` and the time left
  before the deadline as `expires` in nanoseconds, and the local wait passed to
  the transport is the same remaining time in milliseconds.  The fetch is
  expected to return on that bound or when the transport ends, so the loop never
  blocks on it longer than the remaining deadline.

  A delivery is taken with `Delivery.step`'s `take` event and settled with the
  same engine's `settle` event.  The engine's `ackWait` and the runtime's clock
  share one unit: monotonic milliseconds.  The acknowledgement address comes
  from the delivered message's reply subject, parsed by `AckAddress.parse`, and
  the raw reply subject — not one reconstructed from the parsed fields — is what
  the settlement is published on, because the parser's v2 form drops the opaque
  domain, account hash and extension tokens a valid subject may carry.

  Handlers run in their own tasks, so unrelated deliveries are handled at the
  same time.  A window slot is held until that delivery's handler has returned
  *and* its settlement attempt has completed; a settlement that is still on the
  wire keeps its slot occupied, so the next fetch cannot start early.  A
  delivery that is redelivered while its handler task is still active is not
  dispatched a second time: its acknowledgement address and raw reply subject
  are refreshed on the active record, and the single completion settles on the
  latest raw subject.  A redelivery that arrives while that settlement is
  already on the wire is not lost either: when the publication returns and the
  record has been refreshed, the completion is published again on the refreshed
  raw subject, and only a publication whose target is still current settles the
  engine, retires the record and releases the slot.  The engine state is
  refreshed by the same `take`.  A redelivery that arrives after the previous
  handler task has finished is a new delivery and starts a new handler, because
  a `nak` or a `working` leaves the engine's delivery pending without leaving a
  handler task active.

  Delivery outcomes are the settlement commands themselves, without a time:
  `ack` accepts, `nak` requests redelivery, `working` restarts the
  acknowledgement wait, and `term` stops redelivery.  The runtime supplies the
  observation time for `nak` and `working` from its clock, and those two are the
  only outcomes that read it.  A handler that raises is treated as a failed
  handler: its delivery is negatively acknowledged with the time the raise was
  observed, the loop stops admitting work, and the runtime reports the failure
  after it has drained the accepted work.  A clock raise while finishing a
  `nak` or `working` prevents that settlement, because the command carries a
  timestamp that cannot be guessed; the raise is reported as the typed failure
  after the accepted work drains.  The timestamp-free `ack` and `term` outcomes
  settle without reading the clock at all.

  A batch may carry deliveries together with a terminal status, because a
  request that times out can return the messages it had already received.  Every
  delivery in such a batch is admitted, handled and settled before the status is
  interpreted.  A status 404 (no messages) or 408 (request timeout) then ends
  only that fetch and the loop continues, because neither is a delivery outcome.
  Status 409 (consumer deleted) and an unrecognized status are reported as
  `unexpectedStatus` once those deliveries have drained: they mean the transport
  and the consumer state disagree, and turning them into a clean stop would hide
  that.  A delivered message whose reply subject is absent or is not an
  acknowledgement subject is a protocol failure, because no settlement can be
  addressed for it; it is not silently dropped and its batch is not guessed into
  deliveries.

  Ending is typed.  The deadline is a monotonic millisecond instant supplied by
  the caller; when the clock reaches it, the loop issues no further fetch and
  ends as `deadline`.  A transport that has ended ends admission as `closed`
  with the exact optional cause the transport reported, and close wins a tie
  with the deadline because it is checked first.  In both cases the loop first
  stops admitting work and then waits until every accepted handler task has
  finished and every settlement attempt has completed; a clean end therefore
  leaves no local handler or settlement task outstanding.  A fetch that fails
  while the transport has ended is read as that same `closed` end rather than as
  a transport failure, because the end is what caused it.

  Every other operation failure is a `Failure`, and a failure recorded while
  accepted work is still draining replaces a clean end: a settlement the
  transport refused is never reported as a successful end.  `transport` carries
  the transport's own error, `handler` carries a raised handler's message,
  `protocol` carries a delivery that cannot be addressed, and
  `unexpectedStatus` carries the status that made the batch unusable.  An `Ops
  callback that raises instead of returning — `ended`, the clock at an
  admission point or while finishing a `nak` or `working`, `fetch`, or the
  settlement publication — is reported as `raised`, so a raise cannot be
  followed by a clean end and cannot escape with accepted work still running.  A
  clock raise after a fetch has returned stops that batch from being admitted
  rather than substituting a timestamp for it.  A failed settlement of a raised
  handler's `nak` is reported as the `transport` failure it is, even though the
  handler failure was observed first.

  `Ops.nowMs` is the loop's only clock, so a caller controls time by supplying
  it; the runtime reads no system clock and sleeps nowhere.  `Ops.ended` is
  polled at each admission point, which is exactly where a new fetch could
  start, so a close that arrives while handlers are running is observed as soon
  as a slot frees rather than needing a watcher task of its own.

  The service binding's pull mode refuses a consumer whose `ack_policy` is
  `.all`, `.none` or `.flowControl` before any pull operation as an
  `invalidConfiguration` failure, because this loop requires a parsed
  acknowledgement reply for every delivery and always settles each delivery:
  an `AckNone` consumer has no acknowledgement subscription or reply and so is
  not dispatch-only under pull, and a cumulative or flow-control consumer has no
  completion frontier here.  The runtime itself changes nothing for those
  policies.  Under the supported explicit policy a handler's `.working` outcome
  settles as `+WPI` on the delivery's exact raw acknowledgement reply after the
  handler returns and after any answered result publication succeeded; it
  leaves the server delivery pending with the acknowledgement wait restarted,
  and its redelivery reaches the handler again.  The service binding refuses
  `.working` under push `.none` before any result or settlement publication, and
  a raw `Msg.reply` publication or `AckKind.inProgress` remains the documented
  escape hatch for a caller that needs a working acknowledgement where the
  binding refuses it.

  <https://docs.nats.io/nats-concepts/jetstream/consumers#pullconsumers>
-/
import Nats.JetStream.Delivery
import Nats.JetStream.Fetch
import Std.Sync.Mutex

namespace Nats
namespace JetStream
namespace Runtime
namespace Pull

open Nats.JetStream.Ack

/-- The transport operations the pull loop drives, at the smallest surface it
needs.

`fetch` is the one-shot batch primitive: it asks for `request.batch` messages,
publishes the request's `expires` (nanoseconds) to the server, and returns when
the batch is complete, when the request's server-side expiry ends it, when
`timeoutMs` (milliseconds) elapses locally, or when the transport ends.
`settle` publishes one settlement command on the delivery's exact raw
acknowledgement subject.  `nowMs` is the monotonic millisecond clock the loop
reads at its admission points and uses for `nak` and `working` observation
times.  `ended` reports whether the transport has ended: `some cause` once it
has — `none` for a clean close — and `none` while it is still open.

Each transport keeps its own error type; the runtime never invents one, and a
returned `Except.error` is propagated as a `Failure.transport` after the
accepted work is drained. -/
structure Ops (Client Error : Type) where
  /-- Fetch one batch, bounded by the server-side expiry the request carries and
  by the transport's own millisecond timeout. -/
  fetch : Client → Fetch.FetchRequest → Nat → IO (Except Error Fetch.Batch)
  /-- Publish one settlement command on a delivery's raw acknowledgement
  subject. -/
  settle : Client → String → Delivery.Settlement → IO (Except Error Unit)
  /-- The loop's monotonic clock, in milliseconds, read as an input. -/
  nowMs : IO Nat
  /-- Whether the transport has ended, and the cause it ended with when it has.
  The outer `some` means it has ended; the inner `none` is a clean close. -/
  ended : Client → IO (Option (Option String))

/-- What a completed handler decides about its delivery.

The constructors are the engine's settlement commands without a time: the
runtime supplies the observation time for `nak` and `working` from its clock. -/
inductive Outcome where
  /-- Accept the delivery. -/
  | ack
  /-- Reject the delivery and request its redelivery now. -/
  | nak
  /-- Keep the delivery pending and restart its acknowledgement wait. -/
  | working
  /-- Stop delivering the message; it is neither acknowledged nor redelivered. -/
  | term
  deriving Repr, DecidableEq, BEq

/-- The settlement command an outcome publishes at `now`. -/
def Outcome.settlement (now : Nat) : Outcome → Delivery.Settlement
  | .ack => .ack
  | .nak => .nak now
  | .working => .working now
  | .term => .term

/-- Why the pull loop stopped without a failure. -/
inductive End where
  /-- The caller's monotonic deadline was reached. -/
  | deadline
  /-- The transport ended, with the exact cause it reported; `none` is a clean
  close. -/
  | closed (cause : Option String)
  deriving Repr, DecidableEq, BEq

/-- A runtime failure.

A failure is not a clean end: the loop stops admitting work and drains what it
already accepted before reporting it, but the caller must not read it as a
successful completion. -/
inductive Failure (Error : Type) where
  /-- A fetch or settlement the transport refused. -/
  | transport (error : Error)
  /-- A handler that raised, with its exception's message.  Its delivery is
  negatively acknowledged before the failure is reported. -/
  | handler (message : String)
  /-- A delivered message that cannot be tracked or settled: its reply subject
  is absent or is not an acknowledgement subject. -/
  | protocol (message : String)
  /-- An `Ops` callback raised instead of returning.  `operation` names the
  callback and `message` carries the exception's text.  An already-held window
  slot is still released, so the drain completes, but the raise is reported
  rather than read as a clean end. -/
  | raised (operation : String) (message : String)
  /-- A batch that ended on a status the transport and the consumer cannot
  reconcile: 409 consumer deleted or an unrecognized status.  A batch that also
  carried deliveries reports this only after they have drained. -/
  | unexpectedStatus (status : Fetch.Status)
  deriving Repr, BEq

/-- The pull loop's configuration. -/
structure Config where
  /-- The delivery engine's consumer configuration.  Its `ackWait` is in the
  same monotonic millisecond unit as `Ops.nowMs`. -/
  delivery : Delivery.Config
  /-- The maximum number of deliveries the loop holds at once.  It must be at
  least one. -/
  window : Nat
  /-- The absolute monotonic millisecond deadline at which the loop stops
  admitting work. -/
  deadlineMs : Nat
  deriving Repr, DecidableEq, BEq

/-- One delivery whose handler task is active: the engine's latest parsed
address and the latest raw reply subject, refreshed by a redelivery while the
task runs. -/
private structure Active where
  /-- The engine key of the delivery: its stream sequence. -/
  streamSeq : Nat
  /-- The latest parsed acknowledgement address. -/
  address : AckAddress
  /-- The latest raw acknowledgement subject, as it arrived on the wire. -/
  subject : String

/-- The loop's own bookkeeping. -/
private structure Model (Error : Type) where
  /-- The delivery engine's state for the consumer. -/
  delivery : Delivery.State
  /-- The deliveries whose handler tasks are still active. -/
  active : List Active := []
  /-- The number of deliveries whose handler or settlement attempt has not
  finished. -/
  inFlight : Nat := 0
  /-- The end or failure that stopped admission, once one was observed. -/
  stop : Option (Except (Failure Error) End) := none
  /-- A terminal status failure whose batch also carried deliveries: it is
  reported after those deliveries' handlers and settlements finish. -/
  pending : Option (Failure Error) := none

/-- The admission decision one loop iteration makes. -/
private inductive Decision where
  /-- An end or failure already stopped admission. -/
  | stop
  /-- The window is full; wait for a completion. -/
  | wait
  /-- Fetch a batch for this many free slots. -/
  | fetch (capacity : Nat)

/-- The acknowledgement address and the exact raw subject of one delivered
message, when its reply subject is one. -/
private def acknowledgementOf (message : Nats.Msg) :
    Except String (AckAddress × String) := do
  let reply ←
    match message.reply with
    | some reply => pure reply
    | none => throw "the delivered message has no reply subject"
  let subject ←
    match Nats.Wire.viewText? reply with
    | some subject => pure subject
    | none => throw "the delivered message's reply subject is not UTF-8"
  let address ← AckAddress.parse subject
  pure (address, subject)

/-- The failure a batch's ending status names, when it names one.

Status 404 and 408 end only the fetch they answer, so they are not failures
whether or not the batch also delivered messages.  A 409 and an unrecognized
status are failures: they say the transport and the consumer disagree, and a
clean end would hide that.  When the batch also delivered messages, the failure
is reported only after those deliveries have drained. -/
private def batchFailure {Error : Type} (batch : Fetch.Batch) :
    Option (Failure Error) :=
  match batch.status with
  | none => none
  | some status =>
    match status with
    | .noMessages _ => none
    | .requestTimeout _ => none
    | .consumerDeleted _ => some (.unexpectedStatus status)
    | .idleHeartbeat _ => some (.unexpectedStatus status)
    | .unknown _ _ => some (.unexpectedStatus status)

/-- Record a stop, keeping a failure's precedence over a clean end.

A failure always replaces a clean end, because a settlement the transport
refused must not be reported as a successful completion.  Between two failures,
the first recorded stays: it is the earliest operation the loop could not
complete.  Between two clean ends, the first stays, because that is the end the
loop observed at its first admission point after it happened. -/
private def recordOutcome {Error : Type} (model : Std.Mutex (Model Error))
    (outcome : Except (Failure Error) End) : IO Unit :=
  model.atomically do
    let current ← get
    match current.stop with
    | none => set { current with stop := some outcome }
    | some (.ok _) =>
      match outcome with
      | .error _ => set { current with stop := some outcome }
      | .ok _ => pure ()
    | some (.error _) => pure ()

/-- Hold a terminal status failure until the deliveries it arrived with have
drained.

A batch's status is interpreted after its deliveries, so a failing status is
recorded here first and reported once `inFlight` has reached zero.  The first
pending failure stays, and a failure recorded immediately by a delivery's own
handler or settlement is reported instead. -/
private def recordPending {Error : Type} (model : Std.Mutex (Model Error))
    (failure : Failure Error) : IO Unit :=
  model.atomically do
    let current ← get
    if current.pending.isNone then
      set { current with pending := some failure }

/-- Record a settlement operation's failure over a raised handler's failure.

The handler failure is recorded first, so that admission stops as soon as the
raise is observed.  When the redelivery request that follows it fails — the
transport refuses it or the settlement call itself raises — that settlement
failure is what the caller reads: the raised handler's delivery was not settled
and redelivery was not requested, so the settlement's failure is the more
specific one. -/
private def recordSettlementFailure {Error : Type}
    (model : Std.Mutex (Model Error)) (failure : Failure Error) : IO Unit :=
  model.atomically do
    let current ← get
    match current.stop with
    | some (.error (.handler _)) => set { current with stop := some (.error failure) }
    | some (.error _) => pure ()
    | _ => set { current with stop := some (.error failure) }

/-- Run one `Ops` callback at an admission point, turning a raised exception
into the typed `raised` failure instead of letting it escape the loop.

`fetchOnce` calls `ended`, `nowMs` and `fetch` before any new delivery is
admitted, so a raise there is reported exactly like a returned failure: the loop
stops admitting work and `run` drains every delivery it already accepted before
returning.  Without this, a raise would leave `run` while its accepted handler
and settlement tasks are still outstanding. -/
private def attempt {Error α : Type} (operation : String) (call : IO α) :
    IO (Except (Failure Error) α) := do
  try
    pure (.ok (← call))
  catch error =>
    pure (.error (.raised operation (toString error)))

/-- Admit a batch's deliveries, returning the new active records to dispatch.

Every message is taken through the engine.  A stream sequence whose handler
task is already active is a redelivery of that delivery: its active record's
parsed address and raw reply subject are refreshed and no second handler is
started.  A delivery the engine does not take — stale below the acknowledged
floor, or refused by the configured pending bound — is still dispatched, because
the transport delivered it and its own raw subject is what settles it; the
engine's state is the configured bookkeeping, not a second admission policy.

A message that cannot be addressed is not dispatched and stops admission with a
protocol failure; the valid deliveries before it in the same batch still run.
The returned list is dispatched by the caller after the model lock is released,
and every returned delivery has already been counted in `inFlight`. -/
private def admit {Error : Type} (config : Config)
    (model : Std.Mutex (Model Error)) (batch : Fetch.Batch) (nowMs : Nat) :
    IO (List (Active × Nats.Msg)) :=
  model.atomically do
    let current ← get
    if current.stop.isSome then
      return []
    else
      let mut state := current.delivery
      let mut active := current.active
      let mut accepted : List (Active × Nats.Msg) := []
      let mut problem : Option String := none
      for message in batch.messages do
        if problem.isNone then
          match acknowledgementOf message with
          | .error message => problem := some message
          | .ok (address, subject) =>
            state := Delivery.step config.delivery state (.take address nowMs)
            match active.find? (fun entry => entry.streamSeq == address.streamSeq) with
            | some _ =>
              active := active.map (fun entry =>
                if entry.streamSeq == address.streamSeq then
                  { entry with address, subject }
                else entry)
            | none =>
              let record : Active :=
                { streamSeq := address.streamSeq, address, subject }
              active := active ++ [record]
              accepted := accepted ++ [(record, message)]
      set { current with
            delivery := state
            active
            inFlight := current.inFlight + accepted.length
            stop :=
              match problem with
              | some message =>
                match current.stop with
                | some (.error _) => current.stop
                | _ => some (.error (.protocol message))
              | none => current.stop }
      return accepted

/-- Whether the settlement publication a completion made still addresses the
active record when the publication returns. -/
private inductive Retirement where
  /-- The published target is still the active record: the engine is settled, the
  record retired and the window slot released. -/
  | stable
  /-- A redelivery refreshed the address or subject while the publication was in
  flight. -/
  | refreshed
  /-- No active record for the delivery was found. -/
  | absent

/-- Publish one completion's settlement on the transport and retire its active
record exactly once.

The settlement is published on the active record's latest raw subject.  When the
publication returns, the model lock re-reads the record: if its parsed address
or raw subject changed while the publication was in flight, the same completion
is published again on the refreshed target.  Only a publication whose target is
still current settles the engine for that address, retires the record and
decrements `inFlight`, and those three happen in one transaction, so a
redelivery accepted after it starts its own handler with its own slot and is
never removed by this completion's cleanup.  The window slot is held across
every retry.

A settlement the transport refuses, or one that raises, is recorded as the typed
failure it is and leaves the slot for `finishOne`'s cleanup to release.  Returns
whether the retirement transaction already released the slot. -/
private partial def settleAndRetire {Client Error : Type}
    (ops : Ops Client Error) (client : Client) (config : Config)
    (model : Std.Mutex (Model Error)) (settlement : Delivery.Settlement)
    (streamSeq : Nat) (raised : Option String) : IO Bool := do
  let target? ← model.atomically do
    let current ← get
    match current.active.find? (fun entry => entry.streamSeq == streamSeq) with
    | some entry => return some (entry.address, entry.subject)
    | none => return none
  match target? with
  | none =>
    recordOutcome model
      (.error (.protocol
        s!"the pull loop lost the active record for stream sequence {streamSeq}"))
    return false
  | some (address, subject) =>
    match raised with
    | some message =>
      model.atomically do
        let current ← get
        match current.stop with
        | some (.error _) => pure ()
        | _ => set { current with stop := some (.error (.handler message)) }
    | none => pure ()
    let settled : Except String (Except Error Unit) ←
      try
        pure (.ok (← ops.settle client subject settlement))
      catch error =>
        pure (.error (toString error))
    match settled with
    | .error message =>
      match raised with
      | some _ => recordSettlementFailure model (.raised "settle" message)
      | none => recordOutcome model (.error (.raised "settle" message))
      return false
    | .ok (.error error) =>
      match raised with
      | some _ => recordSettlementFailure model (.transport error)
      | none => recordOutcome model (.error (.transport error))
      return false
    | .ok (.ok ()) =>
      let retirement ← model.atomically do
        let current ← get
        match current.active.find? (fun entry => entry.streamSeq == streamSeq) with
        | none => return Retirement.absent
        | some entry =>
          if entry.address == address && entry.subject == subject then
            set { current with
                  delivery :=
                    Delivery.step config.delivery current.delivery
                      (.settle entry.address settlement)
                  active :=
                    current.active.filter (fun entry => entry.streamSeq != streamSeq)
                  inFlight := current.inFlight - 1 }
            return Retirement.stable
          else
            return Retirement.refreshed
      match retirement with
      | .stable => return true
      | .refreshed =>
        settleAndRetire ops client config model settlement streamSeq raised
      | .absent =>
        recordOutcome model
          (.error (.protocol
            s!"the pull loop lost the active record for stream sequence {streamSeq}"))
        return false

/-- Finish one delivery: run its handler, publish its settlement on the transport,
retire it, then release its slot.

The latest parsed address and raw subject are read under the model lock after
the handler returns, so a redelivery that arrived while the handler ran is
settled on its own subject.  The active record stays in place until the
settlement publication has returned *and* the record has been confirmed current:
`settleAndRetire` republishes on a refreshed target, and only the stable
publication settles the engine, retires the record and releases the slot in one
transaction.  A redelivery that arrives while the publication is on the wire is
therefore settled rather than dropped, and the slot is held across every retry.

A raised handler is recorded as the handler's own failure before the settlement
is attempted, and its delivery is negatively acknowledged; if that `nak` is
itself refused, the transport failure replaces it.  An ordinary outcome whose
settlement is refused records the transport failure and keeps the clean end from
being reported.  Only `nak` and `working` read the clock, because only those
commands carry a time; `ack` and `term` settle without it.  A clock raise while
finishing a `nak` or `working` is recorded as `Failure.raised` and no settlement
is published on a guessed time, while the settlement publication itself is an
`Ops` callback whose raise is recorded the same way.

The `finally` release runs only when the retirement transaction above did not:
a redelivery that arrived after it has created its own active record and handler,
which this completion's cleanup must not remove. -/
private def finishOne {Client Error : Type} (ops : Ops Client Error)
    (client : Client) (config : Config)
    (handler : AckAddress → Nats.Msg → IO Outcome)
    (model : Std.Mutex (Model Error)) (wake : Std.Condvar)
    (streamSeq : Nat) (address : AckAddress)
    (message : Nats.Msg) : IO Unit := do
  let released ← IO.mkRef false
  try
    let attempted : Except String Outcome ←
      try
        pure (.ok (← handler address message))
      catch error =>
        pure (.error (toString error))
    let (outcome, raised) :=
      match attempted with
      | .ok decision => (decision, none)
      | .error message => (.nak, some message)
    let settlement : Except (Failure Error) Delivery.Settlement ←
      match outcome with
      | .ack => pure (.ok .ack)
      | .term => pure (.ok .term)
      | .nak | .working =>
        match ← attempt (Error := Error) "nowMs" ops.nowMs with
        | .ok nowMs => pure (.ok (outcome.settlement nowMs))
        | .error failure => pure (.error failure)
    match settlement with
    | .error failure =>
      recordOutcome model (.error failure)
    | .ok settlement =>
      let stable ←
        settleAndRetire ops client config model settlement streamSeq raised
      released.set stable
  finally do
    if ← released.get then
      pure ()
    else
      model.atomically do
        let current ← get
        set { current with
              active :=
                current.active.filter (fun entry => entry.streamSeq != streamSeq)
              inFlight := current.inFlight - 1 }
    wake.notifyAll

/-- One admission point: observe the transport's end, then the deadline, then
fetch one batch for the free capacity and dispatch its deliveries.

This is the only place a fetch is issued, so it is also the only place a new
batch can be admitted; a close that arrives while handlers run is observed as
soon as a slot frees, and a deadline that passes then stops admission before
another request is published.  Close is checked first so it wins a tie with the
deadline, and a fetch that fails after the transport ended is that end rather
than a transport failure.  A batch's deliveries are admitted before its ending
status is interpreted, so a batch that returned both is processed rather than
rejected; a failing status is held until those deliveries have drained.  Returns
whether the loop should keep going.

`ended`, both clock reads and `fetch` are `Ops` callbacks that run before any
delivery of the new batch is admitted.  A raise from one of them is recorded as
`Failure.raised` and stops admission exactly like a returned failure, so the
loop still drains the work it had already accepted; a clock raise after the
fetch has returned is not papered over with a guessed admission time, and that
batch's deliveries are left unadmitted. -/
private def fetchOnce {Client Error : Type} (ops : Ops Client Error)
    (client : Client) (config : Config)
    (handler : AckAddress → Nats.Msg → IO Outcome)
    (model : Std.Mutex (Model Error)) (wake : Std.Condvar)
    (capacity : Nat) : IO Bool := do
  match ← attempt (Error := Error) "ended" (ops.ended client) with
  | .error failure =>
    recordOutcome model (.error failure)
    return false
  | .ok (some cause) =>
    recordOutcome model (.ok (.closed cause))
    return false
  | .ok none =>
    match ← attempt (Error := Error) "nowMs" ops.nowMs with
    | .error failure =>
      recordOutcome model (.error failure)
      return false
    | .ok nowMs =>
      if config.deadlineMs ≤ nowMs then
        recordOutcome model (.ok .deadline)
        return false
      else
        let remainingMs := config.deadlineMs - nowMs
        let request : Fetch.FetchRequest :=
          { batch := capacity
            expires := some (remainingMs * 1_000_000) }
        match ← attempt (Error := Error) "fetch"
            (ops.fetch client request remainingMs) with
        | .error failure =>
          recordOutcome model (.error failure)
          return false
        | .ok (.error error) =>
          match ← attempt (Error := Error) "ended" (ops.ended client) with
          | .error failure => recordOutcome model (.error failure)
          | .ok (some cause) => recordOutcome model (.ok (.closed cause))
          | .ok none => recordOutcome model (.error (.transport error))
          return false
        | .ok (.ok batch) =>
          match ← attempt (Error := Error) "nowMs" ops.nowMs with
          | .error failure =>
            recordOutcome model (.error failure)
            return false
          | .ok admittedAtMs =>
            let admitted ← admit config model batch admittedAtMs
            for (record, message) in admitted do
              let _ ← IO.asTask
                (finishOne ops client config handler model wake
                  record.streamSeq record.address message)
              pure ()
            match batchFailure (Error := Error) batch with
            | some failure =>
              if batch.messages.isEmpty then
                recordOutcome model (.error failure)
              else
                recordPending model failure
              return false
            | none => return true

/-- The loop: decide whether to fetch, wait for a completion, or stop.

Only one fetch is issued at a time, and only when the window has free capacity,
so a completion is what paces the next request. -/
private partial def drive {Client Error : Type} (ops : Ops Client Error)
    (client : Client) (config : Config)
    (handler : AckAddress → Nats.Msg → IO Outcome)
    (model : Std.Mutex (Model Error)) (wake : Std.Condvar) : IO Unit := do
  let decision ← model.atomically do
    let current ← get
    if current.stop.isSome then
      return Decision.stop
    else if current.inFlight ≥ config.window then
      return Decision.wait
    else
      return Decision.fetch (config.window - current.inFlight)
  match decision with
  | .stop => pure ()
  | .wait =>
    model.atomicallyOnce wake
      (fun current => do
        let state ← current.get
        return state.stop.isSome || state.inFlight < config.window)
      (fun _ => pure ())
    drive ops client config handler model wake
  | .fetch capacity =>
    if ← fetchOnce ops client config handler model wake capacity then
      drive ops client config handler model wake
    else
      pure ()

/-- Run the pull loop on one client until the caller's deadline or the
transport ends, and report the typed end after the accepted work has drained.

The window must be at least one; a zero window is refused before any `Ops`
callback runs, because it could never admit a delivery and would wait without a
fetch to end it.  The deadline and the engine's `ackWait` are monotonic
milliseconds, and the loop reads them only through `Ops.nowMs`.

On a clean return every accepted handler task has finished and every settlement
attempt has completed: no local delivery is left unsettled.  A failure — a
fetch or settlement the transport refused, a raised handler, a delivery that
cannot be addressed, an `Ops` callback that raised, or an unexpected terminal
status — is reported instead of a clean end, and a settlement refused while the
drain was still running replaces the clean end the loop had already observed.
A terminal status that arrived with deliveries is interpreted after those
deliveries have drained, so it is reported here rather than dropping them.  The
client is not closed here; the caller owns it. -/
def run {Client Error : Type} (ops : Ops Client Error) (client : Client)
    (config : Config) (handler : AckAddress → Nats.Msg → IO Outcome) :
    IO (Except (Failure Error) End) := do
  if config.window == 0 then
    return .error (.protocol "the pull window must be at least one")
  else
    let model ← Std.Mutex.new
      ({ delivery := { pending := [], ackFloor := 0, deliveredSeqs := [] } }
        : Model Error)
    let wake ← Std.Condvar.new
    let _ ← drive ops client config handler model wake
    model.atomicallyOnce wake
      (fun current => do
        let state ← current.get
        return state.inFlight == 0)
      (fun _ => pure ())
    let (stop, pending) ← model.atomically do
      let current ← get
      return (current.stop, current.pending)
    match stop with
    | some outcome =>
      match outcome with
      | .error _ => return outcome
      | .ok _ =>
        match pending with
        | some failure => return .error failure
        | none => return outcome
    | none =>
      match pending with
      | some failure => return .error failure
      | none =>
        throw (IO.userError "the pull loop drained without a recorded reason")

end Pull
end Runtime
end JetStream
end Nats
