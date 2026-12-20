/-
  L6 and L7 — the LeanIn client's initial-retry control and its retry-budget
  exhaustion under withheld greetings.

  Actor: a LeanIn application caller using the public `Nats.Transport.LeanIn`
  connection (`Connection.startOn e config` through the test-only
  `Connection.Testing.startWithRecoveryClock e config recovery` seam on the
  worker's executor, `Connection.nextReconnectEvent?`,
  `Connection.flush`, `Connection.waitClosedDetailed` and `Connection.close`).

  Boundary: the public startup, lifecycle-event, flush and terminal-wait
  results, plus the loopback peer's accepted-connection count.

  L6 drives the same public start boundary in three row configurations against
  one loopback listener: with `retryOnFailedConnect := true` and a first
  attempt the peer closes before its greeting, the start returns `.ok client`,
  the caller pops `.reconnecting 1 .peerClosed`, releases exactly the recorded
  retry wait, sees `.reconnected` once the replacement's `INFO`/`CONNECT`/`PING`
  handshake completes, and completes a public flush; with the field omitted
  (default `false`) the same `.peerClosed` failure returns to the caller after
  exactly one accept; and with retry enabled against
  `INFO {"auth_required":true}` and no credential the start returns
  `.handshake .authRequired` after exactly one accept.

  L7 establishes one session, answers one caller flush, has the peer withhold
  the next flush's `PONG` and close, and then scripts two replacements that are
  accepted and withheld from a greeting until their own `connectTimeoutMs`
  deadline. With `maxReconnect := 2`, the caller consumes `.reconnecting 1`
  before releasing the first retry arm, each greeting deadline is released in
  turn, `.reconnecting 2` is consumed before the second retry arm, and the
  terminal lifecycle event is exactly `.closed (some .noServers) 2`; the peer
  accepted exactly three connections and no fourth attempt starts.

  Nothing here reaches a broker process, another host, or a clock the case does
  not release itself. The loopback sockets and the fake recovery clock exist
  only for the run, and the runtime loop is stopped on every path.

  Exit status: `0` every relation held; `1` an assertion failed, of which the
  decisive L6 form is the opt-in start returning a refusal instead of `.ok
  client`, and the decisive L7 form is the first `.reconnecting 1` assertion
  meeting the base client's terminal `.closed` event; `2` a setup or watchdog
  failure (an arm or event that never appeared, a start that did not settle, a
  raised action, or a failed teardown), which is not an observation of the
  scenario's outcome; `3` an invalid selector.
-/
import NatsTransport.LeanIn.Connection
import NatsTransportLeanInTest.ClientPeers

namespace NatsTransportLeanInTest.ContractReconnectPolicies

open LeanIn
open NatsTransportLeanInTest.ClientPeers

/-! ## Observation lines -/

/-- One relation of a scenario's `Then`, as the driver observed it. -/
private structure Relation where
  /-- The scenario ID the relation belongs to. -/
  tag : String
  /-- The relation's name. -/
  name : String
  /-- Whether it holds. -/
  holds : Bool
  /-- What the driver observed. -/
  detail : String

private def Relation.render (relation : Relation) : String :=
  s!"CLIENT|{relation.tag}|{relation.name}|{if relation.holds then "PASS" else "FAIL"}|{relation.detail}"

private def relation (tag name : String) (holds : Bool) (detail : String) : Relation :=
  { tag, name, holds, detail }

private def emitRelations (relations : List Relation) : IO Unit := do
  for relation in relations do
    IO.println (Relation.render relation)

/-- Report a run that could not reach its observations. -/
private def setupFailure (message : String) : IO UInt32 := do
  IO.eprintln s!"CLIENT|setup|{message}"
  (← IO.getStdout).flush
  return 2

/-- The worst status of a family of relations: a failed assertion is `1`. -/
private def relationsStatus (relations : List Relation) : UInt32 :=
  if relations.all (fun relation => relation.holds) then 0 else 1

/-! ## Rendering the values the relations read -/

/-- A typed client failure as its words. -/
private def describe (error : Nats.Transport.LeanIn.ConnectionError) : String :=
  error.message

/-- A lifecycle status in words, so a mismatch shows what was returned. -/
private def renderStatus : Nats.Transport.LeanIn.ReconnectStatus → String
  | .reconnecting attempt cause =>
    s!"reconnecting attempt {attempt} after {describe cause}"
  | .reconnected => "reconnected"
  | .closed none attempts => s!"closed cleanly after {attempts} attempt(s)"
  | .closed (some cause) attempts =>
    s!"closed ({describe cause}) after {attempts} attempt(s)"

private def renderEvent (event : Nats.Transport.LeanIn.ReconnectEvent) : String :=
  renderStatus event.status

/-! ## Running one family on its own loop -/

/-- Reveal a client computation's typed failure as its `Except` value. -/
private def captureClient {α : Type}
    (a : Task.EAsync Nats.Transport.LeanIn.ConnectionError α) :
    Task.EAsync IO.Error (Except Nats.Transport.LeanIn.ConnectionError α) :=
  ⟨fun k ctx => a.step (fun result ctx' => k (.ok result) ctx') ctx⟩

private def liftIOAsync {α : Type} (act : IO α) : Task.EAsync IO.Error α :=
  Task.EAsync.ofAsync (Task.Async.ofIO act)

private def stopRuntime (tag : String) : IO Unit := do
  try Runtime.Io.stop
  catch error =>
    throw (IO.userError s!"{tag}: the runtime loop could not be stopped: {error}")

/-- Run one scenario on a fresh executor and stop its loop on every path. -/
private def runClient {α : Type} (tag : String)
    (body : (executor : Runtime.Executor 1024) → Task.EAsync IO.Error α) :
    IO (Except IO.Error α) := do
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome ← try Runtime.run executor (body executor) finally stopRuntime tag
  pure outcome

/-- Await a handle under a wall-clock bound; `none` is the bound winning. The
bound only keeps a missing event from hanging the run. -/
private def awaitHandle {α : Type} (clock : Runtime.Clock) (milliseconds : Nat)
    (handle : Task.Task α) : Task.EAsync IO.Error (Option α) := do
  match ← Task.EAsync.ofAsync
      (Runtime.Time.withTimeout clock
        (Std.Time.Millisecond.Offset.ofNat milliseconds) (Task.Async.await handle)) with
  | none => pure none
  | some value => pure (some value)

/-! ## The fake recovery clock

LeanIn's recovery reads a duration from the clock: a retry wait is the fixed
wait plus the sampled jitter, and a replacement's greeting deadline is the
connection budget. The fake clock therefore classifies each duration against
the two configured values, records the classification in order, and parks the
wait on an arm the driver releases by kind and ordinal. The reading is a fixed
zero, and jitter is zero, so no recovery decision reads a wall clock.
-/

/-- What a recorded arm is for, classified by the duration the client asked to
sleep. -/
private inductive ArmKind where
  /-- The fixed retry wait plus a zero jitter sample. -/
  | retry
  /-- A replacement's greeting deadline, the configured connection budget. -/
  | greeting
  /-- A duration neither configured value explains. -/
  | unexpected
  deriving BEq

/-- One armed wait: the semaphore the driver releases and its identity. -/
private structure Arm where
  /-- Releasing this wakes the parked wait. -/
  gate : Task.Sync.Semaphore
  /-- Whether this is a retry wait, a greeting deadline or neither. -/
  kind : ArmKind
  /-- The position among arms of the same kind, from zero. -/
  ordinal : Nat

/-- The clock's guarded state: the arms not yet released and the next ordinal
of each kind. -/
private structure PolicyClockState where
  /-- The arms awaiting release, in arm order. -/
  pending : List Arm := []
  /-- The next retry ordinal. -/
  nextRetry : Nat := 0
  /-- The next greeting ordinal. -/
  nextGreeting : Nat := 0
  /-- The next unexpected duration's ordinal. -/
  nextUnexpected : Nat := 0

/-- The fake clock: the two durations it classifies against, the guarded arms,
and every classification it recorded, in order. -/
private structure PolicyClock where
  /-- The client's fixed retry wait, in milliseconds. -/
  retryWaitMs : Nat
  /-- The client's replacement greeting deadline, in milliseconds. -/
  connectTimeoutMs : Nat
  /-- The fixed monotonic reading, so the retry duration is deterministic. -/
  now : IO.Ref Nat
  /-- The arms awaiting release and the ordinal counters. -/
  state : Std.Mutex PolicyClockState
  /-- Every arm's classification, in order, for the duration relation. -/
  recorded : IO.Ref (List String)

private def PolicyClock.new (retryWaitMs connectTimeoutMs : Nat) : IO PolicyClock := do
  return { retryWaitMs, connectTimeoutMs, now := ← IO.mkRef 0,
           state := ← Std.Mutex.new {}, recorded := ← IO.mkRef [] }

private def ArmKind.render : ArmKind → String
  | .retry => "retry"
  | .greeting => "greeting"
  | .unexpected => "unexpected"

/-- Classify one duration, allocate its arm and record it. -/
private def PolicyClock.arm (clock : PolicyClock)
    (duration : Std.Time.Millisecond.Offset) : IO Task.Sync.Semaphore := do
  let classified ← clock.state.atomically do
    let state ← get
    if duration == Std.Time.Millisecond.Offset.ofNat clock.retryWaitMs then do
      let ordinal := state.nextRetry
      set { state with nextRetry := ordinal + 1, pending := state.pending }
      return (ArmKind.retry, ordinal)
    else if duration == Std.Time.Millisecond.Offset.ofNat clock.connectTimeoutMs then do
      let ordinal := state.nextGreeting
      set { state with nextGreeting := ordinal + 1 }
      return (ArmKind.greeting, ordinal)
    else do
      let ordinal := state.nextUnexpected
      set { state with nextUnexpected := ordinal + 1 }
      return (ArmKind.unexpected, ordinal)
  let (kind, ordinal) := classified
  let gate ← Task.Sync.Semaphore.new 0
  clock.state.atomically do
    let state ← get
    set { state with
          pending := state.pending ++
            [({ gate := gate, kind := kind, ordinal := ordinal } : Arm)] }
  clock.recorded.modify (· ++ [kind.render])
  pure gate

/-- Take the arm of `kind` with `ordinal`, if it has been armed. -/
private def PolicyClock.takeArm (clock : PolicyClock) (kind : ArmKind)
    (ordinal : Nat) : IO (Option Task.Sync.Semaphore) :=
  clock.state.atomically do
    let state ← get
    match state.pending.find? (fun arm => arm.kind == kind && arm.ordinal == ordinal) with
    | none => return (none : Option Task.Sync.Semaphore)
    | some arm =>
      set { state with pending := state.pending.filter fun candidate =>
        !(candidate.kind == kind && candidate.ordinal == ordinal) }
      return (some arm.gate)

/-- The clock a client is started with. -/
private def PolicyClock.recoveryClock (clock : PolicyClock) :
    Nats.Transport.LeanIn.Connection.Testing.RecoveryClock :=
  { nowMs := clock.now.get
    sleep := fun duration => do
      let gate ← Task.Async.ofIO (clock.arm duration)
      Task.Sync.Semaphore.acquire gate
    jitterBelow := fun _ => pure 0 }

/-- Poll for the named arm and release it, parking on the live clock between
polls so the run's own tasks make progress. -/
private partial def awaitArmUntil (clock : Runtime.Clock) (policy : PolicyClock)
    (push : Task.Item → BaseIO Unit) (kind : ArmKind) (ordinal : Nat) (deadline : Nat) :
    Task.EAsync IO.Error Bool := do
  match ← liftIOAsync (policy.takeArm kind ordinal) with
  | some gate => do
    Task.EAsync.ofAsync (Task.Async.ofIO (Task.Sync.Semaphore.release gate push))
    pure true
  | none =>
    let now ← liftIOAsync IO.monoMsNow
    if now ≥ deadline then pure false
    else do
      Task.EAsync.ofAsync
        (Runtime.Time.sleep clock (Std.Time.Millisecond.Offset.ofNat 5))
      awaitArmUntil clock policy push kind ordinal deadline

/-- Release the arm of `kind` with `ordinal`; `false` means it was never armed
within the bound. -/
private def awaitArm (clock : Runtime.Clock) (policy : PolicyClock) (kind : ArmKind)
    (ordinal : Nat) (milliseconds : Nat) : Task.EAsync IO.Error Bool := do
  let deadline ← liftIOAsync (do return (← IO.monoMsNow) + milliseconds)
  let push ← Task.EAsync.ofAsync Task.Async.push
  awaitArmUntil clock policy push kind ordinal deadline

/-- The arm classifications the client recorded, in order. -/
private def PolicyClock.recordedKinds (clock : PolicyClock) : IO (List String) :=
  clock.recorded.get

/-! ## Waiting on the public surfaces -/

/-- Pop the next lifecycle event, polling under the supplied wall-clock bound.
A `none` is a setup failure: an absent event is never the scenario's outcome. -/
private partial def awaitEventUntil (clock : Runtime.Clock)
    (connection : Nats.Transport.LeanIn.Connection) (deadline : Nat) :
      Task.EAsync IO.Error (Option Nats.Transport.LeanIn.ReconnectEvent) := do
  match ← liftIOAsync (Nats.Transport.LeanIn.Connection.nextReconnectEvent? connection) with
  | some event => pure (some event)
  | none =>
    let now ← liftIOAsync IO.monoMsNow
    if now ≥ deadline then pure none
    else do
      Task.EAsync.ofAsync
        (Runtime.Time.sleep clock (Std.Time.Millisecond.Offset.ofNat 5))
      awaitEventUntil clock connection deadline

private def awaitEvent (clock : Runtime.Clock)
    (connection : Nats.Transport.LeanIn.Connection) (milliseconds : Nat) :
    Task.EAsync IO.Error (Option Nats.Transport.LeanIn.ReconnectEvent) := do
  let deadline ← liftIOAsync (do return (← IO.monoMsNow) + milliseconds)
  awaitEventUntil clock connection deadline

/-- Wait until the peer has accepted at least `atLeast` connections, parking on
the live clock between polls. -/
private partial def awaitAcceptsUntil (clock : Runtime.Clock) (peer : PolicyPeer)
    (atLeast : Nat) (deadline : Nat) : Task.EAsync IO.Error Bool := do
  let accepted ← liftIOAsync (peer.accepted)
  if accepted ≥ atLeast then pure true
  else
    let now ← liftIOAsync IO.monoMsNow
    if now ≥ deadline then pure false
    else do
      Task.EAsync.ofAsync
        (Runtime.Time.sleep clock (Std.Time.Millisecond.Offset.ofNat 5))
      awaitAcceptsUntil clock peer atLeast deadline

private def awaitAccepts (clock : Runtime.Clock) (peer : PolicyPeer) (atLeast : Nat)
    (milliseconds : Nat) : Task.EAsync IO.Error Bool := do
  let deadline ← liftIOAsync (do return (← IO.monoMsNow) + milliseconds)
  awaitAcceptsUntil clock peer atLeast deadline

/-- Await the public start under a bounded guard.  A task that does not settle
is a setup failure, never the scenario's outcome. -/
private def startBounded {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (clock : Runtime.Clock)
    (recovery : Nats.Transport.LeanIn.Connection.Testing.RecoveryClock)
    (config : Nats.Transport.LeanIn.Connection.Config) :
    Task.EAsync IO.Error
      (Except String (Except Nats.Transport.LeanIn.ConnectionError
        Nats.Transport.LeanIn.Connection)) := do
  let task ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Connection.Testing.startWithRecoveryClock
      executor config recovery))
  match ← awaitHandle clock 15000 task with
  | none =>
    pure (.error
      "the public start did not settle within the bounded guard; the scenario's outcome was not observed")
  | some (.error error) => pure (.error s!"the public start raised {error}")
  | some (.ok started) => pure (.ok started)

/-- Close a client once, reporting a failed release as a setup detail. An ended
client's own typed closed refusal is the expected answer to that close. -/
private def closeClient (connection : Nats.Transport.LeanIn.Connection) :
    Task.EAsync IO.Error (Option String) := do
  match ← captureClient (Nats.Transport.LeanIn.Connection.close connection) with
  | .ok () => pure none
  | .error error =>
    match error with
    | .command (.phase (.closed _)) => pure none
    | .peerClosed => pure none
    | .noServers => pure none
    | _ => pure (some s!"teardown: Connection.close returned {describe error}")

/-! ## L6 — the initial-retry controls -/

/-- The retry wait the scenarios configure for the initial-retry row: the
client's own default fixed wait, with a zero jitter sample. -/
private def l6RetryWaitMs : Nat :=
  ({} : Nats.Transport.LeanIn.Connection.Config).reconnectWaitMs

/-- The connection budget the scenarios configure.  It is distinct from the
retry wait, so the fake clock can tell a greeting deadline from a retry arm. -/
private def l6ConnectTimeoutMs : Nat := 5000

/-- The shared configuration for one row: a local plaintext listener. It names
only the endpoint and the attempt bound, so the reconnect controls keep their
public defaults unless a row opts in. -/
private def policyConfig (port : UInt16) : Nats.Transport.LeanIn.Connection.Config :=
  { endpoint := .tcp "127.0.0.1" port 65536, connectTimeoutMs := l6ConnectTimeoutMs }

/-- The same configuration with an initial retry opted in explicitly. -/
private def retryingConfig (port : UInt16) : Nats.Transport.LeanIn.Connection.Config :=
  { policyConfig port with retryOnFailedConnect := true }

/-- L6's opt-in row: the peer closes attempt one before its greeting, so the
retry-enabled start must return a live client. -/
private def l6OptIn {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : PolicyPeer) (clock : Runtime.Clock) :
    Task.EAsync IO.Error (List Relation) := do
  let policy ← liftIOAsync (PolicyClock.new l6RetryWaitMs l6ConnectTimeoutMs)
  let before ← liftIOAsync (peer.accepted)
  liftIOAsync (peer.selectRow 0)
  match ← startBounded executor clock policy.recoveryClock (retryingConfig peer.port) with
  | .error detail => throw (IO.userError detail)
  | .ok (.error error) =>
    pure [relation "L6" "opt-in-start-live" false
      s!"the retry-enabled public start returned {describe error} instead of .ok client with .reconnecting 1"]
  | .ok (.ok client) => do
    let startRelation := relation "L6" "opt-in-start-live" true
      "the retry-enabled public start returned a live client after the retry-eligible .peerClosed attempt"
    match ← awaitEvent clock client 5000 with
    | none =>
      throw (IO.userError
        "the client reported no lifecycle event after entering the initial retry; the scenario's outcome was not observed")
    | some event =>
      let eventHolds :=
        match event.status with
        | .reconnecting 1 .peerClosed => true
        | _ => false
      let eventRelation := relation "L6" "opt-in-reconnecting-1" eventHolds
        s!"the first lifecycle event was {renderEvent event} (coalesced {event.coalescedEvents})"
      if !eventHolds then do
        let _ ← closeClient client
        pure [startRelation, eventRelation]
      else do
        match ← awaitArm clock policy .retry 0 5000 with
        | false => do
          let arms ← liftIOAsync (policy.recordedKinds)
          throw (IO.userError
            s!"the retry-enabled start armed no retry wait (arms recorded: {arms}); the scenario's outcome was not observed")
        | true => do
          let armRelation := relation "L6" "opt-in-retry-arm" true
            s!"the client armed the {l6RetryWaitMs} ms fixed retry wait with a zero jitter sample"
          if !(← awaitAccepts clock peer (before + 2) 10000) then do
            let accepted ← liftIOAsync (peer.accepted)
            throw (IO.userError
              s!"the peer accepted {accepted} connections after the released retry; the replacement connection was not observed")
          match ← awaitEvent clock client 10000 with
          | none =>
            throw (IO.userError
              "the .reconnected event did not appear within the bounded guard; the scenario's outcome was not observed")
          | some replacement =>
            let reconnectedHolds :=
              match replacement.status with
              | .reconnected => true
              | _ => false
            let reconnectedRelation := relation "L6" "opt-in-reconnected" reconnectedHolds
              s!"the lifecycle event after the released retry was {renderEvent replacement} (coalesced {replacement.coalescedEvents})"
            if !reconnectedHolds then do
              let _ ← closeClient client
              pure [startRelation, eventRelation, armRelation, reconnectedRelation]
            else do
              match ← captureClient (Nats.Transport.LeanIn.Connection.flush client 5000) with
              | .error error => do
                let _ ← closeClient client
                pure [startRelation, eventRelation, armRelation, reconnectedRelation,
                  relation "L6" "opt-in-flush" false
                    s!"the public flush after the replacement failed: {describe error}"]
              | .ok () => do
                let accepted ← liftIOAsync (peer.accepted)
                let arms ← liftIOAsync (policy.recordedKinds)
                let _ ← closeClient client
                pure [startRelation, eventRelation, armRelation, reconnectedRelation,
                  relation "L6" "opt-in-flush" true
                    "the public Connection.flush completed after the replacement's handshake",
                  relation "L6" "opt-in-two-accepts" (accepted == before + 2)
                    s!"the peer accepted {accepted} connection(s): the initial attempt and the replacement",
                  relation "L6" "opt-in-arms" (arms == ["retry", "greeting"])
                    s!"the client armed {arms} in order: one retry wait and the replacement's greeting deadline"]

/-- L6's default row: the omitted field must not retry. -/
private def l6Default {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : PolicyPeer) (clock : Runtime.Clock) :
    Task.EAsync IO.Error (List Relation) := do
  let policy ← liftIOAsync (PolicyClock.new l6RetryWaitMs l6ConnectTimeoutMs)
  let before ← liftIOAsync (peer.accepted)
  liftIOAsync (peer.selectRow 1)
  match ← startBounded executor clock policy.recoveryClock (policyConfig peer.port) with
  | .error detail => throw (IO.userError detail)
  | .ok (.error error) =>
    match error with
    | .peerClosed => do
      let observed ← liftIOAsync (peer.accepted)
      let arms ← liftIOAsync (policy.recordedKinds)
      pure [relation "L6" "default-start-refused" true
              "the default public start returned .peerClosed after one attempt",
            relation "L6" "default-one-attempt" (observed == before + 1)
              s!"the peer's accept count was {before} before the call and {observed} when it returned; this row made exactly one attempt",
            relation "L6" "default-no-retry-arm" (arms == [])
              s!"the fake clock had recorded {arms} when the refused default start returned"]
    | _ =>
      pure [relation "L6" "default-start-refused" false
        s!"the default public start returned {describe error}, not the retry-eligible .peerClosed failure"]
  | .ok (.ok client) => do
    let relation := relation "L6" "default-start-refused" false
      "the default public start returned a live client although retryOnFailedConnect is false"
    match ← closeClient client with
    | some note => throw (IO.userError note)
    | none => pure [relation]

/-- L6's terminal-auth row: retry is enabled, but the refusal needs a credential
the caller did not supply. -/
private def l6Auth {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : PolicyPeer) (clock : Runtime.Clock) :
    Task.EAsync IO.Error (List Relation) := do
  let policy ← liftIOAsync (PolicyClock.new l6RetryWaitMs l6ConnectTimeoutMs)
  let before ← liftIOAsync (peer.accepted)
  liftIOAsync (peer.selectRow 2)
  match ← startBounded executor clock policy.recoveryClock (retryingConfig peer.port) with
  | .error detail => throw (IO.userError detail)
  | .ok (.error error) =>
    let holds :=
      match error with
      | .handshake .authRequired => true
      | _ => false
    if !holds then
      pure [relation "L6" "auth-start-refused" false
        s!"the retry-enabled public start returned {describe error}, not .handshake .authRequired"]
    else do
      let observed ← liftIOAsync (peer.accepted)
      let arms ← liftIOAsync (policy.recordedKinds)
      pure [relation "L6" "auth-start-refused" true
              "the retry-enabled public start returned .handshake .authRequired",
            relation "L6" "auth-one-attempt" (observed == before + 1)
              s!"the peer's accept count was {before} before the call and {observed} when it returned; this terminal refusal made exactly one attempt",
            relation "L6" "auth-no-retry-arm" (arms == [])
              s!"the fake clock had recorded {arms} when the terminal-auth start returned"]
  | .ok (.ok client) => do
    let relation := relation "L6" "auth-start-refused" false
      "the retry-enabled public start returned a live client, not .error (.handshake .authRequired)"
    match ← closeClient client with
    | some note => throw (IO.userError note)
    | none => pure [relation]

/-- L6: the same public start boundary in three configurations, opt-in first so
the retry lifecycle is observed before the two terminal rows. -/
private def l6Body {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let peer ← liftIOAsync (PolicyPeer.start .initialRetry)
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let optIn ← l6OptIn executor peer clock
  let default ← l6Default executor peer clock
  let auth ← l6Auth executor peer clock
  pure (optIn ++ default ++ auth)

/-- Run L6 and report each relation, then the family's outcome. -/
def runL6 : IO UInt32 := do
  match ← runClient "L6" l6Body with
  | .error error => setupFailure s!"L6: {error}"
  | .ok relations => do
    emitRelations relations
    let status := relationsStatus relations
    IO.println s!"CLIENT|result|{if status == 0 then "PASS" else "FAIL"}|L6"
    pure status

/-! ## L7 — the retry budget's exhaustion -/

/-- The fixed retry wait L7 configures; it is distinct from the greeting
deadline, so the fake clock can tell the two arms apart. -/
private def l7RetryWaitMs : Nat := 17

/-- The replacement greeting deadline L7 configures. -/
private def l7ConnectTimeoutMs : Nat := 5000

/-- The terminal wait's own bound.  It is a harness bound, not a deadline. -/
private def l7WaitBoundMs : Nat := 15000

/-- The refusal the second flush reports when the established session is lost
under it: any typed error settles the barrier, and the driver never binds its
text. -/
private def l7Body {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let policy ← liftIOAsync (PolicyClock.new l7RetryWaitMs l7ConnectTimeoutMs)
  let peer ← liftIOAsync (PolicyPeer.start .deadlineExhaustion)
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let config : Nats.Transport.LeanIn.Connection.Config :=
    { endpoint := .tcp "127.0.0.1" peer.port 65536
      connectTimeoutMs := l7ConnectTimeoutMs
      allowReconnect := true
      maxReconnect := 2
      reconnectWaitMs := l7RetryWaitMs }
  match ← startBounded executor clock policy.recoveryClock config with
  | .error detail => throw (IO.userError detail)
  | .ok (.error error) =>
    pure [relation "L7" "initial-start-live" false
      s!"the initial public start against the loopback peer was refused: {describe error}"]
  | .ok (.ok client) => do
    let startRelation := relation "L7" "initial-start-live" true
      "the initial public start completed against the loopback peer"
    -- The first caller flush is answered; it is the loss barrier's precondition.
    match ← captureClient (Nats.Transport.LeanIn.Connection.flush client 5000) with
    | .error error =>
      throw (IO.userError
        s!"the first public flush was refused ({describe error}); the loss barrier was not observed")
    | .ok () => do
      let barrierRelation := relation "L7" "established-flush" true
        "the first public flush was acknowledged by the initial session"
      let barrier ← Task.MonadAsync.spawn
        (captureClient (Nats.Transport.LeanIn.Connection.flush client 5000))
      match ← awaitHandle clock l7WaitBoundMs barrier with
      | none =>
        throw (IO.userError
          "the loss-barrier flush did not settle within the bounded guard; the scenario's outcome was not observed")
      | some (.error error) =>
        throw (IO.userError s!"the loss-barrier flush raised {error}")
      | some (.ok (.ok ())) =>
        throw (IO.userError
          "the peer acknowledged the loss-barrier flush instead of closing the carrier")
      | some (.ok (.error _)) => do
        match ← awaitEvent clock client 5000 with
        | none =>
          throw (IO.userError
            "the client reported no lifecycle event after the established loss; the scenario's outcome was not observed")
        | some event =>
          let firstHolds :=
            match event.status with
            | .reconnecting 1 .peerClosed => true
            | _ => false
          let firstRelation := relation "L7" "reconnecting-1" firstHolds
            s!"the first lifecycle event after the established loss was {renderEvent event} (coalesced {event.coalescedEvents})"
          if !firstHolds then do
            let _ ← closeClient client
            pure [startRelation, barrierRelation, firstRelation]
          else do
            match ← awaitArm clock policy .retry 0 5000 with
            | false =>
              throw (IO.userError
                "the client armed no first retry wait; the scenario's outcome was not observed")
            | true => do
              let arm1Relation := relation "L7" "retry-arm-1" true
                s!"the first retry wait was the configured {l7RetryWaitMs} ms with a zero jitter sample"
              if !(← awaitAccepts clock peer 2 10000) then do
                let observed ← liftIOAsync (peer.accepted)
                throw (IO.userError
                  s!"the peer accepted {observed} connection(s) after the first retry; the first replacement was not observed")
              match ← awaitArm clock policy .greeting 0 10000 with
              | false =>
                throw (IO.userError
                  "the first replacement armed no greeting deadline; the scenario's outcome was not observed")
              | true => do
                let greeting1Relation := relation "L7" "greeting-deadline-1" true
                  s!"the first replacement's greeting deadline was the configured {l7ConnectTimeoutMs} ms"
                match ← awaitEvent clock client 10000 with
                | none =>
                  throw (IO.userError
                    "the second .reconnecting event did not appear within the bounded guard; the scenario's outcome was not observed")
                | some second =>
                  let secondHolds :=
                    match second.status with
                    | .reconnecting 2 (.connectTimeout ms) => ms == l7ConnectTimeoutMs
                    | _ => false
                  let secondRelation := relation "L7" "reconnecting-2" secondHolds
                    s!"the lifecycle event after the first replacement's deadline was {renderEvent second} (coalesced {second.coalescedEvents})"
                  if !secondHolds then do
                    let _ ← closeClient client
                    pure [startRelation, barrierRelation, firstRelation, arm1Relation,
                      greeting1Relation, secondRelation]
                  else do
                    match ← awaitArm clock policy .retry 1 5000 with
                    | false =>
                      throw (IO.userError
                        "the client armed no second retry wait; the scenario's outcome was not observed")
                    | true => do
                      let arm2Relation := relation "L7" "retry-arm-2" true
                        s!"the second retry wait was the configured {l7RetryWaitMs} ms with a zero jitter sample"
                      if !(← awaitAccepts clock peer 3 10000) then do
                        let observed ← liftIOAsync (peer.accepted)
                        throw (IO.userError
                          s!"the peer accepted {observed} connection(s) after the second retry; the second replacement was not observed")
                      match ← awaitArm clock policy .greeting 1 10000 with
                      | false =>
                        throw (IO.userError
                          "the second replacement armed no greeting deadline; the scenario's outcome was not observed")
                      | true => do
                        let greeting2Relation := relation "L7" "greeting-deadline-2" true
                          s!"the second replacement's greeting deadline was the configured {l7ConnectTimeoutMs} ms"
                        match ← awaitEvent clock client 10000 with
                        | none =>
                          throw (IO.userError
                            "the terminal lifecycle event did not appear within the bounded guard; the scenario's outcome was not observed")
                        | some terminal =>
                          let terminalHolds :=
                            match terminal.status with
                            | .closed (some .noServers) 2 => true
                            | _ => false
                          let terminalRelation := relation "L7" "terminal-closed" terminalHolds
                            s!"the terminal lifecycle event was {renderEvent terminal} (coalesced {terminal.coalescedEvents})"
                          if !terminalHolds then do
                            let _ ← closeClient client
                            pure [startRelation, barrierRelation, firstRelation,
                              arm1Relation, greeting1Relation, secondRelation, arm2Relation,
                              greeting2Relation, terminalRelation]
                          else do
                            let accepted ← liftIOAsync (peer.accepted)
                            let arms ← liftIOAsync (policy.recordedKinds)
                            let acceptsRelation :=
                              relation "L7" "three-accepts" (accepted == 3)
                                s!"when the terminal event appeared the peer had accepted {accepted} connection(s): the initial session and the two replacements"
                            let armsRelation := relation "L7" "arms-in-order"
                              (arms == ["retry", "greeting", "retry", "greeting"])
                              s!"when the terminal event appeared the client had armed {arms}"
                            let waited ← Task.MonadAsync.spawn
                              (captureClient
                                (Nats.Transport.LeanIn.Connection.waitClosedDetailed client))
                            match ← awaitHandle clock l7WaitBoundMs waited with
                            | none =>
                              throw (IO.userError
                                "Connection.waitClosedDetailed did not settle within the bounded guard; the scenario's outcome was not observed")
                            | some (.error error) =>
                              throw (IO.userError s!"Connection.waitClosedDetailed raised {error}")
                            | some (.ok (.error error)) =>
                              throw (IO.userError
                                s!"Connection.waitClosedDetailed was refused: {describe error}")
                            | some (.ok (.ok cause)) => do
                              let waitedRelation := relation "L7" "wait-closed-detailed"
                                (match cause with
                                 | some .noServers => true
                                 | _ => false)
                                s!"Connection.waitClosedDetailed returned {(cause.map describe).getD "none"}"
                              let _ ← closeClient client
                              pure [startRelation, barrierRelation, firstRelation,
                                arm1Relation, greeting1Relation, secondRelation, arm2Relation,
                                greeting2Relation, terminalRelation, acceptsRelation,
                                armsRelation, waitedRelation]

/-- Run L7 and report each relation, then the family's outcome. -/
def runL7 : IO UInt32 := do
  match ← runClient "L7" l7Body with
  | .error error => setupFailure s!"L7: {error}"
  | .ok relations => do
    emitRelations relations
    let status := relationsStatus relations
    IO.println s!"CLIENT|result|{if status == 0 then "PASS" else "FAIL"}|L7"
    pure status

/-! ## The selector family -/

/-- The family's entry point: no subselector runs both scenarios, `l6` runs L6
and `l7` runs L7. -/
def run (args : List String) : IO UInt32 :=
  match args with
  | [] => do
    let first ← runL6
    let second ← runL7
    if first == 2 || second == 2 then pure 2
    else if first == 1 || second == 1 then pure 1
    else pure 0
  | ["l6"] => runL6
  | ["l7"] => runL7
  | selector => do
    IO.eprintln s!"client-contract|setup|unknown reconnect-controls selector {selector}"
    pure 3

end NatsTransportLeanInTest.ContractReconnectPolicies
