/-
  WS24 and WS25 — the WS client's initial-retry control and its retry-budget
  exhaustion under withheld greetings.

  Actor: a NATS application caller using the public `Nats.Transport.WS` client
  (`Client.start` through the test-only `Client.Testing.startWithRecoveryClock`
  seam, `Client.nextReconnectEvent?`, and `Client.flush`).

  Boundary: the public startup, lifecycle-event and flush results, plus the
  loopback peer's accepted-connection count.

  WS24 drives the same public start boundary in three configurations: with
  `retryOnFailedConnect := true` against an upgrade whose `INFO` is withheld to
  the fake greeting deadline, the start returns `.ok client`, the caller pops
  `.reconnecting 1`, releases the retry wait, sees `.reconnected` on the
  replacement and completes a public flush; with the field omitted (default
  `false`) the same deadline returns the typed public failure after exactly one
  accept; and with retry enabled against a complete
  `INFO {"auth_required":true}` and no credentials the start returns
  `.handshake .authRequired` after exactly one accept.

  WS25 establishes one session, has the peer drop it, and then scripts two
  replacements that each complete the upgrade but withhold `INFO` to their own
  `connectTimeoutMs` deadline.  With `maxReconnect := 2`, the caller consumes
  `.reconnecting 1`, releases each arm in order, consumes `.reconnecting 2`,
  and observes the terminal `.closed (some .noServers) 2`.  One mutex-protected
  detector reads the fake clock's total scheduled retry arms and pending retry
  ordinals; it is positively controlled before each retry release and required
  to read the released count with nothing pending at the terminal event and
  again after the full bounded peer-accept observation.  The peer's accept
  counter is required to read exactly one connection before the first retry
  wait is released, exactly two before the first replacement's greeting
  deadline, exactly three before the second replacement's, and exactly three
  both at the terminal event and after the full bounded post-terminal window,
  which never ends early; no fourth attempt starts.

  Nothing here reaches a broker process, another host, or a clock the case does
  not release itself.  The loopback socket and the fake recovery clock exist
  only for the run; every peer is stopped in a `finally` path and every client
  is closed in its own.

  Exit status: `0` every relation held; `1` an assertion failed, of which the
  decisive WS24 form is the opt-in start returning a refusal instead of
  `.ok client`, and the decisive WS25 form is the first `.reconnecting 1`
  assertion meeting the base client's terminal `.closed` event; `2` a setup,
  positive-control or watchdog failure (an arm or event that never appeared, a
  start that did not settle, a raised action, or a failed teardown), which is
  not an observation of the scenario's outcome; `3` an invalid selector.
-/
import NatsTransport.WS.Client
import NatsTransportWsTest.ContractPeer
import Std.Async.Timer

open Nats.Transport.WS
open Nats.Transport.WS.Test
open Nats.Transport.WS.Test.Contract
open Std
open Std.Async

/-! ## The scenarios' names and fixed values -/

/-- The property WS24 states, as the line a run reports. -/
private def checkName24 : String :=
  "WS24: a ws client's initial-retry control decides whether a retry-eligible first handshake failure starts a retrying client"

/-- The property WS25 states, as the line a run reports. -/
private def checkName25 : String :=
  "WS25: a ws client exhausts its reconnect budget when every replacement misses its INFO deadline"

/-- The bound on one opening attempt's `INFO` wait, in milliseconds.  It is
distinct from the retry wait, so the fake clock can tell a greeting deadline
from a retry arm. -/
private def connectTimeoutMs : Nat := 5000

/-- The client's fixed retry wait, in milliseconds.  The fake clock samples zero
jitter, so every retry target is this many milliseconds past its reading. -/
private def retryWaitMs : Nat := 2000

/-- The flush's finite timeout.  The peer answers it, so it only bounds a lost
acknowledgement. -/
private def flushTimeoutMs : Nat := 5000

/-- The bound on any observation this check waits for.  It is a harness
watchdog, never a recovery deadline. -/
private def waitBoundMs : Nat := 5000

/-- The bound on the post-terminal peer-accept observation.  The check observes
the accept counter for this whole window, including after the third connection
is already present, so a fourth connection accepted later is still seen.  It
bounds only the peer-accept observation; it is never evidence about the fake
clock's retry arms, which the detector reads directly. -/
private def peerSettleMs : Nat := 250

/-- The complete greeting an authentication-required listener sends: one
`INFO` frame whose `auth_required` a no-credential session refuses. -/
private def authRequiredInfo : String := "INFO {\"auth_required\":true}\r\n"

/-- The retry-eligible failure a withheld initial greeting produces, derived
from the production rule `nowMs + connectTimeoutMs`. -/
private def infoDeadlineFailure : ClientError :=
  .transport s!"the server did not send its INFO within {connectTimeoutMs} ms"

/-- A client error with both its words and its structure, so a refusal's
explanation shows what was returned rather than only its text. -/
private def describe (error : ClientError) : String :=
  s!"{error.message} ({repr error})"

/-! ## The outcome's three kinds -/

/-- What one scenario observed.  An assertion is the scenario's own `Then`
failing; a setup failure means the run never reached it, and is therefore not
evidence about the behavior. -/
private inductive Result where
  /-- Every relation held. -/
  | passed
  /-- The scenario's own assertion failed. -/
  | assertion (detail : String)
  /-- Setup or a watchdog failed before the outcome was observed. -/
  | setup (detail : String)

/-- Report one scenario's outcome under its own name. -/
private def finish (name : String) (result : Result) : IO UInt32 := do
  match result with
  | .passed =>
    IO.println s!"PASS  {name}"
    (← IO.getStdout).flush
    return 0
  | .assertion detail =>
    IO.println s!"ASSERTION-FAILURE  {name}"
    for line in detail.splitOn "\n" do
      IO.println s!"      {line}"
    (← IO.getStdout).flush
    return 1
  | .setup detail =>
    IO.println s!"SETUP-FAILURE  {name}"
    for line in detail.splitOn "\n" do
      IO.println s!"      {line}"
    (← IO.getStdout).flush
    return 2

/-- Prefix a failure's detail with the row that observed it. -/
private def labelled (label : String) : Result → Result
  | .passed => .passed
  | .assertion detail => .assertion s!"{label}: {detail}"
  | .setup detail => .setup s!"{label}: {detail}"

/-- Report a cleanup failure beside the primary outcome rather than in place of
it: an assertion stays an assertion and a setup failure stays a setup failure,
each with the cleanup diagnostic appended; only a run that otherwise passed
becomes a teardown setup failure. -/
private def withCleanup (primary : Result) (cleanup : Option String) : Result :=
  match primary, cleanup with
  | .assertion detail, some note => .assertion s!"{detail}\n{note}"
  | .setup detail, some note => .setup s!"{detail}\n{note}"
  | .passed, some note => .setup note
  | _, none => primary

/-! ## The fake recovery clock

The client reads retry waits, jitter samples, and greeting deadlines from a
`RecoveryClock`.  This fake returns a fixed time, samples zero jitter, and
tracks every pending wait with its kind and ordinal under one mutex, so a check
releases exactly the arm it names and can read the retry arms scheduled so far:
a retry arm is the fixed retry wait past the fake reading, and a greeting
deadline is any other target.  An arm's ordinal is its position among arms of
the same kind and never changes, so releasing the first replacement's greeting
deadline does not renumber the second's.
-/

/-- What an armed wait is for.  A target one fixed retry wait past the fake
reading is a retry arm; every other target is a greeting deadline. -/
private inductive ArmKind where
  /-- A retry wait armed by the shared recovery policy. -/
  | retry
  /-- One opening attempt's bounded `INFO` wait. -/
  | greeting
  deriving BEq

/-- Render one reading of the retry-arm detector — the total scheduled retry
arms and the pending retry ordinals — so a mismatch shows the reading it
observed rather than only that it differed. -/
private def describeRetryArms (total : Nat) (pending : List Nat) : String :=
  s!"({total}, [{String.intercalate ", " (pending.map toString)}])"

/-- One armed wait: the promise the check releases, its absolute target, its
kind, and its position among arms of that kind. -/
private structure Arm where
  /-- Resolving this releases the wait. -/
  promise : IO.Promise Unit
  /-- The absolute target the client armed. -/
  target : Nat
  /-- Whether this is a retry wait or a greeting deadline. -/
  kind : ArmKind
  /-- The position among arms of the same kind, from zero. -/
  ordinal : Nat

/-- The clock's guarded state: the arms not yet released and the next ordinal
of each kind.  `nextRetry` is also the count of every retry arm scheduled so
far, because a retry ordinal is assigned once and never reused. -/
private structure ClockState where
  /-- The arms awaiting release, in arm order. -/
  pending : List Arm := []
  /-- The next retry ordinal, which is the number of retry arms scheduled so
  far. -/
  nextRetry : Nat := 0
  /-- The next greeting ordinal. -/
  nextGreeting : Nat := 0

/-- The fake clock: its fixed reading and its guarded arm state. -/
private structure FakeClock where
  /-- The fixed monotonic reading, so every target is deterministic. -/
  now : IO.Ref Nat
  /-- The arms awaiting release and the ordinal counters, all under one
  mutex. -/
  state : Std.Mutex ClockState

/-- A fresh fake clock, reading zero. -/
private def FakeClock.new : IO FakeClock := do
  let now ← IO.mkRef 0
  let state ← Std.Mutex.new ({ } : ClockState)
  return { now, state }

/-- A `Selector` that wins once `promise` is resolved. -/
private def promiseSelector (promise : IO.Promise Unit) : Selector Unit :=
  { tryFn := do
      if ← promise.isResolved then
        return some ()
      else
        return none
    registerFn := fun waiter => do
      BaseIO.chainTask promise.result? fun
        | none => pure ()
        | some _ =>
          let lose := pure ()
          let win target := target.resolve (.ok ())
          waiter.race lose win
    unregisterFn := pure () }

/-- Record a wait and return the selector the client races.  The ordinal is the
arm's position among arms of its kind, assigned once and never reused.  The
pending arm and its kind's ordinal counter advance in one guarded update, so a
reading never sees an arm without its ordinal. -/
private def FakeClock.waitUntil (clock : FakeClock) (target : Nat) : IO (Selector Unit) := do
  let now ← clock.now.get
  let kind : ArmKind :=
    if target ≥ now && target - now == retryWaitMs then .retry else .greeting
  let promise ← IO.Promise.new
  clock.state.atomically do
    let state : ClockState ← get
    match kind with
    | .retry =>
      let arm : Arm := { promise, target, kind, ordinal := state.nextRetry }
      set { state with
            pending := state.pending ++ [arm],
            nextRetry := state.nextRetry + 1 }
    | .greeting =>
      let arm : Arm := { promise, target, kind, ordinal := state.nextGreeting }
      set { state with
            pending := state.pending ++ [arm],
            nextGreeting := state.nextGreeting + 1 }
  return promiseSelector promise

/-- One coherent reading under the clock's mutex: how many retry arms it has
scheduled in total, and the ordinals of the retry arms still awaiting release.
Greeting deadlines are not part of this reading; the detector is about the retry
budget alone. -/
private def FakeClock.retryArms (clock : FakeClock) : IO (Nat × List Nat) :=
  clock.state.atomically do
    let state : ClockState ← get
    let pending := state.pending.filterMap fun arm =>
      if arm.kind == .retry then some arm.ordinal else none
    return (state.nextRetry, pending)

/-- Release the arm of `kind` with `ordinal`, returning its target.  A target
the client never armed is `none`, never a silently different wait. -/
private def FakeClock.release (clock : FakeClock) (kind : ArmKind) (ordinal : Nat) :
    IO (Option Nat) := do
  let selected ← clock.state.atomically do
    let state : ClockState ← get
    match state.pending.find? (fun arm => arm.kind == kind && arm.ordinal == ordinal) with
    | none => return (none : Option Arm)
    | some arm =>
      let remaining := state.pending.filter fun candidate =>
        !(candidate.kind == kind && candidate.ordinal == ordinal)
      set { state with pending := remaining }
      return (some arm)
  match selected with
  | none => return none
  | some arm =>
    IO.Promise.resolve () arm.promise
    return (some arm.target)

/-- Wait at most `milliseconds` for the named arm, releasing it if it appears. -/
private partial def FakeClock.awaitRelease (clock : FakeClock) (kind : ArmKind)
    (ordinal : Nat) (milliseconds : Nat) : IO (Option Nat) := do
  let deadline := (← IO.monoMsNow) + milliseconds
  let rec go : IO (Option Nat) := do
    match ← clock.release kind ordinal with
    | some target => return some target
    | none =>
      if (← IO.monoMsNow) ≥ deadline then
        return none
      else do
        sleepMillis 5
        go
  go

/-- The clock the client is started with. -/
private def FakeClock.recoveryClock (clock : FakeClock) : Client.Testing.RecoveryClock :=
  { nowMs := clock.now.get
    waitUntil := clock.waitUntil
    jitterBelow := fun _ => pure 0 }

/-! ## The scripted loopback peer

Each accepted connection gets a number in acceptance order, and a script
speaks that connection's dialogue.  Numbering at dialogue entry is the accept
counter: it is a positive detector, because the same counter observes the
initial accept the scenario requires.
-/

/-- A running peer: its listener and how many connections it accepted. -/
private structure PolicyPeer where
  /-- The listener, which also names the port the OS chose. -/
  server : Peer.Server
  /-- How many connections the peer accepted, in acceptance order. -/
  accepted : IO.Ref Nat

/-- The loopback port the peer listens on. -/
private def PolicyPeer.port (peer : PolicyPeer) : UInt16 :=
  peer.server.localAddr.port

/-- How many connections the peer has accepted so far. -/
private def PolicyPeer.count (peer : PolicyPeer) : IO Nat :=
  peer.accepted.get

/-- Bind loopback and serve `script` on each accepted connection, numbering
them in acceptance order. -/
private def PolicyPeer.start (script : Nat → Peer.Session → Async Unit) : IO PolicyPeer := do
  let accepted ← IO.mkRef 0
  let address : Std.Net.SocketAddress :=
    .v4 { addr := Std.Net.IPv4Addr.ofParts 127 0 0 1, port := 0 }
  let server ← Async.block <|
    Peer.Server.serve address (fun session => do
      let connection ← accepted.modifyGet fun count => (count, count + 1)
      script connection session)
  return { server, accepted }

/-- Stop the listener and join every dialogue. -/
private def PolicyPeer.shutdown (peer : PolicyPeer) : IO Unit :=
  Async.block peer.server.shutdown

/-- Wait at most `milliseconds` for the peer to have accepted `atLeast`
connections. -/
private partial def awaitAccepted (peer : PolicyPeer) (atLeast : Nat)
    (milliseconds : Nat) : IO Bool := do
  let deadline := (← IO.monoMsNow) + milliseconds
  let rec go : IO Bool := do
    if (← peer.count) ≥ atLeast then
      return true
    else if (← IO.monoMsNow) ≥ deadline then
      return false
    else do
      sleepMillis 5
      go
  go

/-- Require the peer's accept counter to read exactly `expected` at a causal
barrier.  The bounded wait is only how long the check waits for the accept the
barrier depends on; a count that never reaches it is a setup failure, while a
count already past it is the scenario's own outcome failing. -/
private def expectAcceptedExact (peer : PolicyPeer) (expected : Nat)
    (barrier : String) : IO Result := do
  if !(← awaitAccepted peer expected waitBoundMs) then
    return .setup
      s!"the peer had accepted {← peer.count} connections waiting for {expected} {barrier}; the barrier was not observed"
  let accepted ← peer.count
  if accepted == expected then
    return .passed
  else
    return .assertion
      s!"the peer had accepted {accepted} connections {barrier}, not exactly {expected}"

/-- Observe the peer's accept counter for the whole bounded window, returning
its reading at the deadline.  It samples until the window ends and never
returns early when the expected count is already present, so the window is the
observation and a fourth connection accepted after the counter first reads
three is still counted. -/
private partial def settleAccepts (peer : PolicyPeer) (milliseconds : Nat) : IO Nat := do
  let deadline := (← IO.monoMsNow) + milliseconds
  let rec go : IO Nat := do
    let accepted ← peer.count
    if (← IO.monoMsNow) ≥ deadline then
      return accepted
    else do
      sleepMillis 5
      go
  go

/-- Speak nothing and read until the caller ends the session.  A withheld
greeting leaves the caller's bounded `INFO` wait to its deadline. -/
private partial def withholdInfo (session : Peer.Session) : Async Unit := do
  match ← session.recv with
  | none => pure ()
  | some _ => withholdInfo session

/-- Send one binary frame, then ignore a failed send. -/
private def greetWith (frame : String) (session : Peer.Session) : Async Unit := do
  match ← session.send (.binary frame.toUTF8) with
  | .ok () => pure ()
  | .error _ => pure ()

/-- Answer every complete `PING` line the caller sends.  Other complete lines
are not this row's concern; a partial line waits for the rest. -/
private partial def answerPings (session : Peer.Session) (pending : String) : Async Unit := do
  match ← session.recv with
  | none => pure ()
  | some (.text _) => pure ()
  | some (.binary bytes) =>
    let text := pending ++ (String.fromUTF8? bytes).getD ""
    let parts := text.splitOn "\r\n"
    for line in parts.dropLast do
      if line == "PING" then
        match ← session.send (.binary "PONG\r\n".toUTF8) with
        | .ok () => pure ()
        | .error _ => pure ()
    answerPings session ((parts.getLast?).getD "")

/-- Send the valid greeting, then answer the caller's flush `PING`s. -/
private def greetThenAnswerPings (session : Peer.Session) : Async Unit := do
  greetWith greeting session
  answerPings session ""

/-- Send the valid greeting, then drop the carrier as soon as the caller's
`CONNECT` line is complete.  The session is therefore established before the
peer ends it. -/
private partial def dropAfterConnect (session : Peer.Session) (pending : String) : Async Unit := do
  match ← session.recv with
  | none => pure ()
  | some (.text _) => pure ()
  | some (.binary bytes) =>
    let text := pending ++ (String.fromUTF8? bytes).getD ""
    let parts := text.splitOn "\r\n"
    if parts.dropLast.any (fun line => line.startsWith "CONNECT ") then
      session.close
    else
      dropAfterConnect session ((parts.getLast?).getD "")

/-- Send the valid greeting, then drop the established session after `CONNECT`. -/
private def greetThenDrop (session : Peer.Session) : Async Unit := do
  greetWith greeting session
  dropAfterConnect session ""

/-- Send the auth-required greeting and drain until the caller closes. -/
private def greetAuthThenDrain (session : Peer.Session) : Async Unit := do
  greetWith authRequiredInfo session
  withholdInfo session

/-! ## The lifecycle stream -/

/-- Pop the next lifecycle event, waiting at most `milliseconds` for one.  A
`none` is a setup failure: an absent event is never the scenario's outcome. -/
private partial def awaitReconnectEvent (client : Client) (milliseconds : Nat) :
    IO (Option ReconnectEvent) := do
  let deadline := (← IO.monoMsNow) + milliseconds
  let rec go : IO (Option ReconnectEvent) := do
    match ← client.nextReconnectEvent? with
    | some event => return some event
    | none =>
      if (← IO.monoMsNow) ≥ deadline then
        return none
      else do
        sleepMillis 5
        go
  go

/-- A retry-eligible transport cause: the category a lost carrier or an expired
greeting produces. -/
private def retryEligibleCause : ClientError → Bool
  | .transport _ => true
  | _ => false

/-- The cause mismatch detail for an event that should carry a lost carrier or
an expired greeting, or `none` when it does. -/
private def retryEligibleProblem (cause : ClientError) : Option String :=
  if retryEligibleCause cause then
    none
  else
    some
      s!"the lifecycle event's cause was {describe cause}, not a retry-eligible .transport failure"

/-! ## Starting under the fake greeting deadline -/

/-- Await a start task under the harness's bounded guard.  A task that does not
settle is a setup failure, never the scenario's outcome. -/
private def startBounded (clock : FakeClock) (config : Config) :
    IO (Except String (Except ClientError Client)) := do
  let task ← IO.asTask (Client.Testing.startWithRecoveryClock config clock.recoveryClock)
  if !(← awaitTaskBounded task waitBoundMs) then
    return .error
      "the public start did not settle within the bounded guard; the scenario's outcome was not observed"
  match ← IO.wait task with
  | .error failure => return .error s!"the public start raised {failure}"
  | .ok started => return .ok started

/-- Start while releasing the initial attempt's greeting deadline.  The start
is awaited under the same bounded guard and the release is confirmed, so a
withheld greeting reaches its own deadline rather than the harness's. -/
private def startReleasingInitialDeadline (clock : FakeClock) (config : Config) :
    IO (Except String (Except ClientError Client)) := do
  let startTask ← IO.asTask (Client.Testing.startWithRecoveryClock config clock.recoveryClock)
  let releaseTask ← IO.asTask (clock.awaitRelease .greeting 0 waitBoundMs)
  if !(← awaitTaskBounded startTask waitBoundMs) then
    return .error
      "the public start did not settle within the bounded guard; the scenario's outcome was not observed"
  let started ← IO.wait startTask
  match started with
  | .error failure => return .error s!"the public start raised {failure}"
  | .ok started =>
    match ← IO.wait releaseTask with
    | .error failure => return .error s!"the greeting-deadline release raised {failure}"
    | .ok none =>
      return .error
        "the initial greeting deadline was never armed and released; the scenario's outcome was not observed"
    | .ok (some target) =>
      if target != connectTimeoutMs then
        return .error
          s!"the initial greeting deadline armed {target}, not the configured {connectTimeoutMs} ms bound"
      return .ok started

/-- Close a client exactly once, reporting a failure as a cleanup note.  A
client is never closed by the action that observed it. -/
private def closeClient (client : Client) : IO (Option String) := do
  try
    match ← client.close with
    | .ok () => pure none
    | .error error => pure (some s!"teardown: Client.close returned {describe error}")
  catch error =>
    pure (some s!"teardown: Client.close raised {error}")

/-- Close the client WS25 observed ending with the exhausted budget.  An ended
client's own cause is the expected answer to a close, so exactly `.noServers`
is benign there; anything else is a cleanup note. -/
private def closeExhaustedClient (client : Client) : IO (Option String) := do
  try
    match ← client.close with
    | .ok () => pure none
    | .error (.noServers) => pure none
    | .error error => pure (some s!"teardown: Client.close returned {describe error}")
  catch error =>
    pure (some s!"teardown: Client.close raised {error}")

/-- The shared configuration for one row: a local plaintext listener.  It names
only the endpoint and the attempt bound, so the reconnect controls keep their
public defaults unless a row opts in. -/
private def policyConfig (port : UInt16) : Config :=
  { host := "127.0.0.1"
    scheme := .ws
    port
    connectTimeoutMs }

/-- The same configuration with an initial retry opted in explicitly. -/
private def retryingConfig (port : UInt16) : Config :=
  { policyConfig port with retryOnFailedConnect := true }

/-! ## WS24's three rows -/

/-- The opt-in row's peer: attempt one withholds `INFO`; the replacement
greets and answers the caller's final flush. -/
private def optInScript : Nat → Peer.Session → Async Unit
  | 0, session => withholdInfo session
  | _, session => greetThenAnswerPings session

/-- The default row's peer: attempt one withholds `INFO`, and no replacement is
scripted. -/
private def defaultFalseScript : Nat → Peer.Session → Async Unit
  | _, session => withholdInfo session

/-- The terminal-auth row's peer: one auth-required greeting. -/
private def authScript : Nat → Peer.Session → Async Unit
  | _, session => greetAuthThenDrain session

/-- The opt-in row's relations after public start returned a client: consume
`.reconnecting 1`, release the exact retry arm, then observe the replacement,
its `.reconnected` event, and the public flush. -/
private def afterOptInStart (peer : PolicyPeer) (clock : FakeClock) (client : Client) :
    IO Result := do
  match ← awaitReconnectEvent client waitBoundMs with
  | none =>
    return .setup
      "the client reported no lifecycle event after the withheld initial greeting; the scenario's outcome was not observed"
  | some event =>
    if event.coalescedEvents != 0 || event.coalescedOverflow then
      return .assertion
        s!"the lifecycle event {repr event.status} replaced {event.coalescedEvents} unread events (overflow: {event.coalescedOverflow}); a transition was not consumed before the next one"
    match event.status with
    | .reconnecting 1 cause =>
      match retryEligibleProblem cause with
      | some detail => return .assertion detail
      | none => pure ()
    | other =>
      return .assertion s!"the first lifecycle event was {repr other}, not .reconnecting 1"
  match ← clock.awaitRelease .retry 0 waitBoundMs with
  | none =>
    return .setup
      "the client armed no retry wait after entering the initial retry lifecycle; the scenario's outcome was not observed"
  | some target =>
    if target != retryWaitMs then
      return .assertion
        s!"the initial retry wait armed {target}, not {retryWaitMs} (the fake reading plus the fixed wait with a zero jitter sample)"
  if !(← awaitAccepted peer 2 waitBoundMs) then
    return .setup
      s!"the peer accepted only {← peer.count} connections after the released retry; the replacement connection was not observed"
  match ← awaitReconnectEvent client waitBoundMs with
  | none =>
    return .setup
      "the .reconnected event did not appear within the bounded guard; the scenario's outcome was not observed"
  | some event =>
    if event.coalescedEvents != 0 || event.coalescedOverflow then
      return .assertion
        s!"the .reconnected lifecycle event replaced {event.coalescedEvents} unread events (overflow: {event.coalescedOverflow}); a transition was not consumed before the next one"
    match event.status with
    | .reconnected => pure ()
    | other =>
      return .assertion
        s!"the lifecycle event after the released retry was {repr other}, not .reconnected"
  match ← client.flush flushTimeoutMs with
  | .error error =>
    return .assertion s!"the public flush after the replacement was refused: {describe error}"
  | .ok () =>
    let accepted ← peer.count
    if accepted != 2 then
      return .assertion
        s!"the peer accepted {accepted} connections, not the initial session and one replacement"
    else
      return .passed

/-- WS24's opt-in row.  Public start is the first outcome assertion. -/
private def rowOptIn : IO Result := do
  let clock ← FakeClock.new
  let peer ← PolicyPeer.start optInScript
  try
    match ← startReleasingInitialDeadline clock (retryingConfig peer.port) with
    | .error detail => return .setup detail
    | .ok (.error error) =>
      return .assertion
        s!"the retry-enabled public start returned {describe error} instead of .ok client with .reconnecting 1"
    | .ok (.ok client) =>
      let primary ←
        try
          afterOptInStart peer clock client
        catch error =>
          pure (.setup s!"the post-start action raised {error}")
      let cleanup ← closeClient client
      return withCleanup primary cleanup
  finally
    peer.shutdown

/-- WS24's default row: the omitted field must not retry. -/
private def rowDefaultFalse : IO Result := do
  let clock ← FakeClock.new
  let peer ← PolicyPeer.start defaultFalseScript
  try
    match ← startReleasingInitialDeadline clock (policyConfig peer.port) with
    | .error detail => return .setup detail
    | .ok (.error error) =>
      if error != infoDeadlineFailure then
        return .assertion
          s!"the default public start returned {describe error}, not the retry-eligible INFO-deadline failure {describe infoDeadlineFailure}"
      if !(← awaitAccepted peer 1 waitBoundMs) then
        return .setup
          "the peer accepted no initial connection, so its accept counter observed nothing"
      let accepted ← peer.count
      if accepted == 1 then
        return .passed
      else
        return .assertion
          s!"the peer accepted {accepted} connections for a one-attempt start, not exactly one"
    | .ok (.ok client) =>
      let primary : Result :=
        .assertion
          "the default public start returned a live client although retryOnFailedConnect is false"
      let cleanup ← closeClient client
      return withCleanup primary cleanup
  finally
    peer.shutdown

/-- WS24's terminal-auth row: retry is enabled, but the refusal needs a
credential the caller did not supply. -/
private def rowAuthRequired : IO Result := do
  let clock ← FakeClock.new
  let peer ← PolicyPeer.start authScript
  try
    match ← startBounded clock (retryingConfig peer.port) with
    | .error detail => return .setup detail
    | .ok (.error error) =>
      if error != .handshake .authRequired then
        return .assertion
          s!"the retry-enabled public start returned {describe error}, not .handshake .authRequired"
      if !(← awaitAccepted peer 1 waitBoundMs) then
        return .setup
          "the peer accepted no initial connection, so its accept counter observed nothing"
      let accepted ← peer.count
      if accepted == 1 then
        return .passed
      else
        return .assertion
          s!"the peer accepted {accepted} connections for a terminal refusal, not exactly one"
    | .ok (.ok client) =>
      let primary : Result :=
        .assertion
          "the retry-enabled public start returned a live client, not .error (.handshake .authRequired)"
      let cleanup ← closeClient client
      return withCleanup primary cleanup
  finally
    peer.shutdown

/-- WS24: the same public start boundary in three configurations, opt-in
first so the retry lifecycle is observed before the terminal rows. -/
private def ws24Case : IO Result := do
  match ← rowOptIn with
  | .passed =>
    match ← rowDefaultFalse with
    | .passed => return labelled "terminal-auth row" (← rowAuthRequired)
    | other => pure (labelled "default row" other)
  | other => pure (labelled "opt-in row" other)

/-! ## WS25 -/

/-- WS25's peer: the initial connection greets and is dropped after `CONNECT`;
both replacements complete the upgrade and withhold `INFO`. -/
private def exhaustionScript : Nat → Peer.Session → Async Unit
  | 0, session => greetThenDrop session
  | _, session => withholdInfo session

/-- Consume a `.reconnecting attempt` event, requiring that nothing was
coalesced away and that its cause is retry-eligible. -/
private def expectReconnecting (client : Client) (attempt : Nat) : IO Result := do
  match ← awaitReconnectEvent client waitBoundMs with
  | none =>
    return .setup
      s!"the .reconnecting {attempt} event did not appear within the bounded guard; the scenario's outcome was not observed"
  | some event =>
    if event.coalescedEvents != 0 || event.coalescedOverflow then
      return .assertion
        s!"the lifecycle event {repr event.status} replaced {event.coalescedEvents} unread events (overflow: {event.coalescedOverflow}); a transition was not consumed before the next one"
    match event.status with
    | .reconnecting observed cause =>
      if observed != attempt then
        return .assertion
          s!"the lifecycle event was .reconnecting {observed}, not .reconnecting {attempt}"
      match retryEligibleProblem cause with
      | some detail => return .assertion detail
      | none => return .passed
    | other =>
      return .assertion
        s!"the lifecycle event was {repr other}, not .reconnecting {attempt}"

/-- Release one arm and require its exact target. -/
private def releaseExact (clock : FakeClock) (kind : ArmKind) (ordinal : Nat)
    (expected : Nat) (what : String) : IO Result := do
  match ← clock.awaitRelease kind ordinal waitBoundMs with
  | none =>
    return .setup
      s!"the {what} was never armed within the bounded guard; the scenario's outcome was not observed"
  | some target =>
    if target == expected then
      return .passed
    else
      return .assertion
        s!"the {what} armed {target}, not {expected}"

/-- Wait at most `milliseconds` for the retry-arm detector to read `expected`,
returning the last reading.  The wait bounds how long the check waits for the
clock to have scheduled the arm; it never advances recovery. -/
private partial def awaitRetryArms (clock : FakeClock) (expected : Nat × List Nat)
    (milliseconds : Nat) : IO (Nat × List Nat) := do
  let deadline := (← IO.monoMsNow) + milliseconds
  let rec go : IO (Nat × List Nat) := do
    let reading ← clock.retryArms
    if reading == expected then
      return reading
    else if (← IO.monoMsNow) ≥ deadline then
      return reading
    else do
      sleepMillis 5
      go
  go

/-- Positively control the retry-arm detector: it must read `expected` within
the bounded guard, so the terminal absence assertion is shown to observe the
state rather than a detector that never worked.  A control that never reaches
the reading is a setup failure, not the scenario's outcome. -/
private def expectRetryArms (clock : FakeClock) (expected : Nat × List Nat)
    (what : String) : IO Result := do
  let reading ← awaitRetryArms clock expected waitBoundMs
  if reading == expected then
    return .passed
  else
    let (total, pending) := reading
    return .setup
      s!"the {what} positive control read (total scheduled retry arms, pending retry ordinals) = {describeRetryArms total pending}, not {describeRetryArms expected.1 expected.2}; the detector was not shown able to observe the state"

/-- WS25's relations after the initial public start returned a client.  Each
event is consumed before the arm that could produce the next one is released,
so an unread event cannot be coalesced away.  The peer's exact accept count is
required at every causal barrier: the connection the next release depends on is
already accepted, and no later one is. -/
private def afterExhaustionStart (peer : PolicyPeer) (clock : FakeClock)
    (client : Client) : IO Result := do
  match ← expectReconnecting client 1 with
  | .passed => pure ()
  | other => return other
  match ← expectRetryArms clock (1, [0]) "first retry arm" with
  | .passed => pure ()
  | other => return other
  match ← expectAcceptedExact peer 1 "before the first retry wait is released" with
  | .passed => pure ()
  | other => return other
  match ← releaseExact clock .retry 0 retryWaitMs "first retry wait" with
  | .passed => pure ()
  | other => return other
  match ← expectAcceptedExact peer 2
      "before the first replacement's greeting deadline is released" with
  | .passed => pure ()
  | other => return other
  match ← releaseExact clock .greeting 1 connectTimeoutMs
      "first replacement's greeting deadline" with
  | .passed => pure ()
  | other => return other
  match ← expectReconnecting client 2 with
  | .passed => pure ()
  | other => return other
  match ← expectRetryArms clock (2, [1]) "second retry arm" with
  | .passed => pure ()
  | other => return other
  match ← releaseExact clock .retry 1 retryWaitMs "second retry wait" with
  | .passed => pure ()
  | other => return other
  match ← expectAcceptedExact peer 3
      "before the second replacement's greeting deadline is released" with
  | .passed => pure ()
  | other => return other
  match ← releaseExact clock .greeting 2 connectTimeoutMs
      "second replacement's greeting deadline" with
  | .passed => pure ()
  | other => return other
  match ← awaitReconnectEvent client waitBoundMs with
  | none =>
    return .setup
      "the terminal lifecycle event did not appear within the bounded guard; the scenario's outcome was not observed"
  | some event =>
    let expected : ReconnectStatus := .closed (some .noServers) 2
    if event.coalescedEvents != 0 then
      return .assertion
        s!"the terminal lifecycle event {repr event.status} replaced {event.coalescedEvents} unread events; a transition was not consumed before the next one"
    else if event.coalescedOverflow then
      return .assertion
        "the terminal lifecycle event's coalesced count overflowed; unread events were suppressed without being counted"
    else if event.status != expected then
      return .assertion
        s!"the terminal lifecycle event was {repr event.status}, not {repr expected}"
    else do
      -- At the terminal event the peer must have accepted exactly the initial
      -- session and the two replacements.
      let accepted ← peer.count
      if accepted != 3 then
        return .assertion
          s!"the peer had accepted {accepted} connections when the terminal event was consumed, not exactly the initial session and the two replacements"
      -- At the terminal event the detector must read exactly the two retry
      -- arms the budget allowed, with nothing pending.
      let (total, pending) ← clock.retryArms
      if total != 2 || pending != [] then
        return .assertion
          s!"the fake clock reported (total scheduled retry arms, pending retry ordinals) = {describeRetryArms total pending} when the terminal event was consumed, not (2, []): a retry arm beyond the two released ones was scheduled or left pending"
      -- The window is the observation: it samples to its deadline even though
      -- all three accepts are already present, so a fourth connection accepted
      -- later is still seen.  It is about the peer's accept counter only,
      -- never evidence about the clock's retry arms.
      let settled ← settleAccepts peer peerSettleMs
      if settled != 3 then
        return .assertion
          s!"the peer accepted {settled} connections over the full bounded {peerSettleMs} ms post-terminal peer-accept observation, not exactly the initial session and the two replacements"
      let (settledTotal, settledPending) ← clock.retryArms
      if settledTotal != 2 || settledPending != [] then
        return .assertion
          s!"after the full bounded peer-accept observation the fake clock reported (total scheduled retry arms, pending retry ordinals) = {describeRetryArms settledTotal settledPending}, not (2, []): a retry arm beyond the two released ones was scheduled or left pending"
      return .passed

/-- WS25: the established session drops, both replacements miss their greeting
deadline, and the budget ends the client. -/
private def ws25Case : IO Result := do
  let clock ← FakeClock.new
  let peer ← PolicyPeer.start exhaustionScript
  try
    let config : Config :=
      { policyConfig peer.port with
          allowReconnect := true
          maxReconnect := 2 }
    match ← startBounded clock config with
    | .error detail => return .setup detail
    | .ok (.error error) =>
      return .assertion
        s!"the initial public start against the loopback peer was refused: {describe error}"
    | .ok (.ok client) =>
      let primary ←
        try
          afterExhaustionStart peer clock client
        catch error =>
          pure (.setup s!"the post-start action raised {error}")
      let cleanup ← closeExhaustedClient client
      return withCleanup primary cleanup
  finally
    peer.shutdown

/-! ## The driver -/

/-- Run one scenario under its own name, turning a raise into a setup failure. -/
private def runCase (name : String) (action : IO Result) : IO UInt32 := do
  let result ←
    try
      action
    catch error =>
      pure (.setup s!"the scenario could not be set up: {error}")
  finish name result

/-- The less-good of two statuses: a setup failure outranks an assertion. -/
private def worst (first second : UInt32) : UInt32 :=
  if first == 2 || second == 2 then 2
  else if first == 1 || second == 1 then 1
  else 0

/-- The driver's entry point: no argument runs both scenarios, `c6` runs WS24,
and `c7` runs WS25. -/
def main (args : List String) : IO UInt32 := do
  match args with
  | [] =>
    let first ← runCase checkName24 ws24Case
    let second ← runCase checkName25 ws25Case
    return worst first second
  | ["c6"] => runCase checkName24 ws24Case
  | ["c7"] => runCase checkName25 ws25Case
  | selector => do
    IO.eprintln s!"reconnect-policies|setup|unknown selector {selector}"
    return 3
