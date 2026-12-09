/-
  TCP30a — a plaintext replacement that withholds `INFO` spends one bounded
  attempt per retry.

  Actor: an application caller whose established TCP `nats://` client is
  configured for `allowReconnect := true`, `maxReconnect := 2`,
  `connectTimeoutMs := 100`, `reconnectWaitMs := 1000`,
  `reconnectJitterMs := 0` and `pingIntervalMs := 0`.

  Boundary: that Client's public `waitClosedDetailed` and
  `nextReconnectEvent?` results, the loopback peer's ordered accepts and the
  initial parsed `CONNECT`, and the fake clock's recorded arm and wait targets.
  The fake clock is the only scheduler; no internal Client call is the scenario
  action.

  Connection 0 sends `INFO` and its `CONNECT` is parsed before the peer closes
  it.  The plaintext carrier reads `INFO` before the session sends `CONNECT`,
  so only connection 0 can carry one; each replacement accepts the socket and
  withholds `INFO`.  The same public wait must stay live through the retry arms
  at 1000 and 2100, while each replacement's withheld-`INFO` stage expires at
  the exact fake-clock target 1100 and 2200.  The finite budget must end as
  `.some .noServers` with `.closed (some .noServers) 2` and exactly three
  accepted connections total.

  `TCP30a` selects the fixed scenario.  `TCP30a-base` selects the same peer
  script and public expectation against the pre-change revision: one ordinary
  public start, one public terminal result, no fake clock and no timer release.
  Every other argument is invalid and no argument is an aggregate.

  Every step prints a flushed `PHASE` line before it runs, so a transcript
  stopped by a stall names the phase that stalled.  Peer start, client start,
  connection close, client close, peer shutdown and the retained terminal wait
  are each bounded.  A start that cannot proceed is a setup failure; a cleanup
  or shutdown diagnostic is appended to the scenario's own result as a `NOTE:`
  line and never replaces it, so a named assertion stays the result it was.

  Exit status: `0` every relation held; `1` a named assertion failed; `2` a
  setup, positive-control or watchdog failure; `3` an invalid selector.  Only
  `1` is an assertion failure.
-/
import NatsTransport.Client
import NatsTransportTest.ContractReconnectPeer

open Nats.Transport.TCP
open Nats.Transport.TCP.Test
open Nats.Transport.TCP.Test.Contract

private def fixedLabel : String :=
  "TCP30a: each replacement's withheld INFO consumes one attempt and the finite budget ends as noServers attempt 2"

private def baseLabel : String :=
  "TCP30a-base: the same public terminal expectation driven on the pre-change revision"

private inductive Result where
  | passed
  | assertion (detail : String)
  | setup (detail : String)

/-- A scenario's primary result together with the cleanup and shutdown
diagnostics appended after it.  The primary result decides the exit status;
the notes never replace it. -/
private structure Outcome where
  result : Result
  notes : List String

private def Outcome.ofResult (result : Result) : Outcome :=
  { result, notes := [] }

/-- Append cleanup or shutdown diagnostics without changing the result. -/
private def Outcome.appendNotes (outcome : Outcome) (more : List String) : Outcome :=
  { outcome with notes := outcome.notes ++ more }

/-- Append one optional cleanup or shutdown diagnostic without changing the
result. -/
private def Outcome.appendNote (outcome : Outcome) (note : Option String) : Outcome :=
  match note with
  | none => outcome
  | some text => outcome.appendNotes [text]

/-- Print a diagnostic after the primary result's line, indented and marked so
it is not mistaken for the result itself. -/
private def printNote (note : String) : IO Unit := do
  for line in note.splitOn "\n" do
    IO.println s!"      NOTE: {line}"

private def finish (label : String) (outcome : Outcome) : IO UInt32 := do
  match outcome.result with
  | .passed =>
    IO.println s!"PASS  {label}"
    for note in outcome.notes do printNote note
    return 0
  | .assertion detail =>
    IO.println s!"ASSERTION-FAILURE  {label}"
    for line in detail.splitOn "\n" do
      IO.println s!"      {line}"
    for note in outcome.notes do printNote note
    return 1
  | .setup detail =>
    IO.println s!"SETUP-FAILURE  {label}"
    for line in detail.splitOn "\n" do
      IO.println s!"      {line}"
    for note in outcome.notes do printNote note
    return 2

/-- Run an action, keeping an exception as its message.  The scenario's own
observations are results, so an exception before them is a setup failure. -/
private def tryIO (action : IO α) : IO (Except String α) :=
  try
    return .ok (← action)
  catch error =>
    return .error error.toString

/-- A flushed diagnostic marker naming the step about to run, so a transcript
stopped by a stall names its phase. -/
private def phase (name : String) : IO Unit := do
  IO.println s!"PHASE {name}"
  (← IO.getStdout).flush

/-- Run an action as a task and wait for it under a host-clock bound; `none` is
the bound expiring.  The bound turns a silent stall into a reported setup
failure. -/
private def boundedTask {α : Type} (milliseconds : Nat) (action : IO α) :
    IO (Option (Except IO.Error α)) := do
  let task ← IO.asTask action
  awaitWithin task milliseconds

/-- The production message for a plaintext replacement that withholds `INFO`
past the configured bound. -/
private def infoStageTimeout : ClientError :=
  .transport "the server did not send its INFO within 100 ms"

private def describeCause : Option ClientError → String
  | none => "none"
  | some (.transport message) => s!".some (.transport {repr message})"
  | some .noServers => ".some .noServers"
  | some other => s!".some ({repr other})"

private def reconnectingWith (attempt : Nat) (cause : ClientError) :
    ReconnectStatus → Bool
  | .reconnecting observed observedCause => observed == attempt && observedCause == cause
  | _ => false

private def isClosed (cause : Option ClientError) (attempts : Nat) :
    ReconnectStatus → Bool
  | .closed observedCause observedAttempts =>
    observedCause == cause && observedAttempts == attempts
  | _ => false

/-- Pull the next public lifecycle event matching `predicate`; the bounded host
clock only guards a stuck setup. -/
private partial def waitEvent (client : Client)
    (predicate : ReconnectStatus → Bool) (milliseconds : Nat) :
    IO (Option ReconnectEvent) := do
  let deadline ← IO.monoMsNow
  let rec go : IO (Option ReconnectEvent) := do
    match ← client.nextReconnectEvent? with
    | some event => if predicate event.status then return some event else go
    | none =>
      if (← IO.monoMsNow) ≥ deadline + milliseconds then return none
      else Contract.sleepMillis 5; go
  go

/-- The public terminal result and the retained task that reports it. -/
private abbrev TerminalOutcome := Except IO.Error (Option ClientError)
private abbrev TerminalTask := Task TerminalOutcome

/-- Read a retained terminal task without blocking: `none` while it is still
pending. -/
private def terminalSnapshot (terminal : TerminalTask) :
    IO (Option TerminalOutcome) := do
  if ← IO.hasFinished terminal then
    return some terminal.get
  else
    return none

/-- Wait for the exact already-published target or deadline without advancing
virtual time, so the caller confirms its accept-count control before releasing
it.  The host-clock wait is only a setup watchdog; a public terminal result
before the required stage is the scenario's own assertion failing, a task error
is setup, and a target still unarmed at watchdog expiry is setup. -/
private def awaitTarget (fake : FakeClock) (terminal : TerminalTask)
    (target : Nat) (stage : String) : IO Result := do
  if ← fake.waitTarget target 5000 then
    match ← terminalSnapshot terminal with
    | some (.ok result) =>
      return .assertion
        s!"the public wait settled {describeCause result} before the {stage} release"
    | some (.error failure) => return .setup s!"waitClosedDetailed raised {failure}"
    | none => return .passed
  else
    match ← terminalSnapshot terminal with
    | some (.ok result) =>
      return .assertion s!"the public wait settled {describeCause result} before {stage}"
    | some (.error failure) => return .setup s!"waitClosedDetailed raised {failure}"
    | none =>
      return .setup s!"the {stage} target {target} was not armed within the watchdog"

/-- Release the single still-pending wait, if any, during cleanup. -/
private def releasePendingWait (fake : FakeClock) : IO Unit := do
  match ← fake.nextWait with
  | some target => fake.advanceTo target
  | none => pure ()

/-- Close the client under a watchdog.  `some` is the setup detail; the
existing refusal wording is kept, and an expired bound or a raised exception is
reported instead of stalling. -/
private def closeWithin (client : Client) (milliseconds : Nat) :
    IO (Option String) := do
  phase "cleanup close"
  match ← boundedTask milliseconds client.close with
  | none =>
    return some
      s!"closing the client during cleanup did not settle within the {milliseconds} ms watchdog"
  | some (.ok (.ok ())) => return none
  | some (.ok (.error error)) =>
    return some s!"closing the client during cleanup failed: {error}"
  | some (.error failure) =>
    return some s!"closing the client during cleanup raised {failure}"

/-- Close the peer's connection half under a watchdog.  `some` is the setup
detail, so a stall here names its phase instead of hanging the transcript. -/
private def closePeerConnectionWithin (peer : Peer) (connection : Nat)
    (milliseconds : Nat) : IO (Option String) := do
  phase s!"peer close connection {connection}"
  match ← boundedTask milliseconds (peer.closeConnection connection) with
  | none =>
    return some
      s!"the peer's connection {connection} close did not settle within the {milliseconds} ms watchdog"
  | some (.ok ()) => return none
  | some (.error failure) =>
    return some s!"the peer's connection {connection} close raised {failure}"

/-- Stop the peer under a watchdog.  `some` is the setup detail. -/
private def shutdownWithin (peer : Peer) (milliseconds : Nat) :
    IO (Option String) := do
  phase "peer shutdown"
  match ← boundedTask milliseconds peer.shutdown with
  | none =>
    return some s!"the peer did not shut down within the {milliseconds} ms watchdog"
  | some (.ok ()) => return none
  | some (.error failure) => return some s!"the peer shutdown raised {failure}"

/-- Start the scripted peer under a watchdog; `some` is the setup detail. -/
private def startPeer (greetings : List String) : IO (Except String Peer) := do
  phase "peer start"
  match ← boundedTask 15000 (Peer.start false (greetings := greetings)) with
  | none => return .error "the peer did not start within the 15000 ms watchdog"
  | some (.ok peer) => return .ok peer
  | some (.error failure) => return .error s!"the peer start raised {failure}"

/-- Start the fixed path's client through the fixture clock seam under a
watchdog; `some` is the setup detail. -/
private def startFixed (config : Config) (fake : FakeClock) :
    IO (Except String (Client × Client.Testing.ReconnectOwner)) := do
  phase "fixed start"
  match ← boundedTask 10000 (startWithClockAndOwner config fake) with
  | none =>
    return .error
      "the fixed client start did not settle within the 10000 ms watchdog"
  | some (.ok (.ok started)) => return .ok started
  | some (.ok (.error error)) =>
    return .error s!"the fixed client could not start: {error} ({repr error})"
  | some (.error failure) =>
    return .error s!"the fixed client start raised {failure}"

/-- Start the baseline path's client through the ordinary public entrypoint
under a watchdog; `some` is the setup detail. -/
private def startBase (config : Config) : IO (Except String Client) := do
  phase "baseline start"
  match ← boundedTask 10000 (Nats.Transport.TCP.start config) with
  | none =>
    return .error
      "the baseline client start did not settle within the 10000 ms watchdog"
  | some (.ok (.ok client)) => return .ok client
  | some (.ok (.error error)) =>
    return .error s!"the baseline client could not start: {error} ({repr error})"
  | some (.error failure) =>
    return .error s!"the baseline client start raised {failure}"

/-- Close the fixed path's client, release a still-pending retry wait, join the
read/recovery owner, and await the retained terminal task, each under a bounded
watchdog and its own phase marker.  Every diagnostic is returned for appending
after the primary result; none of them changes it. -/
private def cleanupFixed (client : Client) (fake : FakeClock)
    (terminalRef : IO.Ref (Option TerminalTask))
    (owner : Client.Testing.ReconnectOwner) : IO (List String) := do
  let closeFailure ← closeWithin client 5000
  phase "cleanup release pending wait"
  releasePendingWait fake
  phase "cleanup join reconnect owner"
  let ownerTask ← IO.asTask (Client.Testing.joinReconnectOwner owner)
  let ownerFailure ←
    match ← awaitWithin ownerTask 5000 with
    | none => pure (some "the read/recovery loop did not finish within the cleanup watchdog")
    | some (.ok ()) => pure none
    | some (.error failure) =>
      pure (some s!"joining the read/recovery loop raised {failure}")
  phase "cleanup await public terminal"
  let terminalFailure ←
    match ← terminalRef.get with
    | none => pure none
    | some terminal =>
      match ← awaitWithin terminal 5000 with
      | none => pure (some "waitClosedDetailed did not settle within the cleanup watchdog")
      | some (.error failure) => pure (some s!"waitClosedDetailed raised {failure}")
      | some (.ok _) => pure none
  let notes : List String := []
  let notes :=
    match closeFailure with
    | some detail => notes ++ [detail]
    | none => notes
  let notes :=
    match ownerFailure with
    | some detail => notes ++ [detail]
    | none => notes
  let notes :=
    match terminalFailure with
    | some detail => notes ++ [detail]
    | none => notes
  return notes

/-- Drive the fixed path: one public terminal task, the ordered retry
transitions, and the exact accept-count controls between them.  The
terminal task is retained for cleanup, and every step announces its phase
before it runs. -/
private def driveFixed (peer : Peer) (client : Client) (fake : FakeClock)
    (terminalRef : IO.Ref (Option TerminalTask)) : IO Result := do
  phase "initial CONNECT"
  if !(← peer.waitCommand (fun c => c.connection == 0 && c.kind == .connect) 4000) then
    return .setup "the peer never parsed the initial CONNECT"
  phase "retain public wait"
  let terminal ← IO.asTask client.waitClosedDetailed
  terminalRef.set (some terminal)
  match ← closePeerConnectionWithin peer 0 5000 with
  | some detail => return .setup detail
  | none => pure ()
  phase "await first retry arm 1000"
  match ← awaitTarget fake terminal 1000 "first retry wait" with
  | .passed => pure ()
  | result => return result
  phase "accept count before releasing 1000"
  let accepted ← peer.accepted
  if accepted != 1 then
    return .assertion
      s!"the peer accepted {accepted} connections before releasing the first retry wait, not exactly one initial connection"
  phase "release 1000"
  fake.advanceTo 1000
  phase "await connection 1 accept"
  if !(← peer.waitAccepted 2 5000) then
    return .setup "no first replacement was accepted after the first retry wait was released"
  phase "accept count after releasing 1000"
  let accepted ← peer.accepted
  if accepted != 2 then
    return .assertion
      s!"the peer accepted {accepted} connections after releasing the first retry wait, not exactly the initial connection and one replacement"
  phase "await connection 1 INFO deadline 1100"
  match ← awaitTarget fake terminal 1100 "connection 1 INFO deadline" with
  | .passed => pure ()
  | result => return result
  phase "release 1100"
  fake.advanceTo 1100
  phase "await .reconnecting 2 withheld-INFO event"
  match ← waitEvent client (reconnectingWith 2 infoStageTimeout) 4000 with
  | none =>
    return .setup
      "no .reconnecting 2 event with the withheld-INFO cause was observed before the second retry"
  | some _ => pure ()
  phase "await second retry arm 2100"
  match ← awaitTarget fake terminal 2100 "second retry wait" with
  | .passed => pure ()
  | result => return result
  phase "accept count before releasing 2100"
  let accepted ← peer.accepted
  if accepted != 2 then
    return .assertion
      s!"the peer accepted {accepted} connections before releasing the second retry wait, not exactly the initial connection and one replacement"
  phase "release 2100"
  fake.advanceTo 2100
  phase "await connection 2 accept"
  if !(← peer.waitAccepted 3 5000) then
    return .setup "no second replacement was accepted after the second retry wait was released"
  phase "accept count after releasing 2100"
  let accepted ← peer.accepted
  if accepted != 3 then
    return .assertion
      s!"the peer accepted {accepted} connections after releasing the second retry wait, not exactly the initial connection and two replacements"
  phase "await connection 2 INFO deadline 2200"
  match ← awaitTarget fake terminal 2200 "connection 2 INFO deadline" with
  | .passed => pure ()
  | result => return result
  phase "release 2200"
  fake.advanceTo 2200
  phase "await public terminal"
  match ← awaitWithin terminal 5000 with
  | none => return .setup "waitClosedDetailed did not settle within the watchdog"
  | some (.error failure) => return .setup s!"waitClosedDetailed raised {failure}"
  | some (.ok result) =>
    if result != some .noServers then
      return .assertion
        s!"waitClosedDetailed returned {describeCause result}, not .some .noServers"
  phase "await .closed event"
  match ← waitEvent client (isClosed (some .noServers) 2) 4000 with
  | none => return .setup "no .closed noServers attempts 2 event was observed"
  | some _ => pure ()
  phase "final accept count"
  let accepted ← peer.accepted
  if accepted != 3 then
    return .assertion
      s!"the peer accepted {accepted} connections in total, not the initial connection and two replacements"
  phase "fixed relations observed"
  return .passed

/-- The fixed scenario: the bounded peer and client start, the ordered drive,
bounded cleanup, and a bounded peer shutdown that runs on every path.  The body
result is kept and cleanup or shutdown diagnostics are appended to it. -/
private def fixedScenario : IO Outcome := do
  match ← startPeer [infoLine "tcp30a-0", "", ""] with
  | .error detail => return Outcome.ofResult (.setup detail)
  | .ok peer =>
    let cleanupNotes ← IO.mkRef ([] : List String)
    let body ← tryIO do
      phase "fake clock"
      let fake ← FakeClock.new 0
      let config : Config :=
        { host := "127.0.0.1"
          port := peer.port
          pingIntervalMs := 0
          allowReconnect := true
          maxReconnect := 2
          connectTimeoutMs := 100
          reconnectWaitMs := 1000
          reconnectJitterMs := 0 }
      match ← startFixed config fake with
      | .error detail => return .setup detail
      | .ok (client, owner) => do
        let terminalRef ← IO.mkRef (none : Option TerminalTask)
        let result ←
          try
            driveFixed peer client fake terminalRef
          finally
            cleanupNotes.set (← cleanupFixed client fake terminalRef owner)
        return result
    let notes ← cleanupNotes.get
    let shutdownNote ← shutdownWithin peer 5000
    match body with
    | .ok result =>
      return ((Outcome.ofResult result).appendNotes notes).appendNote shutdownNote
    | .error failure =>
      let outcome := Outcome.ofResult (.setup s!"the scenario could not run: {failure}")
      return (outcome.appendNotes notes).appendNote shutdownNote

/-- Close the baseline path's client and await its retained public terminal
task, each under a bounded watchdog and its own phase marker.  Every diagnostic
is returned for appending after the primary result; none of them changes it. -/
private def cleanupBase (client : Client)
    (terminalRef : IO.Ref (Option TerminalTask)) : IO (List String) := do
  let closeFailure ← closeWithin client 5000
  phase "cleanup await public terminal"
  let terminalFailure ←
    match ← terminalRef.get with
    | none => pure none
    | some terminal =>
      match ← awaitWithin terminal 5000 with
      | none => pure (some "waitClosedDetailed did not settle within the cleanup watchdog")
      | some (.error failure) => pure (some s!"waitClosedDetailed raised {failure}")
      | some (.ok _) => pure none
  let notes : List String := []
  let notes :=
    match closeFailure with
    | some detail => notes ++ [detail]
    | none => notes
  let notes :=
    match terminalFailure with
    | some detail => notes ++ [detail]
    | none => notes
  return notes

/-- Drive the baseline path through the ordinary public start: await only the
public terminal outcome and require the same `.some .noServers` result.  The
terminal task is retained for cleanup.  No arm is awaited and no timer is
released; a missing arm is therefore not this path's outcome. -/
private def driveBase (peer : Peer) (client : Client)
    (terminalRef : IO.Ref (Option TerminalTask)) : IO Result := do
  phase "initial CONNECT"
  if !(← peer.waitCommand (fun c => c.connection == 0 && c.kind == .connect) 4000) then
    return .setup "the peer never parsed the initial CONNECT"
  phase "retain public wait"
  let terminal ← IO.asTask client.waitClosedDetailed
  terminalRef.set (some terminal)
  match ← closePeerConnectionWithin peer 0 5000 with
  | some detail => return .setup detail
  | none => pure ()
  phase "await public terminal"
  match ← awaitWithin terminal 5000 with
  | none => return .setup "waitClosedDetailed did not settle within the setup watchdog"
  | some (.error failure) => return .setup s!"waitClosedDetailed raised {failure}"
  | some (.ok result) =>
    if result == some .noServers then
      phase "baseline relations observed"
      return .passed
    else
      return .assertion
        s!"waitClosedDetailed returned {describeCause result}, not .some .noServers"

/-- The same peer script and public expectation on the pre-change revision,
through one ordinary public start.  No fake clock is involved; startup,
cleanup and shutdown are bounded, and their diagnostics are appended to the
body result. -/
private def baseScenario : IO Outcome := do
  match ← startPeer [infoLine "tcp30a-0", "", ""] with
  | .error detail => return Outcome.ofResult (.setup detail)
  | .ok peer =>
    let cleanupNotes ← IO.mkRef ([] : List String)
    let body ← tryIO do
      let config : Config :=
        { pingIntervalMs := 0
          allowReconnect := true
          maxReconnect := 2
          connectTimeoutMs := 100
          reconnectWaitMs := 1000
          reconnectJitterMs := 0 }
      match ← startBase { config with host := "127.0.0.1", port := peer.port } with
      | .error detail => return .setup detail
      | .ok client => do
        let terminalRef ← IO.mkRef (none : Option TerminalTask)
        let result ←
          try
            driveBase peer client terminalRef
          finally
            cleanupNotes.set (← cleanupBase client terminalRef)
        return result
    let notes ← cleanupNotes.get
    let shutdownNote ← shutdownWithin peer 5000
    match body with
    | .ok result =>
      return ((Outcome.ofResult result).appendNotes notes).appendNote shutdownNote
    | .error failure =>
      let outcome := Outcome.ofResult (.setup s!"the scenario could not run: {failure}")
      return (outcome.appendNotes notes).appendNote shutdownNote

private def run (label : String) (action : IO Outcome) : IO UInt32 := do
  IO.println s!"RUN   {label}"
  (← IO.getStdout).flush
  match ← tryIO action with
  | .ok outcome => finish label outcome
  | .error failure =>
    finish label (Outcome.ofResult (.setup s!"the scenario could not run: {failure}"))

/-- Run one selector's scenario and cross the process boundary with its status,
so a task abandoned at a bound cannot keep the run alive past its result. -/
private def runSelector (label : String) (action : IO Outcome) : IO UInt32 := do
  let status ← run label action
  (← IO.getStdout).flush
  IO.Process.exit status.toUInt8

def main (args : List String) : IO UInt32 := do
  match args with
  | ["TCP30a"] => runSelector fixedLabel fixedScenario
  | ["TCP30a-base"] => runSelector baseLabel baseScenario
  | _ =>
    IO.eprintln
      "usage: lean --run NatsTransportTest/ContractReconnectTimeoutTcp30a.lean (TCP30a | TCP30a-base)"
    return 3
