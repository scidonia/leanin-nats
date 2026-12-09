/-
  TCP15 — retryable and terminal server-error classification.

  TCP15a sends an authorization `-ERR` on the initial connection, observes the
  public `.reconnecting 1` retry, releases exactly that retry arm, and sends the
  same authorization text again after the replacement handshake reports
  `.reconnected` and the peer proves the recovery with a server PING answered by
  the client's PONG.  Recovery resets the retry counter and the remembered
  authorization class, so the later same-class error is retryable again.  The
  same selector also runs the unknown-error control, which must stay terminal
  after exactly one accepted connection.

  TCP15b returns the identical authorization error twice inside one connection
  read.  The test-only read adapter is a synchronization seam that hands both
  frames to the unchanged parser together; the public `pollClosedDetailed`
  value after the peer observes the client's own FIN is the observation.

  TCP15c returns two differently worded authorization errors of the same class
  inside one read.  The second occurrence terminates with its own text, so the
  same adapter seam binds the second input's text to the public terminal close.
-/
import NatsTransport.Client
import NatsTransportTest.ContractReconnectPeer

open Nats.Transport.TCP
open Nats.Transport.TCP.Test
open Nats.Transport.TCP.Test.Contract

private def scenarioNameTcp15a : String :=
  "TCP15a: an authorization error retries once and the same class after a successful recovery is retryable again"

private def scenarioNameTcp15b : String :=
  "TCP15b: a repeated authorization error inside one read reaches the caller as a terminal close"

private def scenarioNameTcp15c : String :=
  "TCP15c: different wording in the same authorization class terminates with the second text"

/-- The authorization text the peer's first `-ERR` carries. -/
private def authText : String := "Authorization Violation"

/-- The different wording of the same authorization class TCP15c sends
second. -/
private def secondAuthText : String := "Authorization Violation: second"

/-- The unknown protocol error TCP15a's control sends. -/
private def unknownText : String := "Unknown Protocol Operation"

private inductive Result where
  | passed
  | assertion (detail : String)
  | setup (detail : String)

private def finish (name : String) (result : Result) : IO UInt32 := do
  match result with
  | .passed =>
    IO.println s!"PASS  {name}"
    return 0
  | .assertion detail =>
    IO.println s!"ASSERTION-FAILURE  {name}"
    for line in detail.splitOn "\n" do
      IO.println s!"      {line}"
    return 1
  | .setup detail =>
    IO.println s!"SETUP-FAILURE  {name}"
    for line in detail.splitOn "\n" do
      IO.println s!"      {line}"
    return 2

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

/-- Combine the authorization subcase's outcome with the unknown-error
control's, so the control is still observed when the auth assertion is red.  A
setup failure takes precedence because it means a scenario could not run. -/
private def combine (first second : Result) : Result :=
  match first with
  | .setup detail => .setup detail
  | .assertion detail =>
    match second with
    | .setup other => .setup other
    | .assertion other => .assertion s!"{detail}\n{other}"
    | .passed => .assertion detail
  | .passed => second

/-- The absolute target the initial plaintext preface publishes while it reads
the first greeting: `t = 0` plus `connectTimeoutMs`. -/
private def prefaceArm : Nat := 5000

/-- The first retry target: the fake clock's `t = 0` plus `reconnectWaitMs`
with a zero jitter sample. -/
private def retryArm : Nat := 1000

/-- The configuration every TCP15 scenario shares: a deterministic retry wait
and no heartbeat arms. -/
private def configFor (peer : Peer) : Config :=
  { host := "127.0.0.1"
    port := peer.port
    connectTimeoutMs := 5000
    reconnectWaitMs := 1000
    reconnectJitterMs := 0
    pingIntervalMs := 0 }

/-- Pop the next public lifecycle event, bounded only to classify a stuck
setup.  An expired guard is a setup failure, never the observed outcome. -/
private partial def waitNextEvent (client : Client) (milliseconds : Nat) :
    IO (Option ReconnectEvent) := do
  let deadline ← IO.monoMsNow
  let rec go : IO (Option ReconnectEvent) := do
    match ← client.nextReconnectEvent? with
    | some event => return some event
    | none =>
      if (← IO.monoMsNow) ≥ deadline + milliseconds then return none
      else sleepMillis 5; go
  go

/-- Poll the public terminal snapshot, bounded only to classify a stuck
setup. -/
private partial def waitClosed (client : Client) (milliseconds : Nat) :
    IO (Option (Option ClientError)) := do
  let deadline ← IO.monoMsNow
  let rec go : IO (Option (Option ClientError)) := do
    match ← client.pollClosedDetailed with
    | some snapshot => return some snapshot
    | none =>
      if (← IO.monoMsNow) ≥ deadline + milliseconds then return none
      else sleepMillis 5; go
  go

/-- Close the client exactly once, keeping a failure as a teardown
diagnostic. -/
private def closeWithCleanup (client : Client) : IO (Option String) := do
  try
    match ← client.close with
    | .ok () => return none
    | .error error => return some s!"teardown: Client.close returned {repr error}"
  catch error =>
    return some s!"teardown: Client.close raised {error}"

/-! ## TCP15a — the recovery-reset assertion and the unknown-error control -/

/-- TCP15a's auth subcase body: after the replacement handshake reports
`.reconnected` and a server PING/PONG proves the recovery, a later authorization
error of the same class begins a fresh retry sequence. -/
private def tcp15aAfterStart (peer : Peer) (fake : FakeClock) (client : Client) :
    IO Result := do
  if !(← peer.waitCommand (fun command =>
      command.connection == 0 && command.kind == .connect) 5000) then
    return .setup "setup: the peer never parsed the initial CONNECT"
  if !(← peer.sendErr 0 authText) then
    return .setup "setup: the peer could not write the initial authorization error"
  let firstEvent : ReconnectStatus := .reconnecting 1 (.transport authText)
  match ← waitNextEvent client 5000 with
  | none =>
    return .setup
      "setup: the first .reconnecting event did not appear within the bounded guard"
  | some event =>
    if event.status != firstEvent then
      return .assertion
        s!"the initial authorization error produced {repr event.status}, not {repr firstEvent}"
  let arms ← fake.arms.get
  if arms.head? != some prefaceArm then
    return .setup
      s!"setup: the first armed target was {repr arms.head?}, not the {prefaceArm} initial-INFO preface deadline"
  -- A split first read publishes more than one preface-deadline arm; the retry
  -- arm is the first target after every recorded preface arm.
  let prefaceCount := (arms.filter (fun target => target == prefaceArm)).length
  let armTask ← IO.asTask (fake.waitNextArm prefaceCount)
  match ← awaitWithin armTask 5000 with
  | none =>
    return .setup "setup: no retry wait was armed after the .reconnecting event"
  | some (.error failure) =>
    return .setup s!"setup: the retry-arm observer raised {failure}"
  | some (.ok target) =>
    if target != retryArm then
      return .setup
        s!"setup: the retry wait armed {target}, not {retryArm} (0 + 1000 with a zero jitter sample)"
    fake.advanceTo retryArm
    if !(← peer.waitAccepted 2 5000) then
      return .setup
        "setup: the replacement connection was not accepted after the exact retry target"
    if !(← peer.waitCommand (fun command =>
        command.connection == 1 && command.kind == .connect) 5000) then
      return .setup "setup: the replacement connection's CONNECT was not parsed"
    match ← waitNextEvent client 5000 with
    | none =>
      return .setup
        "setup: the .reconnected event did not appear within the bounded guard"
    | some event =>
      if event.status != .reconnected then
        return .assertion
          s!"the recovery event was {repr event.status}, not .reconnected"
    if !(← peer.sendPing 1) then
      return .setup "setup: the peer could not send the recovery PING"
    if !(← peer.waitCommand (fun command =>
        command.connection == 1 && command.kind == .pong) 5000) then
      return .setup "setup: the client did not answer the recovery PING with PONG"
    if !(← peer.sendErr 1 authText) then
      return .setup
        "setup: the peer could not write the same authorization error on the replacement connection"
    -- The Then: the next public event after the recovered connection's
    -- same-class authorization error.
    match ← waitNextEvent client 5000 with
    | none =>
      return .setup
        "setup: the post-recovery event did not appear within the bounded guard"
    | some event =>
      let expected : ReconnectStatus := .reconnecting 1 (.transport authText)
      if event.status != expected then
        return .assertion
          s!"after the replacement .reconnected, the same authorization error produced {repr event.status}, not {repr expected}"
      return .passed

/-- TCP15a's auth subcase: start the client, run the body under its bounded
guard, close exactly once and shut the peer down. -/
private def tcp15aAuth : IO Result := do
  let peer ← Peer.start false
    (greetings := [infoLine "nonce-15a-0", infoLine "nonce-15a-1"])
  try
    let fake ← FakeClock.new 0
    match ← Client.Testing.startWithFetchClock (configFor peer) fake.clock with
    | .error error => return .setup s!"setup: the client could not start: {error}"
    | .ok client => do
      let primary ←
        try
          tcp15aAfterStart peer fake client
        catch error =>
          pure (.setup s!"setup: the post-start action raised {error}")
      let cleanup ← closeWithCleanup client
      return withCleanup primary cleanup
  finally
    peer.shutdown

/-- TCP15a's unknown-error control body: an error outside the authorization
class is terminal after exactly one accepted connection. -/
private def tcp15aUnknownAfterStart (peer : Peer) (client : Client) : IO Result := do
  if !(← peer.waitAccepted 1 5000) then
    return .setup
      "setup: the unknown-error control's peer did not accept the initial connection"
  if !(← peer.waitCommand (fun command =>
      command.connection == 0 && command.kind == .connect) 5000) then
    return .setup
      "setup: the unknown-error control's peer never parsed the initial CONNECT"
  if !(← peer.sendErr 0 unknownText) then
    return .setup "setup: the peer could not write the unknown protocol error"
  let expected : Option (Option ClientError) := some (some (.transport unknownText))
  match ← waitClosed client 5000 with
  | none =>
    return .setup
      "setup: the unknown-error control's terminal result did not appear within the bounded guard"
  | some snapshot =>
    if snapshot != expected then
      return .assertion
        s!"the unknown protocol error produced {repr snapshot}, not {repr expected}"
  sleepMillis 250
  let accepted ← peer.accepted
  if accepted != 1 then
    return .assertion
      s!"the unknown protocol error produced another attempt ({accepted} accepted, not 1)"
  return .passed

/-- TCP15a's unknown-error control: start the client, run the body under its
bounded guard, close exactly once and shut the peer down. -/
private def tcp15aUnknown : IO Result := do
  let peer ← Peer.start false (greetings := [infoLine "nonce-15a-unknown"])
  try
    let fake ← FakeClock.new 0
    match ← Client.Testing.startWithFetchClock (configFor peer) fake.clock with
    | .error error =>
      return .setup s!"setup: the unknown-error control could not start: {error}"
    | .ok client => do
      let primary ←
        try
          tcp15aUnknownAfterStart peer client
        catch error =>
          pure (.setup s!"setup: the unknown-error control raised {error}")
      let cleanup ← closeWithCleanup client
      return withCleanup primary cleanup
  finally
    peer.shutdown

private def scenarioTcp15a : IO Result := do
  let auth ← tcp15aAuth
  let unknown ← tcp15aUnknown
  return combine auth unknown

/-! ## The exact-target read adapter shared by TCP15b and TCP15c -/

private inductive AdapterPhase where
  | greeting
  | collecting
  | transparent
  deriving Inhabited, BEq

private structure AdapterState where
  phase : AdapterPhase := .greeting
  collected : ByteArray := ByteArray.empty

private def attemptIO (action : IO α) : IO (Except IO.Error α) :=
  try
    return .ok (← action)
  catch error =>
    return .error error

private def settleTarget (confirmed : IO.Promise (Except String Unit))
    (reason : String) : IO Unit := do
  if !(← confirmed.isResolved) then
    confirmed.resolve (.error reason)

private def confirmTarget (confirmed : IO.Promise (Except String Unit)) : IO Unit := do
  if !(← confirmed.isResolved) then
    confirmed.resolve (.ok ())

/-- Collect the connection's own reads until they equal `target`, confirm
immediately before returning that buffer once, and pass later reads through.  A
mismatch, a short read followed by end of stream or a read error settles the
setup failure. -/
private partial def collectExactTarget (read : IO (Option ByteArray))
    (state : IO.Ref AdapterState) (confirmed : IO.Promise (Except String Unit))
    (target : ByteArray) (collected : ByteArray) : IO (Option ByteArray) := do
  let current ← state.get
  match ← attemptIO read with
  | .error error =>
    settleTarget confirmed
      s!"reading the connection failed before the exact target arrived: {error}"
    throw error
  | .ok none =>
    settleTarget confirmed "the connection ended before the exact target arrived"
    if collected.isEmpty then
      return none
    else do
      state.set { current with phase := .transparent, collected := ByteArray.empty }
      return some collected
  | .ok (some bytes) =>
    let combined := collected ++ bytes
    if combined.size > target.size || target.extract 0 combined.size != combined then do
      settleTarget confirmed "the connection bytes did not match the exact target"
      state.set { current with phase := .transparent, collected := ByteArray.empty }
      return some combined
    else if combined.size == target.size then do
      confirmTarget confirmed
      state.set { current with phase := .transparent, collected := ByteArray.empty }
      return some combined
    else do
      state.set { current with collected := combined }
      collectExactTarget read state confirmed target combined

private def runAdapter (read : IO (Option ByteArray)) (state : IO.Ref AdapterState)
    (confirmed : IO.Promise (Except String Unit)) (target : ByteArray) :
    IO (Option ByteArray) := do
  let current ← state.get
  match current.phase with
  | .transparent => read
  | .greeting =>
    -- The seam first offers the greeting the handshake already consumed; that
    -- marks the handshake boundary and is not part of the collected target.
    state.set { current with phase := .collecting }
    read
  | .collecting =>
    collectExactTarget read state confirmed target current.collected

/-- Build the stateful read adapter for one exact target.  `confirmed` resolves
`ok` immediately before the target is returned once and `error` when the
connection cannot deliver it. -/
private def exactTargetReadAdapter (target : ByteArray)
    (confirmed : IO.Promise (Except String Unit)) :
    IO Client.Testing.ConnectionReadAdapter := do
  let state ← IO.mkRef ({} : AdapterState)
  return fun read => runAdapter read state confirmed target

/-- Wait for the adapter's target confirmation within its bounded setup
guard. -/
private def awaitTargetConfirmed (confirmed : IO.Promise (Except String Unit)) :
    IO (Option String) := do
  if !(← pollUntil ((← IO.monoMsNow) + 5000)
      (do return ← confirmed.isResolved)) then
    return some "setup: the read adapter did not confirm the exact target within its watchdog"
  match ← IO.wait (IO.Promise.result? confirmed) with
  | some (.error reason) => return some s!"setup: the read adapter refused the target: {reason}"
  | some (.ok ()) => return none
  | none => return some "setup: the read adapter confirmation was dropped"

/-! ## TCP15b — the terminal repeat inside one read -/

/-- The exact two identical frames the peer writes, built from the same error
text the caller's typed cause must carry. -/
private def tcp15bTarget : ByteArray :=
  ("-ERR '" ++ authText ++ "'\r\n").toUTF8 ++
    ("-ERR '" ++ authText ++ "'\r\n").toUTF8

/-- TCP15b's body: the peer writes the exact two identical authorization frames
once the original CONNECT is parsed.  The adapter returns them together, the
peer observes the client's own FIN as the settle barrier, and the caller's
immediate `pollClosedDetailed` must be the terminal transport cause carrying
the same error text both frames carried. -/
private def tcp15bAfterStart (peer : Peer)
    (confirmed : IO.Promise (Except String Unit)) (client : Client) :
    IO Result := do
  if !(← peer.waitCommand (fun command =>
      command.connection == 0 && command.kind == .connect) 5000) then
    return .setup "setup: the peer never parsed the original CONNECT"
  if !(← peer.sendRaw 0 tcp15bTarget) then
    return .setup "setup: the peer could not write the exact repeated-error target"
  match ← awaitTargetConfirmed confirmed with
  | some detail => return .setup detail
  | none => pure ()
  if !(← peer.awaitClientFin 0 5000) then
    return .setup
      "setup: the peer never observed the client's own FIN on connection 1"
  -- The Then: the caller's immediate public terminal snapshot.
  let observed ← client.pollClosedDetailed
  let expected : Option (Option ClientError) := some (some (.transport authText))
  if observed != expected then
    return .assertion
      s!"the caller's pollClosedDetailed returned {repr observed}, not {repr expected}, after the peer returned the identical authorization error twice in one read"
  return .passed

/-- TCP15b: start the client with the exact-target adapter, run the body under
its bounded guard, close exactly once and shut the peer down. -/
private def scenarioTcp15b : IO Result := do
  let peer ← Peer.start false (greetings := [infoLine "nonce-15b"])
  try
    let fake ← FakeClock.new 0
    let confirmed ← IO.Promise.new
    let adapter ← exactTargetReadAdapter tcp15bTarget confirmed
    match ← Client.Testing.startWithConnectionReadAdapter
        (configFor peer) fake.clock adapter with
    | .error error => return .setup s!"setup: the client could not start: {error}"
    | .ok client => do
      let primary ←
        try
          tcp15bAfterStart peer confirmed client
        catch error =>
          pure (.setup s!"setup: the post-start action raised {error}")
      let cleanup ← closeWithCleanup client
      return withCleanup primary cleanup
  finally
    peer.shutdown

/-! ## TCP15c — different wording in the same authorization class -/

/-- The exact two differently worded frames the peer writes in one read, built
from the same texts the caller's typed cause must distinguish. -/
private def tcp15cTarget : ByteArray :=
  ("-ERR '" ++ authText ++ "'\r\n").toUTF8 ++
    ("-ERR '" ++ secondAuthText ++ "'\r\n").toUTF8

/-- TCP15c's body: the peer writes both differently worded authorization frames
in one read once the original CONNECT is parsed.  The adapter hands them to the
unchanged parser together while the fake retry clock stays held.  The next
public lifecycle event must be the terminal close carrying the second frame's
own text, and the terminal snapshot must bind the same text. -/
private def tcp15cAfterStart (peer : Peer)
    (confirmed : IO.Promise (Except String Unit)) (client : Client) :
    IO Result := do
  if !(← peer.waitCommand (fun command =>
      command.connection == 0 && command.kind == .connect) 5000) then
    return .setup "setup: the peer never parsed the original CONNECT"
  if !(← peer.sendRaw 0 tcp15cTarget) then
    return .setup
      "setup: the peer could not write the exact differently worded target"
  match ← awaitTargetConfirmed confirmed with
  | some detail => return .setup detail
  | none => pure ()
  -- The fake retry clock stays held: a pre-fix retry must remain observable as
  -- a lifecycle event rather than dial again.
  match ← waitNextEvent client 5000 with
  | none =>
    return .setup
      "setup: the terminal event did not appear within the bounded guard"
  | some event =>
    match event.status with
    | .closed (some (.transport text)) _ =>
      if text != secondAuthText then
        return .assertion
          s!"the terminal close carried {repr text}, not the second frame's {repr secondAuthText}"
    | other =>
      return .assertion
        s!"different wording in the same authorization class produced {repr other}, not a terminal close carrying {repr secondAuthText}"
  let snapshot ← client.pollClosedDetailed
  let expected : Option (Option ClientError) := some (some (.transport secondAuthText))
  if snapshot != expected then
    return .assertion
      s!"the caller's pollClosedDetailed returned {repr snapshot}, not {repr expected}, after the peer returned two differently worded authorization errors in one read"
  return .passed

/-- TCP15c: start the client with the exact-target adapter, run the body under
its bounded guard, close exactly once and shut the peer down. -/
private def scenarioTcp15c : IO Result := do
  let peer ← Peer.start false (greetings := [infoLine "nonce-15c"])
  try
    let fake ← FakeClock.new 0
    let confirmed ← IO.Promise.new
    let adapter ← exactTargetReadAdapter tcp15cTarget confirmed
    match ← Client.Testing.startWithConnectionReadAdapter
        (configFor peer) fake.clock adapter with
    | .error error => return .setup s!"setup: the client could not start: {error}"
    | .ok client => do
      let primary ←
        try
          tcp15cAfterStart peer confirmed client
        catch error =>
          pure (.setup s!"setup: the post-start action raised {error}")
      let cleanup ← closeWithCleanup client
      return withCleanup primary cleanup
  finally
    peer.shutdown

/-! ## Entry point -/

private def runOne (name : String) (action : IO Result) : IO UInt32 := do
  let result ←
    try
      action
    catch error =>
      pure (.setup s!"the scenario could not be set up: {error}")
  finish name result

/-- The driver's entry point: no argument runs TCP15a, TCP15b and TCP15c, and a
selector narrows the run to one of them.  Each selector runs only its
scenario. -/
def main (args : List String) : IO UInt32 := do
  let tcp15a := (scenarioNameTcp15a, scenarioTcp15a)
  let tcp15b := (scenarioNameTcp15b, scenarioTcp15b)
  let tcp15c := (scenarioNameTcp15c, scenarioTcp15c)
  match args with
  | [] =>
    let statuses ← [tcp15a, tcp15b, tcp15c].mapM
      (fun (name, action) => runOne name action)
    (← IO.getStdout).flush
    let status :=
      if statuses.any (· == 2) then 2
      else if statuses.any (· == 1) then 1
      else 0
    IO.Process.exit status.toUInt8
  | ["TCP15a"] =>
    let status ← runOne tcp15a.1 tcp15a.2
    (← IO.getStdout).flush
    IO.Process.exit status.toUInt8
  | ["TCP15b"] =>
    let status ← runOne tcp15b.1 tcp15b.2
    (← IO.getStdout).flush
    IO.Process.exit status.toUInt8
  | ["TCP15c"] =>
    let status ← runOne tcp15c.1 tcp15c.2
    (← IO.getStdout).flush
    IO.Process.exit status.toUInt8
  | selector :: _ =>
    IO.eprintln s!"unknown selector: {selector}"
    IO.eprintln
      "usage: nats-transport-tcp-contract-reconnect-failures [TCP15a] [TCP15b] [TCP15c]"
    return 3
