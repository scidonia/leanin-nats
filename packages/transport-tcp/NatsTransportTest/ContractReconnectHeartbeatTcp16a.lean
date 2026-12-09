/-
  TCP16a — the replacement heartbeat is registered before `.reconnected`.

  The fake clock is the only scheduler: a wait is released at its recorded
  absolute target, and the scripted peer's parsed PING/PONG trace is the
  observation.  No `Then` uses elapsed time.  The same requirement runs on two
  independently initialized carriers, plaintext `nats://` and verified direct
  TLS `tls://`; both cases execute in one invocation.
-/
import NatsTransport.Client
import NatsTransportTest.Checks
import NatsTransportTest.ContractReconnectPeer

open Nats.Transport.TCP
open Nats.Transport.TCP.Test
open Nats.Transport.TCP.Test.Contract

private def natsRoute : String :=
  "TCP16a (nats://)"

private def tlsRoute : String :=
  "TCP16a (verified tls://)"

private def pingCount (peer : Peer) (connection : Nat) : IO Nat := do
  return ((← peer.commands).filter (fun command =>
    command.connection == connection && command.kind == .ping)).length

private partial def waitPings (peer : Peer) (connection : Nat) (count : Nat)
    (milliseconds : Nat) : IO Bool := do
  let deadline ← IO.monoMsNow
  let rec go : IO Bool := do
    if (← pingCount peer connection) ≥ count then return true
    else if (← IO.monoMsNow) ≥ deadline + milliseconds then return false
    else Contract.sleepMillis 5; go
  go

private partial def waitReconnected (client : Client) (milliseconds : Nat) : IO Bool := do
  let deadline ← IO.monoMsNow
  let rec go : IO Bool := do
    match ← client.nextReconnectEvent? with
    | some event =>
      match event.status with
      | .reconnected => return true
      | _ => go
    | none =>
      if (← IO.monoMsNow) ≥ deadline + milliseconds then return false
      else Contract.sleepMillis 5; go
  go

/-- A test-local gate on one heartbeat clock registration.

The gate starts disarmed and passes every `waitUntil` through.  Once armed,
the next call whose target is `expected` resolves `entered` and then blocks on
`release` *before* the underlying clock records the wait and its arm.  It
matches one call only, so the pre-loss arm and the replacement handshake's
other waits are unaffected. -/
private structure HeartbeatArmGate where
  expected : Nat
  armed : IO.Ref Bool
  entered : IO.Promise Unit
  release : IO.Promise Unit

private def HeartbeatArmGate.new (expected : Nat) : IO HeartbeatArmGate := do
  return { expected
           armed := ← IO.mkRef false
           entered := ← IO.Promise.new
           release := ← IO.Promise.new }

private def HeartbeatArmGate.clock (gate : HeartbeatArmGate) (fake : FakeClock) :
    Client.Testing.FetchClock :=
  { fake.clock with
    waitUntil := fun target => do
      if (← gate.armed.get) && target == gate.expected then
        gate.armed.set false
        gate.entered.resolve ()
        let _ ← IO.wait gate.release.result?
      fake.clock.waitUntil target }

/-- The next lifecycle event, without discarding a later one. -/
private partial def nextReconnectEventWithin (client : Client) (milliseconds : Nat) :
    IO (Option ReconnectEvent) := do
  let deadline ← IO.monoMsNow
  let rec go : IO (Option ReconnectEvent) := do
    match ← client.nextReconnectEvent? with
    | some event => return some event
    | none =>
      if (← IO.monoMsNow) ≥ deadline + milliseconds then return none
      else Contract.sleepMillis 5; go
  go

private def armOffset (rest : List Nat) (index target : Nat) : Option Nat :=
  match rest with
  | [] => none
  | value :: more =>
    if value == target then some (index + 1)
    else armOffset more (index + 1) target

/-- The cursor just after the first recorded arm equal to `target` at or after
`cursor`, waiting for it to be recorded if it is not there yet.  Reading the
arm list is the observation; the wait is only a watchdog. -/
private partial def armCursorAfter (fake : FakeClock) (cursor target : Nat)
    (milliseconds : Nat) : IO (Option Nat) := do
  let deadline ← IO.monoMsNow
  let rec go : IO (Option Nat) := do
    let arms ← fake.arms.get
    match armOffset (arms.drop cursor) cursor target with
    | some next => return some next
    | none =>
      if (← IO.monoMsNow) ≥ deadline + milliseconds then return none
      else Contract.sleepMillis 5; go
  go

private def pubIndexOn (peer : Peer) (connection : Nat) (subject : String) : IO (Option Nat) := do
  return ((← peer.commands).find? (fun command =>
    command.connection == connection && command.kind == .pub &&
      command.subject == some subject)).map (·.index)

private def firstPingIndex (peer : Peer) (connection : Nat) : IO (Option Nat) := do
  return ((← peer.commands).find? (fun command =>
    command.connection == connection && command.kind == .ping)).map (·.index)

/-- Release the next recorded heartbeat interval. -/
private def advanceInterval (fake : FakeClock) (milliseconds : Nat) : IO (Option Nat) := do
  match ← fake.waitArmed milliseconds with
  | none => return none
  | some target => fake.advanceTo target; return some target

private def scenarioDefaultInterval (tls : Bool) : IO (Option String) := do
  let peer ← Peer.start tls (greetings := [infoLine "n1", infoLine "n2"])
  try
    let ca ← match tls with
      | true =>
        match ← peer.caFile with
        | some ca => pure (some ca)
        | none => return some "the TLS peer produced no trust anchor"
      | false => pure none
    let config : Config :=
      { reconnectWaitMs := 0
        tls := ca.map (fun file => { caFile := some file }) }
    let interval := config.pingIntervalMs
    -- The one-millisecond jitter sample puts the retry target one millisecond
    -- after the instant at which the loss is processed below.
    let fake ← FakeClock.new 1
    let gate ← HeartbeatArmGate.new (interval * 3)
    peer.setAutoPong false
    match ← Client.Testing.startWithFetchClock
        { config with host := "127.0.0.1", port := peer.port } (gate.clock fake) with
    | .error error => return some s!"start failed: {error}"
    | .ok client => do
      let bodyOutcome : Except String (Option String) ←
        try
          let detail ← (do
            if !(← fake.waitTarget interval 4000) then
              return some "the default client registered no 120,000 ms heartbeat deadline"
            fake.advanceTo (interval - 1)
            match ← client.publish "before-tick" "one".toUTF8 with
            | .error error => return some s!"the pre-tick marker was refused: {error}"
            | .ok () => pure ()
            if !(← peer.waitCommand (fun c =>
                c.connection == 0 && c.kind == .pub && c.subject == some "before-tick") 3000) then
              return some "the peer never parsed the pre-tick marker PUB"
            if (← pingCount peer 0) != 0 then
              return some "a heartbeat PING appeared before the 120,000 ms target"
            fake.advanceTo interval
            if !(← waitPings peer 0 1 2000) then
              return some "no heartbeat PING appeared at the 120,000 ms target"
            match ← client.publish "after-tick" "two".toUTF8 with
            | .error error => return some s!"the post-tick marker was refused: {error}"
            | .ok () => pure ()
            if !(← peer.waitCommand (fun c =>
                c.connection == 0 && c.kind == .pub && c.subject == some "after-tick") 3000) then
              return some "the peer never parsed the post-tick marker PUB"
            match ← firstPingIndex peer 0, ← pubIndexOn peer 0 "after-tick" with
            | some ping, some pub =>
              if ping >= pub then
                return some s!"the heartbeat PING index {ping} did not precede the marker PUB index {pub}"
            | _, none => return some "the peer never parsed the post-tick marker PUB"
            | none, _ => return some "the peer never parsed the heartbeat PING"
            let _ ← peer.sendPong 0
            match ← advanceInterval fake 4000 with
            | none => return some "the heartbeat did not re-arm after the first PONG"
            | some target =>
              if target != interval * 2 then
                return some s!"the re-armed heartbeat target was {target}, not 240,000"
            if !(← waitPings peer 0 2 2000) then
              return some "the second heartbeat PING did not appear at its target"
            if !(← fake.waitTarget (interval * 3) 4000) then
              return some "the pre-loss heartbeat did not arm its 360,000 ms deadline"
            let preLossCursor ← match ← armCursorAfter fake 0 (interval * 3) 4000 with
              | some cursor => pure cursor
              | none => return some "the pre-loss 360,000 ms arm was never recorded"
            -- Process the loss one millisecond before the retry target, so the
            -- retry wait is still pending and the same Client's `.reconnecting`
            -- event is observable before the replacement handshake can start.
            fake.advanceTo (interval * 2 - 1)
            gate.armed.set true
            peer.closeConnection 0
            match ← nextReconnectEventWithin client 4000 with
            | none =>
              return some "the lifecycle reported no .reconnecting event after the loss"
            | some event =>
              match event.status with
              | .reconnecting 1 _ => pure ()
              | other =>
                return some s!"the lifecycle reported {repr other}, not .reconnecting 1 after the loss"
            if !(← fake.waitTarget (interval * 2) 4000) then
              return some "the loss armed no retry wait at 240,000 ms"
            fake.advanceTo (interval * 2)
            if !(← peer.waitAccepted 2 5000) then
              return some "no replacement connection was accepted after the heartbeat loss"
            if !(← awaitPromise gate.entered 5000) then
              return some "the replacement heartbeat reached no gated waitUntil"
            let replacementCursor := (← fake.arms.get).length
            if replacementCursor ≤ preLossCursor then
              return some "the replacement waitUntil was entered before a new arm followed the pre-loss arm"
            match ← client.nextReconnectEvent? with
            | none => pure ()
            | some event =>
              return some s!"the same Client published {repr event.status} before its replacement heartbeat deadline was registered"
            gate.release.resolve ()
            let armTask ← IO.asTask (fake.waitNextArm replacementCursor)
            let replacementTarget ← match ← awaitWithin armTask 4000 with
              | some (.ok target) => pure target
              | some (.error failure) =>
                return some s!"the replacement heartbeat arm task failed: {failure}"
              | none => return some "the replacement heartbeat deadline was never registered after the gate released"
            if replacementTarget != interval * 3 then
              return some s!"the replacement heartbeat target was {replacementTarget}, not 360,000"
            if !(← waitReconnected client 5000) then
              return some "the replacement handshake did not report .reconnected after its heartbeat arm"
            fake.advanceTo (interval * 3 - 1)
            match ← client.publish "resume-before" "three".toUTF8 with
            | .error error => return some s!"the resumed pre-tick marker was refused: {error}"
            | .ok () => pure ()
            if !(← peer.waitCommand (fun c =>
                c.connection == 1 && c.kind == .pub && c.subject == some "resume-before") 3000) then
              return some "the peer never parsed the resumed pre-tick marker PUB"
            if (← pingCount peer 1) != 0 then
              return some "a queued heartbeat PING appeared before the resumed target"
            fake.advanceTo (interval * 3)
            if !(← waitPings peer 1 1 2000) then
              return some "no resumed heartbeat PING appeared at the replacement target"
            match ← client.publish "resume-after" "four".toUTF8 with
            | .error error => return some s!"the resumed post-tick marker was refused: {error}"
            | .ok () => pure ()
            if !(← peer.waitCommand (fun c =>
                c.connection == 1 && c.kind == .pub && c.subject == some "resume-after") 3000) then
              return some "the peer never parsed the resumed post-tick marker PUB"
            match ← firstPingIndex peer 1, ← pubIndexOn peer 1 "resume-after" with
            | some ping, some pub =>
              if ping >= pub then
                return some s!"the resumed PING index {ping} did not precede the marker PUB index {pub}"
            | _, none => return some "the peer never parsed the resumed marker PUB"
            | none, _ => return some "the peer never parsed the resumed heartbeat PING"
            let _ ← peer.sendPong 1
            return none)
          pure (.ok detail)
        catch error =>
          pure (.error s!"setup: the scenario body raised {error}")
      -- Release the replacement-heartbeat gate before the close on every
      -- post-start path, so a body that stopped at the held-gate assertion
      -- does not leave a wait blocked inside `waitUntil`.  The success path
      -- has already released it.
      if !(← gate.release.isResolved) then
        gate.release.resolve ()
      -- The close runs on every post-start path, including a body that threw.
      let closeOutcome : Except String Unit ←
        try
          match ← client.close with
          | .ok () => pure (.ok ())
          | .error error => pure (.error s!"client.close reported {error}")
        catch error =>
          pure (.error s!"client.close raised {error}")
      peer.shutdown
      match bodyOutcome, closeOutcome with
      | .ok none, .ok () => return none
      | .ok (some primary), .ok () => return some primary
      | .ok none, .error message => return some s!"setup: {message}"
      | .ok (some primary), .error message => return some s!"{primary}\n{message}"
      | .error primary, .ok () => return some primary
      | .error primary, .error message => return some s!"{primary}\n{message}"
  finally
    peer.shutdown

private def run (name : String) (action : IO (Option String)) : IO Bool := do
  IO.println s!"RUN   {name}"
  (← IO.getStdout).flush
  match ← tryIO action with
  | .ok none => IO.println s!"PASS  {name}"; return true
  | .ok (some detail) => do
    IO.println s!"FAIL  {name}"
    for line in detail.splitOn "\n" do IO.println s!"      {line}"
    return false
  | .error failure => do
    IO.println s!"FAIL  {name}"
    IO.println s!"      the scenario could not run: {failure}"
    return false

def main (args : List String) : IO UInt32 := do
  match args with
  | [] | ["TCP16a"] =>
    let natsOk ← run natsRoute (scenarioDefaultInterval false)
    let tlsOk ← run tlsRoute (scenarioDefaultInterval true)
    (← IO.getStdout).flush
    IO.Process.exit (if natsOk && tlsOk then (0 : UInt8) else 1)
  | _ =>
    IO.eprintln
      "usage: nats-transport-tcp-contract-reconnect-heartbeat-tcp16a [TCP16a]"
    return 3
