/-
  TCP19a — a heartbeat registration failure ends the active Client.

  Actor: an application caller holding one TCP `nats://` Client created through
  the existing test-only clock injection; it observes only the public start,
  lifecycle and close operations.

  Boundary: that same Client's public `nextReconnectEvent?`,
  `waitClosedDetailed` and `pollClosedDetailed`, plus the deterministic
  loopback peer's parsed `PONG` on the replacement connection.

  The fake clock is the only scheduler and a wait is released at its recorded
  absolute target.  The initial connection's server PING is answered by the
  live Client before the loss, and that PONG is the positive detector control.
  After the retry target is released and the replacement CONNECT is parsed, a
  test-local clock wrapper holds the replacement heartbeat's `waitUntil` at its
  production target and raises one injected `IO.Error` there.  The terminal
  close is then raced against the peer's parsed post-failure PONG on the
  replacement connection.  No `Then` uses elapsed time.  The harness reads the
  host clock only to bound its own watchdogs; an expiry is a setup failure,
  never the asserted outcome.

  Invoked with no argument this driver runs its one scenario, TCP19a.  The
  same scenario is selected by the sole argument `TCP19a`; every other
  argument is invalid.

  Exit status: `0` every relation held; `1` an assertion failed, of which a
  post-failure PONG winning the close race is the decisive form; `2` a setup,
  positive-control or watchdog failure; `3` an invalid selector.
-/
import NatsTransport.Client
import NatsTransportTest.ContractReconnectPeer

open Std
open Std.Async
open Nats.Transport.TCP
open Nats.Transport.TCP.Test
open Nats.Transport.TCP.Test.Contract

private def scenarioName : String :=
  "TCP19a: heartbeat registration failure ends the active Client"

private inductive Result where
  | passed
  | assertion (detail : String)
  | setup (detail : String)

private def finish (result : Result) : IO UInt32 := do
  match result with
  | .passed =>
    IO.println s!"PASS  {scenarioName}"
    return 0
  | .assertion detail =>
    IO.println s!"ASSERTION-FAILURE  {scenarioName}"
    for line in detail.splitOn "\n" do
      IO.println s!"      {line}"
    return 1
  | .setup detail =>
    IO.println s!"SETUP-FAILURE  {scenarioName}"
    for line in detail.splitOn "\n" do
      IO.println s!"      {line}"
    return 2

/-- The one refusal the clock wrapper raises from the held replacement
heartbeat registration. -/
private def injectedError : IO.Error :=
  IO.userError "TCP19a: the replacement heartbeat clock wait was refused"

/-- The typed cause the Client's own registration-failure path builds from the
injected error: the production format applied to the same value, so the
expectation cannot silently disagree with the code. -/
private def expectedCause : ClientError :=
  .transport s!"registering the heartbeat timer failed: {injectedError}"

/-- A test-local gate on one heartbeat clock registration.

The wrapper delegates `nowMs`, `jitterBelow` and every other `waitUntil` to the
scripted clock.  Once armed, the first `waitUntil` whose target is `expected`
resolves `entered` (the positive entry observation) and then blocks until
`release`; when released it raises `failure` instead of creating the wait.  It
matches one call only, so the retry wait, the greeting deadline and the
pre-loss heartbeat arm pass through untouched. -/
private structure ReplacementHeartbeatGate where
  expected : Nat
  matched : IO.Ref Bool
  entered : IO.Promise Unit
  release : IO.Promise Unit
  failure : IO.Error

private def ReplacementHeartbeatGate.new (expected : Nat) (failure : IO.Error) :
    IO ReplacementHeartbeatGate := do
  return { expected := expected
           matched := ← IO.mkRef false
           entered := ← IO.Promise.new
           release := ← IO.Promise.new
           failure := failure }

private def ReplacementHeartbeatGate.clock (gate : ReplacementHeartbeatGate)
    (fake : FakeClock) : Client.Testing.FetchClock :=
  { fake.clock with
    waitUntil := fun target => do
      if (← gate.matched.get) || target != gate.expected then
        fake.clock.waitUntil target
      else do
        gate.matched.set true
        gate.entered.resolve ()
        let _ ← IO.wait gate.release.result?
        throw gate.failure }

/-- Wait for the first `.reconnecting 1` lifecycle event, bounded only to
classify a stuck setup. -/
private partial def waitReconnectingFirst (client : Client) (milliseconds : Nat) :
    IO Bool := do
  let deadline ← IO.monoMsNow
  let rec go : IO Bool := do
    match ← client.nextReconnectEvent? with
    | some event =>
      match event.status with
      | .reconnecting 1 _ => return true
      | _ => go
    | none =>
      if (← IO.monoMsNow) ≥ deadline + milliseconds then return false
      else sleepMillis 5; go
  go

/-- Wait for the terminal `.closed` lifecycle event, bounded only to classify a
stuck setup.  The outer `none` is the watchdog, `some none` a clean terminal
event and `some (some cause)` the typed terminal cause. -/
private partial def waitTerminalEvent (client : Client) (milliseconds : Nat) :
    IO (Option (Option ClientError)) := do
  let deadline ← IO.monoMsNow
  let rec go : IO (Option (Option ClientError)) := do
    match ← client.nextReconnectEvent? with
    | some event =>
      match event.status with
      | .closed cause _ => return some cause
      | _ => go
    | none =>
      if (← IO.monoMsNow) ≥ deadline + milliseconds then return none
      else sleepMillis 5; go
  go

/-- What the close-versus-PONG race observed. -/
private inductive CloseOrPong where
  | closed (result : Except IO.Error (Option ClientError))
  | pong
  | pongWatchdog
  | pongFailed (error : IO.Error)

/-- Race the public terminal wait against the peer's parsed post-failure PONG
on the replacement connection, without a timeout of its own.  The PONG
watcher's own watchdog only turns a stuck setup into `pongWatchdog`. -/
private def raceCloseAgainstPong
    (closedTask : Task (Except IO.Error (Option ClientError)))
    (pongTask : Task (Except IO.Error Bool)) : IO CloseOrPong :=
  Async.block do
    let closedSelector : Selectable CloseOrPong :=
      { selector := taskSelector closedTask
        cont := fun result => pure (.closed result) }
    let pongSelector : Selectable CloseOrPong :=
      { selector := taskSelector pongTask
        cont := fun result =>
          match result with
          | .ok found => if found then pure .pong else pure .pongWatchdog
          | .error error => pure (.pongFailed error) }
    Selectable.one #[closedSelector, pongSelector]

private def scenario : IO Result := do
  let peer ← Peer.start false
    (greetings := [infoLine "tcp19a-initial", infoLine "tcp19a-replacement"])
  try
    let fake ← FakeClock.new 0
    let config : Config :=
      { host := "127.0.0.1"
        port := peer.port
        reconnectWaitMs := 1000
        reconnectJitterMs := 0
        pingIntervalMs := 120000
        maxReconnect := 1 }
    -- The loss is processed at virtual 0, so the retry wait is the fixed wait
    -- plus the zero jitter sample the scripted clock returns.
    let retryTarget := 0 + config.reconnectWaitMs + 0
    -- The replacement heartbeat re-arms from the released retry target and the
    -- configured interval; this is the production rule, not a retyped number.
    let replacementHeartbeatTarget := retryTarget + config.pingIntervalMs
    let gate ← ReplacementHeartbeatGate.new replacementHeartbeatTarget injectedError
    match ← Client.Testing.startWithFetchClock config (gate.clock fake) with
    | .error error => return .setup s!"setup: the client could not start: {error}"
    | .ok client => do
      let body ← try
          (do
            if !(← peer.waitCommand (fun command =>
                command.connection == 0 && command.kind == .connect) 4000) then
              return .setup "setup: the peer never parsed the initial CONNECT"
            -- The positive detector control: the initial connection's server
            -- PING is answered by this Client while its reader is live.
            if !(← peer.sendPing 0) then
              return .setup "setup: the peer could not send the initial server PING"
            if !(← peer.waitCommand (fun command =>
                command.connection == 0 && command.kind == .pong) 4000) then
              return .setup "setup: the initial connection did not carry the Client's PONG"
            peer.closeConnection 0
            if !(← waitReconnectingFirst client 4000) then
              return .setup
                "setup: the lifecycle reported no .reconnecting 1 event after the loss"
            if !(← fake.waitTarget retryTarget 4000) then
              return .setup s!"setup: the retry wait at {retryTarget} was never armed"
            fake.advanceTo retryTarget
            if !(← peer.waitAccepted 2 5000) then
              return .setup
                "setup: no replacement connection was accepted after the retry target"
            if !(← peer.waitCommand (fun command =>
                command.connection == 1 && command.kind == .connect) 4000) then
              return .setup "setup: the peer never parsed the replacement CONNECT"
            if !(← awaitPromise gate.entered 5000) then
              return .setup
                s!"setup: the replacement heartbeat reached no waitUntil at {replacementHeartbeatTarget}"
            -- The gate observed the replacement heartbeat's target and holds
            -- the registration; one injected `IO.Error` is raised there.
            let closedTask ← IO.asTask client.waitClosedDetailed
            gate.release.resolve ()
            let _ ← peer.sendPing 1
            let pongTask ← IO.asTask (peer.waitCommand (fun command =>
              command.connection == 1 && command.kind == .pong) 5000)
            match ← raceCloseAgainstPong closedTask pongTask with
            | .pong =>
              return .assertion
                "the replacement connection answered the post-failure server PING with a PONG: the reader stayed live without heartbeat supervision"
            | .pongWatchdog =>
              return .setup
                "setup: neither the terminal close nor a replacement PONG was observed within the watchdog; the scenario's outcome was not observed"
            | .pongFailed error =>
              return .setup
                s!"setup: the replacement PONG observer raised {error}; the scenario's outcome was not observed"
            | .closed result =>
              match result with
              | .error failure =>
                return .setup s!"setup: waitClosedDetailed raised {failure}"
              | .ok none =>
                return .assertion
                  "the terminal close was clean, none, instead of the typed registration-failure transport cause"
              | .ok (some cause) =>
                if cause != expectedCause then
                  return .assertion
                    s!"waitClosedDetailed returned {repr cause}, not the typed registration failure {repr expectedCause}"
                match ← client.pollClosedDetailed with
                | none =>
                  return .assertion
                    "pollClosedDetailed reported no terminal state after waitClosedDetailed settled"
                | some none =>
                  return .assertion
                    "pollClosedDetailed reported a clean close, not the typed registration failure"
                | some (some polled) =>
                  if polled != expectedCause then
                    return .assertion
                      s!"pollClosedDetailed reported {repr polled}, not the typed registration failure {repr expectedCause}"
                match ← waitTerminalEvent client 4000 with
                | none =>
                  return .setup
                    "setup: no terminal .closed event was published within the watchdog; the scenario's outcome was not observed"
                | some none =>
                  return .assertion
                    "the terminal .closed event reported a clean close, not the typed registration failure"
                | some (some eventCause) =>
                  if eventCause != expectedCause then
                    return .assertion
                      s!"the terminal .closed event carried {repr eventCause}, not the typed registration failure {repr expectedCause}"
                return .passed)
        catch error =>
          pure (.setup s!"setup: the scenario raised {error}")
      -- Release a held registration gate on every post-start path, so a run
      -- that stopped early cannot leave the wait blocked.
      if !(← gate.release.isResolved) then
        gate.release.resolve ()
      let closeProblem : Option String ←
        try
          match ← client.close with
          | .ok () => pure none
          | .error error => pure (some s!"teardown: Client.close returned {repr error}")
        catch error =>
          pure (some s!"teardown: Client.close raised {error}")
      match closeProblem with
      | none => return body
      | some message =>
        match body with
        | .passed => return .setup message
        | .assertion detail => return .assertion s!"{detail}\n{message}"
        | .setup detail => return .setup s!"{detail}\n{message}"
  finally
    peer.shutdown

def main (args : List String) : IO UInt32 := do
  match args with
  | [] | ["TCP19a"] =>
    let status ← try
        finish (← scenario)
      catch error => do
        IO.println s!"SETUP-FAILURE  {scenarioName}"
        for line in s!"the scenario could not be set up: {error}".splitOn "\n" do
          IO.println s!"      {line}"
        pure 2
    -- The peer is stopped and every bounded wait is over by the time this
    -- returns; cross the final process boundary with that status.
    (← IO.getStdout).flush
    IO.Process.exit status.toUInt8
  | _ =>
    IO.eprintln
      "usage: nats-transport-tcp-contract-heartbeat-task-failure-tcp19a [TCP19a]"
    return 3
