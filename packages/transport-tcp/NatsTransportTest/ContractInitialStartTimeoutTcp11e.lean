/-
  TCP11e — a withheld plaintext `INFO` times out at the configured bound, and
  `retryOnFailedConnect` keeps the Client live.

  Actor: an application caller starting a TCP `nats://` client with
  `retryOnFailedConnect` false and, independently, true, through the test-only
  `Client.Testing.startWithFetchClock` clock seam.

  Boundary: the public start result and, for the retrying result, that same
  Client's public `nextReconnectEvent?` and recovery event, paired with the fake
  clock's exact armed targets and the fake peer's accepted-connection count and
  parsed `CONNECT` trace.

  Each case gets its own peer whose first greeting withholds `INFO` and whose
  second is valid, and its own fake clock starting at `t = 0`.  The public
  start task is raced against the startup wait's exact 100 ms arm before the
  fake clock is advanced.  No `Then` uses elapsed time, a broker or a real
  network service.  The harness reads the host clock only to bound its own
  watchdog waits (`Peer.waitAccepted`, `Peer.waitCommand`, `awaitWithin`,
  `waitFirstEvent`); an expired watchdog is a setup failure, never an
  observation of the scenario's outcome.

  Invoked with no argument, this driver runs its one scenario, TCP11e.  The
  same scenario is selected by the sole argument `TCP11e`; every other argument
  is invalid.

  Exit status: `0` every relation held; `1` an assertion failed, of which the
  decisive form is the retry-enabled public start returning the initial error
  instead of `.ok client` with `.reconnecting 1`; `2` a setup, positive-control
  or watchdog failure (acceptance, the exact 100 or 1100 arm, the accepted and
  parsed-CONNECT trace, a bounded host-clock watchdog expiring, the bounded
  wait for the first lifecycle event expiring, a teardown `Client.close`
  returning an error, or an exception the scenario setup raised); `3` an
  invalid selector.  Only `1` is an assertion failure.
-/
import NatsTransport.Client
import NatsTransportTest.ContractReconnectPeer

open Nats.Transport.TCP
open Nats.Transport.TCP.Test
open Nats.Transport.TCP.Test.Contract

private def scenarioName : String :=
  "TCP11e: a withheld INFO times out at 100 ms and retryOnFailedConnect keeps the client live"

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

/-- The existing post-connect readiness timeout this scenario drives. -/
private def withheldInfoError : ClientError :=
  .transport "the server did not send its INFO within 100 ms"

private def isReconnected : ReconnectStatus → Bool
  | .reconnected => true
  | _ => false

/-- The first public lifecycle event, awaited under a bounded setup guard.  A
guard expiry is a setup failure: the event's absence is never the scenario's
outcome. -/
private partial def waitFirstEvent (client : Client) (milliseconds : Nat) :
    IO (Option ReconnectEvent) := do
  let deadline ← IO.monoMsNow
  let rec go : IO (Option ReconnectEvent) := do
    match ← client.nextReconnectEvent? with
    | some event => return some event
    | none =>
      if (← IO.monoMsNow) ≥ deadline + milliseconds then return none
      else sleepMillis 5; go
  go

/-- The first public lifecycle event must be `.reconnecting 1` with the withheld
INFO cause; `some` states the mismatch. -/
private def firstEventProblem (event : ReconnectEvent) : Option String :=
  match event.status with
  | .reconnecting 1 cause =>
    if cause == withheldInfoError then
      none
    else
      some
        s!"the first lifecycle event's cause was {repr cause}, not the withheld-INFO transport error"
  | other =>
    some s!"the first lifecycle event was {repr other}, not .reconnecting 1"

/-- Wait for a public lifecycle event matching `predicate`, bounded only to
classify a stuck setup. -/
private partial def waitEvent (client : Client) (predicate : ReconnectStatus → Bool)
    (milliseconds : Nat) : IO (Option ReconnectStatus) := do
  let deadline ← IO.monoMsNow
  let rec go : IO (Option ReconnectStatus) := do
    match ← client.nextReconnectEvent? with
    | some event => if predicate event.status then return some event.status else go
    | none =>
      if (← IO.monoMsNow) ≥ deadline + milliseconds then return none
      else sleepMillis 5; go
  go

/-- Start one public client and drive the exact startup readiness arm.

Returns `.error` for a setup or prerequisite failure; otherwise the public
start result after the 100 ms arm was released. -/
private def startAndRelease (peer : Peer) (fake : FakeClock) (retry : Bool) :
    IO (Except String (Except ClientError Client)) := do
  let config : Config :=
    { host := "127.0.0.1"
      port := peer.port
      connectTimeoutMs := 100
      retryOnFailedConnect := retry
      reconnectWaitMs := 1000
      reconnectJitterMs := 0
      pingIntervalMs := 0
      maxReconnect := 1 }
  let task ← IO.asTask (Client.Testing.startWithFetchClock config fake.clock)
  if !(← peer.waitAccepted 1 5000) then
    return .error "setup: the peer did not accept the initial connection"
  match ← fake.raceWithArm 0 task with
  | .taskResult (.ok (.error error)) =>
    return .error
      s!"setup: the public start failed before the 100 ms startup arm: {repr error}"
  | .taskResult (.ok (.ok _)) =>
    return .error
      "setup: the public start returned a Client before the 100 ms startup arm"
  | .taskResult (.error failure) =>
    return .error s!"setup: the public start raised {failure}"
  | .arm target =>
    if target != 100 then
      return .error s!"setup: the startup wait armed {target}, not 100"
    fake.advanceTo 100
    match ← awaitWithin task 5000 with
    | none =>
      return .error
        "setup: the public start did not settle after the released 100 ms arm"
    | some (.ok result) => return .ok result
    | some (.error failure) =>
      return .error s!"setup: the public start raised {failure}"

/-- The positive control: with retry disabled the withheld INFO is a typed
public start error at the configured 100 ms bound. -/
private def falseCase : IO Result := do
  let peer ← Peer.start false (greetings := ["", infoLine "tcp11e-recovered"])
  try
    let fake ← FakeClock.new 0
    match ← startAndRelease peer fake false with
    | .error detail => return .setup detail
    | .ok (.error error) =>
      if error == withheldInfoError then
        return .passed
      else
        return .setup
          s!"the false control returned {repr error}, not the withheld-INFO transport error"
    | .ok (.ok _) =>
      return .setup
        "the false control returned a Client instead of the withheld-INFO transport error"
  finally
    peer.shutdown

/-- The retrying case: the same public start must return the live Client, whose
first lifecycle event is the reconnect, then recover on connection 2. -/
private def retryCase : IO Result := do
  let peer ← Peer.start false (greetings := ["", infoLine "tcp11e-recovered"])
  try
    let fake ← FakeClock.new 0
    match ← startAndRelease peer fake true with
    | .error detail => return .setup detail
    | .ok (.error error) =>
      return .assertion
        s!"the retry-enabled public start returned {repr error} instead of .ok client with .reconnecting 1"
    | .ok (.ok client) => do
      let acceptedBefore ← peer.accepted
      if acceptedBefore != 1 then
        return .setup
          s!"setup: the peer accepted {acceptedBefore} connections before the retry, not 1"
      match ← waitFirstEvent client 5000 with
      | none =>
        return .setup
          "setup: the first public lifecycle event did not appear within the bounded guard; the scenario's outcome was not observed"
      | some event =>
        match firstEventProblem event with
        | some detail => return .assertion detail
        | none => pure ()
      let armTask ← IO.asTask (fake.waitNextArm 1)
      match ← awaitWithin armTask 5000 with
      | none =>
        return .setup "setup: no retry wait was armed after the reconnecting event"
      | some (.error failure) =>
        return .setup s!"setup: the retry-arm observer raised {failure}"
      | some (.ok target) =>
        if target != 1100 then
          return .assertion
            s!"the retry wait armed {target}, not 1,100 (100 + 1000)"
      fake.advanceTo 1100
      if !(← peer.waitAccepted 2 5000) then
        return .setup
          "setup: the replacement connection was not accepted after the exact retry target"
      let acceptedAfter ← peer.accepted
      if acceptedAfter != 2 then
        return .setup
          s!"setup: the peer accepted {acceptedAfter} connections after the retry, not 2"
      if !(← peer.waitCommand (fun command =>
          command.connection == 1 && command.kind == .connect) 4000) then
        return .setup "setup: the replacement connection's CONNECT was not parsed"
      match ← waitEvent client isReconnected 5000 with
      | none =>
        return .setup
          "setup: the .reconnected watchdog expired; the scenario's outcome was not observed"
      | some _ =>
        -- The relations above have decided the outcome; a close that fails is
        -- still a failure of this run, so it is reported rather than dropped.
        match ← client.close with
        | .ok () => return .passed
        | .error error =>
          return .setup s!"teardown: Client.close returned {repr error}"
  finally
    peer.shutdown

def main (args : List String) : IO UInt32 := do
  match args with
  | [] | ["TCP11e"] =>
    let status ← try
        match ← falseCase with
        | .passed => finish (← retryCase)
        | other => finish other
      catch error =>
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
      "usage: nats-transport-tcp-contract-initial-start-timeout-tcp11e [TCP11e]"
    return 3
