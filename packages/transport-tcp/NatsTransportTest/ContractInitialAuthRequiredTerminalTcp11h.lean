/-
  TCP11h — a no-credential `INFO auth_required` initial handshake refusal is
  terminal even when `retryOnFailedConnect` is enabled.

  Actor: an application caller starting a plaintext TCP `nats://` Client with
  `retryOnFailedConnect := true` and a positive `maxReconnect`, through the
  test-only `Client.Testing.startWithFetchClock` clock seam.

  Boundary: the public start result (`IO (Except ClientError Client)`) and, only
  when that result is unexpectedly a Client, that same Client's public
  `nextReconnectEvent?` as an affirmative control.

  One loopback peer sends a single complete initial `INFO {"auth_required":true}`
  and no credential is configured, so the session refuses the greeting.  The
  named outcome is the exact `.error (.handshake .authRequired)`; a Client
  returned instead is the assertion mismatch, and only an exact first lifecycle
  event `.reconnecting 1 (.handshake .authRequired)` makes that mismatch the
  red.  A missing, mismatched or timed-out event is a setup failure.  No
  `Then` uses event absence, elapsed time, a broker or a non-loopback service;
  the harness reads the host clock only to bound its own watchdog waits
  (`Peer.waitAccepted`, `awaitWithin`, `waitFirstEvent`), and an expired
  watchdog is a setup failure, never an observation of the scenario's outcome.

  Invoked with no argument, this driver runs its one scenario, TCP11h.  The
  same scenario is selected by the sole argument `TCP11h`; every other argument
  is invalid.

  Exit status: `0` the start returned exactly `.error (.handshake .authRequired)`;
  `1` an assertion failed, of which the decisive form is the retry-enabled
  public start returning `.ok client` whose first lifecycle event is exactly
  `.reconnecting 1 (.handshake .authRequired)`; `2` a setup, positive-control
  or watchdog failure (a start that raises, an acceptance or settle guard that
  expires, a missing or mismatched first lifecycle event, a teardown
  `Client.close` returning an error or raising, a raise in the post-start
  action, or a passing scenario whose close failed); `3` an invalid selector.
  A cleanup diagnostic is appended to a primary assertion or setup failure
  without changing its exit status.  Only `1` is an assertion failure.
-/
import NatsTransport.Client
import NatsTransportTest.ContractReconnectPeer

open Nats.Transport.TCP
open Nats.Transport.TCP.Test
open Nats.Transport.TCP.Test.Contract

private def scenarioName : String :=
  "TCP11h: a no-credential auth-required initial handshake is terminal even when retry is enabled"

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

/-- The complete initial greeting whose `auth_required` the no-credential
plaintext session refuses.  It is one complete `INFO` frame. -/
private def authRequiredInfo : String := "INFO {\"auth_required\":true}\r\n"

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

/-- The relations observed when the public start unexpectedly returned a
Client.  The exact first lifecycle event is the affirmative control; only when
it is `.reconnecting 1 (.handshake .authRequired)` does the returned Client
become the assertion mismatch the scenario names. -/
private def afterStart (client : Client) : IO Result := do
  match ← waitFirstEvent client 5000 with
  | none =>
    return .setup
      "setup: the first public lifecycle event did not appear within the bounded guard; the scenario's outcome was not observed"
  | some event =>
    match event.status with
    | .reconnecting 1 cause =>
      if cause == ClientError.handshake .authRequired then
        return .assertion
          "the retry-enabled public start returned .ok client, not .error (.handshake .authRequired); the Client's first lifecycle event was exactly .reconnecting 1 (.handshake .authRequired)"
      else
        return .setup
          s!"setup: the first lifecycle event's cause was {repr cause}, not the required positive control (.handshake .authRequired)"
    | other =>
      return .setup
        s!"setup: the first lifecycle event was {repr other}, not the required positive control .reconnecting 1"

/-- The scenario's relations.

The public start is awaited under a bounded guard.  On the expected path its
exact error is the whole outcome.  When it returns a Client instead, the first
lifecycle event is read before the Client is closed, so the positive control is
observed against the same Client.

The returned Client is closed exactly once on every path.  The primary result is
captured before that close, so a cleanup failure is appended to it rather than
replacing it. -/
private def scenario : IO Result := do
  let peer ← Peer.start false (greetings := [authRequiredInfo])
  try
    let fake ← FakeClock.new 0
    let config : Config :=
      { host := "127.0.0.1"
        port := peer.port
        connectTimeoutMs := 5000
        retryOnFailedConnect := true
        reconnectWaitMs := 1000
        reconnectJitterMs := 0
        pingIntervalMs := 0
        maxReconnect := 1 }
    let task ← IO.asTask (Client.Testing.startWithFetchClock config fake.clock)
    if !(← peer.waitAccepted 1 5000) then
      return .setup "setup: the peer did not accept the initial connection"
    match ← awaitWithin task 5000 with
    | none =>
      return .setup
        "setup: the public start did not settle within the bounded guard; the scenario's outcome was not observed"
    | some (.error failure) =>
      return .setup s!"setup: the public start raised {failure}"
    | some (.ok (.error error)) =>
      if error == ClientError.handshake .authRequired then
        return .passed
      else
        return .assertion
          s!"the retry-enabled public start returned {repr error}, not .error (.handshake .authRequired)"
    | some (.ok (.ok client)) => do
      let primary ←
        try
          afterStart client
        catch error =>
          pure (.setup s!"setup: the post-start action raised {error}")
      let cleanup ←
        try
          match ← client.close with
          | .ok () => pure none
          | .error error =>
            pure (some s!"teardown: Client.close returned {repr error}")
        catch error =>
          pure (some s!"teardown: Client.close raised {error}")
      return withCleanup primary cleanup
  finally
    peer.shutdown

def main (args : List String) : IO UInt32 := do
  match args with
  | [] | ["TCP11h"] =>
    let status ← try
        finish (← scenario)
      catch error =>
        IO.println s!"SETUP-FAILURE  {scenarioName}"
        for line in s!"the scenario could not be set up: {error}".splitOn "\n" do
          IO.println s!"      {line}"
        pure 2
    (← IO.getStdout).flush
    IO.Process.exit status.toUInt8
  | _ =>
    IO.eprintln
      "usage: nats-transport-tcp-contract-initial-auth-required-terminal-tcp11h [TCP11h]"
    return 3
