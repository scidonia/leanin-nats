/-
  TCP16g — a recovered initial retry reports its own stale-heartbeat cause.

  One plaintext client starts with `retryOnFailedConnect` after the first
  accepted connection's `tls_required` greeting is refused, recovers on the
  connection the configured retry wait releases, then misses heartbeats on that
  replacement.  The peer withholds `PONG`, so the firing past the two-PING
  allowance marks the connection stale and the same client's next public
  lifecycle event carries `.staleConnection`, not the initial handshake's cause.

  The fake clock is the only scheduler.  The retry target is the clock's
  virtual time at the refusal plus the configured wait and the recorded jitter
  sample; the heartbeat targets are the retry release's virtual time plus the
  configured interval.  A wait is released only at its recorded target, and no
  `Then` uses elapsed time.

  `.reconnected` is consumed but not treated as proof that the replacement
  heartbeat has registered: the driver waits for the exact first heartbeat
  target and observes its `PING` before advancing.  The retry the stale event
  arms is not released, and no terminal exhaustion or Service outcome is
  observed here.

  The driver accepts no argument or the selector `TCP16g`; every other argument
  is invalid and exits `2`.
-/
import NatsTransport.Client
import NatsTransportTest.ContractReconnectPeer

open Nats.Transport.TCP
open Nats.Transport.TCP.Test
open Nats.Transport.TCP.Test.Contract

private def scenarioName : String :=
  "TCP16g: a recovered initial retry reports its own stale-heartbeat cause"

/-- The valid initial greeting whose `tls_required` the plaintext session
refuses.  It is a complete `INFO` frame, not a truncated line. -/
private def tlsRequiredInfo : String := "INFO {\"tls_required\":true}\r\n"

/-- The configured retry wait, jitter bound and heartbeat interval. -/
private def retryWaitMs : Nat := 1000
private def retryJitterMs : Nat := 0
private def heartbeatIntervalMs : Nat := 100

/-- The configured unanswered-PING allowance.  It is positive, so the zero
selects-default rule does not change it. -/
private def heartbeatAllowance : Nat := 2

/-- The configured retry budget for the replacement attempt. -/
private def reconnectBudget : Int := 2

private def configFor (peer : Peer) : Config :=
  { host := "127.0.0.1"
    port := peer.port
    retryOnFailedConnect := true
    allowReconnect := true
    maxReconnect := reconnectBudget
    reconnectWaitMs := retryWaitMs
    reconnectJitterMs := retryJitterMs
    pingIntervalMs := heartbeatIntervalMs
    maxPingsOut := heartbeatAllowance }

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
    return 3

/-- Report a cleanup failure beside the primary outcome rather than in place
of it: an assertion stays an assertion and a setup failure stays a setup
failure, each with the cleanup diagnostic appended; only a run that otherwise
passed becomes a teardown setup failure. -/
private def withCleanup (primary : Result) (cleanup : Option String) : Result :=
  match primary, cleanup with
  | .assertion detail, some note => .assertion s!"{detail}\n{note}"
  | .setup detail, some note => .setup s!"{detail}\n{note}"
  | .passed, some note => .setup note
  | _, none => primary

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

/-- Pop lifecycle events until one matches `wanted`, bounded only so a stuck
wait can be classified as setup. -/
private partial def waitStatus (client : Client) (wanted : ReconnectStatus → Bool)
    (milliseconds : Nat) : IO (Option ReconnectStatus) := do
  let deadline ← IO.monoMsNow
  let rec go : IO (Option ReconnectStatus) := do
    match ← client.nextReconnectEvent? with
    | some event => if wanted event.status then return some event.status else go
    | none =>
      if (← IO.monoMsNow) ≥ deadline + milliseconds then return none
      else Contract.sleepMillis 5; go
  go

/-- The `PING`s the peer parsed on one connection. -/
private def pingCount (peer : Peer) (connection : Nat) : IO Nat := do
  return ((← peer.commands).filter (fun command =>
    command.connection == connection && command.kind == .ping)).length

/-- Wait until the peer parsed at least `count` `PING`s on one connection. -/
private def waitPingCount (peer : Peer) (connection : Nat) (count : Nat)
    (milliseconds : Nat) : IO Bool := do
  let deadline ← IO.monoMsNow
  pollUntil (deadline + milliseconds) (do return (← pingCount peer connection) ≥ count)

/-- The relations observed after the public start returned a Client.  The same
Client is carried through the initial retry, the replacement handshake and the
later heartbeat loss; the caller closes it exactly once on every path,
including a raise from this action. -/
private def afterStart (peer : Peer) (fake : FakeClock) (config : Config)
    (client : Client) : IO Result := do
  let acceptedBefore ← peer.accepted
  if acceptedBefore != 1 then
    return .setup
      s!"setup: the peer accepted {acceptedBefore} connections before the retry, not 1"
  match ← nextReconnectEventWithin client 5000 with
  | none =>
    return .setup "setup: the initial refusal published no lifecycle event"
  | some event =>
    if event.status != .reconnecting 1 (.handshake .tlsRequired) then
      return .setup
        s!"setup: the initial refusal's lifecycle event was {repr event.status}, not .reconnecting 1 (.handshake .tlsRequired)"
  -- Release exactly the retry the initial refusal armed: the clock's virtual
  -- time at that refusal plus the configured wait and the recorded jitter.
  let jitter ← fake.jitterSample.get
  let retryTarget := (← fake.now.get) + config.reconnectWaitMs + jitter
  if !(← fake.waitTarget retryTarget 4000) then
    return .setup s!"setup: the initial refusal armed no retry wait at {retryTarget}"
  fake.advanceTo retryTarget
  if !(← peer.waitAccepted 2 5000) then
    return .setup
      "setup: no replacement connection was accepted after the exact retry target"
  if !(← peer.waitCommand (fun command =>
      command.connection == 1 && command.kind == .connect) 4000) then
    return .setup "setup: the replacement connection carried no parsed CONNECT"
  -- Consume `.reconnected` before releasing any heartbeat target, so the
  -- single event slot cannot coalesce it over the later stale event.
  match ← waitStatus client (fun | .reconnected => true | _ => false) 5000 with
  | none =>
    return .setup
      "setup: the replacement handshake published no .reconnected event"
  | some _ => pure ()
  -- The replacement heartbeat's clock begins at the retry release's virtual
  -- time.  Each firing within the allowance writes a `PING`; the following
  -- firing exceeds it and marks the connection stale.  `.reconnected` is not
  -- taken as proof the timer exists: each target is waited for, released once,
  -- and its `PING` is observed before the next target is released.
  let base ← fake.now.get
  let allowance := config.maxPingsOut
  for index in [1:allowance + 1] do
    let target := base + index * config.pingIntervalMs
    if !(← fake.waitTarget target 4000) then
      return .setup s!"setup: the heartbeat armed no wait at {target}"
    fake.advanceTo target
    if !(← waitPingCount peer 1 index 3000) then
      return .setup
        s!"setup: the heartbeat fired at {target} but the peer parsed no PING number {index} on connection 1"
  let staleTarget := base + (allowance + 1) * config.pingIntervalMs
  if !(← fake.waitTarget staleTarget 4000) then
    return .setup s!"setup: the heartbeat armed no wait at {staleTarget}"
  fake.advanceTo staleTarget
  -- The client pushes its lifecycle event before it shuts the lost carrier
  -- down, so its own FIN is the barrier that says the event is already queued.
  if !(← peer.awaitClientFin 1 5000) then
    return .setup
      "setup: the heartbeat loss did not end the replacement connection's write side"
  match ← nextReconnectEventWithin client 2000 with
  | none =>
    return .assertion
      "the missed-PONG loss published no lifecycle event on the same Client"
  | some event =>
    match event.status with
    | .reconnecting 1 cause =>
      if cause == ClientError.staleConnection then
        return .passed
      else if cause == ClientError.handshake .tlsRequired then
        return .assertion
          s!"the later missed-PONG retry repeated the initial handshake cause {repr cause} instead of .staleConnection"
      else
        return .assertion
          s!"the later retry's cause was {repr cause}, not .staleConnection"
    | other =>
      return .assertion
        s!"the later missed-PONG retry was {repr other}, not .reconnecting 1 .staleConnection"

/-- The scenario.  The peer sends the TLS-required greeting on connection 0
and the recovered greeting on connection 1, withholds every `PONG`, and is shut
down in the outer `finally`; the one Client is closed exactly once whenever the
public start returned one. -/
private def scenario : IO Result := do
  let peer ← Peer.start false
    (greetings := [tlsRequiredInfo, infoLine "tcp16g-recovered"])
  try
    peer.setAutoPong false
    let fake ← FakeClock.new 0
    let config := configFor peer
    match ← Client.Testing.startWithFetchClock config fake.clock with
    | .error error =>
      return .setup
        s!"setup: the retry-enabled start returned {repr error} instead of a live Client; the scenario's outcome was not observed"
    | .ok client => do
      let primary ←
        try
          afterStart peer fake config client
        catch error =>
          pure (.setup s!"setup: the post-start action raised {error}")
      let cleanup : Option String ←
        try
          match ← client.close with
          | .ok () => pure none
          | .error error =>
            pure (some s!"teardown: Client.close returned {error} ({repr error})")
        catch error =>
          pure (some s!"teardown: Client.close raised {error}")
      return withCleanup primary cleanup
  finally
    peer.shutdown

def main (args : List String) : IO UInt32 := do
  match args with
  | [] | ["TCP16g"] =>
    let status ← try
        finish (← scenario)
      catch error =>
        IO.println s!"SETUP-FAILURE  {scenarioName}"
        for line in s!"the scenario could not be set up: {error}".splitOn "\n" do
          IO.println s!"      {line}"
        pure 3
    (← IO.getStdout).flush
    IO.Process.exit status.toUInt8
  | _ =>
    IO.eprintln
      "usage: contract-reconnect-initial-retry-heartbeat-tcp16g [TCP16g]"
    return 2
