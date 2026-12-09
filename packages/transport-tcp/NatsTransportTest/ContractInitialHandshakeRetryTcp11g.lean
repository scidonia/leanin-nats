/-
  TCP11g — a valid initial `INFO {"tls_required":true}` refused by the plaintext
  handshake enters the configured retry lifecycle with `retryOnFailedConnect`.

  Actor: an application caller starting a plaintext TCP `nats://` Client with
  `retryOnFailedConnect := true`, through the test-only
  `Client.Testing.startWithFetchClock` clock seam.

  Boundary: the public start result and, when it is a Client, that same Client's
  public `nextReconnectEvent?`, paired with the fake peer's accepted-connection
  count and parsed `CONNECT` trace and with the fake clock's recorded retry arm.

  One loopback peer sends the TLS-required initial `INFO` on accepted
  connection 0 and a valid replacement `INFO` on connection 1.  The plaintext
  session refuses the first greeting, so the pinned pre-fix start returns that
  refusal instead of a live Client.  The fake clock gates the retry wait; no
  `Then` uses elapsed time, a broker or a non-loopback service.  The harness
  reads the host clock only to bound its own watchdog waits
  (`Peer.waitAccepted`, `Peer.waitCommand`, `awaitWithin`, `waitFirstEvent`,
  `waitEvent`); an expired watchdog is a setup failure, never an observation of
  the scenario's outcome.

  Invoked with no argument, this driver runs its one scenario, TCP11g.  The
  same scenario is selected by the sole argument `TCP11g`; every other argument
  is invalid.

  Exit status: `0` every relation held; `1` an assertion failed, of which the
  decisive form is the retry-enabled public start returning the TLS-required
  handshake error instead of `.ok client` with `.reconnecting 1`; `2` a setup,
  positive-control or watchdog failure (acceptance, the initial `5,000` preface
  arm, the exact retry arm, the accepted and parsed-`CONNECT` trace, a bounded
  host-clock watchdog expiring, the bounded wait for a lifecycle event
  expiring, a teardown `Client.close` returning an error or raising, a raise in
  the post-start action, or a passing scenario whose close failed); `3` an
  invalid selector.  A cleanup diagnostic is appended to a primary assertion or
  setup failure without changing its exit status.  Only `1` is an assertion
  failure.
-/
import NatsTransport.Client
import NatsTransportTest.ContractReconnectPeer

open Nats.Transport.TCP
open Nats.Transport.TCP.Test
open Nats.Transport.TCP.Test.Contract

private def scenarioName : String :=
  "TCP11g: a refused TLS-required initial handshake keeps the retrying Client live"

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

/-- The valid initial greeting whose `tls_required` the plaintext session
refuses.  It is a complete `INFO` frame, not a truncated line. -/
private def tlsRequiredInfo : String := "INFO {\"tls_required\":true}\r\n"

/-- The absolute target the initial plaintext preface publishes while it reads
the first greeting: `FakeClock.new 0` plus `connectTimeoutMs`. -/
private def initialPrefaceArm : Nat := 5000

/-- The absolute retry target: the fake clock's `t = 0` plus
`reconnectWaitMs` with a zero jitter sample. -/
private def retryArm : Nat := 1000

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

/-- The first public lifecycle event must be `.reconnecting 1` with the
TLS-required initial `INFO` as its cause; `some` states the mismatch. -/
private def firstEventProblem (event : ReconnectEvent) : Option String :=
  match event.status with
  | .reconnecting 1 cause =>
    if cause == ClientError.handshake .tlsRequired then
      none
    else
      some
        s!"the first lifecycle event's cause was {repr cause}, not the initial INFO's (.handshake .tlsRequired)"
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

/-- The relations observed after the public start returned a Client.  This
action never closes the Client: the caller closes it exactly once on every
path, including a raise from this action. -/
private def afterStart (peer : Peer) (fake : FakeClock) (client : Client) :
    IO Result := do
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
  let arms ← fake.arms.get
  if arms.head? != some initialPrefaceArm then
    return .setup
      s!"setup: the first armed target was {repr arms.head?}, not the {initialPrefaceArm} initial-INFO preface deadline"
  -- A split first read publishes more than one preface-deadline arm; the
  -- retry arm is the first target after every recorded preface arm.
  let prefaceCount := (arms.filter (fun target => target == initialPrefaceArm)).length
  let armTask ← IO.asTask (fake.waitNextArm prefaceCount)
  match ← awaitWithin armTask 5000 with
  | none =>
    return .setup "setup: no retry wait was armed after the reconnecting event"
  | some (.error failure) =>
    return .setup s!"setup: the retry-arm observer raised {failure}"
  | some (.ok target) =>
    if target != retryArm then
      return .assertion
        s!"the retry wait armed {target}, not {retryArm} (0 + 1000 with a zero jitter sample)"
    fake.advanceTo retryArm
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
    | some _ => return .passed

/-- The scenario's relations.

The public start is awaited under a bounded guard.  When it returns a Client,
the first event is popped before the retry arm is released, so the later
`.reconnected` replaces an already-read slot rather than coalescing away the
`.reconnecting 1` this scenario names.  The retained arm history tells where
the initial preface deadline sits; the next arm after it is the one the retry
policy asked for, and only that exact target is released.

The returned Client is closed exactly once on every path.  The primary result
is captured before that close, so a cleanup failure is appended to it rather
than replacing it. -/
private def scenario : IO Result := do
  let peer ← Peer.start false
    (greetings := [tlsRequiredInfo, infoLine "tcp11g-recovered"])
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
      return .assertion
        s!"the retry-enabled public start returned {repr error} instead of .ok client with .reconnecting 1"
    | some (.ok (.ok client)) => do
      let primary ←
        try
          afterStart peer fake client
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
  | [] | ["TCP11g"] =>
    let status ← try
        finish (← scenario)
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
      "usage: nats-transport-tcp-contract-initial-handshake-retry-tcp11g [TCP11g]"
    return 3
