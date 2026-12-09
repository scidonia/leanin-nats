/-
  TCP16f — a client with `allowReconnect = false` ends a stale heartbeat.

  One peer per route serves a disabled client and then a default-true control,
  in that order.  The fake clock is the only scheduler: each heartbeat firing
  is released at its recorded target while the peer withholds `PONG`, so the
  stale threshold is `maxPingsOut + 1` firings and the client's own FIN on that
  connection is the processing barrier before the caller publishes.

  The disabled client's publish must be the typed `.error .staleConnection`,
  while the default client on the same peer reports `.reconnecting 1
  .staleConnection`, buffers a publish, and dials its replacement once the
  registered retry wait is released.  The accepted count and its parsed
  CONNECTs are the same dial detector in both cases: negative over the disabled
  interval and positive for the default client's initial and replacement
  connections.

  A started client is closed on every path, including one whose body raises;
  a cleanup diagnostic is appended after the body's own observation so it never
  masks it.

  The two routes are plaintext `nats://` and verified direct TLS `tls://`, each
  reported under its own label.  The driver accepts no argument or the selector
  `TCP16f`, runs both routes even when the first fails, and rejects any other
  argument before a route runs.  No `Then` uses elapsed time.
-/
import NatsTransport.Client
import NatsTransportTest.Checks
import NatsTransportTest.ContractReconnectPeer

open Nats.Transport.TCP
open Nats.Transport.TCP.Test
open Nats.Transport.TCP.Test.Contract

private def natsRoute : String :=
  "TCP16f (nats://)"

private def tlsRoute : String :=
  "TCP16f (verified tls://)"

/-- The heartbeat interval and allowance both clients are configured with. -/
private def heartbeatIntervalMs : Nat := 120000
private def heartbeatAllowance : Nat := 2

private def routeConfig (peer : Peer) (ca : Option System.FilePath)
    (allowReconnect : Bool) : Config :=
  { host := "127.0.0.1"
    port := peer.port
    pingIntervalMs := heartbeatIntervalMs
    maxPingsOut := heartbeatAllowance
    allowReconnect := allowReconnect
    tls := ca.map (fun file => { caFile := some file }) }

/-- The trust anchor the route's client must use, or the setup reason there is
none. -/
private def peerTrust (peer : Peer) (tls : Bool) :
    IO (Except String (Option System.FilePath)) := do
  if tls then
    match ← peer.caFile with
    | some ca => return .ok (some ca)
    | none => return .error "setup: the TLS peer produced no trust anchor"
  else
    return .ok none

/-- Bind the `count`-th accepted connection and the CONNECT parsed on it.  A
fresh peer numbers its connections from zero in accept order, so the accepted
count minus one is the connection id the peer recorded. -/
private def bindConnection (peer : Peer) (count : Nat) : IO (Option String) := do
  let connection := count - 1
  if !(← peer.waitAccepted count 4000) then
    return some s!"setup: the peer accepted fewer than {count} connections"
  if !(← peer.waitCommand (fun command =>
      command.connection == connection && command.kind == .connect) 4000) then
    return some s!"setup: the peer never parsed CONNECT on connection {connection}"
  return none

/-- Release the heartbeat targets `interval`, `2 * interval`, … `firings *
interval`, each at its exact recorded target and in order.  An exact target
leaves every other armed wait — the greeting/connect deadline in particular —
untouched. -/
private def fireHeartbeats (fake : FakeClock) (interval : Nat) (firings : Nat) :
    IO Nat := do
  let mut released := 0
  let last := firings
  for index in [1:last + 1] do
    let target := index * interval
    if ← fake.waitTarget target 4000 then
      fake.advanceTo target
      released := released + 1
  return released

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

/-- The same client's own reconnect evidence after a stale publish that was not
refused: the queued lifecycle event, then the replacement dial the release of
its registered retry arm produces.  `retryTarget` is the exact target the loss
arms, derived from the stale target and the configured retry delay. -/
private def reconnectEvidence (peer : Peer) (fake : FakeClock) (client : Client)
    (connection retryTarget : Nat) : IO String := do
  let eventText ←
    match ← nextReconnectEventWithin client 3000 with
    | none => pure "no reconnect event was queued"
    | some event => pure s!"the queued reconnect event was {repr event.status}"
  let dialText ←
    if !(← fake.waitTarget retryTarget 4000) then
      pure s!"and no retry wait was armed at {retryTarget}"
    else
      fake.advanceTo retryTarget
      if ← peer.waitAccepted (connection + 2) 5000 then
        if ← peer.waitCommand (fun command =>
            command.connection == connection + 1 && command.kind == .connect) 4000 then
          pure s!"and connection {connection + 1} carried a parsed replacement CONNECT"
        else
          pure s!"and connection {connection + 1} was accepted without a parsed CONNECT"
      else
        pure "and no replacement connection was accepted after the retry wait was released"
  return s!"{eventText}, {dialText}"

/-- Attempt the public close once; a refusal or raise is a cleanup diagnostic. -/
private def attemptCloseOnce (client : Client) : IO (Option String) := do
  match ← tryIO client.close with
  | .ok (.ok ()) => return none
  | .ok (.error error) =>
    return some s!"setup: the public close failed: {error} ({repr error})"
  | .error failure => return some s!"setup: the public close raised {failure}"

/-- Run a body for a started client so its close is attempted on every path,
including a body that raises, while the body's own observation stays primary
and a cleanup diagnostic is only appended. -/
private def observeStarted (client : Client) (body : IO (Option String)) :
    IO (Option String) := do
  let bodyOutcome : Except String (Option String) ←
    match ← tryIO body with
    | .ok detail => pure (.ok detail)
    | .error failure => pure (.error s!"setup: the client body raised {failure}")
  let cleanup ← attemptCloseOnce client
  match bodyOutcome, cleanup with
  | .ok none, none => return none
  | .ok (some detail), none => return some detail
  | .ok none, some closeDetail => return some closeDetail
  | .ok (some detail), some closeDetail => return some s!"{detail}\n{closeDetail}"
  | .error detail, none => return some detail
  | .error detail, some closeDetail => return some s!"{detail}\n{closeDetail}"

/-- The disabled client's body on one route.  Its stale threshold is reached by
releasing `maxPingsOut + 1` heartbeat firings with `PONG` withheld; the
client's own FIN on the connection is the barrier before the publish. -/
private def disabledBody (peer : Peer) (fake : FakeClock) (config : Config)
    (before : Nat) (client : Client) : IO (Option String) := do
  match ← bindConnection peer (before + 1) with
  | some detail => return some detail
  | none => pure ()
  let firings := config.maxPingsOut + 1
  let released ← fireHeartbeats fake config.pingIntervalMs firings
  if released != firings then
    return some s!"setup: only {released} of {firings} heartbeat firings were released"
  if !(← peer.awaitClientFin before 5000) then
    return some "setup: the stale loss did not end the client's write side on its connection"
  let published ← client.publish "stale-probe" "x".toUTF8
  -- The same accepted-count detector the default control uses affirmatively;
  -- here it must stay negative.
  let noSecond := !(← peer.waitAccepted (before + 2) 1000)
  match published with
  | .error .staleConnection =>
    let mut details : List String := []
    if ClientError.message .staleConnection != "nats: stale connection" then
      details := details ++ ["TCP16f Then: staleConnection did not render the exact public message"]
    let closedTask ← IO.asTask client.waitClosedDetailed
    match ← awaitWithin closedTask 3000 with
    | some (.ok (some .staleConnection)) => pure ()
    | some (.ok (some other)) =>
      details := details ++ [s!"TCP16f Then: waitClosedDetailed reported {repr other}, not staleConnection"]
    | some (.ok none) =>
      details := details ++ ["TCP16f Then: waitClosedDetailed reported a clean end after the stale close"]
    | some (.error failure) =>
      details := details ++ [s!"setup: waitClosedDetailed raised {failure}"]
    | none =>
      details := details ++ ["TCP16f Then: waitClosedDetailed did not report the stale close"]
    match ← client.pollClosedDetailed with
    | some (some .staleConnection) => pure ()
    | some (some other) =>
      details := details ++ [s!"TCP16f Then: pollClosedDetailed reported {repr other}, not staleConnection"]
    | some none =>
      details := details ++ ["TCP16f Then: pollClosedDetailed reported a clean end after the stale close"]
    | none =>
      details := details ++ ["TCP16f Then: pollClosedDetailed reported no close after the stale close"]
    if !noSecond then
      details := details ++
        ["TCP16f Then: a second connection was accepted inside the disabled interval"]
    if details.isEmpty then return none
    else return some (String.intercalate "\n" details)
  | other => do
    let jitter ← fake.jitterSample.get
    let staleTarget := firings * config.pingIntervalMs
    let retryTarget := staleTarget + config.reconnectWaitMs + jitter
    let evidence ← reconnectEvidence peer fake client before retryTarget
    let detector :=
      if noSecond then
        "the accepted count stayed at the disabled interval's single connection before the retry wait was released"
      else
        "a second connection was accepted before the retry wait was released"
    return some s!"TCP16f Then: the disabled client did not refuse the stale publish with .error .staleConnection (observed {repr other}); {detector}; {evidence}"

/-- The default-true control's body on the same peer: the same missed-`PONG`
cause yields a reconnect event, a buffered publish, and an actual replacement
dial once the registered retry wait is released. -/
private def defaultBody (peer : Peer) (fake : FakeClock) (config : Config)
    (before : Nat) (client : Client) : IO (Option String) := do
  match ← bindConnection peer (before + 1) with
  | some detail => return some detail
  | none => pure ()
  let firings := config.maxPingsOut + 1
  let released ← fireHeartbeats fake config.pingIntervalMs firings
  if released != firings then
    return some s!"setup: only {released} of {firings} heartbeat firings were released"
  if !(← peer.awaitClientFin before 5000) then
    return some "setup: the stale loss did not end the initial connection's write side"
  match ← client.publish "during-reconnect" "x".toUTF8 with
  | .error error =>
    return some s!"TCP16f Then: the default client refused a publish while reconnecting: {error} ({repr error})"
  | .ok () => pure ()
  match ← nextReconnectEventWithin client 3000 with
  | none =>
    return some "TCP16f Then: the default client published no reconnect event after the stale threshold"
  | some event =>
    match event.status with
    | .reconnecting 1 .staleConnection => pure ()
    | other =>
      return some s!"TCP16f Then: the lifecycle reported {repr other}, not .reconnecting 1 .staleConnection"
  let jitter ← fake.jitterSample.get
  let staleTarget := firings * config.pingIntervalMs
  let retryTarget := staleTarget + config.reconnectWaitMs + jitter
  if !(← fake.waitTarget retryTarget 4000) then
    return some s!"setup: the stale loss armed no retry wait at {retryTarget}"
  fake.advanceTo retryTarget
  if !(← peer.waitAccepted (before + 2) 5000) then
    return some "TCP16f Then: no replacement connection was accepted after the retry wait was released"
  if !(← peer.waitCommand (fun command =>
      command.connection == before + 1 && command.kind == .connect) 4000) then
    return some s!"TCP16f Then: the replacement connection {before + 1} carried no parsed CONNECT"
  return none

private def disabledCase (peer : Peer) (tls : Bool) : IO (Option String) := do
  match ← peerTrust peer tls with
  | .error detail => return some detail
  | .ok ca => do
    let before ← peer.accepted
    let fake ← FakeClock.new
    let config := routeConfig peer ca false
    match ← startWithClock config fake with
    | .error error =>
      return some s!"setup: the disabled client could not start: {error} ({repr error})"
    | .ok client =>
      observeStarted client (disabledBody peer fake config before client)

private def defaultCase (peer : Peer) (tls : Bool) : IO (Option String) := do
  match ← peerTrust peer tls with
  | .error detail => return some detail
  | .ok ca => do
    let before ← peer.accepted
    let fake ← FakeClock.new
    let config := routeConfig peer ca true
    match ← startWithClock config fake with
    | .error error =>
      return some s!"setup: the default client could not start: {error} ({repr error})"
    | .ok client =>
      observeStarted client (defaultBody peer fake config before client)

private def scenarioRoute (tls : Bool) : IO (Option String) := do
  let peer ← Peer.start tls (greetings :=
    [infoLine "tcp16f-disabled", infoLine "tcp16f-default", infoLine "tcp16f-replacement"])
  try
    -- Both clients on this peer withhold PONG, so each reaches its own stale
    -- threshold on the released heartbeat targets.
    peer.setAutoPong false
    let disabled ← disabledCase peer tls
    -- The control runs even when the disabled observation failed, so a
    -- mismatch there is not explained by an inert or broken dial detector.
    let control ← defaultCase peer tls
    match disabled, control with
    | none, none => return none
    | some disabledDetail, none => return some disabledDetail
    | none, some controlDetail => return some controlDetail
    | some disabledDetail, some controlDetail =>
      return some s!"{disabledDetail}\n{controlDetail}"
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
  | [] | ["TCP16f"] =>
    let natsOk ← run natsRoute (scenarioRoute false)
    let tlsOk ← run tlsRoute (scenarioRoute true)
    (← IO.getStdout).flush
    IO.Process.exit (if natsOk && tlsOk then (0 : UInt8) else 1)
  | _ => do
    IO.eprintln
      "usage: nats-transport-tcp-contract-reconnect-heartbeat-tcp16f [TCP16f]"
    return 2
