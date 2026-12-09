/-
  TCP11i — a zero reconnect budget ends an established plaintext loss.

  One plaintext client starts through the public `Nats.Transport.TCP.start`
  with `allowReconnect := true` and `maxReconnect := 0`, after the peer has
  scripted an initial `INFO` and made a replacement `INFO` available.  The
  peer positively parses the initial `CONNECT` on connection 0 and has accepted
  exactly one connection before the loss.  The peer then closes that
  established connection, and the same client's public `waitClosedDetailed`
  must resolve `.some .noServers`, with no replacement connection accepted or
  handshaken.

  The post-loss observation races the public terminal wait against the peer's
  second-accept wait, so a replacement accept is reported as the scenario's
  own failure instead of hiding behind the terminal result.  A non-settling
  terminal wait, a replacement accept and a wrong terminal result are all
  assertion failures; setup failures are reserved for the start and the
  positive controls that precede the close.

  No clock or jitter result is asserted.  The accepted-connection count and
  the parsed `CONNECT` count are read after the terminal wait settles; the
  harness reads the host clock only to bound its own watchdog.

  The driver accepts no argument or the selector `TCP11i`; every other
  argument is invalid and exits `2`.
-/
import NatsTransport.Client
import NatsTransportTest.ContractReconnectPeer

open Std
open Std.Async
open Nats.Transport.TCP
open Nats.Transport.TCP.Test
open Nats.Transport.TCP.Test.Contract

private def scenarioName : String :=
  "TCP11i: an established loss with a zero reconnect budget ends .noServers without a replacement connection"

/-- The endpoint, a zero heartbeat interval and the zero reconnect budget under
test.  `allowReconnect` stays enabled and is stated explicitly, so a later
default change cannot silently make the zero-budget branch unreachable. -/
private def configFor (peer : Peer) : Config :=
  { host := "127.0.0.1"
    port := peer.port
    allowReconnect := true
    maxReconnect := 0
    pingIntervalMs := 0 }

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

/-- What the post-loss race observed. -/
private inductive CloseOrAccept where
  | closed (result : Except IO.Error (Option ClientError))
  | accepted
  | acceptWatchdog
  | acceptFailed (error : IO.Error)

/-- Race the public terminal wait against the peer's second-accept wait,
without a timeout of its own.  The accept watcher's own watchdog only decides
that no replacement accept was observed; a non-settling terminal wait is then
the scenario's failure. -/
private def raceCloseAgainstReplacement
    (closedTask : Task (Except IO.Error (Option ClientError)))
    (acceptTask : Task (Except IO.Error Bool)) : IO CloseOrAccept :=
  Async.block do
    let closedSelector : Selectable CloseOrAccept :=
      { selector := taskSelector closedTask
        cont := fun result => pure (.closed result) }
    let acceptSelector : Selectable CloseOrAccept :=
      { selector := taskSelector acceptTask
        cont := fun result =>
          match result with
          | .ok found => if found then pure .accepted else pure .acceptWatchdog
          | .error error => pure (.acceptFailed error) }
    Selectable.one #[closedSelector, acceptSelector]

/-- Classify the public terminal wait after the loss, and require the peer to
show no replacement connection: exactly one accept and exactly one parsed
`CONNECT`, on the initial connection 0.  Every result here is the scenario's
own outcome. -/
private def classifyTerminal (peer : Peer)
    (result : Except IO.Error (Option ClientError)) : IO Result := do
  match result with
  | .error failure =>
    return .assertion
      s!"the public terminal wait raised after the established loss: {failure}"
  | .ok none =>
    return .assertion
      "the public terminal wait resolved none (a clean end), not .noServers"
  | .ok (some cause) =>
    if cause != .noServers then
      return .assertion
        s!"the public terminal wait resolved {repr cause}, not .noServers"
    let acceptedAfter ← peer.accepted
    let commands ← peer.commands
    let connects := commands.filter (fun command => command.kind == .connect)
    if acceptedAfter != 1 then
      return .assertion
        s!"the peer accepted {acceptedAfter} connections after the loss, so a replacement connection was accepted"
    if connects.length != 1 then
      return .assertion
        s!"the peer parsed {connects.length} CONNECT commands, not exactly the one initial CONNECT"
    match connects.head? with
    | none =>
      return .assertion "the peer parsed no CONNECT"
    | some command =>
      if command.connection != 0 then
        return .assertion
          s!"the parsed CONNECT arrived on connection {command.connection}, not the initial connection 0"
      return .passed

/-- The relations observed after the public start returned a Client.  The
positive controls before the close must hold or the scenario stops as setup;
after the peer closes connection 0 every observed result is the scenario's own
outcome.  The caller closes it exactly once on every path, including a raise
from this action. -/
private def afterStart (peer : Peer) (client : Client) : IO Result := do
  -- Positive controls before the When.
  if !(← peer.waitCommand (fun command =>
      command.connection == 0 && command.kind == .connect) 4000) then
    return .setup "setup: the peer never parsed the initial CONNECT on connection 0"
  let acceptedBefore ← peer.accepted
  if acceptedBefore != 1 then
    return .setup
      s!"setup: the peer accepted {acceptedBefore} connections before the loss, not 1"
  -- Arm the public terminal wait and the second-accept watcher before the
  -- loss, so an accept arriving with, or instead of, the terminal result is
  -- still observed.
  let closedTask ← IO.asTask client.waitClosedDetailed
  let acceptTask ← IO.asTask (peer.waitAccepted 2 5000)
  let postLoss ←
    try
      (do
        peer.closeConnection 0
        match ← raceCloseAgainstReplacement closedTask acceptTask with
        | .accepted =>
          return .assertion
            "the peer accepted a replacement connection after the established loss, although the zero budget admits no attempt"
        | .acceptFailed error =>
          return .assertion
            s!"the post-loss replacement-accept observer raised: {error}"
        | .acceptWatchdog =>
          -- The accept watcher reached its own watchdog without a second
          -- accept.  If the terminal wait has since settled, classify it; a
          -- terminal wait that still has not settled is the scenario's failure.
          if ← IO.hasFinished closedTask then
            classifyTerminal peer (← IO.wait closedTask)
          else
            return .assertion
              "the public terminal wait did not settle after the established loss (watchdog)"
        | .closed result =>
          classifyTerminal peer result)
    catch error =>
      pure (.assertion s!"the post-loss observation raised: {error}")
  return postLoss

/-- The scenario.  The peer offers an initial and a replacement greeting, the
public start must return a live Client, and the peer is shut down in the outer
`finally`; the one Client is closed exactly once whenever the public start
returned one. -/
private def scenario : IO Result := do
  let peer ← Peer.start false
    (greetings := [infoLine "tcp11i-initial", infoLine "tcp11i-replacement"])
  try
    let config := configFor peer
    match ← Nats.Transport.TCP.start config with
    | .error error =>
      return .setup
        s!"setup: the public start returned {repr error} instead of a live Client; the scenario's outcome was not observed"
    | .ok client => do
      let primary ←
        try
          afterStart peer client
        catch error =>
          pure (.setup s!"setup: the pre-loss action raised {error}")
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
  | [] | ["TCP11i"] =>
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
      "usage: contract-reconnect-policy-tcp11i [TCP11i]"
    return 2
