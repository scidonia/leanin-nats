/-
  TCP13c — a buffered publication that crosses the configured threshold is
  admitted from below it and drains on one replacement connection.

  The boundaries are the public `Client.publish`, `Client.flush`, `Client.close`
  and `Client.waitClosedDetailed` results and the scripted peer's parsed,
  connection-tagged `PUB` command.  The fake clock releases the client's own
  retry wait; no `Then` depends on elapsed time, and the loss is established by
  the retained terminal waiter racing the next retry arm rather than by a peer
  FIN.
-/
import NatsTransport.Client
import NatsTransportTest.Checks
import NatsTransportTest.ContractReconnectPeer

open Nats.Transport.TCP
open Nats.Transport.TCP.Test
open Nats.Transport.TCP.Test.Contract

private def scenarioName : String :=
  "TCP13c: a 265-byte buffered PUB is admitted at the 256-byte pre-append threshold"

/-- The fixed 252-byte payload.  `PUB x 252` is nine command-line bytes, the
line ends in two CRLF bytes, the payload is 252 bytes and its body ends in two
more CRLF bytes: the serialized command is 265 wire bytes.  From zero pending
bytes the pre-append admission measure sees `0 < 256`, so the crossing command
is admitted. -/
private def boundaryPayload : ByteArray :=
  ByteArray.mk ((Array.range 252).map (fun index => UInt8.ofNat (index % 251)))

private def startOn (peer : Peer) (fake : FakeClock) :
    IO (Except ClientError Client) :=
  startWithClock
    { host := "127.0.0.1", port := peer.port, pingIntervalMs := 0
      reconnectWaitMs := 1000, reconnectJitterMs := 0
      reconnectBufferBytes := 256 } fake

/-- TCP13c: the retained terminal waiter races the next retry arm to establish
the loss.  One public `publish "x"` of the fixed 252-byte payload then returns
`.ok ()`; the waiter is still pending when the arm wins; the released arm and
the public flush yield one replacement connection carrying exactly one `PUB`
bound to subject `"x"`, no reply and the same payload; and the explicit public
close returns `.ok ()` with the same retained waiter resolving `.ok none`. -/
private def scenarioBufferedBoundary : IO (Option String) := do
  let peer ← Peer.start false
  let created ← IO.mkRef (none : Option Client)
  let closeAttempted ← IO.mkRef false
  try
    let fake ← FakeClock.new
    match ← startOn peer fake with
    | .error error => return some s!"setup: the client could not start: {error}"
    | .ok client => do
      created.set (some client)
      if !(← peer.waitCommand (fun command =>
          command.connection == 0 && command.kind == .connect) 4000) then
        return some "setup: the peer never parsed the initial CONNECT"
      let closedTask ← IO.asTask client.waitClosedDetailed
      let cursor := (← fake.arms.get).length
      peer.closeConnection 0
      let loss ← fake.raceWithArm cursor closedTask
      match ← client.publish "x" boundaryPayload with
      | .error error =>
        return some s!"TCP13c: the offline publish after the established loss returned {error} ({repr error}), not .ok ()"
      | .ok () => pure ()
      match loss with
      | .taskResult (.ok none) =>
        return some "TCP13c: the retained waitClosedDetailed task settled as none although the offline publish was accepted"
      | .taskResult (.ok (some cause)) =>
        return some s!"TCP13c: the retained waitClosedDetailed task settled with {repr cause} although the offline publish was accepted"
      | .taskResult (.error failure) =>
        return some s!"TCP13c: the retained waitClosedDetailed task failed although the offline publish was accepted: {failure}"
      | .arm target => do
        if ← IO.hasFinished closedTask then
          return some "TCP13c: the retained waitClosedDetailed task settled although the retry arm won"
        fake.advanceTo target
        if !(← peer.waitAccepted 2 5000) then
          return some "no replacement connection was accepted after the retry arm"
        if !(← peer.waitCommand (fun command =>
            command.connection == 1 && command.kind == .connect) 5000) then
          return some "the replacement connection did not complete its CONNECT before the flush"
        match ← client.flush 5000 with
        | .error error =>
          return some s!"the flush after the retry release returned {error} ({repr error}), not .ok ()"
        | .ok () => pure ()
        if !(← peer.waitCommand (fun command =>
            command.connection == 1 && command.kind == .pub &&
              command.subject == some "x" && command.reply == none &&
              command.payload == some boundaryPayload) 5000) then
          return some "connection 1 did not carry the buffered PUB bound to subject x, no reply and the 252-byte payload"
        let matching := (← peer.commandsOn 1).filter (fun command =>
          command.kind == .pub && command.subject == some "x" &&
            command.reply == none && command.payload == some boundaryPayload)
        if matching.length != 1 then
          return some s!"connection 1 carried {matching.length} matching PUB commands, not exactly one"
        closeAttempted.set true
        match ← client.close with
        | .error error => return some s!"the explicit close failed: {error}"
        | .ok () => pure ()
        match ← awaitWithin closedTask 4000 with
        | some (.ok none) => return none
        | some (.ok (some cause)) =>
          return some s!"the retained waitClosedDetailed task resolved {repr cause}, not none"
        | some (.error failure) =>
          return some s!"the retained waitClosedDetailed task failed: {failure}"
        | none =>
          return some "the retained waitClosedDetailed task did not settle after the explicit close (watchdog)"
  finally
    match ← created.get with
    | some client =>
      if !(← closeAttempted.get) then
        let _ ← client.close
    | none => pure ()
    peer.shutdown

private def run (name : String) (action : IO (Option String)) : IO Bool := do
  IO.println s!"RUN   {name}"
  (← IO.getStdout).flush
  match ← tryIO action with
  | .ok none => IO.println s!"PASS  {name}"; return true
  | .ok (some detail) => do
    IO.println s!"FAIL  {name}"
    for line in detail.splitOn "\n" do IO.println s!"      {line}"
    (← IO.getStdout).flush
    return false
  | .error failure => do
    IO.println s!"FAIL  {name}"
    IO.println s!"      the scenario could not run: {failure}"
    (← IO.getStdout).flush
    return false

/-- The driver's entry point: no argument or `TCP13c` runs the one scenario;
any other selector is rejected before it runs. -/
def main (args : List String) : IO UInt32 := do
  match args with
  | [] => do
    let ok ← run scenarioName scenarioBufferedBoundary
    (← IO.getStdout).flush
    IO.Process.exit (if ok then 0 else 1)
  | ["TCP13c"] => do
    let ok ← run scenarioName scenarioBufferedBoundary
    (← IO.getStdout).flush
    IO.Process.exit (if ok then 0 else 1)
  | selector :: _ => do
    IO.eprintln s!"unknown selector: {selector}"
    IO.eprintln "usage: nats-transport-tcp-contract-reconnect-buffer-limits-tcp13c [TCP13c]"
    IO.Process.exit 2
