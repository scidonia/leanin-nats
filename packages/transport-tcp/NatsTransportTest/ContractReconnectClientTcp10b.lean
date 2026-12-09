/-
  TCP10b — the original client and subscription survive a recoverable loss on
  the verified `tls://` carrier, and the original `Subscription.next` task
  yields the post-recovery message.

  The scenario drives only the public `Nats.Transport.TCP` client and
  subscription API against the scripted loopback peer.  A replacement
  connection is scripted by the peer; the fake clock releases the client's own
  retry waits, so nothing in a `Then` depends on elapsed time.  The public
  `Client.waitClosedDetailed` task is the loss and clean-close control, never a
  substitute message boundary.

  The driver runs this route alone and accepts only the selector `TCP10b`; a
  missing or different argument is rejected with status 2 before any scenario.
-/
import NatsTransport.Client
import NatsTransportTest.Checks
import NatsTransportTest.ContractReconnectPeer

open Nats.Transport.TCP
open Nats.Transport.TCP.Test
open Nats.Transport.TCP.Test.Contract

private def scenarioName : String :=
  "TCP10b: an original Subscription receives a message after verified-TLS recovery"

private def tlsConfig (peer : Peer) (caFile : System.FilePath) : Config :=
  { host := "127.0.0.1", port := peer.port, pingIntervalMs := 0
    tls := some { caFile := some caFile } }

/-- Attempt the client's close at most once.  The guard records the attempt
before the close, so the scenario body's explicit close and the `withClient`
cleanup cannot both close; a returned refusal or a thrown error is reported as
an observation. -/
private def closeOnce (closedOnce : IO.Ref Bool) (client : Client) : IO (Option String) := do
  let attempt ← closedOnce.modifyGet fun closed =>
    if closed then (true, false) else (true, true)
  if !attempt then return none
  match ← tryIO client.close with
  | .error failure => return some s!"the client close raised: {failure}"
  | .ok (.ok ()) => return none
  | .ok (.error error) => return some s!"the client close failed: {error} ({repr error})"

private def withClient (config : Config) (fake : FakeClock) (closedOnce : IO.Ref Bool)
    (action : Client → Peer → IO (Option String)) (peer : Peer) : IO (Option String) := do
  match ← startWithClock config fake with
  | .error error => return some s!"the client could not start: {error} ({repr error})"
  | .ok client => do
    let primary ←
      match ← tryIO (action client peer) with
      | .ok detail => pure detail
      | .error failure => pure (some s!"the scenario raised: {failure}")
    let closeDetail ← closeOnce closedOnce client
    match primary, closeDetail with
    | none, none => return none
    | some detail, none => return some detail
    | none, some closeDetail => return some closeDetail
    | some detail, some closeDetail => return some s!"{detail}\n{closeDetail}"

private def findSid (commands : List Command) (connection : Nat) (subject : String)
    (queue : Option String := none) : Option String :=
  (commands.find? (fun command =>
    command.connection == connection && command.kind == .sub &&
      command.subject == some subject && command.queue == queue)).bind (fun command => command.sid)

/-- TCP10b: the original `next` task is selected against the retry arm after an
abrupt verified-TLS loss; the replacement connection replays the original
interest and addresses the exact message to it, while the typed wait control
stays pending through recovery. -/
private def scenarioTls (name : String) : IO (Option String) := do
  let peer ← Peer.start true (greetings := [infoLine "nonce-1", infoLine "nonce-2"])
  try
    match ← peer.caFile with
    | none => return some "setup: the TLS peer produced no trust anchor"
    | some ca => do
      let fake ← FakeClock.new
      let closedOnce ← IO.mkRef false
      let detail ← withClient (tlsConfig peer ca) fake closedOnce (fun client peer => do
        let subject := "foo"
        let payload := "recovered"
        match ← client.subscribe subject with
        | .error error => return some s!"setup: subscribe failed: {error}"
        | .ok subscription => do
          if !(← peer.waitCommand (fun command =>
              command.connection == 0 && command.kind == .connect) 4000) then
            return some "setup: the peer never parsed the original CONNECT"
          if !(← peer.waitCommand (fun command =>
              command.connection == 0 && command.kind == .sub &&
                command.subject == some subject) 4000) then
            return some "setup: the peer never parsed the original SUB"
          match findSid (← peer.commands) 0 subject with
          | none => return some "setup: the original SUB carried no sid"
          | some sid => do
            -- Start both public waits before the loss: the message read is the
            -- boundary, and the typed wait is the loss/clean-close control.
            let cursor := (← fake.arms.get).length
            let nextTask ← IO.asTask subscription.next
            let closedTask ← IO.asTask client.waitClosedDetailed
            peer.terminateTlsAbrupt 0
            match ← fake.raceWithArm cursor nextTask with
            | .taskResult (.ok none) =>
              match ← awaitWithin closedTask 4000 with
              | some (.ok (some (.tls (.io _)))) =>
                return some
                  s!"{name}: the original Subscription.next task returned none after the verified-TLS loss, not {subject}/{payload}"
              | some (.ok (some cause)) =>
                return some s!"setup: the typed wait settled with {cause}, not the TLS stream failure"
              | some (.ok none) =>
                return some "setup: the typed wait reported a clean close after the loss"
              | some (.error failure) =>
                return some s!"setup: the typed wait task failed: {failure}"
              | none =>
                return some "setup: the typed wait did not settle after the loss (watchdog)"
            | .taskResult (.ok (some message)) =>
              return some
                s!"{name}: the original Subscription.next task returned {subjectText message}/{payloadText message} before the retry arm"
            | .taskResult (.error failure) =>
              return some s!"setup: the original Subscription.next task failed: {failure}"
            | .arm target => do
              fake.advanceTo target
              if !(← peer.waitAccepted 2 4000) then
                return some "setup: no replacement connection was accepted after the retry arm"
              if !(← peer.waitCommand (fun command =>
                  command.connection == 1 && command.kind == .sub &&
                    command.subject == some subject && command.sid == some sid) 4000) then
                return some "setup: the replacement connection did not replay the original SUB/SID"
              if !(← peer.sendMsg 1 subject sid payload.toUTF8) then
                return some "setup: the peer could not send the recovery MSG"
              match ← awaitWithin nextTask 4000 with
              | none =>
                return some "the original Subscription.next task did not return after the exact MSG (watchdog)"
              | some (.error failure) =>
                return some s!"setup: the original Subscription.next task failed: {failure}"
              | some (.ok none) =>
                return some
                  s!"{name}: the original Subscription.next task returned none after the retry arm and MSG, not {subject}/{payload}"
              | some (.ok (some message)) =>
                if subjectText message != subject || payloadText message != payload then
                  return some
                    s!"the original handle yielded {subjectText message}/{payloadText message}, not {subject}/{payload}"
                if ← IO.hasFinished closedTask then
                  return some "the typed wait settled during recovery instead of staying pending"
                match ← closeOnce closedOnce client with
                | some detail => return some detail
                | none => pure ()
                match ← awaitWithin closedTask 4000 with
                | some (.ok none) => return none
                | some (.ok (some cause)) =>
                  return some s!"the typed wait reported {cause} after an explicit clean close"
                | some (.error failure) =>
                  return some s!"setup: the typed wait task failed: {failure}"
                | none =>
                  return some "setup: the typed wait did not settle after the explicit clean close") peer
      return detail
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
  | ["TCP10b"] => do
    let ok ← run scenarioName (scenarioTls scenarioName)
    (← IO.getStdout).flush
    IO.Process.exit (if ok then (0 : UInt8) else 1)
  | _ => do
    IO.eprintln s!"unknown argument {repr args}; expected exactly TCP10b"
    IO.Process.exit 2
