/-
  TCP10a — the original client and subscription survive a recoverable
  plaintext loss, and the original `Subscription.next` task yields the
  post-recovery message.

  The scenario drives only the public `Nats.Transport.TCP` client and
  subscription API against the scripted loopback peer.  A replacement
  connection is scripted by the peer; the fake clock releases the client's own
  retry waits, so nothing in a `Then` depends on elapsed time.

  The driver runs this route alone and accepts only the selector `TCP10a`; a
  missing or different argument is rejected with status 2 before any scenario.
-/
import NatsTransport.Client
import NatsTransportTest.Checks
import NatsTransportTest.ContractReconnectPeer

open Nats.Transport.TCP
open Nats.Transport.TCP.Test
open Nats.Transport.TCP.Test.Contract

private def scenarioName : String :=
  "TCP10a: an original Subscription receives a message after plaintext recovery"

private def plainConfig (peer : Peer) : Config :=
  { host := "127.0.0.1", port := peer.port, pingIntervalMs := 0 }

/-- Close the client once and report a returned failure or a thrown error as an
observation.  A client `pollClosedDetailed` reports as already closed is not
closed a second time, while an unreadable closed state does not skip the close
attempt. -/
private def closeClient (client : Client) : IO (Option String) := do
  let state ← tryIO client.pollClosedDetailed
  match state with
  | .ok (some _) => return none
  | .ok none =>
    match ← tryIO client.close with
    | .error failure => return some s!"the client close raised: {failure}"
    | .ok (.ok ()) => return none
    | .ok (.error error) => return some s!"the client close failed: {error} ({repr error})"
  | .error pollFailure =>
    let pollDetail := s!"the client's closed state could not be read: {pollFailure}"
    let closeDetail ←
      match ← tryIO client.close with
      | .error failure => pure (some s!"the client close raised: {failure}")
      | .ok (.ok ()) => pure none
      | .ok (.error error) =>
        pure (some s!"the client close failed: {error} ({repr error})")
    match closeDetail with
    | none => return some pollDetail
    | some detail => return some s!"{pollDetail}\n{detail}"

private def withClient (config : Config) (fake : FakeClock)
    (action : Client → Peer → IO (Option String)) (peer : Peer) : IO (Option String) := do
  match ← startWithClock config fake with
  | .error error => return some s!"the client could not start: {error} ({repr error})"
  | .ok client => do
    let primary ←
      match ← tryIO (action client peer) with
      | .ok detail => pure detail
      | .error failure => pure (some s!"the scenario raised: {failure}")
    let closeDetail ← closeClient client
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

/-- TCP10a: the original `next` task is selected against the next retry arm and
returns the exact message the replacement connection addresses to the original
SID. -/
private def scenarioOriginalNext : IO (Option String) := do
  let name := scenarioName
  let peer ← Peer.start (greetings := [infoLine "nonce-1", infoLine "nonce-2"])
  try
    let fake ← FakeClock.new
    let detail ← withClient (plainConfig peer) fake (fun client peer => do
      let subject := "foo"
      let payload := "recovered"
      if !(← peer.waitCommand (fun command =>
          command.connection == 0 && command.kind == .connect) 4000) then
        return some "setup: the peer never parsed the original CONNECT"
      match ← client.subscribe subject with
      | .error error => return some s!"setup: subscribe failed: {error}"
      | .ok subscription => do
        if !(← peer.waitCommand (fun command =>
            command.connection == 0 && command.kind == .sub &&
              command.subject == some subject) 4000) then
          return some "setup: the peer never parsed the original SUB"
        let originalSid := findSid (← peer.commands) 0 subject
        match originalSid with
        | none => return some "setup: the original SUB carried no sid"
        | some sid => do
          let cursor := (← fake.arms.get).length
          peer.closeConnection 0
          let nextTask ← IO.asTask subscription.next
          match ← fake.raceWithArm cursor nextTask with
          | .taskResult (.ok none) =>
            return some
              s!"{name}: the original Subscription.next task returned none before the retry arm, not {subject}/{payload}"
          | .taskResult (.ok (some message)) =>
            return some
              s!"{name}: the original Subscription.next task returned {subjectText message}/{payloadText message} before the retry arm"
          | .taskResult (.error err) =>
            return some s!"setup: the original Subscription.next task failed: {err}"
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
            | some (.error err) =>
              return some s!"setup: the original Subscription.next task failed: {err}"
            | some (.ok none) =>
              return some
                s!"{name}: the original Subscription.next task returned none after the retry arm and MSG, not {subject}/{payload}"
            | some (.ok (some message)) =>
              if subjectText message != subject || payloadText message != payload then
                return some
                  s!"the original handle yielded {subjectText message}/{payloadText message}, not {subject}/{payload}"
              else
                return none) peer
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
  | ["TCP10a"] => do
    let ok ← run scenarioName scenarioOriginalNext
    (← IO.getStdout).flush
    IO.Process.exit (if ok then (0 : UInt8) else 1)
  | _ => do
    IO.eprintln s!"unknown argument {repr args}; expected exactly TCP10a"
    IO.Process.exit 2
