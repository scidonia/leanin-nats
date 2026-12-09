/-
  TCP14a — a pending request keeps its inbox and returns the replayed reply.

  The boundaries are the public `Client.request` result and the fake peer's
  parsed, connection-tagged `PUB`/`SUB` commands and the fake clock's observed
  wait arms.  The peer answers on the exact parsed inbox; no request is
  reissued by the transport.

  The driver runs this route alone and accepts only the selector `TCP14a`; a
  missing or different argument is rejected with status 2 before any scenario.
-/
import NatsTransport.Client
import NatsTransportTest.Checks
import NatsTransportTest.ContractReconnectPeer

open Nats.Transport.TCP
open Nats.Transport.TCP.Test
open Nats.Transport.TCP.Test.Contract

private def scenarioName : String :=
  "TCP14a: a pending request keeps its inbox and returns the replayed reply"

private def requestSubject (commands : List Command) (connection : Nat) (subject : String) :
    Option String :=
  (commands.find? (fun c => c.connection == connection && c.kind == .pub &&
    c.subject == some subject)).bind (fun c => c.reply)

private def requestPayload (commands : List Command) (connection : Nat) (subject : String) :
    Option ByteArray :=
  (commands.find? (fun c => c.connection == connection && c.kind == .pub &&
    c.subject == some subject)).bind (fun c => c.payload)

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
    (action : Client → IO (Option String)) : IO (Option String) := do
  match ← startWithClock config fake with
  | .error error => return some s!"the client could not start: {error} ({repr error})"
  | .ok client => do
    let primary ←
      match ← tryIO (action client) with
      | .ok detail => pure detail
      | .error failure => pure (some s!"the scenario raised: {failure}")
    let closeDetail ← closeClient client
    match primary, closeDetail with
    | none, none => return none
    | some detail, none => return some detail
    | none, some closeDetail => return some closeDetail
    | some detail, some closeDetail => return some s!"{detail}\n{closeDetail}"

/-- TCP14a: a pending public Request survives an EOF only by being selected
against the client's own retry arm, and the replacement connection replays its
exact inbox so the same Request call can return the peer's reply.  A settlement
before that arm is the exact-reply `Then` failing, not setup. -/
private def scenarioPending : IO (Option String) := do
  let peer ← Peer.start false (greetings := [infoLine "n1", infoLine "n2"])
  try
    let fake ← FakeClock.new
    withClient
      { host := "127.0.0.1", port := peer.port, pingIntervalMs := 0
        reconnectWaitMs := 200, reconnectJitterMs := 0 } fake
      (fun client => do
        let requestTask ← IO.asTask (client.request "svc" "ask".toUTF8 10000)
        if !(← peer.waitCommand (fun c =>
            c.connection == 0 && c.kind == .pub && c.subject == some "svc") 4000) then
          return some "setup: the peer never parsed the original request PUB"
        let inbox := requestSubject (← peer.commands) 0 "svc"
        match inbox with
        | none => return some "setup: the original request PUB carried no reply inbox"
        | some inbox => do
          if requestPayload (← peer.commands) 0 "svc" != some "ask".toUTF8 then
            return some "setup: the original request PUB was not bound to the caller's payload"
          let retryCursor := (← fake.arms.get).length
          peer.closeConnection 0
          let raced ← do
            match ← fake.raceWithArm retryCursor requestTask with
            | .arm 10000 => fake.raceWithArm (retryCursor + 1) requestTask
            | other => pure other
          match raced with
          | .taskResult (.ok (.ok (.ok _))) =>
            return some "setup: the Request received a reply before a replacement wait"
          | .taskResult (.ok (.ok (.error error))) =>
            if error == .closed (some "the server closed the connection") then
              return some
                "the exact-reply Then failed: the same Request call returned .closed (some \"the server closed the connection\"), not the replayed reply"
            else
              return some
                s!"setup: the Request settled {repr error} before a replacement wait"
          | .taskResult (.ok (.error clientError)) =>
            return some
              s!"setup: the Request was refused {clientError} before a replacement wait"
          | .taskResult (.error failure) =>
            return some
              s!"setup: the Request task raised {failure} before a replacement wait"
          | .arm target => do
            if target != 200 then
              return some s!"setup: the replacement retry arm targeted {target} ms, not 200 ms"
            if ← IO.hasFinished requestTask then
              match ← IO.wait requestTask with
              | .ok (.ok (.error error)) =>
                return some
                  s!"setup: the Request settled {repr error} before the replacement wait was released"
              | .ok (.ok (.ok _)) =>
                return some "setup: the Request received a reply before the replacement wait was released"
              | .ok (.error clientError) =>
                return some
                  s!"setup: the Request was refused {clientError} before the replacement wait was released"
              | .error failure =>
                return some
                  s!"setup: the Request task raised {failure} before the replacement wait was released"
            fake.advanceTo target
            if !(← peer.waitAccepted 2 5000) then
              return some "setup: no replacement connection was accepted"
            if !(← peer.waitCommand (fun c =>
                c.connection == 1 && c.kind == .sub && c.subject == some inbox) 4000) then
              let originals := (← peer.commands).filter (fun c =>
                c.connection == 0 && c.kind == .sub)
              let connOne := (← peer.commandsOn 1).map (fun c => (c.kind, c.subject))
              return some
                s!"the pending request's inbox was not replayed on the replacement connection; conn1 commands {repr connOne}; conn0 SUB subjects {repr (originals.map (fun c => c.subject))}"
            let sid := (← peer.commands).findSome? (fun c =>
              if c.connection == 1 && c.kind == .sub && c.subject == some inbox then
                c.sid
              else none)
            match sid with
            | none => return some "the replayed inbox SUB carried no sid"
            | some sid => do
              let _ ← peer.sendMsg 1 inbox sid "answer".toUTF8
              match ← awaitWithin requestTask 5000 with
              | some (.ok (.ok (.ok msg))) =>
                if payloadText msg != "answer" then
                  return some s!"the Request returned {payloadText msg}, not answer"
                else
                  let all ← peer.commands
                  let occurrences :=
                    all.filter (fun c => c.kind == .pub && c.subject == some "svc")
                  if occurrences.length == 1 then return none
                  else
                    return some
                      s!"the request PUB occurred {occurrences.length} times, not exactly once"
              | some (.ok (.ok (.error error))) =>
                return some s!"the Request settled {repr error}, not the replayed reply"
              | some (.ok (.error clientError)) =>
                return some s!"the Request was refused: {clientError}"
              | some (.error failure) =>
                return some s!"setup: the Request task raised {failure}"
              | none =>
                return some "setup: the Request did not settle after the reply")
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
  | ["TCP14a"] => do
    let ok ← run scenarioName scenarioPending
    (← IO.getStdout).flush
    IO.Process.exit (if ok then (0 : UInt8) else 1)
  | _ => do
    IO.eprintln s!"unknown argument {repr args}; expected exactly TCP14a"
    IO.Process.exit 2
