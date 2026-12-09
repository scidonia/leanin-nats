/-
  TCP14b — a request submitted during reconnect receives its reply after its
  inbox SUB.

  The boundaries are the public `Client.request` result and the fake peer's
  parsed, connection-tagged commands.  The peer answers on the exact parsed
  inbox SID; the request submitted while disconnected is replayed, not
  reissued.

  The driver runs this route alone and accepts only the selector `TCP14b`; a
  missing or different argument is rejected with status 2 before any scenario.
-/
import NatsTransport.Client
import NatsTransportTest.Checks
import NatsTransportTest.ContractReconnectPeer

open Nats.Transport.TCP
open Nats.Transport.TCP.Test
open Nats.Transport.TCP.Test.Contract

private def scenarioName : String :=
  "TCP14b: a request submitted during reconnect receives its reply after its inbox SUB"

/-- The exact public request result the exact-reply Then is expected to meet
when the request is refused after the connection is lost: the transport cause
that settled that connection. -/
private def isConnectionCloseRefusal (error : ClientError) : Bool :=
  error == .transport "the server closed the connection"

private def connectionCloseThenFailure : String :=
  "the exact-reply Then failed: the same offline Request call returned .transport \"the server closed the connection\", not the replayed reply"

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

/-- TCP14b: a public Request submitted after the established connection is
lost is replayed as its inbox SUB followed by its buffered PUB, and the same
Request call returns the peer's exact reply.  The public close result, the fake
clock's next retry arm and the Request's own timeout wait are the controls: the
close result leads to the exact transport refusal the exact-reply Then meets;
the held `200` ms arm is not released until the Request has positively armed
its `10000` ms timeout wait, which is what shows the submission entered the
client rather than only being started; and the released arm leads to the
queued replay relation. -/
private def scenarioOffline : IO (Option String) := do
  let peer ← Peer.start false (greetings := [infoLine "n1", infoLine "n2"])
  try
    let fake ← FakeClock.new
    withClient
      { host := "127.0.0.1", port := peer.port, pingIntervalMs := 0
        reconnectWaitMs := 200, reconnectJitterMs := 0 } fake
      (fun client => do
        if !(← peer.waitCommand (fun c =>
            c.connection == 0 && c.kind == .connect) 4000) then
          return some "setup: the peer never parsed the initial connection-0 CONNECT"
        let retryCursor := (← fake.arms.get).length
        let closedTask ← IO.asTask client.waitClosedDetailed
        peer.closeConnection 0
        match ← fake.raceWithArm retryCursor closedTask with
        | .taskResult (.ok (some clientError)) =>
          if !isConnectionCloseRefusal clientError then
            return some s!"setup: the public close result was {clientError}, not the lost connection's transport cause"
          let requestTask ← IO.asTask (client.request "during" "ask".toUTF8 10000)
          match ← awaitWithin requestTask 5000 with
          | some (.ok (.error refusal)) =>
            if isConnectionCloseRefusal refusal then
              return some connectionCloseThenFailure
            else
              return some
                s!"setup: the offline Request was refused {refusal} after the terminal close result"
          | some (.ok (.ok (.error (.closed cause)))) =>
            return some
              s!"setup: the offline Request settled .closed {repr cause} after the terminal close result"
          | some (.ok (.ok (.error error))) =>
            return some
              s!"setup: the offline Request settled {repr error} after the terminal close result"
          | some (.ok (.ok (.ok _))) =>
            return some "setup: the offline Request received a reply after the terminal close result"
          | some (.error failure) =>
            return some
              s!"setup: the offline Request task raised {failure} after the terminal close result"
          | none =>
            return some "setup: the offline Request did not settle after the terminal close result"
        | .taskResult (.ok none) =>
          return some "setup: the public close result was clean before a replacement retry arm"
        | .taskResult (.error failure) =>
          return some s!"setup: the public close waiter raised {failure} before a replacement retry arm"
        | .arm target => do
          if target != 200 then
            return some s!"setup: the retry arm after the loss targeted {target} ms, not 200 ms"
          let requestTask ← IO.asTask (client.request "during" "ask".toUTF8 10000)
          if !(← fake.waitTarget 10000 4000) then
            return some
              "setup: the offline Request never armed its 10000 ms timeout wait, so the held 200 ms retry arm was not released and the replay relation was not observed"
          fake.advanceTo target
          if !(← peer.waitAccepted 2 5000) then
            return some "setup: no replacement connection was accepted"
          if !(← peer.waitCommand (fun c =>
              c.connection == 1 && c.kind == .pub && c.subject == some "during") 5000) then
            let connOne := (← peer.commandsOn 1).map (fun c => (c.kind, c.subject, c.reply))
            return some
              s!"the offline request PUB was not written on the replacement connection; conn1 commands {repr connOne}"
          let allPubs := (← peer.commands).filter (fun c =>
            c.kind == .pub && c.subject == some "during")
          match allPubs with
          | [pub] =>
            if pub.connection != 1 then
              return some
                s!"the offline request PUB was parsed on connection {pub.connection}, not replacement connection 1"
            match pub.reply with
            | none => return some "the offline request PUB carried no reply inbox"
            | some inbox =>
              if pub.payload != some "ask".toUTF8 then
                return some "the offline request PUB was not bound to the caller's payload"
              let connOne := (← peer.commandsOn 1)
              let subs := connOne.filter (fun c =>
                c.kind == .sub && c.subject == some inbox)
              match subs with
              | [sub] =>
                if sub.index >= pub.index then
                  return some
                    s!"the request inbox SUB index {sub.index} did not precede the request PUB index {pub.index}"
                match sub.sid with
                | none => return some "the request inbox SUB carried no SID"
                | some sid => do
                  let _ ← peer.sendMsg 1 inbox sid "reply".toUTF8
                  match ← awaitWithin requestTask 5000 with
                  | some (.ok (.ok (.ok msg))) =>
                    if payloadText msg == "reply" then return none
                    else
                      return some
                        s!"the offline Request returned {payloadText msg}, not exactly reply"
                  | some (.ok (.ok (.error error))) =>
                    return some
                      s!"the offline Request settled {repr error}, not the replayed reply"
                  | some (.ok (.error clientError)) =>
                    return some s!"the offline Request was refused: {clientError}"
                  | some (.error failure) =>
                    return some
                      s!"setup: the offline Request task raised {failure} after the reply"
                  | none =>
                    return some "setup: the offline Request did not settle after the reply"
              | [] =>
                return some
                  s!"the request inbox SUB was not parsed on the replacement connection; conn1 commands {repr (connOne.map (fun c => (c.kind, c.subject, c.sid)))}"
              | _ =>
                return some
                  s!"the request inbox was subscribed {subs.length} times on the replacement connection, not once"
          | [] =>
            return some "the offline request PUB was not parsed at all after the replacement connection"
          | _ =>
            return some
              s!"the offline request PUB occurred {allPubs.length} times, not exactly once")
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
  | ["TCP14b"] => do
    let ok ← run scenarioName scenarioOffline
    (← IO.getStdout).flush
    IO.Process.exit (if ok then (0 : UInt8) else 1)
  | _ => do
    IO.eprintln s!"unknown argument {repr args}; expected exactly TCP14b"
    IO.Process.exit 2
