/-
  TCP14c — an expired request returns its own timeout while the pending control
  request keeps its original deadline across recovery.

  The boundaries are each public `Client.request` result, the public
  `Client.flush` result that closes the replay barrier, and the fake peer's
  parsed, connection-tagged `SUB`/`PUB`/`PING` commands, together with the fake
  clock's recorded wait arms.  The peer answers the flush's `PING` with `PONG`;
  recovery replays the pending control inbox without reissuing either request
  and without moving the control request's deadline.

  The driver runs this route alone and accepts only the selector `TCP14c`; a
  missing or different argument is rejected with status 2 before any scenario.
-/
import NatsTransport.Client
import NatsTransportTest.Checks
import NatsTransportTest.ContractReconnectPeer

open Nats.Transport.TCP
open Nats.Transport.TCP.Test
open Nats.Transport.TCP.Test.Contract

private def scenarioName : String :=
  "TCP14c: an expired request times out without replaying its inbox while the pending control request keeps its deadline"

/-- The request-timeout and retry arms the scenario positively observes after
its cursor: the two Requests' own deadlines and the configured retry delay. -/
private def expectedArmTargets : List Nat := [1000, 10000, 2000]

/-- The exact request settlement the exact-reply Then must not meet. -/
private def isConnectionCloseSettlement (error : Nats.RequestError) : Bool :=
  error == .closed (some "the server closed the connection")

private def controlCloseThenFailure : String :=
  "the exact-reply Then failed: the same control Request returned .closed (some \"the server closed the connection\"), not the post-recovery reply"

/-- The detail for a control Request that settled before its reply.  The lost
connection's own cause settling the request is the Then's failure; every
other settlement is setup. -/
private def controlSettlementFailure
    (result : Except IO.Error (Except ClientError Nats.RequestResult)) : String :=
  match result with
  | .ok (.ok (.error error)) =>
    if isConnectionCloseSettlement error then controlCloseThenFailure
    else s!"setup: the control Request settled {repr error} after the loss"
  | .ok (.ok (.ok msg)) =>
    s!"setup: the control Request returned payload {repr (payloadText msg)} after the loss"
  | .ok (.error error) =>
    s!"setup: the control Request was refused {error} after the loss"
  | .error failure =>
    s!"setup: the control Request task raised {failure}"

/-- What observing the clock after the loss produced. -/
private inductive ArmOutcome where
  /-- The control Request settled before all three expected arms were observed. -/
  | controlSettled (result : Except IO.Error (Except ClientError Nats.RequestResult))
  /-- The three expected arms were observed, without advancing fake time. -/
  | observed
  /-- A bounded wait expired or the clock armed a target the scenario does not expect. -/
  | stalled (detail : String)

/-- Race the control Request against the next clock arm after `cursor` until the
two request-timeout arms and the retry arm have all been positively observed,
without advancing fake time.  A settlement of the control Request is reported
as such; a missing or unexpected target is a setup observation. -/
private partial def awaitExpectedArms (fake : FakeClock) (cursor : Nat)
    (control : Task (Except IO.Error (Except ClientError Nats.RequestResult)))
    (seen : List Nat := []) : IO ArmOutcome := do
  if seen.length == expectedArmTargets.length then
    return .observed
  match ← awaitWithin (← IO.asTask (fake.raceWithArm cursor control)) 4000 with
  | none =>
    if ← IO.hasFinished control then
      return .controlSettled (← IO.wait control)
    return .stalled
      s!"setup: no request-timeout or retry arm followed cursor {cursor} within the watchdog; observed targets {repr seen}"
  | some (.error failure) =>
    return .stalled s!"setup: the arm race raised {failure}"
  | some (.ok (.taskResult result)) => return .controlSettled result
  | some (.ok (.arm target)) =>
    if expectedArmTargets.contains target && !(seen.contains target) then
      awaitExpectedArms fake (cursor + 1) control (seen ++ [target])
    else
      if ← IO.hasFinished control then
        return .controlSettled (← IO.wait control)
      return .stalled
        s!"setup: the clock armed {target} ms after cursor {cursor}; expected the 1000 ms and 10000 ms request timeouts and the 2000 ms retry, observed {repr seen}"

/-- The original connection-0 request PUB for `subject`. -/
private def originalRequestPub (commands : List Command) (subject : String) :
    Option Command :=
  commands.find? (fun command =>
    command.connection == 0 && command.kind == .pub && command.subject == some subject)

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

/-- The expired Request's own result after fake time reached its deadline: its
own `.timeout`, or the observation that it settled some other way. -/
private def expiredOutcome
    (task : Task (Except IO.Error (Except ClientError Nats.RequestResult))) :
    IO (Option String) := do
  match ← awaitWithin task 5000 with
  | some (.ok (.ok (.error .timeout))) => return none
  | some (.ok (.ok (.error error))) =>
    return some s!"the 1000 ms Request settled {repr error}, not its own timeout"
  | some (.ok (.ok (.ok msg))) =>
    return some
      s!"the 1000 ms Request returned payload {repr (payloadText msg)} instead of its own timeout"
  | some (.ok (.error clientError)) =>
    return some s!"the 1000 ms Request was refused {clientError} instead of its own timeout"
  | some (.error failure) =>
    return some s!"setup: the 1000 ms Request task raised {failure}"
  | none =>
    return some "setup: the 1000 ms Request did not settle when fake time reached its deadline"

/-- Close the replacement connection's replay barrier with a public flush: the
peer must parse the flush's `PING` on connection 1 and the flush itself must
return `.ok`, so every request write queued before the barrier has been parsed
before the request-`PUB` detector reads that connection. -/
private def flushBarrier (peer : Peer) (client : Client) : IO (Option String) := do
  match ← client.flush 5000 with
  | .error error =>
    return some
      s!"the public flush after the replacement control inbox SUB did not return .ok: {error}"
  | .ok () =>
    if !(← peer.waitCommand (fun command =>
        command.connection == 1 && command.kind == .ping) 4000) then
      let connOne := (← peer.commandsOn 1).map (fun command =>
        (command.kind, command.subject, command.sid))
      return some
        s!"setup: the peer never parsed the flush PING on the replacement connection; conn1 commands {repr connOne}"
    return none

/-- TCP14c: with the retry arm held, only the 1000 ms Request's original
deadline elapses; its own Request times out while the control Request stays
pending.  Releasing the original retry arm replays only the control Request's
inbox.  A public flush whose `PING` the peer parses on that connection then
closes the barrier, after which the request-`PUB` detector finds no duplicate.
The peer's answer on the parsed inbox SID makes the same control Request return
`"reply"`, and the clock's recorded arms show that recovery neither re-armed
nor moved the control Request's original `10000` ms deadline. -/
private def scenarioDeadlineReconnect : IO (Option String) := do
  let peer ← Peer.start false (greetings := [infoLine "n1", infoLine "n2"])
  try
    let fake ← FakeClock.new
    withClient
      { host := "127.0.0.1", port := peer.port, pingIntervalMs := 0
        reconnectWaitMs := 2000, reconnectJitterMs := 0 } fake
      (fun client => do
        if !(← peer.waitCommand (fun command =>
            command.connection == 0 && command.kind == .connect) 4000) then
          return some "setup: the peer never parsed the initial connection-0 CONNECT"
        let cursor := (← fake.arms.get).length
        let controlTask ← IO.asTask (client.request "control" "one".toUTF8 10000)
        let expiredTask ← IO.asTask (client.request "expired" "two".toUTF8 1000)
        if !(← peer.waitCommand (fun command =>
            command.connection == 0 && command.kind == .pub &&
            command.subject == some "control") 4000) then
          return some "setup: the peer never parsed the control Request's original PUB"
        if !(← peer.waitCommand (fun command =>
            command.connection == 0 && command.kind == .pub &&
            command.subject == some "expired") 4000) then
          return some "setup: the peer never parsed the expired Request's original PUB"
        let published ← peer.commands
        match originalRequestPub published "control", originalRequestPub published "expired" with
        | some controlPub, some expiredPub =>
          match controlPub.reply, expiredPub.reply with
          | some controlInbox, some expiredInbox =>
            if controlInbox == expiredInbox then
              return some "setup: the two Requests bound the same reply inbox"
            if controlPub.payload != some "one".toUTF8 then
              return some "setup: the control Request's PUB was not bound to payload one"
            if expiredPub.payload != some "two".toUTF8 then
              return some "setup: the expired Request's PUB was not bound to payload two"
            if !(← peer.waitCommand (fun command =>
                command.connection == 0 && command.kind == .sub &&
                command.subject == some controlInbox) 4000) then
              return some
                s!"setup: the peer never parsed the control inbox SUB {controlInbox} on connection 0"
            if !(← peer.waitCommand (fun command =>
                command.connection == 0 && command.kind == .sub &&
                command.subject == some expiredInbox) 4000) then
              return some
                s!"setup: the peer never parsed the expired inbox SUB {expiredInbox} on connection 0"
            peer.closeConnection 0
            match ← awaitExpectedArms fake cursor controlTask with
            | .stalled detail => return some detail
            | .controlSettled result => return some (controlSettlementFailure result)
            | .observed => do
              if ← IO.hasFinished controlTask then
                return some (controlSettlementFailure (← IO.wait controlTask))
              fake.advanceTo 1000
              if ← IO.hasFinished controlTask then
                let settlement := controlSettlementFailure (← IO.wait controlTask)
                return some
                  s!"the control Request did not remain pending while the 1000 ms Request expired: {settlement}"
              let expiredDetail ← expiredOutcome expiredTask
              match expiredDetail with
              | some detail => return some detail
              | none =>
                if ← IO.hasFinished controlTask then
                  let settlement := controlSettlementFailure (← IO.wait controlTask)
                  return some
                    s!"the control Request settled while the 1000 ms Request reported its own timeout: {settlement}"
                fake.advanceTo 2000
                if !(← peer.waitAccepted 2 5000) then
                  return some "setup: no replacement connection was accepted"
                if !(← peer.waitCommand (fun command =>
                    command.connection == 1 && command.kind == .sub &&
                    command.subject == some controlInbox) 5000) then
                  let connOne := (← peer.commandsOn 1).map (fun command =>
                    (command.kind, command.subject, command.sid))
                  return some
                    s!"the replacement connection did not replay the control Request's inbox; conn1 commands {repr connOne}"
                let barrierDetail ← flushBarrier peer client
                match barrierDetail with
                | some detail => return some detail
                | none => pure ()
                if (← peer.commandsOn 1).any (fun command =>
                    command.kind == .sub && command.subject == some expiredInbox) then
                  return some
                    "the replacement connection replayed the expired Request's inbox SUB after the flush barrier"
                if (← peer.commandsOn 1).any (fun command =>
                    command.kind == .pub &&
                    (command.subject == some "control" ||
                      command.subject == some "expired")) then
                  let connOne := (← peer.commandsOn 1).map (fun command =>
                    (command.kind, command.subject, command.reply))
                  return some
                    s!"the request-PUB detector found a duplicate control or expired PUB on the replacement connection after the flush barrier; conn1 commands {repr connOne}"
                let replayed := (← peer.commandsOn 1).filter (fun command =>
                  command.kind == .sub && command.subject == some controlInbox)
                match replayed with
                | [sub] =>
                  match sub.sid with
                  | none => return some "the replayed control inbox SUB carried no SID"
                  | some sid => do
                    let _ ← peer.sendMsg 1 controlInbox sid "reply".toUTF8
                    match ← awaitWithin controlTask 5000 with
                    | some (.ok (.ok (.ok msg))) =>
                      if payloadText msg != "reply" then
                        return some
                          s!"the control Request returned {payloadText msg}, not exactly reply"
                      let all ← peer.commands
                      let controlPubs := all.filter (fun command =>
                        command.kind == .pub && command.subject == some "control")
                      let expiredPubs := all.filter (fun command =>
                        command.kind == .pub && command.subject == some "expired")
                      match controlPubs, expiredPubs with
                      | [controlPub], [expiredPub] => do
                        if controlPub.connection != 0 then
                          return some
                            s!"the control Request's PUB was parsed on connection {controlPub.connection}, not the lost connection 0"
                        if expiredPub.connection != 0 then
                          return some
                            s!"the expired Request's PUB was parsed on connection {expiredPub.connection}, not the lost connection 0"
                        if controlPub.reply != some controlInbox ||
                            controlPub.payload != some "one".toUTF8 then
                          return some
                            "the control Request's original PUB was not bound to its reply inbox and payload"
                        if expiredPub.reply != some expiredInbox ||
                            expiredPub.payload != some "two".toUTF8 then
                          return some
                            "the expired Request's original PUB was not bound to its reply inbox and payload"
                        let replacement := (← peer.commandsOn 1).filter (fun command =>
                          command.kind == .sub && command.subject == some controlInbox)
                        if replacement.length != 1 then
                          return some
                            s!"the replacement connection replayed the control inbox SUB {replacement.length} times, not once"
                        let armsAfter := (← fake.arms.get).drop cursor
                        let deadlineArms := armsAfter.filter (fun target => target == 10000)
                        if deadlineArms.length != 1 then
                          return some
                            s!"the control Request's 10000 ms deadline was armed {deadlineArms.length} times after the cursor, not its original once; arms {repr armsAfter}"
                        match armsAfter.filter (fun target => target > 10000) with
                        | [] => return none
                        | later =>
                          return some
                            s!"recovery armed a later deadline target {repr later}, resetting the control Request's deadline; arms {repr armsAfter}"
                      | _, _ =>
                        return some
                          s!"the request PUBs were not exactly one control and one expired: control {controlPubs.length}, expired {expiredPubs.length}"
                    | some (.ok (.ok (.error error))) =>
                      return some s!"the control Request settled {repr error}, not the reply"
                    | some (.ok (.error clientError)) =>
                      return some s!"the control Request was refused: {clientError}"
                    | some (.error failure) =>
                      return some s!"setup: the control Request task raised {failure}"
                    | none =>
                      return some "setup: the control Request did not settle after the reply"
                | [] =>
                  return some "the replayed control inbox SUB was not parsed on the replacement connection"
                | _ =>
                  return some
                    s!"the control inbox was subscribed {replayed.length} times on the replacement connection, not once"
          | _, _ => return some "setup: an original request PUB carried no reply inbox"
        | _, _ => return some "setup: an original request PUB was not parsed on connection 0")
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
  | ["TCP14c"] => do
    let ok ← run scenarioName scenarioDeadlineReconnect
    (← IO.getStdout).flush
    IO.Process.exit (if ok then (0 : UInt8) else 1)
  | _ => do
    IO.eprintln s!"unknown argument {repr args}; expected exactly TCP14c"
    IO.Process.exit 2
