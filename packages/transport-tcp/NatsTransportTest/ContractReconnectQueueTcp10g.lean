/-
  TCP10g — a pending queue `Subscription.next` receives the replacement
  connection's message on the replayed queue SID.

  The scenario drives only the public `Nats.Transport.TCP` client and the queue
  `Subscription` handle it returns, against the scripted loopback peer.  The
  peer positively parses the caller's `SUB` with its subject, queue group and
  SID, sends the pre-loss control message, and scripts the replacement
  connection's replayed `SUB` and `MSG`.  The fake clock releases the client's
  own retry wait, so no `Then` depends on elapsed time.

  The driver runs this route alone and accepts only the selector `TCP10g`; a
  missing or different argument is rejected with status 2 before any scenario.
-/
import NatsTransport.Client
import NatsTransportTest.Checks
import NatsTransportTest.ContractReconnectPeer

open Nats.Transport.TCP
open Nats.Transport.TCP.Test
open Nats.Transport.TCP.Test.Contract

private def scenarioName : String :=
  "TCP10g: a pending queue Subscription.next returns the replacement message on the replayed queue SID"

private def plainConfig (peer : Peer) : Config :=
  { host := "127.0.0.1", port := peer.port, pingIntervalMs := 0 }

/-- The parsed SUB a connection recorded for one SID. -/
private def findSub (commands : List Command) (connection : Nat)
    (sid : String) : Option Command :=
  commands.find? (fun command =>
    command.connection == connection && command.kind == .sub && command.sid == some sid)

private structure CloseAttempt where
  attempted : IO.Ref Bool
  detail : IO.Ref (Option String)

private def CloseAttempt.new : IO CloseAttempt := do
  let attempted ← IO.mkRef false
  let detail ← IO.mkRef (none : Option String)
  return { attempted := attempted, detail := detail }

private def CloseAttempt.record (attempt : CloseAttempt) (detail : Option String) : IO Unit := do
  match detail with
  | none => pure ()
  | some detail =>
    attempt.detail.modify fun existing =>
      some (match existing with
        | none => detail
        | some prior => s!"{prior}\n{detail}")

/-- Close the client at most once.  The scenario's explicit close and the
cleanup attempt share the guard; a raised IO error or a returned
`Except.error` is recorded so cleanup can append it to the primary
observation. -/
private def CloseAttempt.close (attempt : CloseAttempt) (client : Client) : IO Unit := do
  if ← attempt.attempted.get then return
  attempt.attempted.set true
  match ← tryIO client.close with
  | .error failure => attempt.record (some s!"the client close raised: {failure}")
  | .ok (.ok ()) => pure ()
  | .ok (.error error) =>
    attempt.record (some s!"the client close failed: {error} ({repr error})")

/-- Run the scenario body against a started client, closing it on every
post-start exit path.  The primary observation is never masked: a raised IO
failure becomes the primary detail, and a close failure is appended to it. -/
private def withClient (config : Config) (fake : FakeClock)
    (action : IO Unit → Client → Peer → IO (Option String)) (peer : Peer) :
    IO (Option String) := do
  match ← startWithClock config fake with
  | .error error => return some s!"the client could not start: {error} ({repr error})"
  | .ok client => do
    let attempt ← CloseAttempt.new
    let primary ←
      match ← tryIO (action (attempt.close client) client peer) with
      | .ok detail => pure detail
      | .error failure => pure (some s!"the scenario raised: {failure}")
    attempt.close client
    let closeDetail ← attempt.detail.get
    match primary, closeDetail with
    | none, none => return none
    | some detail, none => return some detail
    | none, some closeDetail => return some closeDetail
    | some detail, some closeDetail => return some s!"{detail}\n{closeDetail}"

/-- The queue relation a parsed `SUB` must satisfy: its subject is the
requested subject and the returned handle's subject, its queue group is the
call's own argument, and its SID is the returned handle's SID. -/
private def bindQueueSub (sub : Command) (subject queue sid : String) :
    Option String :=
  if sub.subject != some subject then
    some s!"the parsed SUB subject was {sub.subject}, not {subject}"
  else if sub.queue != some queue then
    some s!"the parsed SUB queue was {sub.queue}, not the call's {queue}"
  else if sub.sid != some sid then
    some s!"the parsed SUB sid was {sub.sid}, not the handle's {sid}"
  else
    none

/-- TCP10g: after a pre-loss control message on the queue SID, the caller's
second public `next` task is pending when the peer closes the connection.  The
retry arm wins while that task is unfinished; the replacement connection
replays the same queue SID, and the peer's exact message addressed to it is
returned by that same task. -/
private def scenarioQueueReconnect : IO (Option String) := do
  let peer ← Peer.start (greetings := [infoLine "nonce-1", infoLine "nonce-2"])
  try
    let fake ← FakeClock.new
    let detail ← withClient (plainConfig peer) fake (fun _close client peer => do
      let subject := "work"
      let queue := "workers"
      let before := "before"
      let after := "after"
      if !(← peer.waitCommand (fun command =>
          command.connection == 0 && command.kind == .connect) 4000) then
        return some "setup: the peer never parsed the original CONNECT"
      match ← client.subscribeWithQueue subject queue with
      | .error error => return some s!"setup: the queue subscribe failed: {error} ({repr error})"
      | .ok subscription => do
        if !(← peer.waitCommand (fun command =>
            command.connection == 0 && command.kind == .sub &&
              command.sid == some subscription.sid) 4000) then
          return some
            s!"setup: the peer never parsed a SUB for the returned SID {subscription.sid}"
        match findSub (← peer.commands) 0 subscription.sid with
        | none =>
          return some
            s!"setup: the peer recorded no SUB for the returned SID {subscription.sid}"
        | some sub =>
          match bindQueueSub sub subject queue subscription.sid with
          | some detail => return some s!"setup: the original {detail}"
          | none => do
            if subscription.subject != subject then
              return some
                s!"setup: the returned handle's subject was {subscription.subject}, not {subject}"
            -- The pre-loss control: the same handle takes the exact message
            -- the peer addresses to the queue SID it parsed.
            if !(← peer.sendMsg 0 subject subscription.sid before.toUTF8) then
              return some "setup: the peer could not send the pre-loss control MSG"
            match ← nextWithin subscription 4000 with
            | none =>
              return some "setup: the same handle returned no message for the pre-loss control MSG"
            | some message =>
              if subjectText message != subject || payloadText message != before then
                return some
                  s!"setup: the same handle returned {subjectText message}/{payloadText message} for the pre-loss control, not {subject}/{before}"
              else do
                if (← peer.accepted) != 1 then
                  return some
                    s!"setup: the peer accepted {← peer.accepted} connections before the loss, not 1"
                else
                  let cursor := (← fake.arms.get).length
                  let pendingNext ← IO.asTask subscription.next
                  peer.closeConnection 0
                  match ← fake.raceWithArm cursor pendingNext with
                  | .taskResult (.ok none) =>
                    return some
                      s!"{scenarioName}: the pending queue Subscription.next returned none before the retry arm, not {subject}/{after}"
                  | .taskResult (.ok (some message)) =>
                    return some
                      s!"{scenarioName}: the pending queue Subscription.next returned {subjectText message}/{payloadText message} before the retry arm"
                  | .taskResult (.error failure) =>
                    return some s!"setup: the pending queue Subscription.next task failed: {failure}"
                  | .arm target => do
                    if ← IO.hasFinished pendingNext then
                      return some
                        "the pending queue Subscription.next settled instead of staying pending across the retry arm"
                    fake.advanceTo target
                    if !(← peer.waitAccepted 2 4000) then
                      return some "no replacement connection was accepted after the retry arm"
                    if !(← peer.waitCommand (fun command =>
                        command.connection == 1 && command.kind == .sub &&
                          command.sid == some subscription.sid) 4000) then
                      return some
                        s!"the replacement connection carried no replayed SUB for the handle's SID {subscription.sid}"
                    match findSub (← peer.commands) 1 subscription.sid with
                    | none =>
                      return some
                        s!"the replacement connection recorded no SUB for the handle's SID {subscription.sid}"
                    | some replayed =>
                      match bindQueueSub replayed subject queue subscription.sid with
                      | some detail => return some s!"the replayed {detail}"
                      | none => do
                        -- Only after the parsed replay does the peer address
                        -- its exact recovery message to the same queue SID.
                        if !(← peer.sendMsg 1 subject subscription.sid after.toUTF8) then
                          return some "setup: the peer could not send the recovery MSG"
                        match ← awaitWithin pendingNext 4000 with
                        | none =>
                          return some
                            "the pending queue Subscription.next did not return after the exact MSG (watchdog)"
                        | some (.error failure) =>
                          return some s!"setup: the pending queue Subscription.next task failed: {failure}"
                        | some (.ok none) =>
                          return some
                            s!"{scenarioName}: the pending queue Subscription.next returned none after the retry arm and MSG, not {subject}/{after}"
                        | some (.ok (some message)) =>
                          if subjectText message != subject || payloadText message != after then
                            return some
                              s!"the pending queue handle yielded {subjectText message}/{payloadText message}, not {subject}/{after}"
                          else do
                            let finalAccepted ← peer.accepted
                            if finalAccepted != 2 then
                              return some
                                s!"the peer accepted {finalAccepted} connections in total, not exactly 2"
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
  | ["TCP10g"] => do
    let ok ← run scenarioName scenarioQueueReconnect
    (← IO.getStdout).flush
    IO.Process.exit (if ok then (0 : UInt8) else 1)
  | _ => do
    IO.eprintln s!"unknown argument {repr args}; expected exactly TCP10g"
    IO.Process.exit 2
