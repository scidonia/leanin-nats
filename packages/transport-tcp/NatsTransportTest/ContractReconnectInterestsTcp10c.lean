/-
  TCP10c — interests created during an outage replay; a removed one does not.

  The scenario drives only the public `Nats.Transport.TCP` client and
  subscription API against the scripted loopback peer.  The replacement
  connection is scripted by the peer; the fake clock releases the client's own
  retry waits, so nothing in a `Then` depends on elapsed time.

  The driver runs this route alone and accepts only the selector `TCP10c`; a
  missing or different argument is rejected with status 2 before any scenario.
-/
import NatsTransport.Client
import NatsTransportTest.Checks
import NatsTransportTest.ContractReconnectPeer

open Nats.Transport.TCP
open Nats.Transport.TCP.Test
open Nats.Transport.TCP.Test.Contract

private def scenarioName : String :=
  "TCP10c: offline plain/queue/wildcard interests replay and a removed interest does not"

private def plainConfig (peer : Peer) : Config :=
  { host := "127.0.0.1", port := peer.port, pingIntervalMs := 0 }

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

private def withClient (config : Config) (fake : FakeClock)
    (action : IO Unit → Client → Peer → IO (Option String)) (peer : Peer) : IO (Option String) := do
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

/-- TCP10c: interests created during the outage replay; the removed one does
not.  The loss is the peer's close of connection 0; the public typed wait task
is raced against the client's own retry-arm event, so neither a Client FIN nor
elapsed time is a barrier. -/
private def scenarioInterests : IO (Option String) := do
  let peer ← Peer.start (greetings := [infoLine "nonce-1", infoLine "nonce-2"])
  try
    let fake ← FakeClock.new
    let detail ← withClient (plainConfig peer) fake (fun close client peer => do
      let findSub (commands : List Command) (connection : Nat) (sid : String) : Option Command :=
        commands.find? (fun command =>
          command.connection == connection && command.kind == .sub && command.sid == some sid)
      match ← client.subscribe "orig" with
      | .error error => return some s!"setup: the original subscribe failed: {error}"
      | .ok original => do
        if !(← peer.waitCommand (fun command =>
            command.connection == 0 && command.kind == .sub &&
              command.sid == some original.sid) 4000) then
          return some "setup: the peer never parsed the original SUB"
        match findSub (← peer.commands) 0 original.sid with
        | none => return some "setup: the peer recorded no original SUB for the returned SID"
        | some command =>
          if command.subject != some original.subject || command.subject != some "orig" then
            return some
              s!"setup: the original SUB was {command.subject} for the returned subject {original.subject}"
          else do
            let acceptedBeforeLoss ← peer.accepted
            if acceptedBeforeLoss != 1 then
              return some
                s!"setup: the peer accepted {acceptedBeforeLoss} connections before the loss, not 1"
            let closedTask ← IO.asTask client.waitClosedDetailed
            let cursor := (← fake.arms.get).length
            peer.closeConnection 0
            match ← fake.raceWithArm cursor closedTask with
            | .taskResult (.error failure) =>
              return some s!"setup: the typed wait task failed: {failure}"
            | .taskResult (.ok none) =>
              return some "setup: the typed wait reported a clean close after the loss"
            | .taskResult (.ok (some cause)) => do
              -- The terminal result is only the base-loss control; the red is
              -- the first offline operation's own expected-success assertion.
              match ← client.subscribe "plain.new" with
              | .error error =>
                return some
                  s!"{scenarioName}: the offline plain subscribe failed after the loss: {error} ({repr error})"
              | .ok _ =>
                return some
                  "the typed wait resolved terminally before the retry arm and the offline subscribe was accepted"
            | .arm target => do
              if ← IO.hasFinished closedTask then
                return some "the typed wait settled before the offline operations"
              let plainResult ← client.subscribe "plain.new"
              let queueResult ← client.subscribeWithQueue "queue.new" "workers"
              let wildResult ← client.subscribe "wild.*"
              let removedResult ← client.unsubscribe original
              match plainResult, queueResult, wildResult, removedResult with
              | .error error, _, _, _ =>
                return some s!"the offline plain subscribe failed after the loss: {error}"
              | _, .error error, _, _ =>
                return some s!"the offline queue subscribe failed after the loss: {error}"
              | _, _, .error error, _ =>
                return some s!"the offline wildcard subscribe failed after the loss: {error}"
              | _, _, _, .error error =>
                return some s!"the offline unsubscribe failed after the loss: {error}"
              | .ok plainHandle, .ok queueHandle, .ok wildHandle, .ok () => do
                let acceptedAfterOperations ← peer.accepted
                if acceptedAfterOperations != acceptedBeforeLoss then
                  return some
                    s!"the peer accepted {acceptedAfterOperations} connections after the offline operations, not the pre-loss {acceptedBeforeLoss}"
                else if acceptedAfterOperations != 1 then
                  return some
                    s!"the peer accepted {acceptedAfterOperations} connections after the offline operations, not 1"
                fake.advanceTo target
                if !(← peer.waitAccepted 2 4000) then
                  return some "no replacement connection was accepted after the retry arm"
                let expectSub (subject : String) (queue : Option String)
                    (handleSubject handleSid : String) : IO (Option String) := do
                  if !(← peer.waitCommand (fun command =>
                      command.connection == 1 && command.kind == .sub &&
                        command.sid == some handleSid) 4000) then
                    return some s!"the replacement connection carried no SUB with sid {handleSid}"
                  match findSub (← peer.commands) 1 handleSid with
                  | none => return some s!"the replacement connection recorded no SUB with sid {handleSid}"
                  | some command =>
                    if command.sid != some handleSid then
                      return some s!"the replacement SUB sid was {command.sid}, not {handleSid}"
                    else if command.subject != some handleSubject ||
                        command.subject != some subject then
                      return some
                        s!"the replacement SUB for sid {handleSid} was {command.subject}, not {subject}"
                    else if command.queue != queue then
                      return some
                        s!"the replacement SUB for sid {handleSid} had queue {command.queue}, not {queue}"
                    else
                      return none
                match ← expectSub "plain.new" none plainHandle.subject plainHandle.sid with
                | some detail => return some detail
                | none => pure ()
                match ← expectSub "queue.new" (some "workers")
                    queueHandle.subject queueHandle.sid with
                | some detail => return some detail
                | none => pure ()
                match ← expectSub "wild.*" none wildHandle.subject wildHandle.sid with
                | some detail => return some detail
                | none => pure ()
                if (findSub (← peer.commands) 1 original.sid).isSome then
                  return some "the removed original SID was replayed on the replacement connection"
                if ← IO.hasFinished closedTask then
                  return some "the typed wait settled during recovery instead of staying pending"
                close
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
  | ["TCP10c"] => do
    let ok ← run scenarioName scenarioInterests
    (← IO.getStdout).flush
    IO.Process.exit (if ok then (0 : UInt8) else 1)
  | _ => do
    IO.eprintln s!"unknown argument {repr args}; expected exactly TCP10c"
    IO.Process.exit 2
