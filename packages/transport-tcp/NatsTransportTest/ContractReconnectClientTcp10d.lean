/-
  TCP10d — a queue Subscription's finite server-delivery limit survives a
  recoverable loss as the same queue SID with the remaining count, the live
  handle accepts an offline update, the accepted prefix drains before mailbox
  end, and a retired handle is reclaimed.

  The scenario drives only the public `Nats.Transport.TCP` client and
  subscription API against the scripted loopback peer.  A replacement
  connection is scripted by the peer; the fake clock releases the client's own
  retry waits, so nothing in a `Then` depends on elapsed time.  The public
  `Client.waitClosedDetailed` task is the loss and clean-close control, never a
  substitute message boundary.

  The driver runs this route alone and accepts only the selector `TCP10d`; a
  missing or different argument is rejected with status 2 before any scenario.
-/
import NatsTransport.Client
import NatsTransportTest.Checks
import NatsTransportTest.ContractReconnectPeer

open Nats.Transport.TCP
open Nats.Transport.TCP.Test
open Nats.Transport.TCP.Test.Contract

private def scenarioName : String :=
  "TCP10d: a finite server limit uses the received count and the offline handle stays live"

private def plainConfig (peer : Peer) : Config :=
  { host := "127.0.0.1", port := peer.port, pingIntervalMs := 0 }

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

private def pongCount (peer : Peer) (connection : Nat) : IO Nat := do
  return ((← peer.commands).filter (fun command =>
    command.connection == connection && command.kind == .pong)).length

private partial def waitPongCount (peer : Peer) (connection : Nat) (count : Nat)
    (milliseconds : Nat) : IO Bool := do
  let deadline ← IO.monoMsNow
  let rec go : IO Bool := do
    if (← pongCount peer connection) ≥ count then return true
    else if (← IO.monoMsNow) ≥ deadline + milliseconds then return false
    else Contract.sleepMillis 5; go
  go

/-- TCP10d: the finite server-delivery limit survives the loss as the same
queue SID with the remaining count, the still-live handle accepts an offline
update, the accepted prefix drains before mailbox end, and a retired handle is
reclaimed.  The retry wait is released only after the offline observation, so a
replacement connection cannot satisfy it. -/
private def scenarioAutoUnsubscribe : IO (Option String) := do
  let name := scenarioName
  -- Observe mailbox end only through the public `next` task.  A watchdog
  -- expiry or task error is a setup failure, never a successful `none`.
  let awaitMailboxEnd (subscription : Subscription) : IO (Option String) := do
    let endTask ← IO.asTask subscription.next
    match ← awaitWithin endTask 5000 with
    | none =>
      return some
        "setup: the public next task did not settle after the accepted prefix drained (watchdog)"
    | some (.error failure) =>
      return some s!"setup: the public next task failed: {failure}"
    | some (.ok (some message)) =>
      return some
        s!"the retired handle yielded {payloadText message} after its accepted prefix"
    | some (.ok none) => return none
  let peer ← Peer.start (greetings := [infoLine "nonce-1", infoLine "nonce-2"])
  try
    let fake ← FakeClock.new
    let closedOnce ← IO.mkRef false
    let detail ← withClient (plainConfig peer) fake closedOnce (fun client peer => do
        match ← client.subscribeWithQueue "work" "workers" with
        | .error error => return some s!"setup: the queue subscribe failed: {error}"
        | .ok subscription => do
          if !(← peer.waitCommand (fun command =>
              command.connection == 0 && command.kind == .sub &&
                command.subject == some "work" && command.queue == some "workers") 4000) then
            return some "setup: the peer never parsed the primary queue SUB"
          match findSid (← peer.commands) 0 "work" (some "workers") with
          | none => return some "setup: the primary queue SUB carried no sid"
          | some sid => do
            if subscription.subject != "work" || subscription.sid != sid then
              return some
                s!"setup: the primary handle was {subscription.subject}/{subscription.sid}, not the parsed work/{sid}"
            let _ ← peer.sendMsg 0 "work" sid "m1".toUTF8
            let _ ← peer.sendMsg 0 "work" sid "m2".toUTF8
            -- A server PING answered after both MSGs is the positive barrier
            -- that the client received them while nothing was dequeued.
            let _ ← peer.sendPing 0
            if !(← waitPongCount peer 0 1 4000) then
              return some "setup: the client never acknowledged the primary messages"
            match ← subscription.autoUnsubscribe 5 with
            | .error error =>
              return some s!"setup: the connected auto-unsubscribe on the live handle was refused: {error}"
            | .ok () => pure ()
            if !(← peer.waitCommand (fun command =>
                command.connection == 0 && command.kind == .unsub &&
                  command.sid == some sid && command.maxMessages == some 5) 4000) then
              return some "setup: the peer did not parse the connected UNSUB with the configured limit"
            let connectedUnsubs := (← peer.commands).filter (fun command =>
              command.connection == 0 && command.kind == .unsub && command.sid == some sid)
            if connectedUnsubs.length != 1 || connectedUnsubs.any (fun command =>
                command.maxMessages != some 5) then
              return some
                s!"setup: the connected limit did not serialize exactly one UNSUB sid 5; parsed {repr (connectedUnsubs.map (fun c => (c.sid, c.maxMessages)))}"
            -- Second SID: its two deliveries arrive before its absolute limit
            -- is set, so the already-met count retires it with a plain UNSUB.
            match ← client.subscribeWithQueue "second" "workers" with
            | .error error => return some s!"setup: the second queue subscribe failed: {error}"
            | .ok second => do
              if !(← peer.waitCommand (fun command =>
                  command.connection == 0 && command.kind == .sub &&
                    command.subject == some "second" && command.queue == some "workers") 4000) then
                return some "setup: the peer never parsed the second queue SUB"
              match findSid (← peer.commands) 0 "second" (some "workers") with
              | none => return some "setup: the second queue SUB carried no sid"
              | some secondSid => do
                if second.subject != "second" || second.sid != secondSid then
                  return some
                    s!"setup: the second handle was {second.subject}/{second.sid}, not the parsed second/{secondSid}"
                let _ ← peer.sendMsg 0 "second" secondSid "s1".toUTF8
                let _ ← peer.sendMsg 0 "second" secondSid "s2".toUTF8
                let _ ← peer.sendPing 0
                if !(← waitPongCount peer 0 2 4000) then
                  return some "setup: the client never acknowledged the second SID's messages"
                match ← second.autoUnsubscribe 2 with
                | .error error => return some s!"setup: the already-met second limit was refused: {error}"
                | .ok () => pure ()
                if !(← peer.waitCommand (fun command =>
                    command.connection == 0 && command.kind == .unsub &&
                      command.sid == some secondSid && command.maxMessages == none) 4000) then
                  return some "the already-met second limit did not serialize a plain UNSUB"
                for expected in ["s1", "s2"] do
                  match ← nextWithin second 5000 with
                  | none =>
                    return some
                      s!"setup: the met second limit did not deliver {expected} within the positive wait"
                  | some message =>
                    if payloadText message != expected then
                      return some s!"setup: the second SID yielded {payloadText message}, not {expected}"
                match ← awaitMailboxEnd second with
                | some detail => return some detail
                | none => pure ()
                -- Zero-limit SID: one live control delivery, then a plain
                -- UNSUB and a mailbox that ends after its accepted prefix.
                match ← client.subscribeWithQueue "zero" "workers" with
                | .error error => return some s!"setup: the zero-limit queue subscribe failed: {error}"
                | .ok zero => do
                  if !(← peer.waitCommand (fun command =>
                      command.connection == 0 && command.kind == .sub &&
                        command.subject == some "zero" && command.queue == some "workers") 4000) then
                    return some "setup: the peer never parsed the zero-limit queue SUB"
                  match findSid (← peer.commands) 0 "zero" (some "workers") with
                  | none => return some "setup: the zero-limit queue SUB carried no sid"
                  | some zeroSid => do
                    if zero.subject != "zero" || zero.sid != zeroSid then
                      return some
                        s!"setup: the zero handle was {zero.subject}/{zero.sid}, not the parsed zero/{zeroSid}"
                    let _ ← peer.sendMsg 0 "zero" zeroSid "z1".toUTF8
                    let _ ← peer.sendPing 0
                    if !(← waitPongCount peer 0 3 4000) then
                      return some "setup: the client never acknowledged the zero-limit control message"
                    match ← nextWithin zero 4000 with
                    | none =>
                      return some "setup: the live zero-limit handle did not deliver its control message"
                    | some message =>
                      if payloadText message != "z1" then
                        return some
                          s!"setup: the zero-limit control handle yielded {payloadText message}, not z1"
                    match ← zero.autoUnsubscribe 0 with
                    | .error error => return some s!"setup: the zero limit was refused: {error}"
                    | .ok () => pure ()
                    if !(← peer.waitCommand (fun command =>
                        command.connection == 0 && command.kind == .unsub &&
                          command.sid == some zeroSid && command.maxMessages == none) 4000) then
                      return some "the zero limit did not serialize a plain UNSUB"
                    match ← awaitMailboxEnd zero with
                    | some detail => return some detail
                    | none => pure ()
                    let acceptedBeforeLoss ← peer.accepted
                    if acceptedBeforeLoss != 1 then
                      return some
                        s!"setup: the peer accepted {acceptedBeforeLoss} connections before the loss, not 1"
                    -- The public terminal wait is the loss observation.  The
                    -- caller's single offline limit update is the asserted
                    -- recovery behavior; no Client FIN, poll or timeout is an
                    -- outcome.
                    let cursor := (← fake.arms.get).length
                    let closedTask ← IO.asTask client.waitClosedDetailed
                    peer.closeConnection 0
                    match ← fake.raceWithArm cursor closedTask with
                    | .taskResult (.error failure) =>
                      return some s!"setup: the typed wait task failed: {failure}"
                    | .taskResult (.ok none) =>
                      return some "setup: the typed wait reported a clean close after the loss"
                    | .taskResult (.ok (some cause)) => do
                      -- A terminal result leaves the offline limit update
                      -- without a recoverable session.
                      match ← subscription.autoUnsubscribe 5 with
                      | .error error =>
                        return some
                          s!"{name}: the offline auto-unsubscribe on the live handle was refused: {error} ({repr error})"
                      | .ok () =>
                        return some
                          s!"setup: the terminal result ({cause}) won yet the offline auto-unsubscribe was accepted"
                    | .arm target => do
                      if ← IO.hasFinished closedTask then
                        return some "setup: the typed wait settled before the offline limit update"
                      match ← subscription.autoUnsubscribe 5 with
                      | .error error =>
                        return some
                          s!"{name}: the offline auto-unsubscribe on the live handle was refused: {error} ({repr error})"
                      | .ok () => pure ()
                      let oldConnectionUnsubs := (← peer.commands).filter (fun command =>
                        command.connection == 0 && command.kind == .unsub && command.sid == some sid)
                      if oldConnectionUnsubs.length != 1 || oldConnectionUnsubs.any (fun command =>
                          command.maxMessages != some 5) then
                        return some "the offline limit update wrote to the lost connection"
                      let acceptedAfterOffline ← peer.accepted
                      if acceptedAfterOffline != acceptedBeforeLoss then
                        return some
                          s!"the peer accepted {acceptedAfterOffline} connections before the retry target was released, not {acceptedBeforeLoss}"
                      fake.advanceTo target
                      if !(← peer.waitAccepted 2 5000) then
                        return some "no replacement connection was accepted after the retry arm"
                      if !(← peer.waitCommand (fun command =>
                          command.connection == 1 && command.kind == .sub &&
                            command.subject == some "work" && command.queue == some "workers" &&
                            command.sid == some sid) 5000) then
                        return some "the replacement connection did not replay the primary subject/queue/SID"
                      if !(← peer.waitCommand (fun command =>
                          command.connection == 1 && command.kind == .unsub &&
                            command.sid == some sid && command.maxMessages == some 3) 5000) then
                        let seen := (← peer.commands).filter (fun command =>
                          command.connection == 1 && command.kind == .unsub)
                        return some
                          s!"the replay did not carry UNSUB with the remaining three deliveries; parsed {repr (seen.map (fun c => (c.sid, c.maxMessages)))}"
                      let commands ← peer.commands
                      let subCommand := commands.find? (fun command =>
                        command.connection == 1 && command.kind == .sub &&
                          command.subject == some "work" && command.queue == some "workers" &&
                          command.sid == some sid)
                      let unsubCommand := commands.find? (fun command =>
                        command.connection == 1 && command.kind == .unsub &&
                          command.sid == some sid && command.maxMessages == some 3)
                      match subCommand, unsubCommand with
                      | some subCommand, some unsubCommand =>
                        if unsubCommand.index ≤ subCommand.index then
                          return some "the replayed UNSUB did not follow the replayed SUB"
                      | _, _ => return some "setup: the replayed SUB/UNSUB pair was not both parsed"
                      let findSubOn := fun (commands : List Command) (connection : Nat)
                          (subject : String) (sid : String) =>
                        commands.find? (fun command =>
                          command.connection == connection && command.kind == .sub &&
                            command.subject == some subject && command.sid == some sid)
                      if (findSubOn commands 0 "second" secondSid).isNone then
                        return some "setup: the parsed SUB detector did not find the second SID on connection 1"
                      if (findSubOn commands 0 "zero" zeroSid).isNone then
                        return some "setup: the parsed SUB detector did not find the zero SID on connection 1"
                      -- The client answers a peer PING only after the replayed
                      -- subscriptions have been settled and the serial read
                      -- loop has resumed, so this PONG is the replay-completion
                      -- barrier.
                      let _ ← peer.sendPing 1
                      if !(← waitPongCount peer 1 1 4000) then
                        return some "setup: the client never acknowledged the replay-completion PING"
                      let afterReplay ← peer.commands
                      if (findSubOn afterReplay 1 "second" secondSid).isSome then
                        return some "the retired second SID was replayed on the replacement connection"
                      if (findSubOn afterReplay 1 "zero" zeroSid).isSome then
                        return some "the retired zero SID was replayed on the replacement connection"
                      let _ ← peer.sendMsg 1 "work" sid "m3".toUTF8
                      let _ ← peer.sendMsg 1 "work" sid "m4".toUTF8
                      let _ ← peer.sendMsg 1 "work" sid "m5".toUTF8
                      for expected in ["m1", "m2", "m3", "m4", "m5"] do
                        match ← nextWithin subscription 5000 with
                        | none =>
                          return some
                            s!"setup: the retired handle did not deliver {expected} within the positive wait"
                        | some message =>
                          if payloadText message != expected then
                            return some
                              s!"the retired handle yielded {payloadText message}, not {expected} in FIFO order"
                      match ← awaitMailboxEnd subscription with
                      | some detail => return some detail
                      | none => pure ()
                      let primaryUnsubCount := fun (commands : List Command) =>
                        (commands.filter (fun command =>
                          command.kind == .unsub && command.sid == some sid)).length
                      let before ← peer.commands
                      match ← subscription.autoUnsubscribe 5 with
                      | .error .badSubscription =>
                        if ClientError.message .badSubscription != "nats: invalid subscription" then
                          return some "badSubscription did not render the exact public message"
                      | .error error =>
                        return some s!"the reclaimed handle reported {error}, not badSubscription"
                      | .ok () => return some "the reclaimed handle accepted another auto-unsubscribe"
                      let after ← peer.commands
                      if primaryUnsubCount after != primaryUnsubCount before then
                        return some "a call on the retired handle added an UNSUB"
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
  | ["TCP10d"] => do
    let ok ← run scenarioName scenarioAutoUnsubscribe
    (← IO.getStdout).flush
    IO.Process.exit (if ok then (0 : UInt8) else 1)
  | _ => do
    IO.eprintln s!"unknown argument {repr args}; expected exactly TCP10d"
    IO.Process.exit 2
