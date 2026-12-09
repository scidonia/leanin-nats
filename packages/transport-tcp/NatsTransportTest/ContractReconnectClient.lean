/-
  TCP10 — the original client and subscription survive a recoverable loss.

  Each scenario drives only the public `Nats.Transport.TCP` client and
  subscription API against the scripted loopback peer.  A replacement
  connection is scripted by the peer; the fake clock releases the client's own
  retry waits, so nothing in a `Then` depends on elapsed time.
-/
import NatsTransport.Client
import NatsTransportTest.Checks
import NatsTransportTest.ContractReconnectPeer

open Nats.Transport.TCP
open Nats.Transport.TCP.Test
open Nats.Transport.TCP.Test.Contract

private def scenarioA : String :=
  "TCP10a: an original Subscription receives a message after plaintext recovery"

private def scenarioB : String :=
  "TCP10b: an original Subscription receives a message after verified-TLS recovery"

private def scenarioC : String :=
  "TCP10c: offline plain/queue/wildcard interests replay and a removed interest does not"

private def scenarioD : String :=
  "TCP10d: a finite server limit uses the received count and the offline handle stays live"

private def scenarioE : String :=
  "TCP10e: the original Subscription.next task receives the message after a partial-frame loss"

private def scenarioF : String :=
  "TCP10f: a complete message before a malformed tail is delivered before recovery"

private def plainConfig (peer : Peer) : Config :=
  { host := "127.0.0.1", port := peer.port, pingIntervalMs := 0 }

private def tlsConfig (peer : Peer) (caFile : System.FilePath) : Config :=
  { host := "127.0.0.1", port := peer.port, pingIntervalMs := 0
    tls := some { caFile := some caFile } }

private def withClient (config : Config) (fake : FakeClock)
    (action : Client → Peer → IO (Option String)) (peer : Peer) : IO (Option String) := do
  match ← startWithClock config fake with
  | .error error => return some s!"the client could not start: {error} ({repr error})"
  | .ok client => do
    try
      action client peer
    finally
      let _ ← client.close

private def runClock (fake : FakeClock) : IO (IO.Ref Bool) := do
  let stop ← IO.mkRef false
  let _ ← IO.asTask (fake.pumpUntilStopped stop)
  pure stop

private partial def waitReconnected (client : Client) (milliseconds : Nat) :
    IO Bool := do
  let deadline ← IO.monoMsNow
  let rec go : IO Bool := do
    match ← client.nextReconnectEvent? with
    | some event =>
      match event.status with
      | .reconnected => return true
      | _ => go
    | none =>
      if (← IO.monoMsNow) ≥ deadline + milliseconds then return false
      else Contract.sleepMillis 5; go
  go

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
      let detail ← withClient (tlsConfig peer ca) fake (fun client peer => do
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
                let _ ← client.close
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

/-- TCP10a: the original `next` task is selected against the next retry arm and
returns the exact message the replacement connection addresses to the original
SID. -/
private def scenarioOriginalNext : IO (Option String) := do
  let name := scenarioA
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

/-- TCP10c: interests created during the outage replay; the removed one does
not.  The loss is the peer's close of connection 0; the public typed wait task
is raced against the client's own retry-arm event, so neither a Client FIN nor
elapsed time is a barrier. -/
private def scenarioInterests : IO (Option String) := do
  let peer ← Peer.start (greetings := [infoLine "nonce-1", infoLine "nonce-2"])
  try
    let fake ← FakeClock.new
    let detail ← withClient (plainConfig peer) fake (fun client peer => do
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
                  s!"{scenarioC}: the offline plain subscribe failed after the loss: {error} ({repr error})"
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
                let _ ← client.close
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

/-- TCP10d: the finite server-delivery limit survives the loss as the same
queue SID with the remaining count, the still-live handle accepts an offline
update, the accepted prefix drains before mailbox end, and a retired handle is
reclaimed.  The retry wait is released only after the offline observation, so a
replacement connection cannot satisfy it. -/
private def scenarioAutoUnsubscribe : IO (Option String) := do
  let name := scenarioD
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
    match ← startWithClock (plainConfig peer) fake with
    | .error error => return some s!"the client could not start: {error}"
    | .ok client => do
      let detail ← (do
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
                      let _ ← client.close
                      match ← awaitWithin closedTask 4000 with
                      | some (.ok none) => return none
                      | some (.ok (some cause)) =>
                        return some s!"the typed wait reported {cause} after an explicit clean close"
                      | some (.error failure) =>
                        return some s!"setup: the typed wait task failed: {failure}"
                      | none =>
                        return some "setup: the typed wait did not settle after the explicit clean close")
      let _ ← client.close
      peer.shutdown
      return detail
  finally
    pure ()

/-- TCP10e: the original `next` task started before a partial-frame loss
receives the replacement connection's exact message through the same handle. -/
private def scenarioPartialFrameNext : IO (Option String) := do
  let name := scenarioE
  let peer ← Peer.start false (greetings := [infoLine "nonce-1", infoLine "nonce-2"])
  try
    let fake ← FakeClock.new
    let detail ← withClient (plainConfig peer) fake (fun client peer => do
      let subject := "foo"
      let payload := "fresh"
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
        match findSid (← peer.commands) 0 subject with
        | none => return some "setup: the original SUB carried no sid"
        | some sid => do
          if subscription.sid != sid then
            return some
              s!"setup: the parsed SUB sid {sid} is not the returned handle sid {subscription.sid}"
          let cursor := (← fake.arms.get).length
          let nextTask ← IO.asTask subscription.next
          if !(← peer.sendRaw 0 (("MSG " ++ subject ++ " " ++ sid ++ " 5\r\nhel").toUTF8)) then
            return some "setup: the peer could not write the incomplete MSG prefix"
          peer.closeConnection 0
          match ← fake.raceWithArm cursor nextTask with
          | .taskResult (.ok none) =>
            return some
              s!"{name}: the original Subscription.next task returned none after the partial-frame loss, not {subject}/{payload}"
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
              return some
                "setup: the original Subscription.next task did not return after the exact MSG (watchdog)"
            | some (.error failure) =>
              return some s!"setup: the original Subscription.next task failed: {failure}"
            | some (.ok none) =>
              return some
                s!"{name}: the original Subscription.next task returned none after the retry arm and MSG, not {subject}/{payload}"
            | some (.ok (some message)) =>
              if subjectText message != subject || payloadText message != payload then
                return some
                  s!"the original handle yielded {subjectText message}/{payloadText message}, not {subject}/{payload}"
              return none) peer
    return detail
  finally
    peer.shutdown

/-- TCP10f: one complete MSG followed by malformed bytes in a single read.  The
client's own FIN is the loss-processed barrier; the immediate `tryNext` is the
assertion, before replacement `INFO` is released. -/
private def scenarioMalformedTail : IO (Option String) := do
  let peer ← Peer.start false (greetings := [infoLine "nonce-1", ""])
  try
    let fake ← FakeClock.new
    let stop ← runClock fake
    match ← startWithClock (plainConfig peer) fake with
    | .error error => return some s!"the client could not start: {error}"
    | .ok client => do
      let detail ← (do
        match ← client.subscribe "foo" with
        | .error error => return some s!"subscribe failed: {error}"
        | .ok subscription => do
          if !(← peer.waitCommand (fun command =>
              command.connection == 0 && command.kind == .sub && command.subject == some "foo")) then
            return some "the peer never saw the original SUB"
          let sid := findSid (← peer.commands) 0 "foo"
          match sid with
          | none => return some "the peer never saw the original SUB"
          | some sid => do
            let good := ("MSG foo " ++ sid ++ " 2\r\nok\r\n").toUTF8
            let _ ← peer.sendRaw 0 (good ++ "NOT A COMMAND\r\n".toUTF8)
            if !(← peer.awaitClientFin 0 4000) then
              return some "the peer never observed the client's close after the malformed tail"
            match ← subscription.tryNext with
            | none =>
              return some "the valid prefix was not delivered before the client ended"
            | some msg =>
              if subjectText msg != "foo" || payloadText msg != "ok" then
                return some s!"the prefix was {subjectText msg}/{payloadText msg}, not foo/ok"
              else do
                if !(← peer.waitAccepted 2 4000) then
                  return some "no replacement connection was accepted after the prefix"
                let _ ← peer.send 1 (infoLine "nonce-2").toUTF8
                if ← waitReconnected client 4000 then return none
                else return some "the lifecycle did not report .reconnected after the replacement INFO")
      stop.set true
      let _ ← client.close
      peer.shutdown
      return detail
  finally
    pure ()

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
  let runAll (scenarios : List (IO Bool)) : IO UInt32 := do
    let outcomes ← scenarios.mapM id
    let status := if outcomes.all (fun ok => ok) then 0 else 1
    (← IO.getStdout).flush
    IO.Process.exit status.toUInt8
  match args with
  | [] => runAll [
      run scenarioA scenarioOriginalNext,
      run scenarioB (scenarioTls scenarioB),
      run scenarioC scenarioInterests,
      run scenarioD scenarioAutoUnsubscribe,
      run scenarioE scenarioPartialFrameNext,
      run scenarioF scenarioMalformedTail
    ]
  | ["TCP10a"] => runAll [run scenarioA scenarioOriginalNext]
  | ["TCP10b"] => runAll [run scenarioB (scenarioTls scenarioB)]
  | ["TCP10c"] => runAll [run scenarioC scenarioInterests]
  | ["TCP10d"] => runAll [run scenarioD scenarioAutoUnsubscribe]
  | ["TCP10e"] => runAll [run scenarioE scenarioPartialFrameNext]
  | _ => do
    IO.eprintln s!"unknown argument {repr args}; expected TCP10a, TCP10b, TCP10c, TCP10d, TCP10e or no argument"
    IO.Process.exit 2
