/-
  TCP13 — buffered publications, the bounded offline writer, and flush waiters.

  All boundaries are public `Client` publishes, `Client.flush` results and the
  parsed command trace of the scripted replacement connection.  The fake clock
  releases the client's own retry waits; no `Then` uses elapsed time.
-/
import NatsTransport.Client
import NatsTransportTest.Checks
import NatsTransportTest.ContractReconnectPeer

open Nats.Transport.TCP
open Nats.Transport.TCP.Test
open Nats.Transport.TCP.Test.Contract

private def scenarioA : String :=
  "TCP13a: an offline interest and PUB replay on one replacement connection"

private def scenarioB : String :=
  "TCP13b: retryOnFailedConnect admits one PUB while the initial retry is pending"

private def scenarioD : String :=
  "TCP13d: the default 8 MiB threshold admits eight 1 MiB PUBs then refuses the next"

private def scenarioF : String :=
  "TCP13f: an in-flight flush fails with flushConnectionClosed and is not re-armed"

private def scenarioI : String :=
  "TCP13i: an active publish write failure returns its typed transport cause and is not replayed"

private def startOn (peer : Peer) (fake : FakeClock) (config : Config := {}) :
    IO (Except ClientError Client) :=
  startWithClock { config with host := "127.0.0.1", port := peer.port } fake

private def pump (fake : FakeClock) : IO (IO.Ref Bool) := do
  let stop ← IO.mkRef false
  let _ ← IO.asTask (fake.pumpUntilStopped stop)
  pure stop

/-- The wire frame one public `publish` produces for the target command. -/
private def targetFrame (subject : String) (payload : ByteArray) : ByteArray :=
  Nats.Wire.encode (.pub subject none payload)

/-- The parsed PUB records carrying exactly this target subject and payload,
with no reply subject. -/
private def targetPubs (commands : List Command) (subject : String)
    (payload : ByteArray) : List Command :=
  commands.filter (fun command =>
    command.kind == .pub && command.subject == some subject &&
      command.reply == none && command.payload == some payload)

/-- Wait, without advancing the fake clock, until an arm at `target` has been
recorded after `cursor`. -/
private def waitRecordedArm (fake : FakeClock) (cursor : Nat) (target : Nat)
    (watchdogMs : Nat := 4000) : IO Bool := do
  let deadline ← IO.monoMsNow
  pollUntil (deadline + watchdogMs)
    (do return ((← fake.arms.get).drop cursor).contains target)

/-- TCP13a: one offline `publishWithReply`, together with the limited queue
interest it depends on, is delivered on the replacement connection: the replay
`SUB` and limited `UNSUB` bound to the retained handle and exactly one `PUB`
bound to the caller's inputs.  The retained public terminal wait is selected
against the client's next retry arm; the fake clock is not advanced until the
offline publish has been accepted. -/
private def scenarioReplayAndPublish : IO (Option String) := do
  let peer ← Peer.start false
  let created ← IO.mkRef (none : Option Client)
  let closeAttempted ← IO.mkRef false
  try
    let fake ← FakeClock.new
    match ← startOn peer fake
        { pingIntervalMs := 0, reconnectWaitMs := 1000, reconnectJitterMs := 0 } with
    | .error error => return some s!"start failed: {error}"
    | .ok client => do
      created.set (some client)
      let detail ← (do
        match ← client.subscribeWithQueue "foo" "workers" with
        | .error error => return some s!"subscribe failed: {error}"
        | .ok subscription => do
          if !(← peer.waitCommand (fun command =>
              command.connection == 0 && command.kind == .sub &&
                command.subject == some "foo" && command.queue == some "workers" &&
                command.sid == some subscription.sid) 4000) then
            return some "setup: the peer never parsed the initial queue SUB bound to foo/workers and the handle's sid"
          if subscription.subject != "foo" then
            return some s!"setup: the handle subject was {subscription.subject}, not foo"
          match ← subscription.autoUnsubscribe 5 with
          | .error error =>
            return some s!"setup: the connected auto-unsubscribe on the live handle was refused: {error} ({repr error})"
          | .ok () => pure ()
          if !(← peer.waitCommand (fun command =>
              command.connection == 0 && command.kind == .unsub &&
                command.sid == some subscription.sid && command.maxMessages == some 5) 4000) then
            return some "setup: the peer never parsed the connected UNSUB with the handle's sid and limit 5"
          let closedTask ← IO.asTask client.waitClosedDetailed
          let cursor := (← fake.arms.get).length
          peer.closeConnection 0
          let armWon ← match ← fake.raceWithArm cursor closedTask with
            | .arm target => pure (some target)
            | .taskResult _ => pure none
          if armWon.isSome then
            if ← IO.hasFinished closedTask then
              return some "setup: the retained waitClosedDetailed task settled although the retry arm won"
          match ← client.publishWithReply "during" "during.reply" "payload".toUTF8 with
          | .error error =>
            return some s!"TCP13a: the offline publish during reconnect returned {error} ({repr error}), not .ok ()"
          | .ok () => pure ()
          match armWon with
          | none =>
            return some "setup: the offline publish succeeded without an observed retry arm"
          | some target => do
            if ← IO.hasFinished closedTask then
              return some "setup: the retained waitClosedDetailed task settled although the retry arm won and the offline publish was accepted"
            fake.advanceTo target
            if !(← peer.waitAccepted 2 5000) then
              return some "no replacement connection was accepted after the retry arm"
            if !(← peer.waitCommand (fun command =>
                command.connection == 1 && command.kind == .sub &&
                  command.subject == some "foo" && command.queue == some "workers" &&
                  command.sid == some subscription.sid) 5000) then
              return some "connection 1 did not replay the same SUB foo workers sid"
            if !(← peer.waitCommand (fun command =>
                command.connection == 1 && command.kind == .unsub &&
                  command.sid == some subscription.sid && command.maxMessages == some 5) 5000) then
              return some "connection 1 did not replay the same UNSUB sid 5"
            if !(← peer.waitCommand (fun command =>
                command.connection == 1 && command.kind == .pub &&
                  command.subject == some "during" && command.reply == some "during.reply" &&
                  command.payload == some "payload".toUTF8) 5000) then
              return some "connection 1 did not drain the buffered PUB bound to the caller's reply and payload"
            let commands ← peer.commandsOn 1
            let subCommand := commands.find? (fun command =>
              command.kind == .sub && command.subject == some "foo" &&
                command.queue == some "workers" && command.sid == some subscription.sid)
            let unsubCommand := commands.find? (fun command =>
              command.kind == .unsub && command.sid == some subscription.sid &&
                command.maxMessages == some 5)
            let matchingPubs := commands.filter (fun command =>
              command.kind == .pub && command.subject == some "during" &&
                command.reply == some "during.reply" &&
                command.payload == some "payload".toUTF8)
            match subCommand, unsubCommand, matchingPubs with
            | some _, some _, [_] =>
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
            | some _, some _, _ =>
              return some s!"TCP13a: connection 1 carried {matchingPubs.length} PUBs bound to subject during, reply during.reply and the payload, not exactly one"
            | none, _, _ =>
              return some "TCP13a: connection 1 did not replay the SUB bound to the handle's subject, queue and sid"
            | _, none, _ =>
              return some "TCP13a: connection 1 did not replay the limited UNSUB bound to the handle's sid and limit 5")
      return detail
  finally
    match ← created.get with
    | some client =>
      if !(← closeAttempted.get) then
        let _ ← client.close
    | none => pure ()
    peer.shutdown

/-- TCP13b: one public retry-enabled start, raced against the initial readiness
arm on the fake clock.  After the initial `100` ms arm releases, the returned
client publishes once while the exact first retry arm at `1100` ms is still
gated; the public flush after that release acknowledges the `PING` that follows
the parsed `PUB` on the replacement connection. -/
private def scenarioInitialRetry : IO (Option String) := do
  let peer ← Peer.start false (greetings := ["", infoLine "tcp13b-recovered"])
  let created ← IO.mkRef (none : Option Client)
  let closeFailure ← IO.mkRef (none : Option String)
  let runScenario : IO (Option String) := do
    let fake ← FakeClock.new 0
    let startTask ← IO.asTask (startOn peer fake
        { pingIntervalMs := 0, retryOnFailedConnect := true, maxReconnect := 1
          reconnectWaitMs := 1000, reconnectJitterMs := 0, connectTimeoutMs := 100 })
    if !(← peer.waitAccepted 1 5000) then
      return some "setup: the peer never accepted the initial connection"
    match ← fake.raceWithArm 0 startTask with
    | .taskResult (.error failure) =>
      return some s!"setup: the public start raised before the initial retry arm: {failure}"
    | .taskResult (.ok (.error error)) =>
      return some s!"setup: the public start settled before the initial retry arm with {error} ({repr error})"
    | .taskResult (.ok (.ok _)) =>
      return some "setup: the public start returned a client before the initial retry arm"
    | .arm target => do
      if target != 100 then
        return some s!"setup: the initial retry arm target was {target}, not 100"
      fake.advanceTo 100
      match ← awaitWithin startTask 4000 with
      | none =>
        return some "the public start did not settle after the initial retry arm was released (watchdog)"
      | some (.error failure) =>
        return some s!"the public start raised after the initial retry arm was released: {failure}"
      | some (.ok (.error error)) =>
        return some s!"TCP13b: the public start returned {error} ({repr error}), not .ok client"
      | some (.ok (.ok client)) => do
        created.set (some client)
        let retryArm ← fake.waitNextArm 1
        if retryArm != 1100 then
          return some s!"setup: the first retry arm after the initial release was {retryArm}, not 1100"
        let now ← fake.now.get
        if now != 100 then
          return some s!"setup: fake time was {now}, not 100, before the offline publish"
        match ← client.publish "early" "one".toUTF8 with
        | .error error =>
          return some s!"TCP13b: the publish during the gated initial retry returned {error} ({repr error}), not .ok ()"
        | .ok () => pure ()
        let acceptedBefore ← peer.accepted
        if acceptedBefore != 1 then
          return some s!"before the retry release the peer had accepted {acceptedBefore} connections, not exactly 1"
        fake.advanceTo 1100
        match ← client.flush 5000 with
        | .error error =>
          return some s!"TCP13b: the public flush after the retry release returned {error} ({repr error}), not .ok ()"
        | .ok () => pure ()
        let acceptedAfter ← peer.accepted
        if acceptedAfter != 2 then
          return some s!"after the retry release the peer had accepted {acceptedAfter} connections, not exactly 2"
        let commands ← peer.commandsOn 1
        let pubCommand := commands.find? (fun command =>
          command.kind == .pub && command.subject == some "early" &&
            command.payload == some "one".toUTF8)
        let pingCommand := commands.find? (fun command => command.kind == .ping)
        match pubCommand, pingCommand with
        | some pub, some ping =>
          if pub.index < ping.index then
            return none
          else
            return some s!"the parsed PUB at index {pub.index} did not precede the flush PING at index {ping.index} on connection 1"
        | none, _ =>
          return some "connection 1 carried no parsed PUB bound to the subject \"early\" and payload \"one\""
        | _, none =>
          return some "connection 1 carried no parsed PING for the flush acknowledgement"
  let detail ← try
    runScenario
  finally
    match ← created.get with
    | some client =>
      match ← client.close with
      | .error error => closeFailure.set (some s!"the public close failed: {error}")
      | .ok () => pure ()
    | none => pure ()
    peer.shutdown
  match ← closeFailure.get, detail with
  | some text, some observation => return some (observation ++ "\n" ++ text)
  | some text, none => return some text
  | none, observation => return observation

private def oneByte : ByteArray := ByteArray.mk #[1]

/-- TCP13d: the default 8 MiB reconnect buffer.  The initial connection is
observed positively, then the retained public `waitClosedDetailed` task is
selected against the next retry arm to establish the loss: on the fixed path
the arm wins and the task stays pending, while a terminal waiter result is loss
control only and never short-circuits the first-publish Then.  Eight public
`publish "x"` calls carry 1,048,559-byte payloads whose serialized frames are
exactly 1,048,576 bytes each; after the eight are admitted at 8,388,608 pending
bytes the 12-byte one-byte PUB is refused with the typed buffer-limit message.
The released retry arm and the public flush then show exactly the eight large
PUBs on the replacement connection. -/
private def scenarioDefaultThreshold : IO (Option String) := do
  let peer ← Peer.start false
  let created ← IO.mkRef (none : Option Client)
  let closeFailure ← IO.mkRef (none : Option String)
  let runScenario : IO (Option String) := do
    let fake ← FakeClock.new
    match ← startOn peer fake { pingIntervalMs := 0 } with
    | .error error => return some s!"setup: the client could not start: {error}"
    | .ok client => do
      created.set (some client)
      if !(← peer.waitCommand (fun command =>
          command.connection == 0 && command.kind == .connect) 4000) then
        return some "setup: the peer never parsed the initial CONNECT on connection 0"
      let payload := ByteArray.mk (Array.replicate 1048559 (0 : UInt8))
      let largeFrame := targetFrame "x" payload
      let smallFrame := targetFrame "x" oneByte
      if largeFrame.size != 1048576 then
        return some s!"setup: targetFrame \"x\" payload was {largeFrame.size} serialized bytes, not 1048576"
      if smallFrame.size != 12 then
        return some s!"setup: targetFrame \"x\" oneByte was {smallFrame.size} serialized bytes, not 12"
      if largeFrame.size * 8 != 8388608 then
        return some "setup: eight targetFrame \"x\" payload commands did not total 8388608 bytes"
      let closedTask ← IO.asTask client.waitClosedDetailed
      let cursor := (← fake.arms.get).length
      peer.closeConnection 0
      let loss ← fake.raceWithArm cursor closedTask
      let mut retryArm : Option Nat := none
      match loss with
      | .arm target =>
        retryArm := some target
        if ← IO.hasFinished closedTask then
          return some "TCP13d Then: the retained waitClosedDetailed task settled although the retry arm won"
      | .taskResult _ => pure ()
      let mut admitted := 0
      let mut largeFailure : Option (Nat × ClientError) := none
      for index in [0:8] do
        if largeFailure.isNone then
          match ← client.publish "x" payload with
          | .ok () => admitted := admitted + 1
          | .error error => largeFailure := some (index, error)
      match largeFailure with
      | some (index, error) =>
        return some s!"TCP13d Then: large PUB {index + 1} of 8 returned .error ({repr error}) ({error}), not .ok (); the default 8 MiB threshold must admit all eight 1,048,576-byte commands"
      | none =>
        if admitted != 8 then
          return some s!"TCP13d Then: {admitted} of the eight 1,048,576-byte commands were admitted, not eight"
      match ← client.publish "x" oneByte with
      | .error .reconnectBufferExceeded =>
        if ClientError.message .reconnectBufferExceeded !=
            "nats: outbound buffer limit exceeded" then
          return some "TCP13d Then: reconnectBufferExceeded did not render the exact public message \"nats: outbound buffer limit exceeded\""
      | .error error =>
        return some s!"TCP13d Then: the 12-byte command after 8,388,608 pending bytes returned .error ({repr error}) ({error}), not .reconnectBufferExceeded"
      | .ok () =>
        return some "TCP13d Then: the 12-byte command after 8,388,608 pending bytes was accepted, not refused"
      match retryArm with
      | none =>
        return some "TCP13d Then: the loss left no retry arm to release, so the replacement-drain outcome was not reached"
      | some target => do
        if ← IO.hasFinished closedTask then
          return some "TCP13d Then: the retained waitClosedDetailed task settled while the eight large PUBs and the 12-byte refusal were tested on the arm-winning route"
        fake.advanceTo target
        if !(← peer.waitAccepted 2 5000) then
          return some "TCP13d Then: no replacement connection was accepted after the recorded retry arm was released"
        if !(← peer.waitCommand (fun command =>
            command.connection == 1 && command.kind == .connect) 5000) then
          return some "TCP13d Then: the replacement connection did not complete its CONNECT before the flush"
        match ← client.flush 5000 with
        | .error error =>
          return some s!"TCP13d Then: the public flush after the retry release returned {error} ({repr error}), not .ok ()"
        | .ok () => pure ()
        if !(← peer.waitCommand (fun command =>
            command.connection == 1 && command.kind == .pub &&
              command.subject == some "x" && command.reply == none &&
              command.payload == some payload) 5000) then
          return some "TCP13d Then: connection 1 did not carry the buffered PUB bound to subject x, no reply and the 1,048,559-byte payload"
        let matching := (← peer.commandsOn 1).filter (fun command =>
          command.kind == .pub && command.subject == some "x" &&
            command.reply == none && command.payload == some payload)
        if matching.length != 8 then
          return some s!"TCP13d Then: connection 1 carried {matching.length} large PUBs bound to subject x and the 1,048,559-byte payload, not exactly eight"
        return none
  let detail ← try
    runScenario
  finally
    match ← created.get with
    | some client =>
      (try
        match ← client.close with
        | .error error => closeFailure.set (some s!"the public close failed: {error}")
        | .ok () => pure ()
       catch failure =>
         closeFailure.set (some s!"the public close raised {failure}"))
    | none => pure ()
    peer.shutdown
  match ← closeFailure.get, detail with
  | some text, some observation => return some (observation ++ "\n" ++ text)
  | some text, none => return some text
  | none, observation => return observation

/-- TCP13f: the flush a lost connection held settles with the typed
`flushConnectionClosed`, while a distinct flush asked for on the same Client
before the retry arm is released waits for the replacement connection's `PONG`
and then succeeds.  The peer answers no `PING` on its own, so every barrier here
is the one its connection sent. -/
private def scenarioFlush : IO (Option String) := do
  let peer ← Peer.start false
  let created ← IO.mkRef (none : Option Client)
  let closeFailure ← IO.mkRef (none : Option String)
  let flushTimeoutMs := 30000
  let secondFlushTimeoutMs := 5000
  let retryDelayMs := 1000
  let runScenario : IO (Option String) := do
    let fake ← FakeClock.new
    match ← startOn peer fake
        { pingIntervalMs := 0, reconnectWaitMs := retryDelayMs,
          reconnectJitterMs := 0 } with
    | .error error => return some s!"start failed: {error}"
    | .ok client => do
      created.set (some client)
      peer.setAutoPong false
      let first ← IO.asTask (client.flush flushTimeoutMs)
      if !(← peer.waitCommand (fun command =>
          command.connection == 0 && command.kind == .ping) 4000) then
        return some "setup: the peer never parsed the in-flight flush PING on connection 0"
      let cursor := (← fake.arms.get).length
      let retryTarget := (← fake.now.get) + retryDelayMs + (← fake.jitterSample.get)
      peer.closeConnection 0
      match ← awaitWithin first 5000 with
      | none => return some "the in-flight flush did not settle within the watchdog"
      | some (.error failure) => return some s!"the in-flight flush task raised {failure}"
      | some (.ok (.ok ())) =>
        return some "TCP13f Then: the in-flight flush returned .ok (), not .error .flushConnectionClosed"
      | some (.ok (.error error)) => do
        if error != .flushConnectionClosed then
          return some s!"TCP13f Then: the in-flight flush returned {repr error} ({error}), not .error .flushConnectionClosed"
        if ClientError.message .flushConnectionClosed != "nats: connection closed" then
          return some "flushConnectionClosed did not render the exact public message"
        -- The loss armed the retry the replacement waits on; it is still gated.
        if !(← fake.waitTarget retryTarget 4000) then
          return some s!"setup: the loss armed no retry wait at {retryTarget}"
        -- A distinct flush on the same Client, asked for while no replacement
        -- connection exists yet.
        let second ← IO.asTask (client.flush secondFlushTimeoutMs)
        let acceptedBefore ← peer.accepted
        if acceptedBefore != 1 then
          return some s!"setup: before the retry release the peer had accepted {acceptedBefore} connections, not exactly 1"
        -- The retry arm, not an early result, must settle this race.  Its
        -- recorded position ignores any arm the lost connection had already
        -- armed after `cursor`.
        let arms ← fake.arms.get
        let retryCursor ← match arms.findIdx? (fun target => target == retryTarget) with
          | some index => pure index
          | none => return some s!"setup: the loss recorded no retry arm at {retryTarget}"
        if retryCursor < cursor then
          return some "setup: the retry arm was recorded before the pre-loss cursor"
        match ← fake.raceWithArm retryCursor second with
        | .taskResult result =>
          let observed :=
            match result with
            | .ok (.ok ()) => ".ok ()"
            | .ok (.error error) => s!".error ({repr error})"
            | .error failure => s!"the task raised {failure}"
          return some s!"TCP13f Then: the second flush settled with {observed} before the reconnect retry arm was released"
        | .arm target => do
          if target != retryTarget then
            return some s!"setup: the armed selector returned {target}, not the retry arm at {retryTarget}"
          fake.advanceTo target
          if !(← peer.waitAccepted 2 5000) then
            return some "no replacement connection was accepted after the retry arm was released"
          if !(← peer.waitCommand (fun command =>
              command.connection == 1 && command.kind == .ping) 5000) then
            return some "connection 1 carried no parsed PING for the flush asked for while reconnecting"
          let pings := (← peer.commandsOn 1).filter (fun command => command.kind == .ping)
          if pings.length != 1 then
            return some s!"connection 1 carried {pings.length} PINGs, not exactly one for the second flush"
          if !(← peer.sendPong 1) then
            return some "setup: the peer could not send its PONG on connection 1"
          match ← awaitWithin second 8000 with
          | none => return some "the second flush did not settle after the replacement PONG (watchdog)"
          | some (.error failure) => return some s!"the second flush task raised {failure}"
          | some (.ok (.error error)) =>
            return some s!"TCP13f Then: the second flush returned {error} ({repr error}), not .ok ()"
          | some (.ok (.ok ())) => return none
  let detail ← try
    runScenario
  finally
    match ← created.get with
    | some client =>
      (try
        match ← client.close with
        | .error error => closeFailure.set (some s!"the public close failed: {error}")
        | .ok () => pure ()
       catch failure =>
         closeFailure.set (some s!"the public close raised {failure}"))
    | none => pure ()
    peer.shutdown
  match ← closeFailure.get, detail with
  | some text, some observation => return some (observation ++ "\n" ++ text)
  | some text, none => return some text
  | none, observation => return observation

/-- TCP13i: the active publish whose carrier write fails after a strict prefix
is reported with the typed transport cause, and the ambiguous command is never
replayed on the replacement connection. -/
private def scenarioActivePublishWriteFailure : IO (Option String) := do
  let peer ← Peer.start false
  let created ← IO.mkRef (none : Option Client)
  let closeFailure ← IO.mkRef (none : Option String)
  let subject := "tcp13i.target"
  let payload := "tcp13i-payload".toUTF8
  let frame := targetFrame subject payload
  let injected : IO.Error := IO.userError "injected active publish write failure"
  let expected : ClientError :=
    .transport s!"writing to the server failed: {injected}"
  let armed ← IO.mkRef false
  let write : Client.Testing.WriterAdapter := fun real channel bytes => do
    if (← armed.get) && bytes == frame then
      armed.set false
      let _ ← real channel (bytes.extract 0 (bytes.size - 1))
      throw injected
    else
      real channel bytes
  let runScenario : IO (Option String) := do
    let fake ← FakeClock.new
    match ← Client.Testing.startWithWriterAdapter
        { host := "127.0.0.1", port := peer.port, pingIntervalMs := 0
          reconnectWaitMs := 1000, reconnectJitterMs := 0 } fake.clock write with
    | .error error => return some s!"start failed: {error}"
    | .ok client => do
      created.set (some client)
      let detail ← (do
        -- The affirmative control: the same detector matches its target PUB
        -- on connection 0 before the writer is armed.
        match ← client.publish subject payload with
        | .error error =>
          return some s!"setup: the affirmative control publish returned {error} ({repr error}), not .ok ()"
        | .ok () => pure ()
        if !(← peer.waitCommand (fun command =>
            command.connection == 0 && command.kind == .pub &&
              command.subject == some subject && command.reply == none &&
              command.payload == some payload) 4000) then
          return some "setup: the peer never parsed the affirmative control PUB bound to the target subject and payload on connection 0"
        let controlHits := targetPubs (← peer.commandsOn 0) subject payload
        match controlHits with
        | [control] =>
          let cursor := (← fake.arms.get).length
          armed.set true
          let outcome ← client.publish subject payload
          if !(← waitRecordedArm fake cursor 1000) then
            return some "setup: the injected write failure recorded no retry arm at 1000"
          fake.advanceTo 1000
          if !(← peer.waitAccepted 2 5000) then
            return some "setup: no replacement connection was accepted after the retry arm was released"
          let acceptedAfter ← peer.accepted
          if acceptedAfter != 2 then
            return some s!"setup: the peer accepted {acceptedAfter} connections, not exactly 2"
          let flushTask ← IO.asTask (client.flush 5000)
          match ← awaitWithin flushTask 8000 with
          | none =>
            return some "setup: the public flush after recovery did not settle (watchdog)"
          | some (.error failure) =>
            return some s!"setup: the public flush after recovery raised {failure}"
          | some (.ok (.error error)) =>
            return some s!"setup: the public flush after recovery returned {error} ({repr error}), not .ok ()"
          | some (.ok (.ok ())) => pure ()
          let total := targetPubs (← peer.commands) subject payload
          let observed :=
            match outcome with
            | .ok () => ".ok ()"
            | .error error => s!".error ({repr error})"
          let expectedText := s!".error ({repr expected})"
          let resultHolds :=
            match outcome with
            | .ok () => false
            | .error error => error == expected
          let countHolds :=
            match total with
            | [only] =>
              only.connection == control.connection && only.index == control.index
            | _ => false
          let publicProblem : List String :=
            if resultHolds then []
            else [s!"TCP13i Then: the public publish returned {observed}, not {expectedText}"]
          let countProblem : List String :=
            if countHolds then []
            else [s!"TCP13i Then: the parsed target PUBs across connections 0 and 1 were {total.length}, expected exactly one (the control on connection 0 at index {control.index})"]
          let problems := publicProblem ++ countProblem
          if problems.isEmpty then
            return none
          else
            return some (String.intercalate "\n" problems)
        | _ =>
          return some s!"setup: the affirmative control matched {controlHits.length} target PUBs on connection 0, not exactly one")
      return detail
  let detail ← try
    runScenario
  finally
    match ← created.get with
    | some client =>
      (try
        match ← client.close with
        | .error error => closeFailure.set (some s!"the public close failed: {error}")
        | .ok () => pure ()
       catch failure =>
         closeFailure.set (some s!"the public close raised {failure}"))
    | none => pure ()
    peer.shutdown
  match ← closeFailure.get, detail with
  | some text, some observation => return some (observation ++ "\n" ++ text)
  | some text, none => return some text
  | none, observation => return observation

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

/-- The driver's entry point: no argument runs the aggregate; `TCP13a` runs only
the interest-replay-and-buffered-PUB scenario, `TCP13b` runs only the
initial-retry publish-and-flush scenario, `TCP13d` runs only the default
reconnect-buffer scenario, `TCP13f` runs only the in-flight-flush and
gated-second-flush scenario, and `TCP13i` runs only the active-publish
write-failure scenario. -/
def main (args : List String) : IO UInt32 := do
  match args with
  | [] => do
    let outcomes ← [
      run scenarioA scenarioReplayAndPublish,
      run scenarioB scenarioInitialRetry,
      run scenarioD scenarioDefaultThreshold,
      run scenarioF scenarioFlush,
      run scenarioI scenarioActivePublishWriteFailure
    ].mapM id
    let status := if outcomes.all (fun ok => ok) then 0 else 1
    (← IO.getStdout).flush
    IO.Process.exit status.toUInt8
  | ["TCP13a"] => do
    let ok ← run scenarioA scenarioReplayAndPublish
    (← IO.getStdout).flush
    IO.Process.exit (if ok then 0 else 1)
  | ["TCP13b"] => do
    let ok ← run scenarioB scenarioInitialRetry
    (← IO.getStdout).flush
    IO.Process.exit (if ok then 0 else 1)
  | ["TCP13d"] => do
    let ok ← run scenarioD scenarioDefaultThreshold
    (← IO.getStdout).flush
    IO.Process.exit (if ok then 0 else 1)
  | ["TCP13f"] => do
    let ok ← run scenarioF scenarioFlush
    (← IO.getStdout).flush
    IO.Process.exit (if ok then 0 else 1)
  | ["TCP13i"] => do
    let ok ← run scenarioI scenarioActivePublishWriteFailure
    (← IO.getStdout).flush
    IO.Process.exit (if ok then 0 else 1)
  | selector :: _ => do
    IO.eprintln s!"unknown selector: {selector}"
    IO.eprintln "usage: nats-transport-tcp-contract-reconnect-publish-flush [TCP13a|TCP13b|TCP13d|TCP13f|TCP13i]"
    IO.Process.exit 2
