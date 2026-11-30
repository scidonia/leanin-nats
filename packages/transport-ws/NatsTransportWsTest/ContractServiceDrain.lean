/-
  A caller can drain an accepted service request without admitting later work.
-/
import NatsTransport.WS.Service
import NatsTransportWsTest.Checks
import NatsTransportWsTest.ContractServiceFailurePeer

open Nats.Transport.WS
open Nats.Transport.WS.Test
open Nats.Transport.WS.Test.Contract

private def checkName := "service: drain waits for accepted work and refuses later requests"
private def controlSubject := "transport.contracts.drain.control"
private def slowSubject := "transport.contracts.drain.slow"
private def laterSubject := "transport.contracts.drain.later"
private def controlPayload := "control request".toUTF8
private def slowPayload := "accepted request".toUTF8
private def laterPayload := "request during drain".toUTF8
private def controlAnswer := "the control answer".toUTF8
private def slowAnswer := "the accepted request's answer".toUTF8
private def laterAnswer := "the later request's answer".toUTF8
private def entryDeadlineMs := 3000
private def timeoutMs := 800
private def observationMs := 500
private def drainPendingMs := 1500
private def releaseDeadlineMs := 30000

private partial def pollUntil (deadline : Nat) (ready : IO Bool) : IO Bool := do
  if ← ready then return true
  if (← IO.monoMsNow) ≥ deadline then return false
  sleepMillis 5
  pollUntil deadline ready

private partial def waitRelease (release : IO.Promise Unit) (deadline : Nat) : IO Unit := do
  if ← IO.Promise.isResolved release then return ()
  if (← IO.monoMsNow) ≥ deadline then throw (IO.userError "handler release was not signalled")
  sleepMillis 5
  waitRelease release deadline

private def awaitTask (task : Task α) (milliseconds : Nat) : IO Bool := do
  pollUntil ((← IO.monoMsNow) + milliseconds) (do return ← IO.hasFinished task)

private def startClientAt (peer : ServiceFailurePeer) : IO Client := do
  match ← Nats.Transport.WS.start
      { host := peer.host, port := peer.port, inboxId := "contracts", connectTimeoutMs := 2000 } with
  | .ok client => pure client
  | .error error => throw (IO.userError s!"client did not start: {error}")

private def slowHandler (entered release : IO.Promise Unit) (entries : IO.Ref Nat) : Nats.Service.Handler where
  subject := slowSubject
  contract := { accepts := fun _ => true, relates := fun _ _ _ => True }
  respond := fun _ _ _ => do
    entries.modify (· + 1)
    IO.Promise.resolve () entered
    waitRelease release ((← IO.monoMsNow) + releaseDeadlineMs)
    pure ⟨{ headers := none, bytes := slowAnswer }, trivial⟩

private def laterHandler (entries : IO.Ref Nat) : Nats.Service.Handler where
  subject := laterSubject
  contract := { accepts := fun _ => true, relates := fun _ _ _ => True }
  respond := fun _ _ _ => do
    entries.modify (· + 1)
    pure ⟨{ headers := none, bytes := laterAnswer }, trivial⟩

private def controlHandler : Nats.Service.Handler where
  subject := controlSubject
  contract := { accepts := fun _ => true, relates := fun _ _ _ => True }
  respond := fun _ _ _ => pure ⟨{ headers := none, bytes := controlAnswer }, trivial⟩

private def service (entered release : IO.Promise Unit) (entries : IO.Ref Nat) : Nats.Service.Service where
  handlerFor := fun key =>
    if key = controlSubject then some controlHandler
    else if key = slowSubject then some (slowHandler entered release entries)
    else if key = laterSubject then some (laterHandler entries)
    else none
  handlerFor_is_keyed := by
    intro key handler found
    by_cases hc : key = controlSubject
    · simp [hc] at found; cases found; rw [hc]; rfl
    · by_cases hs : key = slowSubject
      · simp [hc, hs] at found; cases found; rw [hs]; rfl
      · by_cases hl : key = laterSubject
        · simp [hc, hs, hl] at found; cases found; rw [hl]; rfl
        · simp [hc, hs, hl] at found

private def parsedRequest (peer : ServiceFailurePeer) (subject : String) : IO (Option (String × String × ByteArray)) := do
  return (← peer.requests.get).find? (fun row => row.1 == subject)

private def parsedReply (peer : ServiceFailurePeer) (subject : String) (sent : ByteArray) : IO String := do
  match ← parsedRequest peer subject with
  | some (_, reply, payload) =>
    if payload != sent then throw (IO.userError s!"peer parsed {repr payload} on {repr subject}, not the caller's request")
    pure reply
  | none => throw (IO.userError s!"peer parsed no request on {repr subject}")

private def serviceSubscriptionSid (peer : ServiceFailurePeer) : IO String := do
  match (← peer.subscriptions.get).find? (fun entry => entry.subject == slowSubject) with
  | some entry => pure entry.sid
  | none => throw (IO.userError "peer parsed no service subscription for the slow subject")

private def isUnsubscribeFor (line sid : String) : Bool :=
  line == s!"UNSUB {sid}" || line.startsWith s!"UNSUB {sid} "

private def unsubscriptionObserved (peer : ServiceFailurePeer) (sid : String) (lineCount : Nat) :
    IO Bool := do
  return ((← peer.lines.get).drop lineCount).any (fun line => isUnsubscribeFor line sid)

private def hasDrainFlushPing (lines : List String) (sid : String) : Bool :=
  match lines with
  | [] => false
  | line :: rest =>
    if isUnsubscribeFor line sid then rest.contains "PING"
    else hasDrainFlushPing rest sid

private def drainFlushPingObserved (peer : ServiceFailurePeer) (sid : String) (lineCount : Nat) :
    IO Bool := do
  return hasDrainFlushPing ((← peer.lines.get).drop lineCount) sid

private def checkControl (peer : ServiceFailurePeer) (caller : Client) : IO Unit := do
  match ← caller.request controlSubject controlPayload 5000 with
  | .error error => throw (IO.userError s!"control request refused: {error}")
  | .ok (.error error) => throw (IO.userError s!"control request settled as {repr error}")
  | .ok (.ok message) => do
    let reply ← parsedReply peer controlSubject controlPayload
    if (Nats.Wire.viewText? message.subject).getD "" != reply then
      throw (IO.userError "control response subject differed from the peer-parsed reply field")
    if message.payload.toByteArray != controlAnswer then throw (IO.userError "control response payload differed")
    let responses := (← peer.publications.get).filter (fun row => row.1 == reply)
    match responses with
    | [] => throw (IO.userError "peer parsed no control response PUB on the request's parsed reply field")
    | rows =>
      if rows.any (fun row => row.2.2 != controlAnswer) then
        throw (IO.userError "control response PUB carried an unexpected payload")

private def checkSlowAnswer (peer : ServiceFailurePeer) (message : Nats.Msg) : IO Unit := do
  let reply ← parsedReply peer slowSubject slowPayload
  if (Nats.Wire.viewText? message.subject).getD "" != reply then
    throw (IO.userError s!"accepted request answered on {repr (subjectText message)}, not its parsed reply field {repr reply}")
  if message.payload.toByteArray != slowAnswer then throw (IO.userError "accepted request response payload differed")
  let responses := (← peer.publications.get).filter (fun row => row.1 == reply)
  match responses with
  | [] => throw (IO.userError "peer parsed no response PUB on the accepted request's parsed reply field")
  | rows =>
    if rows.any (fun row => row.2.2 != slowAnswer) then
      throw (IO.userError "accepted request response PUB carried an unexpected payload")

private def exercise (peer : ServiceFailurePeer) (serviceClient caller : Client)
    (entries : IO.Ref Nat) (entered release : IO.Promise Unit) : IO Unit := do
  match ← Nats.Transport.WS.Service.start serviceClient (service entered release entries)
      [controlSubject, slowSubject, laterSubject] with
  | .error error => throw (IO.userError s!"responder did not start: {error}")
  | .ok responder => do
    let serviceSid ← serviceSubscriptionSid peer
    checkControl peer caller
    let before ← entries.get
    let slowTask ← IO.asTask (caller.request slowSubject slowPayload 8000)
    if !(← pollUntil ((← IO.monoMsNow) + entryDeadlineMs) (do return ← IO.Promise.isResolved entered)) then
      throw (IO.userError "the accepted handler-entry detector did not fire")
    if !(← pollUntil ((← IO.monoMsNow) + entryDeadlineMs) (do return (← parsedRequest peer slowSubject).isSome)) then
      throw (IO.userError "peer parsed no accepted request")
    if (← entries.get) <= before then throw (IO.userError "accepted handler-entry control did not advance")
    let drainLineCount := (← peer.lines.get).length
    let drainTask ← IO.asTask responder.drain
    if !(← pollUntil ((← IO.monoMsNow) + entryDeadlineMs)
          (do return ← unsubscriptionObserved peer serviceSid drainLineCount)) then
      throw (IO.userError "peer parsed no UNSUB for the responder's service subscription")
    if !(← pollUntil ((← IO.monoMsNow) + entryDeadlineMs)
          (do return ← drainFlushPingObserved peer serviceSid drainLineCount)) then
      throw (IO.userError "peer parsed no drain flush PING after the responder's UNSUB")
    match ← serviceClient.flush 2000 with
    | .ok () => IO.println "OBS  same-client flush crossed the drain PING while the handler latch was closed"
    | .error error => throw (IO.userError s!"same-client flush did not cross the drain PING: {error}")
    if ← IO.Promise.isResolved release then throw (IO.userError "setup: accepted handler latch was released")
    let pendingCheckStart ← IO.monoMsNow
    let returnedWhileHeld ← awaitTask drainTask drainPendingMs
    let pendingCheckEnd ← IO.monoMsNow
    let pendingCheckElapsed := pendingCheckEnd - pendingCheckStart
    if ← IO.Promise.isResolved release then throw (IO.userError "setup: accepted handler latch was released")
    if returnedWhileHeld then
      throw (IO.userError s!"drain returned within {pendingCheckElapsed} ms while the accepted handler task was still active behind its closed release latch")
    IO.println s!"OBS  drain remained unresolved for {pendingCheckElapsed} ms with the handler latch closed"
    let entriesBeforeLater ← entries.get
    let laterTask ← IO.asTask (caller.request laterSubject laterPayload timeoutMs)
    if !(← pollUntil ((← IO.monoMsNow) + entryDeadlineMs)
          (do return (← parsedRequest peer laterSubject).isSome)) then
      throw (IO.userError "peer parsed no request issued while drain was pending")
    let laterReply ← parsedReply peer laterSubject laterPayload
    if !(← awaitTask laterTask (timeoutMs + 500)) then
      throw (IO.userError "the later caller request did not settle within its finite bound")
    let _ ← IO.wait laterTask
    let entriesAfterLater ← entries.get
    if entriesAfterLater != entriesBeforeLater then
      throw (IO.userError s!"request during drain entered a handler: count {entriesBeforeLater} -> {entriesAfterLater}")
    IO.Promise.resolve () release
    if !(← awaitTask drainTask 5000) then throw (IO.userError "drain did not return after the accepted handler was released")
    match ← IO.wait drainTask with
    | .error failure => throw (IO.userError s!"drain task failed: {failure}")
    | .ok (.error error) => throw (IO.userError s!"drain returned error instead of success: {error}")
    | .ok (.ok ()) => pure ()
    if !(← awaitTask slowTask 5000) then throw (IO.userError "accepted request did not settle after release")
    match ← IO.wait slowTask with
    | .error failure => throw (IO.userError s!"accepted request task failed: {failure}")
    | .ok (.error error) => throw (IO.userError s!"accepted request was refused: {error}")
    | .ok (.ok (.error error)) => throw (IO.userError s!"accepted request settled as {repr error}, not an answer")
    | .ok (.ok (.ok message)) => checkSlowAnswer peer message
    let slowReply ← parsedReply peer slowSubject slowPayload
    if laterReply == slowReply then throw (IO.userError "setup: later and accepted requests shared a reply field")
    if ← pollUntil ((← IO.monoMsNow) + observationMs) (do
        return (← peer.publications.get).any (fun row => row.1 == laterReply)) then
      throw (IO.userError s!"a handler-response PUB was emitted on the later request's parsed reply field {repr laterReply}")
    match ← serviceClient.flush 2000 with
    | .ok () => IO.println "OBS  same-client flush succeeded after drain"
    | .error error => throw (IO.userError s!"same-client flush after drain failed: {error}")
    match ← serviceClient.close with
    | .ok () => pure ()
    | .error error => throw (IO.userError s!"closing the drained client failed: {error}")
    match ← serviceClient.flush 2000 with
    | .error error => do
      IO.println s!"OBS  same flush after explicit close returned Except.error: {error}"
      pure ()
    | .ok () => throw (IO.userError "same flush after close was accepted")

private def report (detail : Option String) : IO UInt32 := do
  match detail with
  | none => IO.println s!"PASS  {checkName}"; return 0
  | some text => IO.println s!"FAIL  {checkName}\n      {text}"; return 1

private def run : IO UInt32 := do
  let entries ← IO.mkRef 0
  let entered ← IO.Promise.new
  let release ← IO.Promise.new
  let peer ← ServiceFailurePeer.start
  let outcome ← try
      Nats.Transport.WS.Test.tryIO do
        let serviceClient ← startClientAt peer
        let caller ← startClientAt peer
        try
          exercise peer serviceClient caller entries entered release
        finally
          -- Release before teardown on both assertion and success paths.
          IO.Promise.resolve () release
          let callerClose ← IO.asTask caller.close
          let _ ← awaitTask callerClose 2000
          let serviceClose ← IO.asTask serviceClient.close
          let _ ← awaitTask serviceClose 2000
    finally
      let peerStop ← IO.asTask peer.shutdown
      let _ ← awaitTask peerStop 2000
  report (match outcome with | .ok () => none | .error detail => some detail)

def main : IO UInt32 := run
