/-
  A handler that raises a controlled `IO` error is reported on the fault
  channel, and the request it was answering is left unanswered.

  Actor: an NATS caller using the public `Nats.Transport.WS.Client.request`
  against a service application started with `Nats.Transport.WS.Service.start`.
  Boundary: the public WebSocket request/fault path.
  Given: a dedicated deterministic loopback WebSocket/NATS peer that routes a
  publication to the live subscription on its subject, on that subscription's
  own connection, and a responder's publication back to the reply subscription;
  a service with a healthy control handler and a handler that raises a
  controlled `IO` error on a second subject; and a positive control request
  already answered — the peer parsed a response `PUB` whose `subject` field is
  the control request's parsed reply field.
  When: the caller requests the failing subject with a finite deadline.
  Then: the caller's request settles as its timeout; the peer parses the
  failing request's reply field; the handler is reached; `Responder.nextFault`
  reports the handler failure within its bounded wait; and within the bounded
  observation window no emitted `PUB.subject` equals that failing request's
  parsed reply field.

  The reply field of the failing request and the `PUB.subject` of any answer
  are both parsed from bytes that crossed the peer's socket, so a response
  published for that request — on the caller's own inbox or anywhere else —
  fails the relation even if some other publication was emitted.
-/
import NatsTransport.WS.Service
import NatsTransportWsTest.Checks
import NatsTransportWsTest.ContractServiceFailurePeer

open Nats.Transport.WS
open Nats.Transport.WS.Test
open Nats.Transport.WS.Test.Contract

/-- The property this check states, as the line a run reports. -/
private def checkName : String :=
  "service: a handler that raises is reported on the fault channel and answers nothing"

/-- The subject whose handler answers normally: the control that proves the
detector fires before the failure request is made. -/
private def controlSubject : String := "transport.contracts.service.control"

/-- The subject whose handler raises the controlled error. -/
private def failureSubject : String := "transport.contracts.service.failure"

/-- The caller's request payload, on either subject. -/
private def requestPayload : ByteArray := "ask the service".toUTF8

/-- What the healthy control handler answers with. -/
private def controlAnswer : ByteArray := "the control answer".toUTF8

/-- The controlled error the failing handler raises.  Distinctive, so the fault
text can be bound to this exception rather than to any other failure. -/
private def controlledFailure : String := "controlled service failure"

/-- The caller's deadline for the control request.  Finite, and well above the
loopback round trip, so a missing answer fails the control rather than hanging. -/
private def controlTimeoutMs : Nat := 5000

/-- The caller's deadline for the failing request.  Finite, so the absence of
an answer settles the request as its timeout rather than hanging the run. -/
private def failureTimeoutMs : Nat := 800

/-- How long the check waits for the handler's entry to be recorded. -/
private def handlerDeadlineMs : Nat := 3000

/-- How long the check waits for the responder's fault after the caller's
timeout.  Finite, so a run that never reports the failure fails the check
instead of hanging it. -/
private def faultDeadlineMs : Nat := 3000

/-- The bounded observation window for a response to the failing request. -/
private def observationWindowMs : Nat := 500

/-- Poll `ready` until it holds or `deadlineMs` passes.  Each wait is bounded
without leaving a losing task behind. -/
private partial def pollUntil (deadlineMs : Nat) (ready : IO Bool) : IO Bool := do
  if ← ready then
    return true
  else if (← IO.monoMsNow) ≥ deadlineMs then
    return false
  else do
    Nats.Transport.WS.Test.sleepMillis 5
    pollUntil deadlineMs ready

/-- Wait for a task for at most `milliseconds`; `true` when it finished. -/
private def awaitTaskBounded (task : Task α) (milliseconds : Nat) : IO Bool := do
  let deadline := (← IO.monoMsNow) + milliseconds
  pollUntil deadline (do return (← IO.hasFinished task))

/-- Start a client on the peer's loopback endpoint.

The peer is listening before `start` returns, so a refused upgrade is reported
rather than retried. -/
private def startClientAt (peer : ServiceFailurePeer) : IO Client := do
  match ← Nats.Transport.WS.start
      { host := peer.host, port := peer.port, inboxId := "contracts"
        connectTimeoutMs := 2000 } with
  | .ok client => pure client
  | .error error => throw (IO.userError s!"the client did not start: {error}")

/-- The control handler: it takes every payload and answers with
`controlAnswer`. -/
private def controlHandler : Nats.Service.Handler where
  subject := controlSubject
  contract := { accepts := fun _ => true, relates := fun _ _ _ => True }
  respond := fun _ _ _ => pure ⟨{ headers := none, bytes := controlAnswer }, trivial⟩

/-- The failing handler: it records that it was entered, then raises
`controlledFailure` instead of returning an answer. -/
private def failureHandler (entered : IO.Ref Nat) : Nats.Service.Handler where
  subject := failureSubject
  contract := { accepts := fun _ => true, relates := fun _ _ _ => True }
  respond := fun _ _ _ => do
    entered.modify (· + 1)
    throw (IO.userError controlledFailure)

/-- The service routing each subject to its own handler. -/
private def service (entered : IO.Ref Nat) : Nats.Service.Service where
  handlerFor := fun key =>
    if key = controlSubject then some controlHandler
    else if key = failureSubject then some (failureHandler entered)
    else none
  handlerFor_is_keyed := by
    intro key handler found
    by_cases hc : key = controlSubject
    · simp [hc] at found
      cases found
      rw [hc]
      rfl
    · by_cases hf : key = failureSubject
      · simp [hf] at found
        cases found
        rw [hf]
        rfl
      · simp [hc, hf] at found

/-- The request the peer parsed on `subject`, or `none` when none reached it. -/
private def parsedRequest (peer : ServiceFailurePeer) (subject : String) :
    IO (Option (String × String × ByteArray)) := do
  let requests ← peer.requests.get
  return requests.find? (fun entry => entry.1 == subject)

/-- The caller's control request is answered on the reply subject the peer
parsed from that request, and the peer's record of the response binds the two.
-/
private def checkControl (peer : ServiceFailurePeer) (caller : Client) : IO Unit := do
  match ← caller.request controlSubject requestPayload controlTimeoutMs with
  | .error error =>
    throw (IO.userError s!"the control request was refused: {error}")
  | .ok (.error error) =>
    throw (IO.userError s!"the control request settled as {repr error}, not an answer")
  | .ok (.ok message) => do
    let replied ← match ← parsedRequest peer controlSubject with
      | some (_, reply, _) => pure reply
      | none =>
        throw (IO.userError
          s!"the peer parsed no request on {repr controlSubject}; the control request never reached the wire")
    let answeredOn := (Nats.Wire.viewText? message.subject).getD ""
    if answeredOn != replied then
      throw (IO.userError
        s!"the control answer arrived on {repr answeredOn}, not the reply field the peer parsed from the request: {repr replied}")
    if message.payload.toByteArray != controlAnswer then
      throw (IO.userError
        s!"the control answer was {repr (Nats.Transport.WS.Test.payloadText message)}, not the handler's answer")
    let publications ← peer.publications.get
    -- The same predicate the failure relation uses: an emitted publication
    -- whose subject field is the parsed reply field of the request.
    let responses := publications.filter (fun entry => entry.1 == replied)
    match responses with
    | [] =>
      throw (IO.userError
        s!"the peer parsed no response PUB whose subject is the control request's parsed reply field {repr replied}")
    | (_, _, payload) :: _ =>
      if payload != controlAnswer then
        throw (IO.userError
          s!"the control response PUB carried {repr (String.fromUTF8? payload)}, not the control handler's answer")

/-- The caller's failing request times out, the handler is reached, the fault
names the handler's own exception, and nothing is published on the failing
request's parsed reply field. -/
private def checkFailure (peer : ServiceFailurePeer) (caller : Client)
    (responder : Nats.Transport.WS.Service.Responder) (entered : IO.Ref Nat) :
    IO Unit := do
  let enteredBefore ← entered.get
  match ← caller.request failureSubject requestPayload failureTimeoutMs with
  | .ok (.error .timeout) => pure ()
  | .ok (.ok message) =>
    throw (IO.userError
      s!"the failing request was answered on {repr (Nats.Transport.WS.Test.subjectText message)}")
  | .ok (.error error) =>
    throw (IO.userError s!"the failing request settled as {repr error}, not timeout")
  | .error error =>
    throw (IO.userError s!"the failing request was refused: {error}")
  -- The handler must have been reached: without that, the timeout and the
  -- absent response would say nothing about the failing handler.
  if !(← pollUntil ((← IO.monoMsNow) + handlerDeadlineMs)
        (do return (← entered.get) > enteredBefore)) then
    throw (IO.userError
      s!"the handler on {repr failureSubject} was not entered within {handlerDeadlineMs} ms; the request never reached it")
  let faultTask ← IO.asTask responder.nextFault
  if !(← awaitTaskBounded faultTask faultDeadlineMs) then
    throw (IO.userError
      s!"no fault was reported within {faultDeadlineMs} ms after the request on {repr failureSubject} timed out; the handler failure was not reported on the fault channel")
  match ← IO.wait faultTask with
  | .error failure =>
    throw (IO.userError s!"the fault wait failed: {failure}")
  | .ok none =>
    throw (IO.userError "the responder ended without reporting a fault")
  | .ok (some fault) => do
    if (fault.splitOn "the service handler failed").length < 2 then
      throw (IO.userError
        s!"the reported fault does not name a handler failure: {repr fault}")
    if (fault.splitOn controlledFailure).length < 2 then
      throw (IO.userError
        s!"the reported fault does not carry the handler's own error {repr controlledFailure}: {repr fault}")
  -- The response relation: the reply field the peer parsed from the failing
  -- request's own PUB, and no emitted PUB on that subject within the window.
  let failingReply ← match ← parsedRequest peer failureSubject with
    | some (_, reply, _) => pure reply
    | none =>
      throw (IO.userError
        s!"the peer parsed no request on {repr failureSubject}; the failing request never reached the wire")
  let controlReply ← match ← parsedRequest peer controlSubject with
    | some (_, reply, _) => pure reply
    | none =>
      throw (IO.userError
        s!"the peer parsed no request on {repr controlSubject}; the control request never reached the wire")
  if failingReply == controlReply then
    throw (IO.userError
      "setup: the control and failing requests carried the same reply field, so the detector could not tell them apart")
  if !(← pollUntil ((← IO.monoMsNow) + observationWindowMs) (do
        let publications ← peer.publications.get
        return publications.any (fun entry => entry.1 == failingReply))) then
    pure ()
  else do
    let publications ← peer.publications.get
    let responses := publications.filter (fun entry => entry.1 == failingReply)
    throw (IO.userError
      s!"the responder emitted a PUB on the failing request's parsed reply field {repr failingReply}: {repr (responses.map (fun entry => (entry.1, entry.2.2)))}")

/-- Drive the application's side and state the properties. -/
private def exercise (peer : ServiceFailurePeer) (serviceClient caller : Client)
    (entered : IO.Ref Nat) : IO Unit := do
  match ← Nats.Transport.WS.Service.start serviceClient (service entered)
      [controlSubject, failureSubject] with
  | .error error =>
    throw (IO.userError s!"the responder could not serve: {error}")
  | .ok responder => do
    -- The positive control runs first, through the same detector: the peer
    -- parses the request's reply field and the response's subject field.
    checkControl peer caller
    checkFailure peer caller responder entered

/-- Report one check's outcome: its own name, and the detail its assertion
observed when it did not hold.  The status is the process's status. -/
private def report (name : String) (detail : Option String) : IO UInt32 := do
  match detail with
  | none =>
    IO.println s!"PASS  {name}"
    (← IO.getStdout).flush
    return 0
  | some text =>
    IO.println s!"FAIL  {name}"
    for line in text.splitOn "\n" do
      IO.println s!"      {line}"
    (← IO.getStdout).flush
    return 1

/-- Run the check once and return the process status. -/
private def run : IO UInt32 := do
  let entered ← IO.mkRef 0
  let peer ← ServiceFailurePeer.start
  let outcome ← try
      Nats.Transport.WS.Test.tryIO do
        let serviceClient ← startClientAt peer
        let caller ← startClientAt peer
        try
          exercise peer serviceClient caller entered
        finally
          let _ ← caller.close
          let _ ← serviceClient.close
    finally
      peer.shutdown
  report checkName (match outcome with
    | .ok () => none
    | .error detail => some detail)

/-- The check's entry point. -/
def main : IO UInt32 :=
  try
    run
  catch error =>
    report checkName (some s!"the check could not run: {error}")
