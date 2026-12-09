/-
  TLS7 — a direct-TLS service drains accepted work and closes.

  Actor: a direct-TLS requester and a direct-TLS service, both using only the
  public `Nats.Transport.TCP` client and service APIs.
  Boundary: `Nats.Transport.TCP.start`, the requester's `Client.request`, and
  the service's `Nats.Transport.TCP.Service.start`, `Responder.drain`, and
  `Client.close`.
  Given: a real TLS-required loopback `nats-server`, both applications'
  configuration for it, and the per-request handler gates unresolved.
  When: both applications start; the service serves `tls7.contract` with a
  handler selected for the request's own subject key that signals entry for
  each accepted payload and waits on that request's release; the requester
  requests `tls7-request-a` and `tls7-request-b`; both handlers enter; the
  service begins `Responder.drain`; the fixture releases request A, and only
  after the requester has A's answer and drain is still pending releases B.
  Then: both start results are successes, the handler observed the exact
  subject key and each exact payload, drain stayed unresolved while A was held
  and again while B was held after A's answer, each request settled with its
  own exact answer, drain returned success, and the same service client closed
  successfully.
-/
import NatsTransport.Client
import NatsTransport.Service
import NatsTransportTest.Checks
import NatsTransportTest.DirectTlsFixture

open Nats.Transport.TCP
open Nats.Transport.TCP.Test
open Nats.Transport.TCP.Test.Contract

private def scenarioName : String :=
  "TLS7: a direct-TLS request is answered while drain waits, then drain and close succeed"

private def serviceSubject : String := "tls7.contract"
private def requestPayloadA : ByteArray := "tls7-request-a".toUTF8
private def requestPayloadB : ByteArray := "tls7-request-b".toUTF8
private def responsePayloadA : ByteArray := "tls7-response-a".toUTF8
private def responsePayloadB : ByteArray := "tls7-response-b".toUTF8

/-- The longest a handler waits for the fixture's release; it is a teardown
bound, not the scenario's outcome. -/
private def releaseDeadlineMs : Nat := 30000

/-- How long drain is observed still pending while a handler is held. -/
private def drainPendingMs : Nat := 400

/-- What one `start` call produced, kept so the `Then` can assert it. -/
private inductive Started where
  | ok (client : Client)
  | refused (error : ClientError)

/-- The configuration both applications use. -/
private def configuration (broker : TlsBroker) : Config :=
  { host := broker.host
    port := broker.port
    tls := some { caFile := some broker.caFile } }

/-- Start one application and keep the result. -/
private def observeStart (broker : TlsBroker) : IO Started := do
  match ← start (configuration broker) with
  | .ok client => return .ok client
  | .error error => return .refused error

private partial def waitRelease (release : IO.Promise Unit) (deadline : Nat) : IO Unit := do
  if ← IO.Promise.isResolved release then
    return ()
  if (← IO.monoMsNow) ≥ deadline then
    throw (IO.userError "the handler release was not signalled")
  Nats.Transport.TCP.Test.sleepMillis 5
  waitRelease release deadline

/-- The handler gate: one entry/release pair per accepted request payload, plus
what the handler observed of the request it was selected to answer. -/
private structure Gates where
  enteredA : IO.Promise Unit
  releaseA : IO.Promise Unit
  enteredB : IO.Promise Unit
  releaseB : IO.Promise Unit
  /-- The subject key the service selected this handler for. -/
  observedSubject : IO.Ref (Option String)
  /-- The payload accepted as request A, when one was. -/
  observedPayloadA : IO.Ref (Option ByteArray)
  /-- The payload accepted as request B, when one was. -/
  observedPayloadB : IO.Ref (Option ByteArray)
  /-- Any accepted payload that was neither configured request. -/
  unexpected : IO.Ref (Array ByteArray)

/-- Build the request handler for the subject key the service looked up.

The key is the request's own subject from the delivered message, so recording
it is the handler's observation of the subject it answered. -/
private def handlerAt (gates : Gates) (key : String) : Nats.Service.Handler where
  subject := key
  contract := { accepts := fun _ => true, relates := fun _ _ _ => True }
  respond := fun payload _ _ => do
    gates.observedSubject.set (some key)
    if payload == requestPayloadA then
      gates.observedPayloadA.set (some payload)
      IO.Promise.resolve () gates.enteredA
      waitRelease gates.releaseA ((← IO.monoMsNow) + releaseDeadlineMs)
      pure ⟨{ headers := none, bytes := responsePayloadA }, trivial⟩
    else if payload == requestPayloadB then
      gates.observedPayloadB.set (some payload)
      IO.Promise.resolve () gates.enteredB
      waitRelease gates.releaseB ((← IO.monoMsNow) + releaseDeadlineMs)
      pure ⟨{ headers := none, bytes := responsePayloadB }, trivial⟩
    else do
      gates.unexpected.modify (·.push payload)
      pure ⟨{ headers := none, bytes := "tls7-unexpected".toUTF8 }, trivial⟩

private def serviceOf (gates : Gates) : Nats.Service.Service where
  handlerFor := fun key =>
    if key = serviceSubject then some (handlerAt gates key) else none
  handlerFor_is_keyed := by
    intro key foundHandler found
    by_cases hk : key = serviceSubject
    · simp [hk] at found
      cases found
      rw [hk]
      rfl
    · simp [hk] at found

/-- Assert one request task's answer carries the expected bytes. -/
private def expectAnswer (task : Task (Except IO.Error (Except ClientError Nats.RequestResult)))
    (waitMs : Nat) (expected : ByteArray) (which : String) : IO (Option String) := do
  match ← awaitWithin task waitMs with
  | none => return some s!"the {which} request received no answer within {waitMs} ms"
  | some (.error failure) => return some s!"the {which} request task raised {failure}"
  | some (.ok (.error error)) =>
    return some s!"the {which} request was refused: {error} ({repr error})"
  | some (.ok (.ok (.error settled))) =>
    return some s!"the {which} request settled as {repr settled}, not an answer"
  | some (.ok (.ok (.ok msg))) =>
    let expectedText := (String.fromUTF8? expected).getD "<binary payload>"
    if msg.payload.toByteArray != expected then
      return some
        s!"the {which} answer payload was {repr (payloadText msg)}, \
           not {repr expectedText}"
    return none

/-- The serving lifecycle after both starts: begin serving, submit both accepted
requests, hold both, begin drain, release A, assert A's answer while drain is
still pending behind B, release B, then assert B's answer, drain and close. -/
private def exercise (serviceClient requester : Client) : IO (Option String) := do
  let gates : Gates :=
    { enteredA := ← IO.Promise.new
      releaseA := ← IO.Promise.new
      enteredB := ← IO.Promise.new
      releaseB := ← IO.Promise.new
      observedSubject := ← IO.mkRef none
      observedPayloadA := ← IO.mkRef none
      observedPayloadB := ← IO.mkRef none
      unexpected := ← IO.mkRef #[] }
  try
    match ← Nats.Transport.TCP.Service.start serviceClient (serviceOf gates)
        [serviceSubject] with
    | .error error => return some s!"the responder did not start: {error} ({repr error})"
    | .ok responder => do
      let requestA ← IO.asTask (requester.request serviceSubject requestPayloadA 8000)
      if !(← awaitPromise gates.enteredA 3000) then
        return some "the accepted handler-entry signal for request A did not fire"
      let requestB ← IO.asTask (requester.request serviceSubject requestPayloadB 8000)
      if !(← awaitPromise gates.enteredB 3000) then
        return some "the accepted handler-entry signal for request B did not fire"
      let drainTask ← IO.asTask responder.drain
      if (← awaitWithin drainTask drainPendingMs).isSome then
        return some
          s!"drain returned within {drainPendingMs} ms while both accepted handlers were still held"
      -- Release A first.  B stays held, so drain cannot complete; when the
      -- requester has A's answer, A's response publication has crossed the
      -- broker while drain is still outstanding.
      IO.Promise.resolve () gates.releaseA
      if let some detail ← expectAnswer requestA 5000 responsePayloadA "first" then
        return some detail
      if (← awaitWithin drainTask drainPendingMs).isSome then
        return some
          s!"drain completed before the second accepted handler was released, so the \
             first response's publication before drain completion was not established"
      -- Release B; now both publications can complete and drain can return.
      IO.Promise.resolve () gates.releaseB
      if let some detail ← expectAnswer requestB 5000 responsePayloadB "second" then
        return some detail
      match ← awaitWithin drainTask 5000 with
      | none =>
        return some "drain did not return within 5000 ms after both handlers were released"
      | some (.error failure) =>
        return some s!"drain raised {failure}"
      | some (.ok (.error error)) =>
        return some s!"drain returned an error instead of success: {error} ({repr error})"
      | some (.ok (.ok ())) =>
        pure ()
      match ← serviceClient.close with
      | .error error => return some s!"closing the drained client failed: {error}"
      | .ok () => pure ()
      -- What the handler observed of the requests it answered.
      match ← gates.observedSubject.get with
      | none => return some "the handler observed no request subject"
      | some subject =>
        if subject != serviceSubject then
          return some
            s!"the handler was selected for {repr subject}, not {repr serviceSubject}"
      match ← gates.observedPayloadA.get with
      | none => return some "the handler observed no payload for the first request"
      | some payload =>
        if payload != requestPayloadA then do
          let text := (String.fromUTF8? payload).getD "<binary payload>"
          return some
            s!"the handler observed {repr text} for the first request, \
               not {repr "tls7-request-a"}"
      match ← gates.observedPayloadB.get with
      | none => return some "the handler observed no payload for the second request"
      | some payload =>
        if payload != requestPayloadB then do
          let text := (String.fromUTF8? payload).getD "<binary payload>"
          return some
            s!"the handler observed {repr text} for the second request, \
               not {repr "tls7-request-b"}"
      if !(← gates.unexpected.get).isEmpty then
        return some "the handler accepted a payload that was neither configured request"
      return none
  finally
    IO.Promise.resolve () gates.releaseA
    IO.Promise.resolve () gates.releaseB

private def scenario : IO (Option String) := do
  withTlsBroker "IP:127.0.0.1" fun broker => do
    -- When: both applications start; their start results are retained for
    -- the Then, which also asserts the full serving lifecycle.
    let serviceStart ← observeStart broker
    let requesterStart ← observeStart broker
    match serviceStart, requesterStart with
    | .refused error, .ok requester => do
      let _ ← requester.close
      return some s!"the service application's start failed: {error} ({repr error})"
    | .refused error, .refused _ =>
      return some s!"the service application's start failed: {error} ({repr error})"
    | .ok serviceClient, .refused error => do
      let _ ← serviceClient.close
      return some s!"the requester application's start failed: {error} ({repr error})"
    | .ok serviceClient, .ok requester => do
      let result ← tryIO (exercise serviceClient requester)
      let _ ← requester.close
      let _ ← serviceClient.close
      match result with
      | .ok detail => return detail
      | .error failure => return some s!"the scenario raised {failure}"

def main : IO UInt32 := do
  match ← tryIO scenario with
  | .ok none => report scenarioName none
  | .ok (some detail) => report scenarioName (some detail)
  | .error failure => report scenarioName (some s!"the scenario could not run: {failure}")
