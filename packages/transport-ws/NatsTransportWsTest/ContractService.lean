/-
  A WebSocket responder publishes the handler's response on the exact reply
  subject the request carried.

  Actor: a NATS application starting the public
  `Nats.Transport.WS.Service.start`.
  Boundary: the public WebSocket service route and its observable transport
  output.
  Given: the application's WS client is started against a deterministic
  loopback WebSocket/NATS peer configured to observe the responder's `SUB`, to
  send one request carrying a distinctive reply subject on the sid it observes
  once that subscription arrives, and to answer the setup flush; and the service
  has one handler for the exact subject key, returning distinctive bytes. That
  is the peer's configuration, not a report that a subscription or request has
  already happened: none has when the call below is made.
  When: the application calls `Nats.Transport.WS.Service.start` with that
  client, service, and exact subject key.
  Then: the start succeeds; the reply subject the peer inserts into its inbound
  `MSG` request — `ServiceConfig.requestReply` from the fixture's configuration
  — is byte-for-byte the subject field of the response `PUB` the peer parsed,
  and that publication's payload is exactly the handler's output.

  The first operand is the configured `ServiceConfig.requestReply` value the
  peer inserts into its inbound request's reply field; the second is the subject
  field the peer parsed from the responder's own `PUB`.  The relation binds that
  inserted value with the parsed response field rather than the presence of the
  same text on both sides.
-/
import NatsTransport.WS.Service
import NatsTransportWsTest.Checks
import NatsTransportWsTest.ContractPeer
import NatsTransportWsTest.ContractServicePeer

open Nats.Transport.WS
open Nats.Transport.WS.Test.Contract

/-- The property this check states, as the line a run reports. -/
private def checkName : String :=
  "service: the responder publishes the handler's response on the request's exact reply subject"

/-- The subject the responder serves and the peer's request arrives on. -/
private def serviceSubject : String := "transport.contracts.service"

/-- The reply subject the peer's request carries.  Distinctive, and not a
default inbox, so a responder that invented a subject of its own could not
match it by accident. -/
private def requestReply : String := "_INBOX.contracts.service.7"

/-- The peer's request payload. -/
private def requestPayload : ByteArray := "ask the service".toUTF8

/-- The handler's output: the payload the responder must publish. -/
private def answerPayload : ByteArray := "the service's answer".toUTF8

/-- How long the check waits for the response the peer observes.  Finite, well
below any client timeout, so a missing response reports an observation rather
than hanging the run. -/
private def responseDeadlineMs : Nat := 3000

/-- The service the application serves: one exact subject, whose handler accepts
every payload and answers with `answerPayload`. -/
private def handler : Nats.Service.Handler where
  subject := serviceSubject
  contract := { accepts := fun _ => true, relates := fun _ _ => True }
  respond := fun _ => answerPayload
  fulfills := fun _ _ => trivial

/-- The service routing `subject` to `handler`. -/
private def service : Nats.Service.Service where
  handlerFor := fun key => if key = serviceSubject then some handler else none
  handlerFor_is_keyed := by
    intro key found h
    by_cases hs : key = serviceSubject
    · simp [hs] at h
      cases h
      rw [hs]
      rfl
    · simp [hs] at h

/-- The peer's dialogue: one request carrying `requestReply`, sent once the
responder subscribes, and an acknowledged flush. -/
private def peerConfig : ServiceConfig where
  subject := serviceSubject
  requestReply
  requestPayload

/-- Drive the application's side and state the relation. -/
private def exercise (peer : ServicePeer) (client : Client) : IO Unit := do
  match ← Nats.Transport.WS.Service.start client service [serviceSubject] with
  | .error error =>
    throw (IO.userError s!"the responder could not serve: {error}")
  | .ok _responder =>
    if !(← awaitBounded peer.responded responseDeadlineMs) then do
      let subscriptions ← peer.subscriptions.get
      throw (IO.userError
        s!"the peer parsed no response within {responseDeadlineMs} ms; it read subscriptions {repr subscriptions}")
    -- The configured request-reply value the peer inserted into its inbound
    -- request's reply field, recorded when it sent that frame.
    let carried ← match ← peer.requestReply.get with
      | some reply => pure reply
      | none =>
        throw (IO.userError "the peer never sent a request, so it observed no request frame's reply field")
    -- The subject and payload fields the peer parsed from the response `PUB`.
    let responses ← peer.responses.get
    match responses with
    | [] => throw (IO.userError "the peer recorded no response publication")
    | (publishedOn, publishedPayload) :: _ =>
      if publishedOn != carried then
        throw (IO.userError
          s!"the responder published on {repr publishedOn}, not the request's reply subject {repr carried}")
      if publishedPayload != handler.respond requestPayload then
        throw (IO.userError
          s!"the response payload was {repr (String.fromUTF8? publishedPayload)}, not the handler's output {repr (String.fromUTF8? (handler.respond requestPayload))}")

/-- Run the check once and return the process status. -/
private def run : IO UInt32 := do
  let peer ← ServicePeer.start peerConfig
  let outcome ← try
      Nats.Transport.WS.Test.tryIO do
        let client ← match ← start
            { host := peer.host, port := peer.port, connectTimeoutMs := 2000 } with
          | .ok client => pure client
          | .error error => throw (IO.userError s!"the client did not start: {error}")
        try
          exercise peer client
        finally
          let _ ← client.close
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
