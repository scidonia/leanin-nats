/-
  A WebSocket service receives the request's header block and answers with a
  header block derived from it.

  Actor: a WebSocket service application started through the public
  `Nats.Transport.WS.Service.start`.
  Boundary: its local loopback WS/NATS peer parses the binary `HMSG` request the
  service receives and the binary `HPUB` response the service publishes.

  Given: a ready local peer that advertises `headers:true` and a sufficient
  `max_payload`, and is configured to send one request once it reads the
  service's `SUB`: a binary `HMSG` on the served subject, against the sid it
  read, carrying the reply subject `_INBOX.contracts.service.headers.7`, an
  `X-Request: marker` block and a payload; and a service whose handler answers
  with a block carrying `X-Observed` and the `ack` payload, mapping an absent
  request block to `missing`.

  When: the application starts public `Service.start` with that service and
  subject; the peer reads the `SUB` and sends the `HMSG` request.  That is the
  scenario's one boundary action.

  Then: the parsed response `HPUB`'s `subject` field equals the reply subject
  the request carried; its parsed `X-Observed` value equals the value parsed
  from the request's `X-Request` field; and its payload is the expected `ack`
  bytes.  Each operand is read from its named parsed field: the request's reply
  and raw header bytes as the peer wrote them, and the response's subject, raw
  header bytes and payload as the peer parsed them from the wire.  No internal
  runtime call is made.

  The peer resolves `responded` when it parses the response publication, so the
  check waits on that parse signal rather than on a clock; the shell's timeout
  is the only guard against a response that never arrives.  A response sent as
  `PUB` is accepted rather than refused by the peer, so the assertion that fails
  is the missing `HPUB` carrying `X-Observed`, not a parser or setup error.
-/
import NatsTransport.WS.Service
import NatsTransportWsTest.Checks
import NatsTransportWsTest.ContractServicePeer

open Nats.Transport.WS
open Nats.Transport.WS.Test
open Nats.Transport.WS.Test.Contract

/-- The property this check states, as the line a run reports. -/
private def checkName : String :=
  "service: the response HPUB answers the request's reply with the header value derived from the request's header block"

/-- The exact subject the service serves and the peer's request arrives on. -/
private def serviceSubject : String := "transport.contracts.service.headers"

/-- The reply subject the peer's request carries. -/
private def requestReply : String := "_INBOX.contracts.service.headers.7"

/-- The request's payload. -/
private def requestPayload : ByteArray := "ask with headers".toUTF8

/-- The response payload the handler promises. -/
private def ackPayload : ByteArray := "ack".toUTF8

/-- The request's typed header block: the value the response's `X-Observed`
field must equal. -/
private def requestHeaderBlock : Nats.Headers.HeaderBlock :=
  { fields := [(Nats.Wire.viewOfString "X-Request", Nats.Wire.viewOfString "marker")] }

/-- The request's header block in its canonical wire encoding, or the reason it
did not encode. -/
private def encodedRequestHeader : IO ByteArray := do
  match Nats.Headers.HeaderBlock.encode requestHeaderBlock with
  | .ok bytes => pure bytes
  | .error error =>
    throw (IO.userError s!"the request header block did not encode: {repr error}")

/-- The parsed value of one header field, by its exact key. -/
private def fieldValue (block : Nats.Headers.HeaderBlock) (key : String) :
    Option Nats.Wire.View :=
  (block.fields.find? (fun pair => Nats.Wire.viewEqString pair.1 key)).map
    (fun pair => pair.2)

/-- The handler's observation of the request's header block: the parsed value of
`X-Request`, or `missing` when the request carried no block or no such field. -/
private def observedValue (headers : Option Nats.Headers.HeaderBlock) : String :=
  match headers with
  | none => "missing"
  | some block =>
    match fieldValue block "X-Request" with
    | some value => (Nats.Wire.viewText? value).getD "missing"
    | none => "missing"

/-- The response block the handler answers with: `X-Observed` carrying the
observed value. -/
private def responseHeaderBlock (observed : String) : Nats.Headers.HeaderBlock :=
  { fields := [(Nats.Wire.viewOfString "X-Observed", Nats.Wire.viewOfString observed)] }

/-- The contract the handler's answers uphold: the response carries one
`X-Observed` block and the `ack` bytes.  The inbound request's header block is
not an operand, so the wire relation is what binds `X-Observed` to `X-Request`. -/
private def contract : Nats.Service.Contract where
  accepts := fun _ => true
  relates := fun _ headers bytes =>
    ∃ observed : String, headers = some (responseHeaderBlock observed) ∧ bytes = ackPayload

/-- The service handler: it observes the request's block and answers with the
derived block and `ack` bytes. -/
private def handler : Nats.Service.Handler where
  subject := serviceSubject
  contract := contract
  respond := fun _ requestHeaders _ =>
    let observed := observedValue requestHeaders
    pure ⟨{ headers := some (responseHeaderBlock observed), bytes := ackPayload },
      ⟨observed, rfl, rfl⟩⟩

/-- The service routing `serviceSubject` to `handler`. -/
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

/-- The peer's dialogue: one request carrying `requestReply` and the request
block, sent once the responder subscribes, and an acknowledged flush. -/
private def peerConfig (header : ByteArray) : ServiceConfig where
  subject := serviceSubject
  requestReply
  requestPayload
  requestHeader := some header

/-- The parsed value of a header field in raw block bytes, or the reason the
block does not parse or the field is absent. -/
private def parseField (raw : ByteArray) (key : String) : IO Nats.Wire.View := do
  match Nats.Headers.parseHeaders (Nats.Wire.viewOfBytes raw) with
  | .error error =>
    throw (IO.userError s!"the header bytes do not parse: {repr error}")
  | .ok block =>
    match fieldValue block key with
    | some value => pure value
    | none =>
      throw (IO.userError
        s!"the parsed header block carries no {key} field: {repr block}")

/-- Drive the application's side and state the relations. -/
private def exercise (peer : ServicePeer) (client : Client) : IO Unit := do
  match ← Nats.Transport.WS.Service.start client service [serviceSubject] with
  | .error error =>
    throw (IO.userError s!"the service could not start: {error}")
  | .ok _responder => do
    -- The peer resolves this when it parses the service's response publication,
    -- `PUB` or `HPUB`; there is no test-side clock.
    let _ ← IO.wait (IO.Promise.result? (ServicePeer.responded peer))
    let carried ← match ← (ServicePeer.requestReply peer).get with
      | some reply => pure reply
      | none =>
        throw (IO.userError
          "the peer sent no request, so it never read the service's subscription")
    let sentHeader ← match ← (ServicePeer.requestHeaderSent peer).get with
      | some header => pure header
      | none =>
        throw (IO.userError
          "the peer's request carried no header block, so there is no X-Request value to compare")
    let responses ← (ServicePeer.headerResponses peer).get
    match responses with
    | [] =>
      let plain ← (ServicePeer.responses peer).get
      throw (IO.userError
        s!"the peer parsed no HPUB carrying the response header block; it parsed publications {repr plain}")
    | published :: _ => do
      -- The parsed response HPUB subject must be the reply the request carried.
      if published.subject != carried then
        throw (IO.userError
          s!"the response HPUB's subject is {repr published.subject}, not the reply subject the request carried: {repr carried}")
      -- The two operands are the values parsed from each block's named field.
      let requestValue ← parseField sentHeader "X-Request"
      let responseValue ← parseField published.header "X-Observed"
      if responseValue.toByteArray != requestValue.toByteArray then
        throw (IO.userError
          s!"the response's parsed X-Observed value is {repr (Nats.Wire.render responseValue.toByteArray)}, not the request's parsed X-Request value {repr (Nats.Wire.render requestValue.toByteArray)}")
      if published.payload != ackPayload then
        throw (IO.userError
          s!"the response HPUB's payload is {repr (Nats.Wire.render published.payload)}, not the expected {repr (Nats.Wire.render ackPayload)}")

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
  let header ← encodedRequestHeader
  let peer ← ServicePeer.start (peerConfig header)
  let outcome ← try
      Nats.Transport.WS.Test.tryIO do
        let client ← match ← Nats.Transport.WS.start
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
