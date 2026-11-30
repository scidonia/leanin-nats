/-
  A public TCP request with a header block carries it in HPUB and receives the
  answer on its own generated inbox.

  Actor: a NATS application using the public `Nats.Transport.TCP.Client.request`.
  Boundary: that public call, its result, and the request/answer commands the
  loopback peer parses.

  Given: a started client; a peer that greets with `headers:true`, records each
  publication's command family and fields and each subscription's position, and
  answers a reply-bearing publication with one `HMSG` carrying a fixed header
  block and payload on the live subscription for its reply subject; and a typed
  `X-Test: yes` request block, a payload and a finite timeout held by the
  caller.

  When: the application requests on one subject with that payload, timeout and
  `some block`.

  Then: the peer parsed a `SUB` before that request's `HPUB`; the `HPUB`'s
  subject is the caller's subject; its raw header bytes are exactly the
  canonical encoding of the supplied block and parse back to it; its payload is
  the caller's bytes; its reply field is the subject of that preceding `SUB`;
  the peer answered that reply subject on that `SUB`'s sid with its fixed
  `HMSG`; and the returned message's subject is the `HPUB`'s reply field, with
  its headers and payload equal to the peer's `HMSG` fields.

  The request's reply field is captured from the wire, and the answer's
  subject, headers and payload are the fields the peer wrote, so neither side
  restates what the client reported.  A peer that parsed `PUB` instead of
  `HPUB` still answered it, so the first assertion that fails is the missing
  `HPUB`, not a timeout.
-/
import NatsTransport.Client
import NatsTransportTest.Checks
import NatsTransportTest.ContractCommandPeer

open Nats.Transport.TCP
open Nats.Transport.TCP.Test
open Nats.Transport.TCP.Test.Contract

/-- The property this check states, as the line a run reports. -/
private def checkName : String :=
  "request: a public header-bearing request is an HPUB whose reply is its own inbox, and the answer carries the peer's HMSG fields"

/-- The subject the application requests on. -/
private def subject : String := "transport.contracts.request.headers"

/-- The request's payload.  Distinctive, so the request body is tied to the
caller's own argument. -/
private def requestPayload : ByteArray := "header request".toUTF8

/-- The typed header block the caller supplies with the request. -/
private def suppliedHeaders : Nats.Headers.HeaderBlock :=
  { fields := [(Nats.Wire.viewOfString "X-Test", Nats.Wire.viewOfString "yes")] }

/-- The header block the peer answers with. -/
private def answerHeader : ByteArray :=
  "NATS/1.0 200 OK\r\nX-Trace: abc\r\n\r\n".toUTF8

/-- The payload the peer answers with. -/
private def answerPayload : ByteArray := "the answer".toUTF8

/-- The request's own deadline.  Finite, so a request that never settles reports
the timeout rather than hanging the run. -/
private def requestTimeoutMs : Nat := 5000

/-- Bytes in words, for a failure's explanation. -/
private def showBytes (bytes : ByteArray) : String :=
  (Nats.Wire.viewText? (Nats.Wire.viewOfBytes bytes)).getD
    s!"<{bytes.size} non-text bytes>"

/-- The canonical encoding of the supplied block, or the reason it did not
encode. -/
private def encodedHeaders : IO ByteArray :=
  match Nats.Headers.HeaderBlock.encode suppliedHeaders with
  | .ok bytes => pure bytes
  | .error error =>
    throw (IO.userError s!"the supplied header block did not encode: {repr error}")

/-- The result the request settled as, or the observation that ended the run
before the wire relations could be read. -/
private def settledResult (peer : CommandPeer)
    (call : Except ClientError Nats.RequestResult) : IO Nats.Msg := do
  match call with
  | .error refusal => throw (IO.userError s!"the request was refused: {refusal}")
  | .ok (.error error) =>
    let publications ← peer.publications.get
    throw (IO.userError
      s!"the request settled as {repr error}, not an answer; the peer parsed \
publications {repr publications}")
  | .ok (.ok message) => pure message

/-- Drive the application's side and state the relations. -/
private def exercise (peer : CommandPeer) (client : Client) : IO Unit := do
  -- The public request returns only when its own settlement channel has an
  -- answer, or when the finite timeout the caller supplied has elapsed; the
  -- scenario adds no clock of its own and no second public call.
  let message ← settledResult peer (← client.request subject requestPayload
    (timeoutMs := requestTimeoutMs) (headers := some suppliedHeaders))
  let encoded ← encodedHeaders
  let publications ← peer.publications.get
  let published ← match publications.getLast? with
    | some published => pure published
    | none => throw (IO.userError "the peer parsed no publication for the request")
  match published.kind with
  | .pub =>
    throw (IO.userError
      s!"the peer parsed PUB on {repr published.subject}, not an HPUB carrying the \
supplied header block")
  | .hpub => pure ()
  if published.subject != subject then
    throw (IO.userError
      s!"the HPUB's subject is {repr published.subject}, not the caller's {repr subject}")
  let header ← match published.header with
    | some header => pure header
    | none => throw (IO.userError "the peer parsed an HPUB with no header bytes")
  if header != encoded then
    throw (IO.userError
      s!"the HPUB's header bytes are {repr (showBytes header)}, not the supplied block's \
canonical encoding {repr (showBytes encoded)}")
  match Nats.Headers.parseHeaders (Nats.Wire.viewOfBytes header) with
  | .error error =>
    throw (IO.userError s!"the HPUB's header bytes do not parse: {repr error}")
  | .ok parsed =>
    if parsed != suppliedHeaders then
      throw (IO.userError
        s!"the HPUB's header bytes parse to {repr parsed}, not the supplied block {repr suppliedHeaders}")
  if published.payload != requestPayload then
    throw (IO.userError
      s!"the HPUB's payload is {repr (showBytes published.payload)}, not the caller's \
{repr (showBytes requestPayload)}")
  if published.declaredHeaderSize != some encoded.size then
    throw (IO.userError
      s!"the HPUB declares {repr published.declaredHeaderSize} header bytes, but the encoded \
block is {encoded.size}")
  if published.declaredTotal != encoded.size + requestPayload.size then
    throw (IO.userError
      s!"the HPUB declares a {published.declaredTotal}-byte body, but its header and payload \
are {encoded.size + requestPayload.size}")
  let inbox ← match published.reply with
    | some inbox => pure inbox
    | none => throw (IO.userError "the request's HPUB carried no reply subject")
  let subSteps ← peer.subSteps.get
  let subscribed ← match subSteps.find? (fun entry =>
      entry.1 == inbox && entry.2.2 < published.commandIndex) with
    | some entry => pure entry
    | none =>
      throw (IO.userError
        s!"the peer parsed no SUB for the HPUB's reply {repr inbox} before it; the peer parsed \
subscriptions {repr subSteps}")
  let answers ← peer.answers.get
  let answer ← match answers.find? (fun answer => answer.subject == inbox) with
    | some answer => pure answer
    | none => throw (IO.userError
        s!"the peer wrote no HMSG on the request's reply {repr inbox}; it wrote {repr answers}")
  if answer.sid != subscribed.2.1 then
    throw (IO.userError
      s!"the peer answered on sid {repr answer.sid}, but the reply subscription was made with \
sid {repr subscribed.2.1}")
  if message.subject.toByteArray != inbox.toUTF8 then
    throw (IO.userError
      s!"the returned message's subject is {repr (Nats.Transport.TCP.Test.subjectText message)}, \
not the HPUB's reply {repr inbox}")
  match Nats.Headers.parseHeaders (Nats.Wire.viewOfBytes answer.header) with
  | .error error =>
    throw (IO.userError s!"the peer's HMSG header bytes do not parse: {repr error}")
  | .ok answerBlock =>
    match message.headers with
    | none => throw (IO.userError "the returned message carries no headers, but the peer's HMSG did")
    | some received =>
      if received != answerBlock then
        throw (IO.userError
          s!"the returned message's headers are {repr received}, not the peer's HMSG fields {repr answerBlock}")
  if message.payload.toByteArray != answer.payload then
    throw (IO.userError
      s!"the returned message's payload is {repr (Nats.Transport.TCP.Test.payloadText message)}, \
not the peer's HMSG payload {repr (showBytes answer.payload)}")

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
  let peer ← CommandPeer.start (.answerHeaders answerHeader answerPayload)
  let outcome ← try
      Nats.Transport.TCP.Test.tryIO do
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
