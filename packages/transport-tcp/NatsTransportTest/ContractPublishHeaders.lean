/-
  A public TCP publish with a header block puts that block on the wire as HPUB.

  Actor: a NATS application using the public `Nats.Transport.TCP.Client.publish`.
  Boundary: that public call and the command bytes the loopback peer reads from
  its socket.

  Given: a started client; a peer that greets with `headers:true` and a
  sufficient `max_payload`, and records each publication's command family,
  subject, reply field, declared sizes, raw header bytes and payload; and a
  typed `X-Test: yes` block and payload held by the caller.

  When: the application publishes on one subject with that payload and
  `some block`.

  Then: the call succeeds; the peer parsed an `HPUB`; its subject field is
  byte-for-byte the caller's subject; its raw header bytes are exactly the
  canonical encoding of the supplied block and parse back to that block; its
  payload is byte-for-byte the caller's payload; its declared header count and
  declared total are the actual header and header-plus-payload byte counts; and
  it carries no reply field, because this public call has no reply argument.

  The expected header bytes are computed from the same typed block the caller
  passes, so the relation binds the block's own canonical encoding rather than a
  hand-written literal.  A peer that parsed `PUB` instead of `HPUB` fails the
  first assertion with the command family it did parse.
-/
import NatsTransport.Client
import NatsTransportTest.Checks
import NatsTransportTest.ContractCommandPeer

open Nats.Transport.TCP
open Nats.Transport.TCP.Test
open Nats.Transport.TCP.Test.Contract

/-- The property this check states, as the line a run reports. -/
private def checkName : String :=
  "publish: a public header-bearing publish is an HPUB whose fields are the caller's block and payload"

/-- The subject the application publishes on. -/
private def subject : String := "transport.contracts.publish.headers"

/-- The published payload.  Distinctive, so the publication's body is tied to
the caller's own argument. -/
private def payload : ByteArray := "header publish".toUTF8

/-- The typed header block the caller supplies. -/
private def suppliedHeaders : Nats.Headers.HeaderBlock :=
  { fields := [(Nats.Wire.viewOfString "X-Test", Nats.Wire.viewOfString "yes")] }

/-- Bytes in words, for a failure's explanation. -/
private def showBytes (bytes : ByteArray) : String :=
  (Nats.Wire.viewText? (Nats.Wire.viewOfBytes bytes)).getD
    s!"<{bytes.size} non-text bytes>"

/-- The canonical encoding of the supplied block, or the reason it did not
encode.  Deriving it from the typed block keeps the expectation and the input
one value. -/
private def encodedHeaders : IO ByteArray :=
  match Nats.Headers.HeaderBlock.encode suppliedHeaders with
  | .ok bytes => pure bytes
  | .error error =>
    throw (IO.userError s!"the supplied header block did not encode: {repr error}")

/-- The subject the synthetic control frame publishes on.  The frame is never
sent: the control puts it through the peer's parser alone. -/
private def controlSubject : String := "transport.contracts.publish.headers.control"

/-- The reply the synthetic control frame names.  The parser must report exactly
this value before the real publication asserts its reply is absent. -/
private def controlReply : String := "transport.contracts.publish.headers.sentinel"

/-- The payload the synthetic control frame carries. -/
private def controlPayload : ByteArray := "control publish".toUTF8

/-- The typed block the synthetic control frame carries. -/
private def controlHeaders : Nats.Headers.HeaderBlock :=
  { fields := [(Nats.Wire.viewOfString "X-Control", Nats.Wire.viewOfString "yes")] }

/-- A syntactically valid reply-bearing `HPUB` frame: its command line names the
control subject and reply and declares the actual header and header-plus-payload
byte counts, and its body is the canonical encoding of the control block
followed by the control payload. -/
private def controlFrame : IO ByteArray := do
  let header ← match Nats.Headers.HeaderBlock.encode controlHeaders with
    | .ok bytes => pure bytes
    | .error error =>
      throw (IO.userError s!"the control header block did not encode: {repr error}")
  pure <|
    ("HPUB " ++ controlSubject ++ " " ++ controlReply ++ " " ++ toString header.size
      ++ " " ++ toString (header.size + controlPayload.size) ++ "\r\n").toUTF8
    ++ header ++ controlPayload ++ "\r\n".toUTF8

/-- Drive the application's side and state the relation. -/
private def exercise (peer : CommandPeer) (client : Client) : IO Unit := do
  -- The control: the peer's own frame parser reports a reply field before the
  -- real publication asserts one is absent, so an absence that held because the
  -- parser dropped the field cannot pass unnoticed.
  match parsePublicationFrame? 0 (← controlFrame) with
  | none =>
    throw (IO.userError
      "the peer's frame parser did not parse the synthetic reply-bearing HPUB")
  | some (control, _) =>
    if control.reply != some controlReply then
      throw (IO.userError
        s!"the peer's parser read the control HPUB's reply as {repr control.reply}, \
not the sentinel {repr (some controlReply)}")
    if !control.reply.isSome then
      throw (IO.userError
        "the peer's parser did not report a reply field for the control HPUB")
  -- The peer resolves this watch with the publication it parsed, so the wait is
  -- on the peer's parse itself: no second public call and no clock.
  let watch ← peer.expectPublication
  match ← client.publish subject payload (some suppliedHeaders) with
  | .error error => throw (IO.userError s!"the header publish was refused: {error}")
  | .ok () => pure ()
  let published ← match ← IO.wait watch.result? with
    | some published => pure published
    | none => throw (IO.userError "the peer dropped the publication watch")
  let encoded ← encodedHeaders
  match published.kind with
  | .pub =>
    throw (IO.userError
      s!"the peer parsed PUB on {repr published.subject}, not an HPUB carrying \
the supplied header block")
  | .hpub => pure ()
  if published.subject != subject then
    throw (IO.userError
      s!"the HPUB's subject is {repr published.subject}, not the caller's {repr subject}")
  if published.reply.isSome then
    throw (IO.userError
      s!"the HPUB carried reply {repr published.reply}, but this public call has no reply argument")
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
  if published.payload != payload then
    throw (IO.userError
      s!"the HPUB's payload is {repr (showBytes published.payload)}, not the caller's \
{repr (showBytes payload)}")
  if published.declaredHeaderSize != some encoded.size then
    throw (IO.userError
      s!"the HPUB declares {repr published.declaredHeaderSize} header bytes, but the encoded \
block is {encoded.size}")
  if published.declaredTotal != encoded.size + payload.size then
    throw (IO.userError
      s!"the HPUB declares a {published.declaredTotal}-byte body, but its header and payload \
are {encoded.size + payload.size}")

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
  let peer ← CommandPeer.start .record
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
