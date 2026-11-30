/-
  JetStream acknowledgement subjects and acknowledgement command bodies.

  <https://github.com/nats-io/nats-architecture-and-design/blob/main/adr/ADR-37.md>

  A delivered message's reply subject is its acknowledgement subject: the
  consumer publishes the acknowledgement body there, unchanged.  It is not a
  route back to the application, and nothing published there reaches the
  producer of the stored message: a caller that wants an answer correlated with
  its work carries its own reply inbox in the payload, and the worker publishes
  the answer to that inbox beside the acknowledgement here.  ADR-37 defines
  two subject forms, and a consumer may receive either one:

  ```text
  v1, exactly 9 tokens:
  $JS.ACK.<stream>.<consumer>.<delivery>.<streamSeq>.<consumerSeq>.<timestamp>.<pending>

  v2, at least 11 tokens:
  $JS.ACK.<domain>.<accountHash>.<stream>.<consumer>.<delivery>.<streamSeq>.<consumerSeq>.<timestamp>.<pending>[.<extension>...]
  ```

  The two forms differ in what follows `$JS.ACK`, not in any field's spelling,
  so the parser decides the form by token count: 9 tokens is v1, at least 11 is
  v2, and 10 is neither.  In v2, the domain (`_` is the no-domain marker), the
  account hash and any extension tokens after `pending` are opaque: they are
  skipped whole rather than interpreted and are not validated.  The stream and
  consumer names are not opaque: they are subject tokens in the repository's
  grammar, so an empty name, a period, `*` or `>` is refused.  The five numeric
  fields are decimal integers in both forms, and the timestamp is Unix
  nanoseconds.

  The parser is pure and total: malformed input is an `Except` error carrying
  the offending token, never an exception.

  The acknowledgement body is one of five commands.  The server also accepts an
  empty body as an acknowledgement; this encoder always writes the explicit
  `+ACK`.  A delayed negative acknowledgement carries its delay in nanoseconds
  as a single JSON member with exactly one space after the colon, which is the
  form the Go client writes.
-/
import Nats.Subject
import Nats.Wire

namespace Nats
namespace JetStream
namespace Ack

/-! ## Acknowledgement subjects -/

/-- The fields an acknowledgement subject carries for a delivered message.

The v2 form's domain, account hash and extension tokens are not represented:
they are opaque here and do not identify the delivered message. -/
structure AckAddress where
  /-- The stream the delivered message belongs to. -/
  stream : String
  /-- The consumer that delivered the message. -/
  consumer : String
  /-- The delivery's count, starting at 1. -/
  delivery : Nat
  /-- The message's stream sequence. -/
  streamSeq : Nat
  /-- The message's consumer sequence. -/
  consumerSeq : Nat
  /-- The delivery's timestamp in Unix nanoseconds. -/
  timestamp : Nat
  /-- The consumer's unacknowledged message count at delivery. -/
  pending : Nat
  deriving Repr, DecidableEq, BEq

namespace AckAddress

/-- A decimal integer, as the acknowledgement-subject grammar spells its numeric
fields.  Only ASCII digits are accepted: an empty token, a sign, or any other
character is not one. -/
private def decimal? (token : String) : Option Nat :=
  if token.isEmpty || !token.toList.all (fun c => c.isDigit) then
    none
  else
    some (token.toList.foldl (fun n c => n * 10 + (c.toNat - 0x30)) 0)

/-- Read one numeric field of an acknowledgement subject, naming the field and
the token it saw in a failure. -/
private def decimalField (field token : String) : Except String Nat :=
  match decimal? token with
  | some number => pure number
  | none =>
    throw s!"acknowledgement subject field {field} is not a decimal integer: {repr token}"

/-- Read a name field of an acknowledgement subject, which must be one subject
token: nonempty, printable non-whitespace ASCII, and no period or wildcard. -/
private def tokenField (field token : String) : Except String String :=
  if Nats.isToken token then
    pure token
  else
    throw s!"acknowledgement subject field {field} is not a subject token: {repr token}"

/-- Build an address from the seven tokens both forms share. -/
private def ofFields (stream consumer deliveryToken streamSeqToken consumerSeqToken
    timestampToken pendingToken : String) : Except String AckAddress := do
  let stream ← tokenField "stream" stream
  let consumer ← tokenField "consumer" consumer
  let delivery ← decimalField "delivery" deliveryToken
  let streamSeq ← decimalField "streamSeq" streamSeqToken
  let consumerSeq ← decimalField "consumerSeq" consumerSeqToken
  let timestamp ← decimalField "timestamp" timestampToken
  let pending ← decimalField "pending" pendingToken
  return {
    stream := stream
    consumer := consumer
    delivery := delivery
    streamSeq := streamSeq
    consumerSeq := consumerSeq
    timestamp := timestamp
    pending := pending
  }

/-- Parse an acknowledgement subject in either ADR-37 form.

The form is selected by token count and the remaining fields are read from
their own positions.  A subject that is not `$JS.ACK`-prefixed, has a token
count that is neither the v1 nine nor at least the v2 eleven, has a
non-decimal numeric field, or names a stream or consumer that is not one
subject token is refused.  The v2 domain, account hash and extension tokens are
opaque and are not validated. -/
def parse (subject : String) : Except String AckAddress := do
  let tokens := subject.splitOn "."
  let fields ←
    match tokens with
    | "$JS" :: "ACK" :: rest => pure rest
    | _ => throw s!"not an acknowledgement subject: expected a $JS.ACK prefix, got {repr subject}"
  match fields with
  | [stream, consumer, delivery, streamSeq, consumerSeq, timestamp, pending] =>
    ofFields stream consumer delivery streamSeq consumerSeq timestamp pending
  | _domain :: _accountHash :: stream :: consumer :: delivery :: streamSeq ::
      consumerSeq :: timestamp :: pending :: _extensions =>
    ofFields stream consumer delivery streamSeq consumerSeq timestamp pending
  | _ =>
    throw s!"acknowledgement subject has {tokens.length} tokens; the v1 form has 9 \
      and the v2 form has at least 11: {repr subject}"

/-- Parse an acknowledgement subject, discarding the failure message. -/
def parse? (subject : String) : Option AckAddress := (parse subject).toOption

end AckAddress

/-! ## Acknowledgement bodies -/

/-- The command an acknowledgement publishes on the delivered message's
acknowledgement subject. -/
inductive AckKind where
  /-- Accept the message. -/
  | ack
  /-- Reject the message and ask for its redelivery. -/
  | nak
  /-- Reject the message and ask for its redelivery after `nanos` nanoseconds.
  The server caps the delay at the consumer's maximum ack wait. -/
  | nakWithDelay (nanos : Nat)
  /-- Keep the message's acknowledgement pending, extending its ack wait. -/
  | inProgress
  /-- Stop delivering the message; it is neither acknowledged nor redelivered. -/
  | term
  deriving Repr, DecidableEq, BEq

/-- The exact body bytes `kind` publishes. -/
def AckKind.body : AckKind → Wire.Bytes
  | .ack => "+ACK".toUTF8
  | .nak => "-NAK".toUTF8
  | .nakWithDelay nanos => ("-NAK {\"delay\": " ++ toString nanos ++ "}").toUTF8
  | .inProgress => "+WPI".toUTF8
  | .term => "+TERM".toUTF8

end Ack
end JetStream
end Nats
