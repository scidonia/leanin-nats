/-
  The JetStream direct-get exchange: the direct-get request subject (by
  default `$JS.API.DIRECT.GET.{stream}`, or the same route under a configured
  `ApiPrefix`), the selector a request carries, its body, and the raw response
  message a direct-enabled stream answers with.

  Direct get reads a stored message from a stream's storage layer without the
  stream-leader round trip `STREAM.MSG.GET` takes.  A stream answers
  `$JS.API.DIRECT.GET.{stream}` only while its `allow_direct` flag is set; the
  server subscribes a direct-get handler for such a stream, while a stream
  whose `allow_direct` is false and a stream that does not exist have no
  `DIRECT.GET` subscription, so the request layer reports
  `RequestError.noResponders` rather than this module's response decoder
  producing a status.  If a 503 header does reach the decoder, it stays
  `.status`.

  The request selector names a message the way `STREAM.MSG.GET` does, and adds
  `batch` for reading several messages in one exchange.  A `seq` with
  `last_by_subj`, a `last_by_subj` with `next_by_subj`, a `last_by_subj` with a
  batch, an absent selector, and a batch below 1 are refused by the server's
  direct-get validation with status 408; this model checks the same
  combinations before a request reaches the wire, like `GetSelector`.  `no_wait`
  is deliberately not modeled: the server's direct-get request type has no
  `no_wait` member (that flag belongs to `CONSUMER.MSG.NEXT` and is ignored on
  direct get), so a client cannot send it here rather than having it silently
  accepted as an inert member.

  The server's direct-get request type `JSApiMsgGetRequest`
  (`nats-server server/jetstream_api.go:830-852`) also carries `max_bytes`,
  `start_time`, `multi_last`, `up_to_seq`, `up_to_time` and `no_hdr`; those
  members stay unmodeled and are not sent.  The convenience request subject
  `$JS.API.DIRECT.GET.{stream}.{last_by_subj}`, which selects the last message
  on a subject through the subject suffix instead of the body, is documented
  here but not modeled as a second builder: this module's request shape always
  names the stream and puts its selector in the body.

  A direct-get answer is not a JSON document.  The message itself carries the
  stored payload in its body and the message's metadata in its header block:
  `Nats-Stream`, `Nats-Subject`, `Nats-Sequence` (an unsigned decimal uint64)
  and `Nats-Time-Stamp` are required, while `Nats-Num-Pending` and
  `Nats-Last-Sequence` are optional uint64 decimals.  The response's full
  header block is kept, so stored user headers travel beside the server's
  metadata.  A missing header block or a missing, non-UTF8 or non-decimal
  required metadata field is a malformed response (`Except String`), never a
  success with an invented default.  Keys are matched byte for byte and a
  duplicate key resolves to its last occurrence in wire order, because the
  server appends its `Nats-*` metadata after the stored message's own headers,
  so a stored header that repeats a metadata key is superseded by the server's
  metadata.
  The status line, when present, is classified: status 404 with the exact
  description `Message Not Found` is `.noMessageFound`; status 408 with `Bad
  Request`, `Empty Request` or `Malformed Request` is `.badRequest`; status 204
  is `.endOfBatch`; any other status, including a 404 with another
  description, is `.status` with its code and exact description bytes
  preserved.  The direct-get handler (`nats-server server/jetstream_api.go`,
  the `DIRECT.GET` handler around lines 6198-6590) answers a batch request
  with one message per stored message followed by a terminal 204 end-of-batch
  status; this decoder classifies one response message at a time and the
  caller collects the batch.

  The module is pure: it models the request JSON and decodes a delivered
  message and its header block, and imports no transport or IO.
-/
import Lean.Data.Json
import Nats.Subject
import Nats.JetStream.ApiPrefix
import Nats.Msg
import Nats.Headers
import Nats.Wire

namespace Nats
namespace JetStream
namespace Api
namespace Direct

open Lean
open Nats.Wire

/-! ## Request subjects -/

namespace DirectSubject

/-- The `$JS.API.DIRECT.GET.{stream}` subject by default, or the same route
under `apiPrefix`.

A stream name is the subject's final token; a name that is not a single
subject token is refused rather than concatenated, because it would change the
subject's token count or inject a wildcard.  The server's alternate
`$JS.API.DIRECT.GET.{stream}.{last_by_subj}` form is not built here. -/
def get? (stream : String) (apiPrefix : ApiPrefix := .default) :
    Except String String :=
  if isToken stream then
    pure (apiPrefix.subject s!"DIRECT.GET.{stream}")
  else
    throw s!"{stream} is not a stream name: a stream name is a single nonempty subject token"

end DirectSubject

/-! ## Request selectors -/

/-- How a direct-get request selects the stored message or messages.

Every member is an option so the checked constructor sees the combination the
caller assembled.  `seq`, `last_by_subj` and `next_by_subj` select like
`STREAM.MSG.GET`; `batch` asks for several messages in one exchange.  An
absent selector, a `seq` with `last_by_subj`, a `last_by_subj` with
`next_by_subj`, a `last_by_subj` with a batch, and a batch below 1 are refused
by the server's direct-get validation and by this model before the wire.
`no_wait` is not a member: the server's direct-get request type has none. -/
structure DirectGetSelector where
  /-- Read the message at this stream sequence. -/
  seq : Option UInt64 := none
  /-- Read the last message stored on this subject. -/
  last_by_subj : Option String := none
  /-- Read the first message on this subject, after `seq` when it is present. -/
  next_by_subj : Option String := none
  /-- Read up to this many messages, ending with a 204 end-of-batch status. -/
  batch : Option Nat := none
  deriving Repr, DecidableEq, BEq

namespace DirectGetSelector

/-- Check the selector's member combination.

The combination is accepted when it names at least one message and is refused
when it is absent, conflicting, or carries a batch below 1, with a message
naming the members at fault.  `DirectGetRequest.make?` and
`DirectGetRequest.body?` both call this, so a request assembled by direct
structure construction cannot encode a combination the server refuses. -/
def validate? (selector : DirectGetSelector) : Except String DirectGetSelector :=
  if selector.seq.isNone && selector.last_by_subj.isNone && selector.next_by_subj.isNone then
    throw "a direct get request needs a selector: \
      seq, last_by_subj, next_by_subj, or seq with next_by_subj"
  else if selector.seq.isSome && selector.last_by_subj.isSome then
    throw "a direct get request cannot combine seq with last_by_subj"
  else if selector.last_by_subj.isSome && selector.next_by_subj.isSome then
    throw "a direct get request cannot combine last_by_subj with next_by_subj"
  else if selector.last_by_subj.isSome && selector.batch.isSome then
    throw "a direct get request cannot combine last_by_subj with batch"
  else
    match selector.batch with
    | some batch =>
      if batch < 1 then
        throw "a direct get request batch must be at least 1"
      else
        pure selector
    | none => pure selector

end DirectGetSelector

/-! ## Request bodies -/

/-- A direct-get exchange: the request subject and the selector it carries. -/
structure DirectGetRequest where
  /-- `$JS.API.DIRECT.GET.{stream}` by default, or under the configured API
  prefix. -/
  subject : String
  /-- How the stored message or messages are selected. -/
  selector : DirectGetSelector
  deriving Repr, DecidableEq, BEq

namespace DirectGetRequest

/-- Build a direct-get request for `stream` under `apiPrefix`, refusing a name
that is not a single subject token and a selector the server refuses. -/
def make? (stream : String) (selector : DirectGetSelector)
    (apiPrefix : ApiPrefix := .default) :
    Except String DirectGetRequest := do
  let subject ← DirectSubject.get? stream apiPrefix
  let selector ← DirectGetSelector.validate? selector
  pure { subject, selector }

/-- The request body: a JSON object carrying only the selector members that
are present.

The selector is checked again here, so a directly constructed request cannot
encode a refused combination.  `seq` and `batch` are written as unsigned
decimal numbers; a member that is `none` is omitted rather than written as
`null`. -/
def body? (request : DirectGetRequest) : Except String Json := do
  let selector ← DirectGetSelector.validate? request.selector
  let members : List (String × Json) :=
    (match selector.seq with
     | some seq => [("seq", Lean.toJson seq.toNat)]
     | none => []) ++
    (match selector.last_by_subj with
     | some subject => [("last_by_subj", Lean.toJson subject)]
     | none => []) ++
    (match selector.next_by_subj with
     | some subject => [("next_by_subj", Lean.toJson subject)]
     | none => []) ++
    (match selector.batch with
     | some batch => [("batch", Lean.toJson batch)]
     | none => [])
  pure (Json.mkObj members)

end DirectGetRequest

/-! ## Response messages -/

/-- The last value under `name` in wire order.

Keys are compared byte for byte against `name`, and a duplicate key resolves
to its last occurrence: the server appends its `Nats-*` metadata after the
stored message's own headers, so stored headers that repeat a metadata key do
not displace the server's value. -/
private def headerValue? (fields : List (View × View)) (name : String) : Option View :=
  match fields with
  | [] => none
  | (key, value) :: rest =>
    match headerValue? rest name with
    | some last => some last
    | none => if viewEqString key name then some value else none

/-- A required string metadata header. -/
private def textHeader (fields : List (View × View)) (name : String) : Except String String :=
  match headerValue? fields name with
  | none => throw s!"a direct get response has no {name} header"
  | some value =>
    match viewText? value with
    | some text => pure text
    | none => throw s!"a direct get response's {name} header is not UTF-8 text"

/-- The unsigned 64-bit value a decimal view spells.

A value outside the `UInt64` range is a refusal rather than a wrap: a wrapped
sequence would name a different message than the server sent. -/
private def uint64OfDecimal (label : String) (value : View) : Except String UInt64 :=
  match decimalView? value with
  | none => throw s!"{label} is not an unsigned decimal integer: {repr value}"
  | some n =>
    if n < UInt64.size then
      pure (UInt64.ofNat n)
    else
      throw s!"{label} {n} is outside the UInt64 range 0..{UInt64.size - 1}"

/-- A required decimal metadata header. -/
private def requiredUInt64 (fields : List (View × View)) (name : String) :
    Except String UInt64 :=
  match headerValue? fields name with
  | none => throw s!"a direct get response has no {name} header"
  | some value => uint64OfDecimal s!"a direct get response's {name} header" value

/-- An optional decimal metadata header: absent is `none`, and a present one
must spell an unsigned 64-bit decimal. -/
private def optionalUInt64 (fields : List (View × View)) (name : String) :
    Except String (Option UInt64) :=
  match headerValue? fields name with
  | none => pure none
  | some value => do
    let parsed ← uint64OfDecimal s!"a direct get response's {name} header" value
    pure (some parsed)

/-- A stored message as a direct-get response returns it.

The four required metadata headers bind the stream, subject, sequence and
store time; the optional pending count and last sequence are `none` when the
server omits them.  `data` is the message's payload bytes and `headers` keeps
the response's full header block, so stored user headers travel beside the
`Nats-*` metadata. -/
structure DirectMessage where
  /-- The stream the message is stored in. -/
  stream : String
  /-- The subject the message was published on. -/
  subject : String
  /-- The message's stream sequence. -/
  seq : UInt64
  /-- The server-side store time, as the server's text. -/
  time : String
  /-- The number of messages pending after this one, when reported. -/
  num_pending : Option UInt64 := none
  /-- The stream's last sequence when the message was read, when reported. -/
  last_sequence : Option UInt64 := none
  /-- The message payload. -/
  data : ByteArray
  /-- The response's full header block. -/
  headers : Option Headers.HeaderBlock := none
  deriving Repr, BEq

namespace DirectMessage

/-- Decode a direct-get success message from a delivered `Nats.Msg`.

The message must carry a header block with `Nats-Stream`, `Nats-Subject`,
`Nats-Time-Stamp` (UTF-8 text) and `Nats-Sequence` (an unsigned uint64
decimal); `Nats-Num-Pending` and `Nats-Last-Sequence`, when present, must also
be unsigned uint64 decimals.  The payload becomes `data` and the header block
is kept whole, including stored user headers. -/
def ofMessage? (message : Nats.Msg) : Except String DirectMessage := do
  let block ←
    match message.headers with
    | some block => pure block
    | none => throw "a direct get response carries no header block"
  let fields := block.fields
  let stream ← textHeader fields "Nats-Stream"
  let subject ← textHeader fields "Nats-Subject"
  let seq ← requiredUInt64 fields "Nats-Sequence"
  let time ← textHeader fields "Nats-Time-Stamp"
  let num_pending ← optionalUInt64 fields "Nats-Num-Pending"
  let last_sequence ← optionalUInt64 fields "Nats-Last-Sequence"
  pure
    { stream := stream
      subject := subject
      seq := seq
      time := time
      num_pending := num_pending
      last_sequence := last_sequence
      data := message.payload.toByteArray
      headers := message.headers }

end DirectMessage

/-! ## Response outcomes -/

/-- The typed outcome of one direct-get response message.

A message without a status line is a `.success` decoded into `DirectMessage`.
A present status line selects `.noMessageFound` for 404 `Message Not Found`,
`.badRequest` for 408 `Bad Request`, `Empty Request` or `Malformed Request`,
`.endOfBatch` for 204, and `.status` for any other status, keeping the full
status code and exact description bytes. -/
inductive DirectGetResponse where
  /-- A stored message. -/
  | success (message : DirectMessage)
  /-- No message matched: status 404 with description `Message Not Found`. -/
  | noMessageFound (status : Headers.HeaderStatus)
  /-- The request was refused: status 408 with a direct-get validation description. -/
  | badRequest (status : Headers.HeaderStatus)
  /-- The batch ended: status 204. -/
  | endOfBatch (status : Headers.HeaderStatus)
  /-- Any other status, preserving code and exact description bytes. -/
  | status (status : Headers.HeaderStatus)
  deriving Repr, BEq

namespace DirectGetResponse

/-- Whether a status description is exactly `text`. -/
private def descriptionIs (status : Headers.HeaderStatus) (text : String) : Bool :=
  viewText? status.description == some text

/-- Classify a response's status line.

A 404 is `.noMessageFound` only for the exact description `Message Not Found`;
a 408 is `.badRequest` only for one of the server's direct-get validation
descriptions `Bad Request`, `Empty Request` and `Malformed Request`; a 204 is
`.endOfBatch`; every other status stays `.status`. -/
def classify (status : Headers.HeaderStatus) : DirectGetResponse :=
  if status.code == 404 && descriptionIs status "Message Not Found" then
    .noMessageFound status
  else if status.code == 408 &&
      (descriptionIs status "Bad Request" || descriptionIs status "Empty Request" ||
        descriptionIs status "Malformed Request") then
    .badRequest status
  else if status.code == 204 then
    .endOfBatch status
  else
    .status status

/-- Classify one direct-get response message.

A present status header decides the outcome; without one the message must
decode as a `DirectMessage` success, and a malformed success message is a
refusal rather than a status. -/
def ofMessage? (message : Nats.Msg) : Except String DirectGetResponse := do
  match message.headers with
  | none => throw "a direct get response carries no header block"
  | some block =>
    match block.status with
    | some headerStatus => pure (classify headerStatus)
    | none => pure (.success (← DirectMessage.ofMessage? message))

end DirectGetResponse

end Direct
end Api
end JetStream
end Nats
