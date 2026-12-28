/-
  The stream-message get exchange: the stream-message get request subject (by
  default `$JS.API.STREAM.MSG.GET.{stream}`, or the same route under a
  configured `ApiPrefix`), the selector a request carries, and the typed
  response.

  A `STREAM.MSG.GET` request reads one stored message from a stream.  Its
  selector names the message in one of four ways: `seq` alone reads that stream
  sequence, `last_by_subj` alone reads the last message stored on the subject,
  `next_by_subj` alone reads the first message on the subject, and `seq` with
  `next_by_subj` reads the first message on the subject after that sequence.
  The server accepts exactly those combinations and refuses an absent selector,
  `seq` with `last_by_subj`, and `last_by_subj` with `next_by_subj`
  (`nats-server server/jetstream_api.go`, the `STREAM.MSG.GET` handler's
  request validation); this model checks the same combinations before a
  request reaches the wire.

  Every response carries a `type` string.  On success the value must be
  `io.nats.jetstream.api.v1.stream_msg_get_response`; a present `error` decides
  the outcome whatever the type says, because a pre-dispatch failure can answer
  with the generic `io.nats.jetstream.api.v1.system_response` type while still
  being a legitimate failure for this operation.  A stored message carries
  `subject`, a `seq` that is an unsigned 64-bit stream sequence, the payload
  `data` and the optional raw header block `hdrs` as standard base64 strings,
  and the store `time` as the server's RFC3339 text (`nats-server
  server/jetstream_api.go` and `server/stream.go`).  The server sends the
  payload and headers as `[]byte` members, which a JSON document writes as
  base64 text, so this module decodes them back to bytes.  An absent `data`
  member is the empty payload and an absent `hdrs` member is no headers.

  The server's terminal codes for this operation are a missing message
  `(404, 10037)`, a missing stream `(404, 10059)` and a malformed request
  `(400, 10003)` (`nats-server server/errors.json`); each keeps the full error
  object in its own variant, and any other API error stays generic rather than
  being guessed into one of them.

  The module is pure: it models the JSON on both directions and imports no
  transport.
-/
import Lean.Data.Json
import Nats.Subject
import Nats.JetStream.ApiPrefix
import Nats.JetStream.Api.Error

namespace Nats
namespace JetStream
namespace Get

open Lean

/-! ## Request subjects -/

namespace GetSubject

/-- The `$JS.API.STREAM.MSG.GET.{stream}` subject by default, or the same route
under `apiPrefix`.

A stream name is the subject's final token; a name that is not a single
subject token is refused rather than concatenated, because it would change the
subject's token count or inject a wildcard. -/
def get? (stream : String) (apiPrefix : ApiPrefix := .default) :
    Except String String :=
  if isToken stream then
    pure (apiPrefix.subject s!"STREAM.MSG.GET.{stream}")
  else
    throw s!"{stream} is not a stream name: a stream name is a single nonempty subject token"

end GetSubject

/-! ## Request selectors -/

/-- How a stream-message get selects the stored message.

Every member is an option so the checked constructor sees the combination the
caller assembled.  The server accepts exactly `seq`, `last_by_subj`,
`next_by_subj`, or `seq` with `next_by_subj`; an absent selector and the two
conflicting pairings are refused. -/
structure GetSelector where
  /-- Read the message at this stream sequence. -/
  seq : Option UInt64 := none
  /-- Read the last message stored on this subject. -/
  last_by_subj : Option String := none
  /-- Read the first message on this subject, after `seq` when it is present. -/
  next_by_subj : Option String := none
  deriving Repr, DecidableEq, BEq

namespace GetSelector

/-- Check the selector's member combination.

The combination is accepted when it names a message and refused when it is
absent or conflicting, with a message naming the members at fault.
`GetRequest.make?` and `GetRequest.body?` both call this, so a request
assembled by direct structure construction cannot encode a combination the
server refuses. -/
def validate? (selector : GetSelector) : Except String GetSelector :=
  if selector.seq.isNone && selector.last_by_subj.isNone && selector.next_by_subj.isNone then
    throw "a stream message get request needs a selector: \
      seq, last_by_subj, next_by_subj, or seq with next_by_subj"
  else if selector.seq.isSome && selector.last_by_subj.isSome then
    throw "a stream message get request cannot combine seq with last_by_subj"
  else if selector.last_by_subj.isSome && selector.next_by_subj.isSome then
    throw "a stream message get request cannot combine last_by_subj with next_by_subj"
  else
    pure selector

end GetSelector

/-! ## Request bodies -/

/-- A stream-message get exchange: the request subject and the selector it
carries. -/
structure GetRequest where
  /-- `$JS.API.STREAM.MSG.GET.{stream}` by default, or under the configured
  API prefix. -/
  subject : String
  /-- How the stored message is selected. -/
  selector : GetSelector
  deriving Repr, DecidableEq, BEq

namespace GetRequest

/-- Build a get request for `stream` under `apiPrefix`, refusing a name that is
not a single subject token and a selector whose members the server refuses. -/
def make? (stream : String) (selector : GetSelector)
    (apiPrefix : ApiPrefix := .default) : Except String GetRequest := do
  let subject ← GetSubject.get? stream apiPrefix
  let selector ← GetSelector.validate? selector
  pure { subject, selector }

/-- The request body: a JSON object carrying only the selector members that
are present.

The selector is checked again here, so a directly constructed request cannot
encode a refused combination.  `seq` is written as its unsigned decimal
number; a member that is `none` is omitted rather than written as `null`. -/
def body? (request : GetRequest) : Except String Json := do
  let selector ← GetSelector.validate? request.selector
  let members : List (String × Json) :=
    (match selector.seq with
     | some seq => [("seq", Lean.toJson seq.toNat)]
     | none => []) ++
    (match selector.last_by_subj with
     | some subject => [("last_by_subj", Lean.toJson subject)]
     | none => []) ++
    (match selector.next_by_subj with
     | some subject => [("next_by_subj", Lean.toJson subject)]
     | none => [])
  pure (Json.mkObj members)

end GetRequest

/-! ## Standard base64 -/

/-- The six-bit value of a standard-alphabet base64 character: `A`–`Z` are
0–25, `a`–`z` are 26–51, `0`–`9` are 52–61, and `+` and `/` are 62 and 63.
Anything else, including the padding character and whitespace, is not an
alphabet character. -/
private def base64Value? (c : Char) : Option Nat :=
  if 'A' ≤ c && c ≤ 'Z' then
    some (c.toNat - 'A'.toNat)
  else if 'a' ≤ c && c ≤ 'z' then
    some (c.toNat - 'a'.toNat + 26)
  else if '0' ≤ c && c ≤ '9' then
    some (c.toNat - '0'.toNat + 52)
  else if c == '+' then
    some 62
  else if c == '/' then
    some 63
  else
    none

/-- The six-bit value of one base64 character, naming the text it came from
when the character is outside the alphabet. -/
private def base64Sextet (label : String) (c : Char) : Except String Nat :=
  match base64Value? c with
  | some value => pure value
  | none =>
    throw s!"{label} is not standard base64: {repr c} is not an alphabet character"

/-- Decode one four-character group.

`=` is only a padding character at the end: it may stand for the final one or
two sextets, and the unused bits of the last data sextet must be zero, so only
the canonical padded spelling of a byte sequence is accepted. -/
private def base64Quad (label : String) (a b c d : Char) : Except String (List UInt8) := do
  if d == '=' then
    if c == '=' then
      let a ← base64Sextet label a
      let b ← base64Sextet label b
      if b % 16 != 0 then
        throw s!"{label} is not standard base64: the final sextet carries non-zero tail bits"
      pure [UInt8.ofNat ((a <<< 2) ||| (b >>> 4))]
    else
      let a ← base64Sextet label a
      let b ← base64Sextet label b
      let c ← base64Sextet label c
      if c % 4 != 0 then
        throw s!"{label} is not standard base64: the final sextet carries non-zero tail bits"
      pure [UInt8.ofNat ((a <<< 2) ||| (b >>> 4)),
        UInt8.ofNat ((b <<< 4) ||| (c >>> 2))]
  else if c == '=' then
    throw s!"{label} is not standard base64: padding is misplaced"
  else
    let a ← base64Sextet label a
    let b ← base64Sextet label b
    let c ← base64Sextet label c
    let d ← base64Sextet label d
    pure [UInt8.ofNat ((a <<< 2) ||| (b >>> 4)),
      UInt8.ofNat ((b <<< 4) ||| (c >>> 2)),
      UInt8.ofNat ((c <<< 6) ||| d)]

/-- Decode the four-character groups of a standard-base64 text, appending their
bytes to `bytes`.

The empty text is the empty byte sequence.  A text whose length is not a
multiple of four, padding before the final group, and any character outside
the alphabet are refusals. -/
private def base64Chars (label : String) (bytes : ByteArray) :
    List Char → Except String ByteArray
  | [] => pure bytes
  | a :: b :: c :: d :: rest => do
    if (c == '=' || d == '=') && !rest.isEmpty then
      throw s!"{label} is not standard base64: padding is not in the final group"
    let group ← base64Quad label a b c d
    base64Chars label (group.foldl ByteArray.push bytes) rest
  | _ =>
    throw s!"{label} is not standard base64: the encoded length is not a multiple of four"

/-- Decode a standard-base64 text to the bytes it spells.

`label` names the member the text came from, so a refusal says which member was
malformed.  The empty text decodes to empty bytes. -/
private def base64Bytes? (label : String) (text : String) : Except String ByteArray :=
  base64Chars label ByteArray.empty text.toList

/-! ## Response members -/

/-- A member of a response object, by its wire key. -/
private def member (label : String) (json : Json) (key : String) : Except String Json :=
  match json.getObjVal? key with
  | .ok value => pure value
  | .error _ => throw s!"{label} has no member {key}"

/-- A string member. -/
private def asString (label : String) (key : String) (value : Json) : Except String String :=
  match value.getStr? with
  | .ok string => pure string
  | .error _ => throw s!"{label} member {key} must be a string, got {value.compress}"

/-- A required string member. -/
private def stringMember (label : String) (key : String) (json : Json) : Except String String := do
  asString label key (← member label json key)

/-- An unsigned 64-bit integer member.

A value outside the `UInt64` range is a typed refusal rather than a wrap: a
wrapped sequence would name a different message than the server sent. -/
private def asUInt64 (label : String) (key : String) (value : Json) : Except String UInt64 :=
  match value.getNat? with
  | .ok natural =>
    if natural < UInt64.size then
      pure (UInt64.ofNat natural)
    else
      throw s!"{label} member {key} {natural} is outside the UInt64 range 0..{UInt64.size - 1}"
  | .error _ =>
    throw s!"{label} member {key} must be an unsigned integer, got {value.compress}"

/-- A required unsigned 64-bit integer member. -/
private def uint64Member (label : String) (key : String) (json : Json) : Except String UInt64 := do
  asUInt64 label key (← member label json key)

/-- A member decoded by its type's `FromJson` instance, with the key named in
a failure. -/
private def asDecoded [FromJson α] (label : String) (key : String) (value : Json) :
    Except String α :=
  match fromJson? value with
  | .ok decoded => pure decoded
  | .error message => throw s!"{label} member {key}: {message}"

/-- A required member decoded by its type's `FromJson` instance. -/
private def decodedMember [FromJson α] (label : String) (key : String) (json : Json) :
    Except String α := do
  asDecoded label key (← member label json key)

/-- An optional base64 member: absent is `none`, and a present member must be a
string carrying a canonical standard-base64 text. -/
private def optionalBase64 (label : String) (json : Json) (key : String) :
    Except String (Option ByteArray) :=
  match json.getObjVal? key with
  | .ok value =>
    match value.getStr? with
    | .ok text => do
      let bytes ← base64Bytes? s!"{label} member {key}" text
      pure (some bytes)
    | .error _ =>
      throw s!"{label} member {key} must be a base64 string, got {value.compress}"
  | .error _ => pure none

/-! ## Stored messages -/

/-- A stored message as `STREAM.MSG.GET` returns it.

The payload and header members are base64 JSON strings on the wire and stay
bytes here; the header block keeps the server's raw header bytes, and `time`
keeps the server's RFC3339 text unchanged. -/
structure StoredMessage where
  /-- The subject the message was published on. -/
  subject : String
  /-- The message's stream sequence. -/
  seq : UInt64
  /-- The message payload. -/
  data : ByteArray
  /-- The message headers, when it carries any. -/
  hdrs : Option ByteArray
  /-- The server-side store time, as the server's RFC3339 text. -/
  time : String
  deriving DecidableEq, BEq

namespace StoredMessage

/-- Decode a stored message from its `message` object.

`subject`, `seq` and `time` are required.  An absent `data` member is the empty
payload and an absent `hdrs` member is no headers; a present byte member must
be a canonical standard-base64 text.  Members this record does not model are
ignored. -/
def ofJson? (json : Json) : Except String StoredMessage := do
  match json.getObj? with
  | .ok _ => pure ()
  | .error _ => throw s!"stored message must be a JSON object; got {json.compress}"
  let subject ← stringMember "stored message" "subject" json
  let seq ← uint64Member "stored message" "seq" json
  let data ←
    match (← optionalBase64 "stored message" json "data") with
    | some bytes => pure bytes
    | none => pure ByteArray.empty
  let hdrs ← optionalBase64 "stored message" json "hdrs"
  let time ← stringMember "stored message" "time" json
  pure { subject, seq, data, hdrs, time }

/-- Decode a stored message from a JSON document. -/
def ofJsonString? (text : String) : Except String StoredMessage :=
  Json.parse text >>= ofJson?

instance : FromJson StoredMessage := ⟨ofJson?⟩

end StoredMessage

/-! ## Response decoding -/

/-- The typed outcome of a stream-message get response.

The three terminal statuses keep the full server error object, and an API
failure outside those classifications stays `apiError` rather than being
guessed into one of them. -/
inductive GetResponse where
  /-- The stored message. -/
  | success (message : StoredMessage)
  /-- No message matched the selector: the server's `(404, 10037)`. -/
  | noMessageFound (error : ApiError)
  /-- The named stream does not exist: the server's `(404, 10059)`. -/
  | streamNotFound (error : ApiError)
  /-- The request was malformed: the server's `(400, 10003)`. -/
  | badRequest (error : ApiError)
  /-- Any other API failure. -/
  | apiError (error : ApiError)
  deriving DecidableEq, BEq

namespace GetResponse

/-- The success `type` value this operation's responses carry. -/
private def responseType : String :=
  "io.nats.jetstream.api.v1.stream_msg_get_response"

/-- Read a response envelope: the `type` the server stamped on it and, when
the object carries an `error` member, the decoded failure.

The `type` must be a string on every response.  Its value is returned rather
than compared here, because a pre-dispatch failure can carry the generic
`io.nats.jetstream.api.v1.system_response` type that is still this operation's
legitimate failure. -/
private def envelope (label : String) (json : Json) :
    Except String (String × Option ApiError) := do
  match json.getObj? with
  | .ok _ => pure ()
  | .error _ => throw s!"{label} must be a JSON object; got {json.compress}"
  let type ← stringMember label "type" json
  let error? ←
    match json.getObjVal? "error" with
    | .ok errorJson =>
      match (fromJson? errorJson : Except String ApiError) with
      | .ok decoded => pure (some decoded)
      | .error message => throw s!"{label} error: {message}"
    | .error _ => pure none
  pure (type, error?)

/-- Classify an API failure by the server's exact status pair.

Only `(404, 10037)`, `(404, 10059)` and `(400, 10003)` are this operation's
terminal outcomes; every other failure, including one that matches a code but
not its `err_code`, stays generic. -/
private def classify (error : ApiError) : GetResponse :=
  if error.code == 404 && error.err_code == some 10037 then
    .noMessageFound error
  else if error.code == 404 && error.err_code == some 10059 then
    .streamNotFound error
  else if error.code == 400 && error.err_code == some 10003 then
    .badRequest error
  else
    .apiError error

/-- Decode a stream-message get response.

A present `error` decides the outcome whatever the `type` says, and its exact
status pair selects the terminal variant.  Without an error, the `type` must be
exactly this operation's success literal and the `message` object is decoded. -/
def ofJson? (json : Json) : Except String GetResponse := do
  let (type, error?) ← envelope "stream message get response" json
  match error? with
  | some error => pure (classify error)
  | none => do
    if type != responseType then
      throw s!"stream message get response has type {repr type}, expected {repr responseType}"
    let message : StoredMessage ← decodedMember "stream message get response" "message" json
    pure (.success message)

/-- Decode a stream-message get response from a JSON document. -/
def ofJsonString? (text : String) : Except String GetResponse :=
  Json.parse text >>= ofJson?

end GetResponse

end Get
end JetStream
end Nats
