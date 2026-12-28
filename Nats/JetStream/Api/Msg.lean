/-
  The stream-message delete exchange: the stream-message delete request
  subject (by default `$JS.API.STREAM.MSG.DELETE.{stream}`, or the same route
  under a configured `ApiPrefix`), the request that carries the sequence and
  erase flag, and the typed response.

  A `STREAM.MSG.DELETE` request removes one stored message from a stream by its
  stream sequence.  The stream name is the subject's final token, and a name
  that is not a single subject token is refused rather than concatenated,
  because it would change the subject's token count or inject a wildcard.

  The body carries `seq`, the message's stream sequence, and the optional
  `no_erase` flag.  `seq` is always written as an unsigned decimal number;
  `no_erase` is omitted when it is false and written when it is true, because
  an absent member is the server's `erase` path and a true member its
  `remove` path (`nats-server server/jetstream_api.go`, the
  `STREAM.MSG.DELETE` handler).

  Every response carries a `type` string.  On success the value must be
  `io.nats.jetstream.api.v1.stream_msg_delete_response`; a present `error`
  decides the outcome whatever the type says, because a pre-dispatch failure
  can answer with the generic `io.nats.jetstream.api.v1.system_response` type
  while still being a legitimate failure for this operation.  The success
  shape carries the `success` flag.

  The server's terminal codes for this operation are a missing stream
  `(404, 10059)`, a missing sequence `(400, 10043)` whose description names the
  sequence, a sealed stream `(400, 10109)`, a delete denied or failed store
  call `(500, 10057)`, malformed JSON `(400, 10025)` and a bad request
  `(400, 10003)` (`nats-server server/errors.json`); each is kept whole in the
  `error` result rather than being split into per-code variants.

  `STREAM.MSG.GET` is modeled separately by `Nats.JetStream.Get`; this module
  models only the delete exchange and adds no get definitions.

  The module is pure: it models the JSON on both directions and imports no
  transport.
-/
import Lean.Data.Json
import Nats.Subject
import Nats.JetStream.ApiPrefix
import Nats.JetStream.Api.Error

namespace Nats
namespace JetStream
namespace Api
namespace Msg

open Lean

/-! ## Request subjects -/

namespace MsgDeleteSubject

/-- The `$JS.API.STREAM.MSG.DELETE.{stream}` subject by default, or the same
route under `apiPrefix`.

A stream name is the subject's final token; a name that is not a single
subject token is refused rather than concatenated, because it would change the
subject's token count or inject a wildcard. -/
def delete? (stream : String) (apiPrefix : ApiPrefix := .default) :
    Except String String :=
  if isToken stream then
    pure (apiPrefix.subject s!"STREAM.MSG.DELETE.{stream}")
  else
    throw s!"{stream} is not a stream name: a stream name is a single nonempty subject token"

end MsgDeleteSubject

/-! ## Request bodies -/

/-- A `STREAM.MSG.DELETE` exchange: the request subject, the sequence to remove
and the optional no-erase flag.

`no_erase` defaults to `false`, the server's erase path; a request that sets it
asks the server to remove the message without erasing its content. -/
structure MsgDeleteRequest where
  /-- `$JS.API.STREAM.MSG.DELETE.{stream}` by default, or under the configured
  API prefix. -/
  subject : String
  /-- The stream sequence of the message to delete. -/
  seq : UInt64
  /-- Remove the message without erasing its content when true; erase it when
  false.  The server treats an absent member as false, so the body omits it
  when false. -/
  no_erase : Bool := false
  deriving Repr, DecidableEq, BEq

namespace MsgDeleteRequest

/-- Build a delete request for `stream` at `seq` under `apiPrefix`, refusing a
name that is not a single subject token. -/
def make? (stream : String) (seq : UInt64) (no_erase : Bool := false)
    (apiPrefix : ApiPrefix := .default) :
    Except String MsgDeleteRequest := do
  let subject ← MsgDeleteSubject.delete? stream apiPrefix
  pure { subject, seq, no_erase }

/-- The request body: `seq` as its unsigned decimal number, and `no_erase`
only when it is true.

A `no_erase` of `false` is omitted rather than written, because the server's
erase path is the absent member. -/
def body (request : MsgDeleteRequest) : Json :=
  Json.mkObj <|
    (match request.no_erase with
     | true => [("no_erase", Lean.toJson true)]
     | false => []) ++
    [("seq", Lean.toJson request.seq.toNat)]

end MsgDeleteRequest

/-! ## Response decoding -/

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

/-- A boolean member. -/
private def asBool (label : String) (key : String) (value : Json) : Except String Bool :=
  match value.getBool? with
  | .ok boolean => pure boolean
  | .error _ => throw s!"{label} member {key} must be a boolean, got {value.compress}"

/-- A required boolean member. -/
private def boolMember (label : String) (key : String) (json : Json) : Except String Bool := do
  asBool label key (← member label json key)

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

/-- The stream-message delete response: the server's success flag. -/
structure MsgDeleteResponse where
  /-- Whether the server removed the message. -/
  success : Bool
  deriving Repr, DecidableEq, BEq

/-- A stream-message delete response, or the API error the server reported. -/
inductive MsgDeleteResult where
  /-- The server answered with the operation's success shape. -/
  | ok (response : MsgDeleteResponse)
  /-- The server refused the request or could not carry it out. -/
  | error (error : ApiError)
  deriving Repr, DecidableEq, BEq

namespace MsgDeleteResult

/-- The success `type` value this operation's responses carry. -/
private def responseType : String :=
  "io.nats.jetstream.api.v1.stream_msg_delete_response"

/-- Decode a stream-message delete response.

A present `error` decides the outcome whatever the `type` and `success` say, so
a failure carrying `success: false` is not read as a success.  Otherwise the
`type` must be exactly this operation's success literal and `success` is
decoded; a missing or non-boolean `success` is a refusal, and members this
layer does not model are ignored. -/
def ofJson? (json : Json) : Except String MsgDeleteResult := do
  let (type, error?) ← envelope "stream message delete response" json
  match error? with
  | some apiError => pure (.error apiError)
  | none => do
    if type != responseType then
      throw s!"stream message delete response has type {repr type}, expected {repr responseType}"
    let success ← boolMember "stream message delete response" "success" json
    pure (.ok { success })

/-- Decode a stream-message delete response from a JSON document. -/
def ofJsonString? (text : String) : Except String MsgDeleteResult :=
  Json.parse text >>= ofJson?

end MsgDeleteResult

end Msg
end Api
end JetStream
end Nats
