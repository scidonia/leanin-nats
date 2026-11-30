/-
  The publish acknowledgement a JetStream stream replies with.

  Publishing with acknowledgement is an ordinary request: the client publishes
  the message with a reply subject and the server answers there with a JSON
  object.  The answer is either a storage confirmation or a server error, and
  the reply may carry both the stream name and a zero sequence from the failed
  request.  The `error` member therefore decides the outcome first; a `stream`
  and `seq: 0` beside it do not turn the reply into a success.

  The publish acknowledgement has no `type` discriminator — its published
  schema and the server's response struct carry no top-level `type` key — so the
  decoder neither requires nor validates one, and a `type` member is ignored
  like any other member this record does not model.  `domain`, `val`, `batch`
  and `count` are server extensions this layer does not model and are ignored
  the same way.

  This module owns the publish acknowledgement's JSON.  The acknowledgement
  subject grammar and command bodies live in `Nats.JetStream.Ack.Protocol` and
  stay free of `Lean.Data.Json`.
-/
import Nats.JetStream.Api.Error
import Nats.JetStream.Ack.Protocol

namespace Nats
namespace JetStream
namespace Ack

open Lean

/-- A successful publish acknowledgement: the stream stored the message. -/
structure PubAck where
  /-- The stream that stored the message. -/
  stream : String
  /-- The message's stream sequence. -/
  seq : Nat
  /-- Whether the stream recognized the message as a duplicate within the
  stream's duplicate window.  An absent JSON member means `false`. -/
  duplicate : Bool
  deriving Repr, DecidableEq, BEq

/-- The two outcomes a publish acknowledgement can report. -/
inductive PubAckResult where
  /-- The stream stored the message. -/
  | ok (ack : PubAck)
  /-- The stream refused the publish, or could not store it. -/
  | error (error : ApiError)
  deriving Repr, DecidableEq, BEq

namespace PubAckResult

/-- A required member of the acknowledgement object. -/
private def member (json : Json) (key : String) : Except String Json :=
  match json.getObjVal? key with
  | .ok value => pure value
  | .error _ => throw s!"publish acknowledgement has no member {key}"

/-- A string member. -/
private def asString (key : String) (value : Json) : Except String String :=
  match value.getStr? with
  | .ok string => pure string
  | .error _ =>
    throw s!"publish acknowledgement member {key} must be a string, got {value.compress}"

/-- A nonnegative integer member: a negative value is refused rather than
wrapped to `Nat`. -/
private def asNat (key : String) (value : Json) : Except String Nat :=
  match value.getNat? with
  | .ok natural => pure natural
  | .error _ =>
    throw s!"publish acknowledgement member {key} must be a nonnegative integer, \
      got {value.compress}"

/-- A boolean member. -/
private def asBool (key : String) (value : Json) : Except String Bool :=
  match value.getBool? with
  | .ok boolean => pure boolean
  | .error _ =>
    throw s!"publish acknowledgement member {key} must be a boolean, got {value.compress}"

/-- Decode a publish acknowledgement.

A present `error` is decoded as the failure outcome, whatever else the object
carries.  Otherwise `stream` and `seq` are required and `duplicate` defaults to
`false`.  Members this record does not model, including a `type` member, are
ignored. -/
def ofJson? (json : Json) : Except String PubAckResult := do
  match json.getObj? with
  | .ok _ => pure ()
  | .error _ =>
    throw s!"publish acknowledgement must be a JSON object; got {json.compress}"
  match json.getObjVal? "error" with
  | .ok errorJson =>
    let apiError ←
      match (Lean.fromJson? errorJson : Except String ApiError) with
      | .ok decoded => pure decoded
      | .error message => throw s!"publish acknowledgement error: {message}"
    return .error apiError
  | .error _ =>
    let stream ← asString "stream" (← member json "stream")
    let seq ← asNat "seq" (← member json "seq")
    let duplicate ←
      match json.getObjVal? "duplicate" with
      | .ok value => asBool "duplicate" value
      | .error _ => pure false
    return .ok { stream := stream, seq := seq, duplicate := duplicate }

/-- Decode a publish acknowledgement from a JSON document. -/
def ofJsonString? (text : String) : Except String PubAckResult :=
  Json.parse text >>= ofJson?

instance : FromJson PubAckResult := ⟨ofJson?⟩

end PubAckResult

end Ack
end JetStream
end Nats
