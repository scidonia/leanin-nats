/-
  The error object a JetStream API response carries under its `error` member.

  Every JetStream API response can fail the same way: an `error` object with an
  HTTP-like `code`, an optional JetStream-specific `err_code`, and an optional
  human-readable `description`.  One type and one decoder serve the stream and
  consumer administration responses and the publish acknowledgement, so the
  error envelope is read the same way whichever operation produced it.

  `err_code` is a `UInt16` on the wire.  A number outside that range is a typed
  decode failure rather than a wrap: a wrapped value would name a different
  error than the server sent.

  The server adds members to this object between releases, so a member this
  record does not name is skipped whole, while a modeled member with the wrong
  type, and a JSON text that is not an object, are errors.  `code` is required;
  `err_code` and `description` are optional and only a present member's type is
  checked.
-/
import Lean.Data.Json

namespace Nats
namespace JetStream

open Lean

/-- A server-side JetStream API error. -/
structure ApiError where
  /-- The HTTP-like status code of the failure. -/
  code : Int
  /-- The JetStream-specific error code, when the server sends one. -/
  err_code : Option UInt16
  /-- A human-readable description of the failure, when the server sends one. -/
  description : Option String
  deriving Repr, DecidableEq, BEq

namespace ApiError

/-- A member of the error object, by its wire key. -/
private def member (json : Json) (key : String) : Except String Json :=
  match json.getObjVal? key with
  | .ok value => pure value
  | .error _ => throw s!"API error has no member {key}"

/-- A signed integer member. -/
private def asInt (key : String) (value : Json) : Except String Int :=
  match value.getInt? with
  | .ok integer => pure integer
  | .error _ => throw s!"API error member {key} must be an integer, got {value.compress}"

/-- A nonnegative integer member: a negative value is refused rather than
wrapped to `Nat`. -/
private def asNat (key : String) (value : Json) : Except String Nat :=
  match value.getNat? with
  | .ok natural => pure natural
  | .error _ =>
    throw s!"API error member {key} must be a nonnegative integer, got {value.compress}"

/-- A string member. -/
private def asString (key : String) (value : Json) : Except String String :=
  match value.getStr? with
  | .ok string => pure string
  | .error _ => throw s!"API error member {key} must be a string, got {value.compress}"

/-- The largest `err_code` a `UInt16` holds. -/
def maxErrCode : Nat := 65535

/-- Decode an error object.

`code` is required.  `err_code` is decoded as a number in the `UInt16` range,
and `description` as a string; either may be absent.  A member this record does
not model is ignored. -/
def ofJson? (json : Json) : Except String ApiError := do
  match json.getObj? with
  | .ok _ => pure ()
  | .error _ => throw s!"API error must be a JSON object; got {json.compress}"
  let code ← asInt "code" (← member json "code")
  let err_code ←
    match json.getObjVal? "err_code" with
    | .ok value => do
      let number ← asNat "err_code" value
      if number > maxErrCode then
        throw s!"API error member err_code {number} is outside the UInt16 range 0..{maxErrCode}"
      else
        pure (some (UInt16.ofNat number))
    | .error _ => pure none
  let description ←
    match json.getObjVal? "description" with
    | .ok value => pure (some (← asString "description" value))
    | .error _ => pure none
  return { code := code, err_code := err_code, description := description }

/-- Decode an error object from a JSON document. -/
def ofJsonString? (text : String) : Except String ApiError :=
  Json.parse text >>= ofJson?

/-- Encode an error as an error object carrying only the members this record
holds. -/
def toJson (error : ApiError) : Json :=
  Json.mkObj <|
    [("code", Lean.toJson error.code)] ++
    (match error.err_code with
     | some code => [("err_code", Lean.toJson code.toNat)]
     | none => []) ++
    (match error.description with
     | some text => [("description", Lean.toJson text)]
     | none => [])

instance : ToJson ApiError := ⟨toJson⟩

instance : FromJson ApiError := ⟨ofJson?⟩

end ApiError

end JetStream
end Nats
