/-
  The JSON body of a pull request.

  A `CONSUMER.MSG.NEXT` request carries one object.  The keys are the
  protocol's spellings — `batch`, `expires`, `no_wait`, `max_bytes`,
  `idle_heartbeat` — and the two durations are integer nanoseconds.  `batch` is
  always written and every absent optional is omitted, because omission leaves
  the server's default in place; `no_wait` is written only when true, since
  false is that default.

  Decoding is the server's parser read backwards: members this record does not
  model are ignored, while a wrong-typed member, a missing `batch`, a `batch`
  below one and a text that is not a JSON object are typed refusals.  A refusal
  names the member and the value it saw, so a caller can tell what the server
  would have refused.  Encoding checks the same batch floor and has no total
  form, so a request that the server would refuse cannot be written as JSON at
  all.

  This is the leaf module that imports `Lean.Data.Json`; the request value and
  the reply's status vocabulary stay in `Nats.JetStream.Fetch` and import no
  JSON library.
-/
import Lean.Data.Json
import Nats.JetStream.Fetch

namespace Nats
namespace JetStream
namespace Fetch

open Lean

namespace FetchRequest

/-- A required member of the request object. -/
private def member (json : Json) (key : String) : Except String Json :=
  match json.getObjVal? key with
  | .ok value => pure value
  | .error _ => throw s!"fetch request has no member {key}"

/-- A nonnegative integer member: a negative value is refused rather than
wrapped to `Nat`, and so is a non-integer number. -/
private def asNat (key : String) (value : Json) : Except String Nat :=
  match value.getNat? with
  | .ok natural => pure natural
  | .error _ =>
    throw s!"fetch request member {key} must be a nonnegative integer, \
      got {value.compress}"

/-- A boolean member. -/
private def asBool (key : String) (value : Json) : Except String Bool :=
  match value.getBool? with
  | .ok boolean => pure boolean
  | .error _ =>
    throw s!"fetch request member {key} must be a boolean, got {value.compress}"

/-- An optional nonnegative integer member; absent is `none`, a present zero is
kept. -/
private def optionalNat (json : Json) (key : String) :
    Except String (Option Nat) :=
  match json.getObjVal? key with
  | .ok value => return some (← asNat key value)
  | .error _ => pure none

/-- An optional boolean member whose absence is the server's `false` default. -/
private def optionalBoolOrFalse (json : Json) (key : String) :
    Except String Bool :=
  match json.getObjVal? key with
  | .ok value => asBool key value
  | .error _ => pure false

/-- Decode a request from a JSON value.

`batch` is required and must be at least one.  The three numeric optionals and
`no_wait` are read when present and left at their defaults when absent; a
member this record does not model is ignored. -/
def ofJson? (json : Json) : Except String FetchRequest := do
  match json.getObj? with
  | .ok _ => pure ()
  | .error _ =>
    throw s!"fetch request must be a JSON object; got {json.compress}"
  let batch ← asNat "batch" (← member json "batch")
  if batch = 0 then
    throw s!"fetch request member batch must be at least 1, got {batch}"
  let expires ← optionalNat json "expires"
  let noWait ← optionalBoolOrFalse json "no_wait"
  let maxBytes ← optionalNat json "max_bytes"
  let idleHeartbeat ← optionalNat json "idle_heartbeat"
  return {
    batch
    expires
    no_wait := noWait
    max_bytes := maxBytes
    idle_heartbeat := idleHeartbeat
  }

/-- Decode a request from a JSON document. -/
def ofJsonString? (text : String) : Except String FetchRequest :=
  Json.parse text >>= ofJson?

/-- One object member, omitted when the value is `none`. -/
private def field (key : String) (value : Option Json) : List (String × Json) :=
  match value with
  | none => []
  | some json => [(key, json)]

/-- Encode a request as a JSON object.

`batch` is always written and must be at least one, so this returns an error
instead of a document the server would refuse.  An absent optional is omitted,
and `no_wait` is written only when true. -/
def toJson? (request : FetchRequest) : Except String Json :=
  if request.batch = 0 then
    throw s!"fetch request member batch must be at least 1, \
      got {request.batch}"
  else
    pure <| Json.mkObj <|
      [("batch", Lean.toJson request.batch)] ++
      field "expires" (request.expires.map Lean.toJson) ++
      (if request.no_wait then [("no_wait", Lean.toJson true)] else []) ++
      field "max_bytes" (request.max_bytes.map Lean.toJson) ++
      field "idle_heartbeat" (request.idle_heartbeat.map Lean.toJson)

instance : FromJson FetchRequest := ⟨ofJson?⟩

end FetchRequest

end Fetch
end JetStream
end Nats
