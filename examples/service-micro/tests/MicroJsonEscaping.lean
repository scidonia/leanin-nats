/-
  A standalone check that the `INFO` response is valid JSON when a string
  field carries a control character.

  `Micro.build` validates the name (1 to 64 chars from [A-Za-z0-9_-]) and the
  version (semantic version); description, metadata and endpoint fields take
  arbitrary `String` values.  U+0008 is the reported case: JSON writes it
  as the four hex digits of `\u0008`, and an escape carrying only two (`\u08`)
  is not JSON at all.  This check therefore asks for `$SRV.INFO`, parses the
  answer with `Lean.Json.parse`, and compares the parsed metadata with the
  object whose single member has both its key and its value carrying U+0008.
  It also compares the other INFO fields that carry the same character, so a
  response that drops or mangles it anywhere fails.

  `$SRV.INFO` is requested on a LeanIn connection of its own, distinct from the
  connection serving the service: the responder's connection advertises
  `echo:false`, so a publication from it cannot reach its own subscription.

  Run from this package against a broker already listening on the port given
  as the first argument:

      nats-server -a 127.0.0.1 -p 4222 &
      lake build micro-json-escaping
      ./.lake/build/bin/micro-json-escaping 4222

  The harness runs the same check as its SM7 scenario, starting and removing the
  broker itself:

      nix develop -c bash examples/service-micro/scripts/test.sh SM7

  The check prints one `PASS` or `FAIL` line and exits 0 or 1; it exits 2 when
  no broker port is given.  It needs no clock beyond a fixed one and no state
  beyond the broker's.
-/
import TransportBridge
import Nats.Service.Micro
import Lean.Data.Json

open TransportBridge
open Nats.Service

namespace MicroJsonEscaping

/-! ## The U+0008-bearing definition -/

/-- U+0008, which JSON must write as `\u0008`. -/
def backspace : Char := Char.ofNat 0x08

/-- `text` followed by U+0008. -/
def withBackspace (text : String) : String :=
  text ++ String.singleton backspace

/-- The metadata key the check compares. -/
def metadataKey : String := withBackspace "regi" ++ "on"

/-- The metadata value the check compares. -/
def metadataValue : String := withBackspace "we" ++ "st"

/-- The endpoint metadata key the check compares. -/
def endpointMetadataKey : String := withBackspace "kin" ++ "d"

/-- The endpoint metadata value the check compares. -/
def endpointMetadataValue : String := withBackspace "ech" ++ "o"

/-- The endpoint name the check compares. -/
def endpointName : String := withBackspace "endpoin" ++ "t"

/-- The endpoint's subject: a plain exact key, because it is also the key the
responder subscribes to and must be a valid NATS subject. -/
def endpointSubject : String := "escape.work"

/-- A contract that takes every payload and makes no promise about the
response, which is all the encoder check needs of the handler.  It is an
`abbrev` so the answer's `True` obligation reduces without unfolding a plain
definition. -/
abbrev anyContract : Contract :=
  { accepts := fun _ => true
    relates := fun _ _ _ => True }

/-- The definition `INFO` describes.  The service name stays a valid subject
token and the version a valid semantic version because `Micro.build` checks
both; every remaining field that reaches only JSON carries U+0008. -/
def definition : Micro.Definition where
  name := "escape-micro"
  version := "1.2.3"
  description := withBackspace "a description" ++ " with a control character"
  metadata := [(metadataKey, metadataValue)]
  endpoints := [{
    name := endpointName
    metadata := [(endpointMetadataKey, endpointMetadataValue)]
    handler := {
      subject := endpointSubject
      contract := anyContract
      respond := fun payload _ _ =>
        pure ⟨{ headers := none, bytes := payload }, trivial⟩
    }
  }]

/-- A fixed wall clock: 2025-12-05T00:00:00Z.  The monotonic clock is never
read here because no endpoint request runs. -/
def fixedClock : Micro.Clock where
  wallNow := pure (1764892800 : Std.Time.Timestamp)
  monotonicNanos := pure 0

/-! ## Assertions -/

/-- A condition the check requires, with the message a line reports. -/
def ensure (condition : Bool) (message : String) : Except String Unit :=
  if condition then .ok () else .error message

/-- `actual` equals `expected`. -/
def expectString (label expected actual : String) : Except String Unit :=
  ensure (expected = actual) s!"{label}: expected {repr expected}, got {repr actual}"

/-- The named member of a JSON object. -/
def member (label : String) (json : Lean.Json) (key : String) : Except String Lean.Json :=
  match json.getObjVal? key with
  | .ok value => .ok value
  | .error error => .error s!"{label}.{key}: {error}"

/-- The named member as a string. -/
def stringMember (label : String) (json : Lean.Json) (key : String) : Except String String := do
  let value ← member label json key
  value.getStr?

/-- The named member as an array. -/
def arrayMember (label : String) (json : Lean.Json) (key : String) :
    Except String (Array Lean.Json) := do
  let value ← member label json key
  value.getArr?

/-- The named member as the string `expected`. -/
def expectField (label : String) (expected : String) (json : Lean.Json) (key : String) :
    Except String Unit := do
  expectString label expected (← stringMember label json key)

/-- The one entry of an endpoint array. -/
def singleEntry (label : String) (entries : Array Lean.Json) : Except String Lean.Json :=
  match entries.toList with
  | [entry] => .ok entry
  | _ => .error s!"{label}: expected one endpoint entry, got {entries.size}"

/-- The JSON object `pairs` describes, as the parser must report it. -/
def expectedObject (pairs : List (String × String)) : Lean.Json :=
  Lean.Json.mkObj (pairs.map fun pair => (pair.1, Lean.Json.str pair.2))

/-- The parsed metadata is exactly the key/value pair this file chose. -/
def expectMetadata (label : String) (json : Lean.Json) (key value : String) :
    Except String Unit := do
  let metadata ← member label json "metadata"
  let expected := expectedObject [(key, value)]
  ensure (metadata == expected)
    s!"{label} metadata: expected {expected.compress}, got {metadata.compress}"

/-- Every string member of the `INFO` response round-trips, and the metadata
objects are exactly the ones this file configured. -/
def expectInfo (micro : Micro.Micro) (json : Lean.Json) : Except String Unit := do
  let _ ← expectField "INFO type" "io.nats.micro.v1.info_response" json "type"
  let _ ← expectField "INFO name" definition.name json "name"
  let _ ← expectField "INFO id" micro.id json "id"
  let _ ← expectField "INFO version" definition.version json "version"
  let _ ← expectField "INFO description" definition.description json "description"
  let _ ← expectMetadata "INFO" json metadataKey metadataValue
  let entries ← arrayMember "INFO" json "endpoints"
  let entry ← singleEntry "INFO" entries
  let _ ← expectField "INFO endpoint name" endpointName entry "name"
  let _ ← expectField "INFO endpoint subject" endpointSubject entry "subject"
  let _ ← expectField "INFO endpoint queue_group" "" entry "queue_group"
  expectMetadata "INFO endpoint" entry endpointMetadataKey endpointMetadataValue

/-! ## Serving and discovering -/

/-- The cleanup failure, when draining or closing the responder's connection
failed.  Both are attempted, and when both fail the drain's message comes first
with the close's following, so neither result is lost. -/
def cleanupFailure
    (drained closed : Except TransportBridge.ClientError Unit) : Option String :=
  match drained, closed with
  | .error error, .error closeError =>
    some (s!"the responder could not drain: {error.message}; " ++
      s!"its connection could not close: {closeError.message}")
  | .error error, .ok () =>
    some s!"the responder could not drain: {error.message}"
  | .ok (), .error error =>
    some s!"the responder's connection could not close: {error.message}"
  | .ok (), .ok () => none

/-- Build the definition, serve it on a responder connection of its own, run
the body, then drain the responder and close its connection.  The body's
connection is separate, so its request travels the same path a discoverer's
does.  A drain or close failure is returned as this check's error, so a failed
cleanup can never be reported as a pass. -/
def withService (port : UInt16) (body : Micro.Micro → IO (Except String Unit)) :
    IO (Except String Unit) := do
  match ← start { host := "127.0.0.1", port } with
  | .error error =>
    return .error s!"the responder could not connect to nats://127.0.0.1:{port}: {error.message}"
  | .ok client =>
    match ← Micro.build fixedClock definition with
    | .error error => do
      let _ ← client.close
      return .error s!"the definition was refused: {error.message}"
    | .ok micro =>
      match ← TransportBridge.Service.start client micro.service micro.subjects with
      | .error error => do
        let _ ← client.close
        return .error s!"the service could not serve: {error.message}"
      | .ok responder => do
        let result ← body micro
        let drained ← TransportBridge.Service.Responder.drain responder
        let closed ← client.close
        match cleanupFailure drained closed with
        | some message =>
          match result with
          | .error bodyMessage => return .error s!"{bodyMessage}; {message}"
          | .ok () => return .error message
        | none => return result

/-- Request the root discovery form `$SRV.INFO` on a connection of this
check's own and parse the answer as JSON. -/
def requestInfo (port : UInt16) : IO (Except String Lean.Json) := do
  match ← start { host := "127.0.0.1", port } with
  | .error error =>
    return .error s!"the discovering client could not connect: {error.message}"
  | .ok client => do
    let result ← client.request "$SRV.INFO" "".toUTF8 5000
    let _ ← client.close
    match result with
    | .error refusal => return .error s!"the $SRV.INFO request was refused: {refusal.message}"
    | .ok (.error reason) => return .error s!"no valid response on $SRV.INFO: {repr reason}"
    | .ok (.ok message) =>
      match Nats.Wire.viewText? message.payload with
      | none => return .error "the $SRV.INFO response is not text"
      | some text =>
        match Lean.Json.parse text with
        | .error error => return .error s!"the $SRV.INFO response is not JSON: {error}"
        | .ok json => return .ok json

/-! ## Entry point -/

/-- The broker port the first argument names. -/
def portOf (args : List String) : Option UInt16 :=
  (args.head?).bind fun text => (text.toNat?).map Nat.toUInt16

def run (port : UInt16) : IO (Except String Unit) :=
  withService port fun micro => do
    match ← requestInfo port with
    | .error message => pure (.error message)
    | .ok json => pure (expectInfo micro json)

def main (args : List String) : IO UInt32 := do
  match portOf args with
  | none =>
    IO.eprintln "usage: ./.lake/build/bin/micro-json-escaping <broker-port>"
    return 2
  | some port => do
    match ← run port with
    | .ok () => do
      IO.println "PASS micro json escaping: the $SRV.INFO response parses and its U+0008 metadata round-trips"
      return 0
    | .error message => do
      IO.eprintln s!"FAIL micro json escaping: {message}"
      return 1

end MicroJsonEscaping

def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (MicroJsonEscaping.main args)
