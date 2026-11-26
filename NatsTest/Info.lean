/-
  Checks for `Nats.Info`: which fields a server's options object yields, that a
  member the client does not know is skipped rather than searched for, and that
  the object's malformed shapes are refused loudly.
-/
import Nats.Info
import NatsTest.Harness

namespace NatsTest.Info

open NatsTest
open Nats.Wire

/-- A string's bytes, spelled the way a check reads its input. -/
def bytes (s : String) : Bytes := s.toUTF8

/-- Parse `json` and report whether `holds` is true of the result. -/
def expect (name : String) (json : String) (holds : Nats.Info.Info → Bool)
    (detail : Nats.Info.Info → String) : IO Result :=
  match Nats.Info.parse (bytes json) with
  | .ok info => check name (holds info) (detail info)
  | .error message => check name false s!"expected a parse, got error: {message}"

/-- Expect a parse error: the object cannot be read as `INFO`, whatever the
client would do with it. -/
def expectError (name : String) (json : String) : IO Result :=
  match Nats.Info.parse (bytes json) with
  | .error _ => check name true
  | .ok info => check name false s!"expected an error, got {repr info}"

def serverNotice : String :=
  "{\"server_id\":\"NDTEST\",\"server_name\":\"n1\",\"version\":\"2.15.3\",\"proto\":1,\
  \"go\":\"go1.24\",\"host\":\"0.0.0.0\",\"port\":4222,\"headers\":true,\
  \"max_payload\":1048576,\"client_id\":7,\"client_ip\":\"127.0.0.1\",\
  \"nonce\":\"ab.cd-ef_gh\",\"auth_required\":true,\"tls_required\":false,\
  \"tls_available\":true,\"jetstream\":false}"

def readsEveryFieldTheClientActsOn : IO Result :=
  expect "INFO yields the fields the client acts on" serverNotice
    (fun info =>
      info.serverId == some "NDTEST" && info.version == some "2.15.3"
        && info.proto == some 1 && info.maxPayload == some 1048576
        && info.clientId == some 7 && info.nonce == some "ab.cd-ef_gh"
        && info.authRequired && !info.tlsRequired && info.tlsAvailable
        && info.headers && !info.jetstream)
    fun info => s!"{repr info}"

def ignoresAMemberItDoesNotKnow : IO Result :=
  expect "a member the client does not know is ignored, not refused"
    "{\"future_field\":{\"a\":[1,2]},\"max_payload\":5}"
    (fun info => info.maxPayload == some 5)
    fun info => s!"{repr info}"

def skipsANestedDecoy : IO Result :=
  expect "a nested max_payload is not the object's max_payload"
    "{\"server_name\":\"x\",\"limits\":{\"max_payload\":1},\"max_payload\":1048576}"
    (fun info => info.maxPayload == some 1048576)
    fun info => s!"{repr info}"

def skipsAnArrayBeforeAKey : IO Result :=
  expect "an array member is skipped whole, commas and braces inside it included"
    "{\"connect_urls\":[\"a:1\",\"b:2\"],\"max_payload\":7}"
    (fun info => info.maxPayload == some 7)
    fun info => s!"{repr info}"

def survivesAnEscapedQuote : IO Result :=
  expect "an escaped quote inside an ignored string does not end the scan early"
    "{\"server_name\":\"a\\\"b\",\"max_payload\":8}"
    (fun info => info.maxPayload == some 8)
    fun info => s!"{repr info}"

def emptyObjectKeepsDefaults : IO Result :=
  expect "an object with no fields keeps the protocol's defaults" "{}"
    (fun info =>
      info.serverId == none && info.maxPayload == none && info.nonce == none
        && !info.authRequired && !info.tlsRequired && !info.headers)
    fun info => s!"{repr info}"

def toleratesWhitespace : IO Result :=
  expect "whitespace between tokens does not change the value" "{ \"max_payload\" : 9 }"
    (fun info => info.maxPayload == some 9)
    fun info => s!"{repr info}"

def emptyStringIsAValue : IO Result :=
  expect "an empty string is a value, not a missing member" "{\"server_id\":\"\"}"
    (fun info => info.serverId == some "")
    fun info => s!"{repr info}"

def boolsCarryTheirOwnState : IO Result :=
  expect "each boolean is read from its own member"
    "{\"auth_required\":true,\"tls_required\":false,\"headers\":true}"
    (fun info => info.authRequired && !info.tlsRequired && info.headers && !info.jetstream)
    fun info => s!"{repr info}"

def refusesAWrongType : IO Result :=
  expectError "a known member with the wrong type is an error, not a default"
    "{\"max_payload\":\"1048576\"}"

def refusesAnUnterminatedObject : IO Result :=
  expectError "an object that never closes is an error" "{\"max_payload\":1"

def refusesTrailingBytes : IO Result :=
  expectError "bytes after the object are an error" "{\"max_payload\":1} x"

def refusesNonObject : IO Result :=
  expectError "an array is not an options object" "[1,2]"

def refusesAnEscape : IO Result :=
  expectError "a string with an escape is refused rather than decoded by guesswork"
    "{\"server_id\":\"a\\\\b\"}"

/-- Every check in this module. -/
def run : IO (List Result) :=
  [ readsEveryFieldTheClientActsOn
  , ignoresAMemberItDoesNotKnow
  , skipsANestedDecoy
  , skipsAnArrayBeforeAKey
  , survivesAnEscapedQuote
  , emptyObjectKeepsDefaults
  , toleratesWhitespace
  , emptyStringIsAValue
  , boolsCarryTheirOwnState
  , refusesAWrongType
  , refusesAnUnterminatedObject
  , refusesTrailingBytes
  , refusesNonObject
  , refusesAnEscape
  ].mapM id

end NatsTest.Info
