/-
  Checks for `Nats.JetStream.Kv`: the key grammar and its subject mapping, a
  bucket's stream settings, and the header block each mutation publishes.

  The key checks drive every accepted shape and every refused shape through the
  same predicate, with the accepted keys also mapped to their exact subjects, so
  a validator that accepted a substring or mapped a key through the wrong prefix
  could not pass.  The bucket check asserts each mapped member's literal value
  for two buckets whose requested values differ, so a constant or a hard-coded
  storage policy could not pass.  The header checks encode the block, compare
  the exact wire text, parse it back and compare the parsed fields and status,
  so a header whose name, value or pairing was wrong could not pass.

  The purge check reads the rollup header beside the operation, and the delete
  check pins the block without one; the exact field lists make "purge has the
  rollup and delete does not" a property of the built bytes rather than of a
  token search.
-/
import Nats.JetStream.Kv
import NatsTest.Harness

namespace NatsTest.JetStream.Kv

open NatsTest
open Nats
open Nats.Wire
open Nats.Headers
open Nats.JetStream
open Nats.JetStream.Kv
open Nats.JetStream.Kv.Key

/-- Encode a header block and parse the encoded bytes back. -/
private def roundTrip (block : HeaderBlock) : Except String HeaderBlock :=
  match HeaderBlock.encode block with
  | .error error => .error s!"encode failed: {repr error}"
  | .ok bytes =>
    match parseHeaders (viewOfBytes bytes) with
    | .ok parsed => .ok parsed
    | .error error => .error s!"parse failed: {repr error}"

/-- The encoded block's canonical wire text, when it encodes. -/
private def encodeText (block : HeaderBlock) : Option String :=
  match HeaderBlock.encode block with
  | .ok bytes => String.fromUTF8? bytes
  | .error _ => none

/-- The expected-last-subject-sequence field with a literal value. -/
private def expectedField (value : String) : View × View :=
  (viewOfString expectedLastSubjectSequenceHeader, viewOfString value)

/-- The operation field with a literal value. -/
private def operationField (value : String) : View × View :=
  (viewOfString operationHeader, viewOfString value)

/-- The purge's subject-rollup field. -/
private def rollupField : View × View :=
  (viewOfString rollupHeader, viewOfString subjectRollup)

/-! ## Key grammar -/

/-- Every documented key shape is accepted and mapped to its exact subject,
while every refused shape is refused by the same predicate and mapper. -/
def keyGrammar : IO Result :=
  let name := "a KV key accepts exactly the documented characters and dot rules"
  let accepted : List (String × String) :=
    [ ("a", "$KV.orders.a")
    , ("A0", "$KV.orders.A0")
    , ("a.b", "$KV.orders.a.b")
    , ("a/b", "$KV.orders.a/b")
    , ("a-b_c=d", "$KV.orders.a-b_c=d")
    , ("a.b.c", "$KV.orders.a.b.c")
    , ("0", "$KV.orders.0")
    , ("_", "$KV.orders._") ]
  let rejected : List String :=
    [ "", ".", ".a", "a.", "a..b", "a b", " a", "a\tb", "a\nb",
      "*", ">", "a.*", "a.>", "a*b", "a>b", "a:b", "a?b", "a#b", "a@b",
      "a!b", "a,b", "a+b", "a~b", "a\\b", "a'b", "a\"b", "a(b", "a)b",
      "a[b", "a]b", "a{b", "a}b", "a|b", "a^b", "a`b", "a$b", "a%b",
      "a&b", "a;b", "a<b", "é" ]
  let acceptedOk := accepted.all fun (key, expectedSubject) =>
    valid key && (subject? "orders" key).toOption == some expectedSubject
  let rejectedOk := rejected.all fun key =>
    !valid key && (subject? "orders" key).toOption.isNone
  let acceptedFailures := accepted.filterMap fun (key, expectedSubject) =>
    match subject? "orders" key with
    | .ok actual =>
      if valid key && actual == expectedSubject then none
      else some s!"{repr key} -> {repr actual}"
    | .error message => some s!"{repr key} refused: {message}"
  let wronglyAccepted := rejected.filter valid
  check name (acceptedOk && rejectedOk)
    s!"accepted ok {acceptedOk}, rejected ok {rejectedOk}; \
      accepted failures {repr acceptedFailures}, \
      wrongly accepted {repr wronglyAccepted}"

/-! ## Bucket stream settings -/

/-- A bucket maps to the `KV_<bucket>` stream over `$KV.<bucket>.>`, with the
requested history, age and storage and the KV layer's discard and rollup
settings, for two buckets whose requested values differ. -/
def bucketMapping : IO Result :=
  let name :=
    "a bucket maps to its KV_ stream over $KV.<bucket>.> with the requested settings"
  let durable : BucketConfig :=
    { name := "orders", history := 5, maxAge := 60000000000, storage := .memory }
  let transient : BucketConfig :=
    { name := "events", history := 1, maxAge := 0, storage := .file }
  let durableStream := durable.streamConfig
  let transientStream := transient.streamConfig
  check name
    (durable.streamName == "KV_orders" &&
      durableStream.name == "KV_orders" &&
      durableStream.subjects == #["$KV.orders.>"] &&
      durableStream.retention == .limits &&
      durableStream.storage == .memory &&
      durableStream.max_msgs_per_subject == 5 &&
      durableStream.max_age == 60000000000 &&
      durableStream.discard == .new &&
      durableStream.allow_rollup &&
      transient.streamName == "KV_events" &&
      transientStream.subjects == #["$KV.events.>"] &&
      transientStream.storage == .file &&
      transientStream.max_msgs_per_subject == 1 &&
      transientStream.max_age == 0)
    s!"durable {repr durableStream}, transient {repr transientStream}"

/-! ## Mutation headers -/

/-- A create builds `Nats-Expected-Last-Subject-Sequence: 0`, with no operation
header, and the encoded block parses back to exactly that field. -/
def createHeaders : IO Result :=
  let name :=
    "a create carries expected last subject sequence 0 and reads back exactly"
  let mutation := Mutation.create "orders" "a.b"
  let block := mutation.headers
  let expected := [expectedField "0"]
  let wire := "NATS/1.0\r\nNats-Expected-Last-Subject-Sequence: 0\r\n\r\n"
  match roundTrip block with
  | .error message => check name false message
  | .ok parsed =>
    check name
      (parsed == block &&
        parsed.status == none &&
        parsed.fields == expected &&
        encodeText block == some wire &&
        mutation.expectedLastSubjectSequence? == some 0 &&
        mutation.operation? == none)
      s!"fields {repr parsed.fields}, expected {repr expected}, \
        wire {repr (encodeText block)}, expected sequence \
        {repr mutation.expectedLastSubjectSequence?}, \
        operation {repr mutation.operation?}"

/-- An update builds the caller's revision in the expected-sequence header and
nothing else, and the encoded block parses back to exactly that field. -/
def updateHeaders : IO Result :=
  let name :=
    "an update carries the caller's revision and reads back exactly"
  let mutation := Mutation.update "orders" "a.b" 42
  let block := mutation.headers
  let expected := [expectedField "42"]
  let wire := "NATS/1.0\r\nNats-Expected-Last-Subject-Sequence: 42\r\n\r\n"
  match roundTrip block with
  | .error message => check name false message
  | .ok parsed =>
    check name
      (parsed == block &&
        parsed.status == none &&
        parsed.fields == expected &&
        encodeText block == some wire &&
        mutation.expectedLastSubjectSequence? == some 42 &&
        mutation.operation? == none)
      s!"fields {repr parsed.fields}, expected {repr expected}, \
        wire {repr (encodeText block)}, expected sequence \
        {repr mutation.expectedLastSubjectSequence?}, \
        operation {repr mutation.operation?}"

/-- A delete builds exactly `KV-Operation: DEL`, with no expected sequence and
no rollup, and the encoded block parses back to exactly that field. -/
def deleteHeaders : IO Result :=
  let name := "a delete carries KV-Operation DEL only and reads back exactly"
  let mutation := Mutation.delete "orders" "a.b"
  let block := mutation.headers
  let expected := [operationField "DEL"]
  let wire := "NATS/1.0\r\nKV-Operation: DEL\r\n\r\n"
  match roundTrip block with
  | .error message => check name false message
  | .ok parsed =>
    check name
      (parsed == block &&
        parsed.status == none &&
        parsed.fields == expected &&
        encodeText block == some wire &&
        mutation.operation? == some Operation.delete &&
        mutation.expectedLastSubjectSequence? == none)
      s!"fields {repr parsed.fields}, expected {repr expected}, \
        wire {repr (encodeText block)}, operation {repr mutation.operation?}, \
        expected sequence {repr mutation.expectedLastSubjectSequence?}"

/-- A purge builds `KV-Operation: PURGE` beside the purge-only
`Nats-Rollup: sub`, with no expected sequence, and the encoded block parses back
to exactly those two fields. -/
def purgeHeaders : IO Result :=
  let name :=
    "a purge carries KV-Operation PURGE and Nats-Rollup sub and reads back exactly"
  let mutation := Mutation.purge "orders" "a.b"
  let block := mutation.headers
  let expected := [operationField "PURGE", rollupField]
  let wire := "NATS/1.0\r\nKV-Operation: PURGE\r\nNats-Rollup: sub\r\n\r\n"
  match roundTrip block with
  | .error message => check name false message
  | .ok parsed =>
    check name
      (parsed == block &&
        parsed.status == none &&
        parsed.fields == expected &&
        encodeText block == some wire &&
        mutation.operation? == some Operation.purge &&
        mutation.expectedLastSubjectSequence? == none)
      s!"fields {repr parsed.fields}, expected {repr expected}, \
        wire {repr (encodeText block)}, operation {repr mutation.operation?}, \
        expected sequence {repr mutation.expectedLastSubjectSequence?}"

/-! ## Mutation subjects -/

/-- Every mutation of a valid key publishes on that key's subject, and a
mutation refuses a key the KV grammar refuses. -/
def mutationSubject : IO Result :=
  let name :=
    "a mutation publishes on its key's subject and refuses an invalid key"
  let subjects : List (Except String String) :=
    [ (Mutation.create "orders" "a.b").subject?
    , (Mutation.update "orders" "a.b" 3).subject?
    , (Mutation.delete "orders" "a.b").subject?
    , (Mutation.purge "orders" "a.b").subject? ]
  let expected := some "$KV.orders.a.b"
  let invalid := (Mutation.create "orders" "a..b").subject?
  let mapped := subjects.all fun result => result.toOption == expected
  check name (mapped && invalid.toOption.isNone)
    s!"subjects {repr subjects}, invalid {repr invalid}"

/-- Every KV check. -/
def run : IO (List Result) := do
  let keyGrammarCheck ← keyGrammar
  let bucketMappingCheck ← bucketMapping
  let createCheck ← createHeaders
  let updateCheck ← updateHeaders
  let deleteCheck ← deleteHeaders
  let purgeCheck ← purgeHeaders
  let mutationSubjectCheck ← mutationSubject
  return [keyGrammarCheck, bucketMappingCheck, createCheck, updateCheck,
    deleteCheck, purgeCheck, mutationSubjectCheck]

end NatsTest.JetStream.Kv
