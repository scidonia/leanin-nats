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

  The per-entry TTL checks pin the Go-duration seconds encoding and its
  one-second refusal, the headerless put, the `Nats-TTL`-only put block, and
  the create/update blocks that keep the expected-sequence field first and
  append `Nats-TTL`; a delete or purge with a TTL is refused, and the
  no-TTL mutation blocks stay their exact existing bytes.

  The wildcard filter check drives accepted key patterns, including exact key
  patterns and `*`/`>` placements, through `Key.filter?` to their exact
  `$KV.<bucket>.<pattern>` subjects, and drives refused shapes (empty tokens,
  misplaced `>`, non-whole wildcards, non-key characters) through the same
  predicate and mapper; the watch target check maps key, pattern and bucket
  targets for two buckets and pins the refusal of malformed patterns and keys.
-/
import Nats.JetStream.Kv
import Nats.JetStream.Kv.Watch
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

/-- The per-entry TTL field with a literal value. -/
private def ttlFieldSpec (value : String) : View × View :=
  (viewOfString ttlHeader, viewOfString value)

/-- Whether a block has no status, exactly the expected fields and wire text,
and parses back to itself. -/
private def exactBlock (block : HeaderBlock) (fields : List (View × View))
    (wire : String) : Bool :=
  block.status == none &&
    block.fields == fields &&
    encodeText block == some wire &&
    (match roundTrip block with
     | .ok parsed => parsed == block
     | .error _ => false)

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
requested history, age, storage and per-message TTL permission and the KV
layer's discard and rollup settings, for two buckets whose requested values
differ. -/
def bucketMapping : IO Result :=
  let name :=
    "a bucket maps to its KV_ stream over $KV.<bucket>.> with the requested settings"
  let durable : BucketConfig :=
    { name := "orders", history := 5, maxAge := 60000000000, storage := .memory,
      allowMsgTtl := true }
  let transient : BucketConfig :=
    { name := "events", history := 1, maxAge := 0, storage := .file,
      allowMsgTtl := false }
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
      durable.allowMsgTtl &&
      durableStream.allow_msg_ttl &&
      transient.streamName == "KV_events" &&
      transientStream.subjects == #["$KV.events.>"] &&
      transientStream.storage == .file &&
      transientStream.max_msgs_per_subject == 1 &&
      transientStream.max_age == 0 &&
      !transient.allowMsgTtl &&
      !transientStream.allow_msg_ttl)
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

/-! ## Per-entry TTL -/

/-- A per-entry TTL is encoded as a Go duration in seconds with the server's
one-second minimum: whole seconds have no fraction, fractional seconds keep the
nine-digit nanosecond part with trailing zeros trimmed, and a sub-second value
is refused with a message naming the minimum. -/
def ttlWireEncoding : IO Result :=
  let name :=
    "a per-entry TTL encodes as Go-duration seconds and refuses sub-second values"
  let accepted : List (Nat × String) :=
    [ (1000000000, "1s")
    , (1500000000, "1.5s")
    , (1000000001, "1.000000001s")
    , (60000000000, "60s")
    , (1200000000, "1.2s") ]
  let acceptedFailures := accepted.filterMap fun (ttlNs, expected) =>
    match ttlWire? ttlNs with
    | .ok wire => if wire == expected then none else some s!"{ttlNs} -> {repr wire}"
    | .error message => some s!"{ttlNs} refused: {message}"
  let refused : List Nat := [0, 1, 500000000, 999999999]
  let refusedFailures := refused.filterMap fun ttlNs =>
    match ttlWire? ttlNs with
    | .error message =>
      if message.contains "at least one second" &&
          message.contains "1000000000" then none
      else some s!"{ttlNs} refused with unrelated message: {message}"
    | .ok wire => some s!"{ttlNs} accepted as {repr wire}"
  check name
    (minTtlNs == 1000000000 &&
      acceptedFailures.isEmpty && refusedFailures.isEmpty)
    s!"min {minTtlNs}, accepted failures {repr acceptedFailures}, \
      refused failures {repr refusedFailures}"

/-- A put is headerless without a TTL, carries exactly `Nats-TTL` with one, and
refuses a sub-second TTL before encoding. -/
def putHeadersBlocks : IO Result :=
  let name :=
    "a put is headerless without a TTL, carries Nats-TTL alone with one, and refuses a sub-second TTL"
  let noneOk :=
    match putHeaders? none with
    | .ok none => true
    | _ => false
  let someOk :=
    match putHeaders? (some 1500000000) with
    | .ok (some block) =>
      exactBlock block [ttlFieldSpec "1.5s"]
        "NATS/1.0\r\nNats-TTL: 1.5s\r\n\r\n"
    | _ => false
  let refusedOk :=
    match putHeaders? (some 999999999) with
    | .error message => message.contains "at least one second"
    | .ok _ => false
  check name (noneOk && someOk && refusedOk)
    s!"none {repr (putHeaders? none)}, some {repr (putHeaders? (some 1500000000))}, \
      refused {repr (putHeaders? (some 999999999))}"

/-- A create and an update with a TTL keep their expected-sequence header first
and append `Nats-TTL`; without a TTL each keeps its existing exact block; a
delete or purge refuses a TTL and stays its existing block without one. -/
def mutationHeadersWithTtl : IO Result :=
  let name :=
    "a mutation combines its expected-sequence header with Nats-TTL and refuses TTL on markers"
  let create := Mutation.create "orders" "a.b"
  let update := Mutation.update "orders" "a.b" 42
  let delete := Mutation.delete "orders" "a.b"
  let purge := Mutation.purge "orders" "a.b"
  let noneOk :=
    match create.headersWith? none, update.headersWith? none,
      delete.headersWith? none, purge.headersWith? none with
    | .ok c, .ok u, .ok d, .ok p =>
      c == create.headers && u == update.headers &&
        d == delete.headers && p == purge.headers
    | _, _, _, _ => false
  let createTtlOk :=
    match create.headersWith? (some 1500000000) with
    | .ok block =>
      exactBlock block [expectedField "0", ttlFieldSpec "1.5s"]
        "NATS/1.0\r\nNats-Expected-Last-Subject-Sequence: 0\r\nNats-TTL: 1.5s\r\n\r\n"
    | .error _ => false
  let updateTtlOk :=
    match update.headersWith? (some 1000000001) with
    | .ok block =>
      exactBlock block [expectedField "42", ttlFieldSpec "1.000000001s"]
        "NATS/1.0\r\nNats-Expected-Last-Subject-Sequence: 42\r\nNats-TTL: 1.000000001s\r\n\r\n"
    | .error _ => false
  let subSecondOk :=
    match create.headersWith? (some 500000000) with
    | .error message => message.contains "at least one second"
    | .ok _ => false
  let markerRefusedOk :=
    [delete.headersWith? (some 1000000000),
      purge.headersWith? (some 1000000000)].all fun result =>
      match result with
      | .error message => message.contains "not exposed"
      | .ok _ => false
  check name
    (noneOk && createTtlOk && updateTtlOk && subSecondOk && markerRefusedOk)
    s!"create none {repr (create.headersWith? none)}, \
      create ttl {repr (create.headersWith? (some 1500000000))}, \
      update ttl {repr (update.headersWith? (some 1000000001))}, \
      delete ttl {repr (delete.headersWith? (some 1000000000))}, \
      purge ttl {repr (purge.headersWith? (some 1000000000))}"

/-! ## Wildcard key filter grammar -/

/-- Every accepted key pattern, including exact key patterns and whole `*` and
final `>` wildcards, maps to its exact `$KV.<bucket>.<pattern>` filter; every
refused pattern (empty tokens, misplaced `>`, non-whole wildcards, non-key
characters) is refused by the same predicate and mapper, and `valid` still
refuses wildcard keys. -/
def wildcardFilterGrammar : IO Result :=
  let name :=
    "a KV key filter accepts key tokens with whole * and final > and refuses malformed patterns"
  let accepted : List (String × String) :=
    [ ("a", "$KV.orders.a")
    , ("a.b", "$KV.orders.a.b")
    , ("*", "$KV.orders.*")
    , (">", "$KV.orders.>")
    , ("a.*", "$KV.orders.a.*")
    , ("a.>", "$KV.orders.a.>")
    , ("a.*.b", "$KV.orders.a.*.b")
    , ("*.>", "$KV.orders.*.>")
    , ("a/b.*", "$KV.orders.a/b.*")
    , ("A0.>", "$KV.orders.A0.>") ]
  let acceptedFailures := accepted.filterMap fun (pattern, expectedFilter) =>
    if validFilter pattern then
      match filter? "orders" pattern with
      | .ok actual =>
        if actual == expectedFilter then none
        else some s!"{repr pattern} -> {repr actual}, expected {repr expectedFilter}"
      | .error message => some s!"{repr pattern} refused: {message}"
    else
      some s!"{repr pattern} rejected by validFilter"
  let rejected : List String :=
    [ "", ".", ".a", "a.", "a..b", "*.", ".*", "a.*.", "a..*",
      "a.>.b", "a.>.*", "a.b>", "a.>b", "a.*b", "a.b*", "*a", ">a",
      "a**", "a>>", "a.> ", "a b", " a", "a\nb", "a:b", "a?b", "a$b",
      "a.*:b", "a.*?", "é", "a.*é" ]
  let rejectionFailures := rejected.filterMap fun pattern =>
    let filterRefused := (filter? "orders" pattern).toOption.isNone
    if !validFilter pattern && filterRefused then none
    else some s!"{repr pattern} accepted={validFilter pattern} \
      filter={repr (filter? "orders" pattern)}"
  let messageOk :=
    match filter? "orders" "a.>.*" with
    | .error message =>
      message.contains "valid KV key filter" && message.contains "final token"
    | .ok _ => false
  let validUnchanged := !valid "*" && !valid "a.*" && !valid "a.>"
  check name
    (acceptedFailures.isEmpty && rejectionFailures.isEmpty && messageOk &&
      validUnchanged)
    s!"accepted failures {repr acceptedFailures}, \
      rejection failures {repr rejectionFailures}, message ok {messageOk}, \
      valid unchanged {validUnchanged}"

/-! ## Watch target mapping -/

/-- A watch's key, pattern and bucket targets map to their exact filter
subjects for two buckets whose names differ; an exact pattern maps like its
key target; a malformed pattern and a wildcard key are refused. -/
def watchTargetPattern : IO Result :=
  let name :=
    "a watch key, pattern and bucket target map to their exact filter subjects"
  let cases : List (String × Watch.Target × String) :=
    [ ("orders", .key "a.b", "$KV.orders.a.b")
    , ("orders", .pattern "a.*", "$KV.orders.a.*")
    , ("orders", .pattern "a.>", "$KV.orders.a.>")
    , ("orders", .pattern "a.b", "$KV.orders.a.b")
    , ("orders", .bucket, "$KV.orders.>")
    , ("events", .key "k", "$KV.events.k")
    , ("events", .pattern "*", "$KV.events.*")
    , ("events", .pattern "x.y.>", "$KV.events.x.y.>")
    , ("events", .bucket, "$KV.events.>") ]
  let mappingFailures := cases.filterMap fun (bucket, target, expected) =>
    match Watch.Target.filter? bucket target with
    | .ok actual =>
      if actual == expected then none
      else some s!"{bucket} {repr target} -> {repr actual}, expected {repr expected}"
    | .error message => some s!"{bucket} {repr target} refused: {message}"
  let refusalsOk :=
    (Watch.Target.filter? "orders" (.pattern "a..b")).toOption.isNone &&
      (Watch.Target.filter? "events" (.pattern "a.>.*")).toOption.isNone &&
      (Watch.Target.filter? "orders" (.key "a.*")).toOption.isNone &&
      (Watch.Target.filter? "orders" (.key "a.>")).toOption.isNone
  let exactPatternMatchesKey :=
    match Watch.Target.filter? "orders" (.pattern "a.b"),
        Watch.Target.filter? "orders" (.key "a.b") with
    | .ok patternSubject, .ok keySubject => patternSubject == keySubject
    | _, _ => false
  check name
    (mappingFailures.isEmpty && refusalsOk && exactPatternMatchesKey)
    s!"mapping failures {repr mappingFailures}, refusals ok {refusalsOk}, \
      exact pattern matches key {exactPatternMatchesKey}"

/-- Every KV check. -/
def run : IO (List Result) := do
  let keyGrammarCheck ← keyGrammar
  let bucketMappingCheck ← bucketMapping
  let createCheck ← createHeaders
  let updateCheck ← updateHeaders
  let deleteCheck ← deleteHeaders
  let purgeCheck ← purgeHeaders
  let mutationSubjectCheck ← mutationSubject
  let ttlWireCheck ← ttlWireEncoding
  let putHeadersCheck ← putHeadersBlocks
  let mutationHeadersWithTtlCheck ← mutationHeadersWithTtl
  let wildcardFilterCheck ← wildcardFilterGrammar
  let watchTargetPatternCheck ← watchTargetPattern
  return [keyGrammarCheck, bucketMappingCheck, createCheck, updateCheck,
    deleteCheck, purgeCheck, mutationSubjectCheck, ttlWireCheck,
    putHeadersCheck, mutationHeadersWithTtlCheck, wildcardFilterCheck,
    watchTargetPatternCheck]

end NatsTest.JetStream.Kv
