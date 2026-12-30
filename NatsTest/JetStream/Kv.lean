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

  The per-entry TTL checks pin the shared `Nats.JetStream.Ttl` Go-duration
  seconds encoding and its one-second refusal, the headerless put, the
  `Nats-TTL`-only put block, and the create/update blocks that keep the
  expected-sequence field first and append `Nats-TTL`; a delete or purge with a
  TTL is refused, and the no-TTL mutation blocks stay their exact existing bytes.

  The wildcard filter check drives accepted key patterns, including exact key
  patterns and `*`/`>` placements, through `Key.filter?` to their exact
  `$KV.<bucket>.<pattern>` subjects, and drives refused shapes (empty tokens,
  misplaced `>`, non-whole wildcards, non-key characters) through the same
  predicate and mapper; the watch target check maps key, pattern and bucket
  targets for two buckets and pins the refusal of malformed patterns and keys.

  The bucket-purge checks pin the exact `$JS.API.STREAM.PURGE.KV_<bucket>`
  subject, `$KV.<bucket>.>` filter and `{"filter":"$KV.<bucket>.>"}` body for
  two buckets while refusing names that are not single stream tokens, and drive
  the response decoder through `success: true` (`.ok purged`), `success: false`
  (`.notPurged purged`), a present `error` with its whole `ApiError` whatever
  the `type` says, and wrong-typed, missing or malformed members and types.
  The client check drives `Client.purgeBucket` over deterministic fake
  `Client.Host String` values: the invalid-name refusal makes zero exchanges,
  the successful purge makes exactly one exchange carrying the exact subject,
  body, no header block and the client deadline and returns the server's
  count, and `notPurged`, `apiError`, `malformed`,   `request` and `transport` each stay their own typed outcome.

  The derived-reading checks bind `BucketInfo.status` field by field to the
  info's stream state, stream config (including the `-1` history sentinel) and
  accumulated subjects; drive `Entry.key?` over valid and malformed bucket
  subjects; fold a delivery sequence through `Watch.KeyState` to check
  same-key revisions, delete and purge omission, restoration by a later put,
  dotted keys and live key/revision projections; drive `Client.keyExists` over
  deterministic fake hosts for a stored value, a no-message answer, delete and
  purge markers, and every propagated `GetError`; and run `Client.keyRevisions`
  and `Client.keys` over a scripted fake host to pin the shared one-consumer
  create/info/pulls/delete sequence, its cleanup-wins ordering and its result.
-/
import Nats.JetStream.Kv
import Nats.JetStream.Kv.Client
import Nats.JetStream.Kv.Purge
import Nats.JetStream.Kv.Watch
import Nats.JetStream.Ttl
import NatsTest.Harness

namespace NatsTest.JetStream.Kv

open NatsTest
open Lean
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
  (viewOfString Ttl.header, viewOfString value)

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
    match Ttl.wire? ttlNs with
    | .ok wire => if wire == expected then none else some s!"{ttlNs} -> {repr wire}"
    | .error message => some s!"{ttlNs} refused: {message}"
  let refused : List Nat := [0, 1, 500000000, 999999999]
  let refusedFailures := refused.filterMap fun ttlNs =>
    match Ttl.wire? ttlNs with
    | .error message =>
      if message.contains "at least one second" &&
          message.contains "1000000000" then none
      else some s!"{ttlNs} refused with unrelated message: {message}"
    | .ok wire => some s!"{ttlNs} accepted as {repr wire}"
  check name
    (Ttl.minTtlNs == 1000000000 &&
      acceptedFailures.isEmpty && refusedFailures.isEmpty)
    s!"min {Ttl.minTtlNs}, accepted failures {repr acceptedFailures}, \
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

/-! ## Bucket purge -/

/-- A bucket maps to `$JS.API.STREAM.PURGE.KV_<bucket>` with the
`$KV.<bucket>.>` filter and the `{"filter":"$KV.<bucket>.>"}` body for two
buckets whose names differ; a bucket whose stream name is not a single subject
token is refused with a message naming the stream-name requirement. -/
def bucketPurgeRequest : IO Result :=
  let name :=
    "a bucket purge requests STREAM.PURGE on KV_<bucket> with the bucket subject filter body"
  let orders : Except String BucketPurgeRequest := BucketPurgeRequest.make? "orders"
  let events : Except String BucketPurgeRequest := BucketPurgeRequest.make? "events"
  let ordersOk :=
    match orders with
    | .error _ => false
    | .ok request =>
      request.subject == "$JS.API.STREAM.PURGE.KV_orders" &&
        request.filter == "$KV.orders.>" &&
        request.body.compress == "{\"filter\":\"$KV.orders.>\"}" &&
        (request.body.getObjVal? "filter").toOption == some (Json.str "$KV.orders.>")
  let eventsOk :=
    match events with
    | .error _ => false
    | .ok request =>
      request.subject == "$JS.API.STREAM.PURGE.KV_events" &&
        request.filter == "$KV.events.>" &&
        request.body.compress == "{\"filter\":\"$KV.events.>\"}" &&
        (request.body.getObjVal? "filter").toOption == some (Json.str "$KV.events.>")
  let refused : List String :=
    [ "bad.bucket", "bad bucket", "a*b", "a>b", "a\nb", "a\tb" ]
  let refusalFailures := refused.filterMap fun bucket =>
    match BucketPurgeRequest.make? bucket with
    | .error message =>
      if message.contains "stream name" then none
      else some s!"{repr bucket} refused with unrelated message: {message}"
    | .ok request => some s!"{repr bucket} accepted as {repr request}"
  check name
    (ordersOk && eventsOk && refusalFailures.isEmpty)
    s!"orders {repr orders}, events {repr events}, \
      refusal failures {repr refusalFailures}, orders ok {ordersOk}, \
      events ok {eventsOk}"

/-- The API error a generic `system_response` carries. -/
private def purgeNoResponders : ApiError :=
  { code := 503, err_code := some 10039, description := some "no responders" }

/-- The API error a purge of a missing stream carries. -/
private def purgeStreamNotFound : ApiError :=
  { code := 404, err_code := some 10059, description := some "stream not found" }

/-- A stream-purge response decodes its `type`, `success` and `purged` into the
distinct `.ok` and `.notPurged` outcomes, and a present `error` decides the
outcome with its whole `ApiError` whatever the `type` says; missing or
wrong-typed members, a wrong or non-string `type`, malformed JSON and a
non-object document are refused. -/
def bucketPurgeResult : IO Result :=
  let name :=
    "a stream purge response decodes ok and notPurged and keeps an error whole, refusing malformed shapes"
  let responseType := "io.nats.jetstream.api.v1.stream_purge_response"
  let okJson :=
    "{\"type\":\"" ++ responseType ++ "\",\"success\":true,\"purged\":7}"
  let zeroJson :=
    "{\"type\":\"" ++ responseType ++ "\",\"success\":true,\"purged\":0}"
  let notPurgedJson :=
    "{\"type\":\"" ++ responseType ++ "\",\"success\":false,\"purged\":3}"
  let genericErrorJson :=
    "{\"type\":\"io.nats.jetstream.api.v1.system_response\"," ++
    "\"error\":{\"code\":503,\"err_code\":10039,\"description\":\"no responders\"}}"
  let ownTypeErrorJson :=
    "{\"type\":\"" ++ responseType ++ "\",\"success\":false,\"purged\":5," ++
    "\"error\":{\"code\":404,\"err_code\":10059,\"description\":\"stream not found\"}}"
  let classified : List (String × BucketPurgeResult) :=
    [ (okJson, .ok 7)
    , (zeroJson, .ok 0)
    , (notPurgedJson, .notPurged 3)
    , (genericErrorJson, .error purgeNoResponders)
    , (ownTypeErrorJson, .error purgeStreamNotFound) ]
  let classificationFailures := classified.filterMap fun (json, expected) =>
    match BucketPurgeResult.ofJsonString? json with
    | .ok actual =>
      if actual == expected then none
      else some s!"{json} -> {repr actual}, expected {repr expected}"
    | .error message => some s!"{json} refused: {message}"
  let malformed : List String :=
    [ "not json"
    , "[]"
    , "null"
    , "{\"success\":true,\"purged\":1}"
    , "{\"type\":42,\"success\":true,\"purged\":1}"
    , "{\"type\":42,\"error\":{\"code\":503,\"description\":\"no responders\"}}"
    , "{\"error\":{\"code\":503,\"description\":\"no responders\"}}"
    , "{\"type\":\"" ++ responseType ++ "\",\"purged\":1}"
    , "{\"type\":\"" ++ responseType ++ "\",\"success\":\"yes\",\"purged\":1}"
    , "{\"type\":\"" ++ responseType ++ "\",\"success\":true}"
    , "{\"type\":\"" ++ responseType ++ "\",\"success\":true,\"purged\":-1}"
    , "{\"type\":\"" ++ responseType ++ "\",\"success\":true,\"purged\":\"1\"}"
    , "{\"type\":\"" ++ responseType ++ "\",\"success\":true,\"purged\":true}"
    , "{\"type\":\"" ++ responseType ++ "\",\"success\":true,\"purged\":1,\"error\":42}"
    , "{\"type\":\"io.nats.jetstream.api.v1.stream_delete_response\",\"success\":true,\"purged\":1}"
    , "{\"type\":\"" ++ responseType ++ "\",\"success\":true,\"purged\":1" ]
  let malformedFailures := malformed.filterMap fun json =>
    match BucketPurgeResult.ofJsonString? json with
    | .error _ => none
    | .ok actual => some s!"{json} decoded as {repr actual}"
  let control :=
    match BucketPurgeResult.ofJsonString? okJson with
    | .ok actual => actual == .ok 7
    | .error _ => false
  check name
    (classificationFailures.isEmpty && malformedFailures.isEmpty && control)
    s!"classification failures {repr classificationFailures}, \
      malformed failures {repr malformedFailures}, control {control}"

/-- A reply message carrying `text` as its payload; the fake host observes no
subject other than the exchange's own. -/
private def purgeReplyMessage (text : String) : Nats.Msg :=
  { subject := viewOfString "reply", payload := viewOfString text }

/-- A fake host that records each exchange and answers a fixed request result. -/
private def purgeScriptedHost (exchanges : IO.Ref (List Client.Exchange))
    (answer : Nats.RequestResult) : Client.Host String :=
  { request := fun exchange => do
      exchanges.modify (fun recorded => recorded ++ [exchange])
      return .ok answer
    pullBatch := fun _ _ _ _ =>
      return .error "unexpected pull" }

/-- A fake host that records each exchange and fails it at the transport. -/
private def purgeTransportHost (exchanges : IO.Ref (List Client.Exchange))
    (error : String) : Client.Host String :=
  { request := fun exchange => do
      exchanges.modify (fun recorded => recorded ++ [exchange])
      return .error error
    pullBatch := fun _ _ _ _ =>
      return .error "unexpected pull" }

/-- The outcome of one `Client.purgeBucket` in words, for a failure detail. -/
private def describePurgeBucketResult :
    Except (Client.PurgeBucketError String) Nat → String
  | .ok purged => s!"ok {purged}"
  | .error (.invalidRequest message) => s!"invalidRequest ({message})"
  | .error (.request error) => s!"request ({repr error})"
  | .error (.transport error) => s!"transport ({repr error})"
  | .error (.malformed message) => s!"malformed ({message})"
  | .error (.apiError error) => s!"apiError ({repr error})"
  | .error (.notPurged purged message) =>
    s!"notPurged {purged} ({message})"

/-- Run one `Client.purgeBucket` over a scripted fake host and return the
outcome together with the exchanges it made. -/
private def runPurgeBucket (answer : Nats.RequestResult) :
    IO (Except (Client.PurgeBucketError String) Nat × List Client.Exchange) := do
  let exchanges ← IO.mkRef ([] : List Client.Exchange)
  let client : Client String := { host := purgeScriptedHost exchanges answer }
  let result ← Client.purgeBucket client "orders"
  let recorded ← exchanges.get
  pure (result, recorded)

/-- `Client.purgeBucket` sends one exchange on `$JS.API.STREAM.PURGE.KV_<bucket>`
with the filter body and no headers, returns the server's count on `.ok`, makes
zero exchanges for an invalid bucket name, and keeps `.notPurged`, `.apiError`,
`.malformed`, `.request` and `.transport` as distinct typed outcomes, one
exchange each. -/
def purgeBucketClient : IO Result := do
  let name :=
    "purgeBucket sends the filter request and keeps ok, notPurged, apiError, malformed, request and transport distinct"
  let responseType := "io.nats.jetstream.api.v1.stream_purge_response"
  -- An invalid bucket name makes no exchange at all.
  let requests ← IO.mkRef 0
  let countingHost : Client.Host String :=
    { request := fun _ => do
        requests.modify (fun count => count + 1)
        return .error "unexpected request"
      pullBatch := fun _ _ _ _ =>
        return .error "unexpected pull" }
  let countingClient : Client String := { host := countingHost }
  let firstInvalid ← Client.purgeBucket countingClient "bad.bucket"
  let secondInvalid ← Client.purgeBucket countingClient "bad bucket"
  let invalidOk :=
    (match firstInvalid with
     | .error (.invalidRequest _) => true
     | _ => false) &&
      (match secondInvalid with
       | .error (.invalidRequest _) => true
       | _ => false)
  let invalidCount ← requests.get
  let invalidOk := invalidOk && invalidCount == 0
  -- A successful purge is one exchange with the exact subject, body, no
  -- headers and the client's deadline, returning the server's count.
  let exchanges ← IO.mkRef ([] : List Client.Exchange)
  let okText :=
    "{\"type\":\"" ++ responseType ++ "\",\"success\":true,\"purged\":4}"
  let okClient : Client String :=
    { host := purgeScriptedHost exchanges (.ok (purgeReplyMessage okText))
      timeoutMs := 1234 }
  let okResult ← Client.purgeBucket okClient "orders"
  let okOutcome :=
    match okResult with
    | .ok 4 => true
    | _ => false
  let recorded ← exchanges.get
  let exchangeOk :=
    match recorded with
    | [exchange] =>
      exchange.subject == "$JS.API.STREAM.PURGE.KV_orders" &&
        exchange.timeoutMs == 1234 &&
        exchange.headers == none &&
        String.fromUTF8? exchange.payload ==
          some "{\"filter\":\"$KV.orders.>\"}"
    | _ => false
  let okOk := okOutcome && exchangeOk
  -- success: false is a typed failure carrying the reported count.
  let notPurgedText :=
    "{\"type\":\"" ++ responseType ++ "\",\"success\":false,\"purged\":2}"
  let (notPurgedResult, notPurgedExchanges) ←
    runPurgeBucket (.ok (purgeReplyMessage notPurgedText))
  let notPurgedOk :=
    match notPurgedResult with
    | .error (.notPurged 2 message) =>
      message.contains "success false" && notPurgedExchanges.length == 1
    | _ => false
  -- A server refusal keeps its whole ApiError.
  let apiErrorText :=
    "{\"type\":\"" ++ responseType ++ "\"," ++
    "\"error\":{\"code\":404,\"err_code\":10059,\"description\":\"stream not found\"}}"
  let (apiErrorResult, apiErrorExchanges) ←
    runPurgeBucket (.ok (purgeReplyMessage apiErrorText))
  let apiErrorOk :=
    match apiErrorResult with
    | .error (.apiError error) =>
      error == purgeStreamNotFound && apiErrorExchanges.length == 1
    | _ => false
  -- Malformed JSON and a wrong success type are malformed replies.
  let (malformedJsonResult, malformedJsonExchanges) ←
    runPurgeBucket (.ok (purgeReplyMessage "not json"))
  let (wrongTypeResult, wrongTypeExchanges) ←
    runPurgeBucket (.ok (purgeReplyMessage
      ("{\"type\":\"io.nats.jetstream.api.v1.stream_delete_response\"," ++
      "\"success\":true,\"purged\":1}")))
  let malformedOk :=
    (match malformedJsonResult with
     | .error (.malformed _) => true
     | _ => false) &&
      malformedJsonExchanges.length == 1 &&
      (match wrongTypeResult with
       | .error (.malformed _) => true
       | _ => false) &&
      wrongTypeExchanges.length == 1
  -- A request settlement without an answer is `.request`.
  let (requestResult, requestExchanges) ← runPurgeBucket (.error .timeout)
  let requestOk :=
    match requestResult with
    | .error (.request .timeout) => requestExchanges.length == 1
    | _ => false
  -- A transport failure is `.transport`.
  let transportExchanges ← IO.mkRef ([] : List Client.Exchange)
  let transportClient : Client String :=
    { host := purgeTransportHost transportExchanges "socket closed" }
  let transportResult ← Client.purgeBucket transportClient "orders"
  let transportRecorded ← transportExchanges.get
  let transportOk :=
    (match transportResult with
     | .error (.transport "socket closed") => true
     | _ => false) &&
      transportRecorded.length == 1
  check name
    (invalidOk && okOk && notPurgedOk && apiErrorOk && malformedOk &&
      requestOk && transportOk)
    s!"invalid {invalidOk} (count {invalidCount}), ok {okOk} (outcome \
      {okOutcome}, exchange {exchangeOk}, recorded count {recorded.length}), \
      notPurged {notPurgedOk} ({describePurgeBucketResult notPurgedResult}), \
      apiError {apiErrorOk} ({describePurgeBucketResult apiErrorResult}), \
      malformed {malformedOk} ({describePurgeBucketResult malformedJsonResult}, \
      {describePurgeBucketResult wrongTypeResult}), request {requestOk} \
      ({describePurgeBucketResult requestResult}), transport {transportOk} \
      ({describePurgeBucketResult transportResult})"

/-! ## Derived readings: bucket status, key reduction, key revisions and key existence -/

/-- Two lists hold the same elements, for the unordered projections. -/
private def sameElements [BEq α] (expected actual : List α) : Bool :=
  expected.length == actual.length &&
    expected.all fun element => actual.any fun other => other == element

/-- A stream configuration with the given name, per-subject history and storage
backing; the remaining settings carry distinct values so a misread field is
visible. -/
private def statusStreamConfig (name : String) (history : Int)
    (storage : StoragePolicy) : StreamConfig :=
  { name := name
    subjects := #[s!"$KV.{name}.>"]
    retention := .limits
    storage := storage
    max_consumers := -1
    max_msgs := -1
    max_msgs_per_subject := history
    max_bytes := -1
    max_age := 30000000000
    max_msg_size := -1
    discard := .new
    num_replicas := 1
    no_ack := false
    duplicate_window := 60000000000 }

/-- A stream state with every field distinct. -/
private def statusState (messages bytes firstSeq lastSeq consumers : Nat) :
    Api.Stream.StreamState :=
  { messages := messages
    bytes := bytes
    first_seq := firstSeq
    last_seq := lastSeq
    consumer_count := consumers
    first_ts := "2026-12-25T00:00:01.000000001Z"
    last_ts := "2026-12-25T00:00:02.000000002Z" }

/-- A bucket info whose stream and subjects carry the given values. -/
private def statusInfo (name : String) (history : Int) (messages bytes firstSeq
    lastSeq : Nat) (subjects : Array (String × Nat)) : BucketInfo :=
  { stream :=
      { config := statusStreamConfig name history (.memory)
        created := "2026-12-25T00:00:00Z"
        state := statusState messages bytes firstSeq lastSeq 2
        ts := "2026-12-25T00:00:03Z"
        total := Int.ofNat subjects.size
        offset := 0
        limit := 100000 }
    subjects := subjects }

/-- `BucketInfo.status` binds each field to its own source in the info:
`messages`, `bytes` and `lastSeq` from the stream state, `history` from the
configured `max_msgs_per_subject` preserving `-1`, and `subjects` from the
accumulated per-subject counts, for two infos whose fields differ. -/
def bucketStatusProjection : IO Result :=
  let name :=
    "BucketInfo.status projects messages, bytes, history, lastSeq and subjects from their sources"
  let subjects : Array (String × Nat) :=
    #[("$KV.orders.a", 2), ("$KV.orders.a.b", 1), ("$KV.orders.c", 3)]
  let info := statusInfo "orders" 5 23 8192 7 30 subjects
  let status := info.status
  let unlimited := statusInfo "events" (-1) 0 0 0 0 #[]
  let unlimitedStatus := unlimited.status
  let sourceBound :=
    status.messages == info.stream.state.messages &&
      status.bytes == info.stream.state.bytes &&
      status.history == info.stream.config.max_msgs_per_subject &&
      status.lastSeq == info.stream.state.last_seq &&
      status.subjects == info.subjects
  check name
    (sourceBound &&
      status.messages == 23 && status.bytes == 8192 &&
      status.history == 5 && status.lastSeq == 30 &&
      status.subjects == subjects &&
      status.lastSeq != info.stream.state.first_seq &&
      unlimitedStatus.messages == 0 && unlimitedStatus.bytes == 0 &&
      unlimitedStatus.history == -1 &&
      unlimitedStatus.history == unlimited.stream.config.max_msgs_per_subject &&
      unlimitedStatus.lastSeq == 0 && unlimitedStatus.subjects.isEmpty &&
      status != unlimitedStatus)
    s!"status {repr status}, state {repr info.stream.state}, \
      config history {repr info.stream.config.max_msgs_per_subject}, \
      unlimited {repr unlimitedStatus}"

/-- One delivered entry for the pure reductions. -/
private def kvEntry (seq : Nat) (subject : String)
    (kind : Watch.Kind := .put) : Watch.Entry :=
  { streamSeq := seq
    subject := subject
    payload := ByteArray.empty
    headers := none
    kind := kind }

/-- `Entry.key?` strips the bucket's `$KV.<bucket>.` prefix and keeps a dotted
key's suffix, while a subject outside the bucket's filter and a suffix the key
grammar refuses are refused with a message naming the fault. -/
def entryKeyReduction : IO Result :=
  let name :=
    "a delivered entry reduces to its bucket key and refuses malformed or foreign subjects"
  let accepted : List (String × String × String) :=
    [ ("orders", "$KV.orders.a", "a")
    , ("orders", "$KV.orders.a.b", "a.b")
    , ("orders", "$KV.orders.a/b", "a/b")
    , ("orders", "$KV.orders.A0-x_y=z", "A0-x_y=z")
    , ("events", "$KV.events.k.1", "k.1") ]
  let acceptanceFailures := accepted.filterMap fun (bucket, subject, expected) =>
    match (kvEntry 1 subject).key? bucket with
    | .ok actual =>
      if actual == expected then none
      else some s!"{repr subject} in {bucket} -> {repr actual}, expected {repr expected}"
    | .error message => some s!"{repr subject} in {bucket} refused: {message}"
  let refused : List (String × String × String) :=
    [ ("orders", "$KV.orders.", "not a valid KV key")
    , ("orders", "$KV.orders.a..b", "not a valid KV key")
    , ("orders", "$KV.orders.a.*", "not a valid KV key")
    , ("orders", "$KV.orders.a.>", "not a valid KV key")
    , ("orders", "$KV.orders", "outside the bucket's")
    , ("orders", "$KV.ordersx.a", "outside the bucket's")
    , ("orders", "$KV.other.a", "outside the bucket's")
    , ("orders", "orders.a", "outside the bucket's")
    , ("events", "$KV.orders.a", "outside the bucket's") ]
  let rejectionFailures := refused.filterMap fun (bucket, subject, phrase) =>
    match (kvEntry 1 subject).key? bucket with
    | .error message =>
      if message.contains phrase then none
      else some s!"{repr subject} in {bucket} refused without {repr phrase}: {message}"
    | .ok actual => some s!"{repr subject} in {bucket} accepted as {repr actual}"
  check name (acceptanceFailures.isEmpty && rejectionFailures.isEmpty)
    s!"acceptance failures {repr acceptanceFailures}, \
      rejection failures {repr rejectionFailures}"

/-- The key-state fold records each key's latest `(revision, kind)` in delivery
order: a later put replaces an earlier revision, delete and purge markers leave
the key out, a later put restores it with the later sequence, a dotted key
keeps its suffix, and live names and revisions are the same live set. -/
def keyStateFold : IO Result :=
  let name :=
    "the key-state fold keeps each key's latest operation and projects live keys and revisions"
  let entries : List Watch.Entry :=
    [ kvEntry 1 "$KV.orders.a" .put
    , kvEntry 2 "$KV.orders.a" .put
    , kvEntry 3 "$KV.orders.b" .put
    , kvEntry 4 "$KV.orders.b" .delete
    , kvEntry 5 "$KV.orders.c" .put
    , kvEntry 6 "$KV.orders.c" .purge
    , kvEntry 7 "$KV.orders.d" .delete
    , kvEntry 8 "$KV.orders.d" .put
    , kvEntry 9 "$KV.orders.x.y" .put
    , kvEntry 10 "$KV.orders.e" .purge
    , kvEntry 11 "$KV.orders.e" .put ]
  let expectedKeys : List String := ["a", "d", "e", "x.y"]
  let expectedRevisions : List (String × Nat) :=
    [ ("a", 2), ("d", 8), ("e", 11), ("x.y", 9) ]
  let malformedOk :=
    match Watch.KeyState.fold "orders" [kvEntry 1 "$KV.orders.a..b" .put] with
    | .error message => message.contains "not a valid KV key"
    | .ok _ => false
  let foreignOk :=
    match Watch.KeyState.fold "orders" [kvEntry 1 "$KV.events.a" .put] with
    | .error message => message.contains "outside the bucket's"
    | .ok _ => false
  let nonLiveStep := Watch.KeyState.step ∅ "solo" 4 .delete
  let nonLiveOk :=
    (Watch.KeyState.liveKeys nonLiveStep).isEmpty &&
      (Watch.KeyState.liveRevisions nonLiveStep).isEmpty
  match Watch.KeyState.fold "orders" entries with
  | .error message => check name false s!"fold refused: {message}"
  | .ok state =>
    let keys := Watch.KeyState.liveKeys state
    let revisions := Watch.KeyState.liveRevisions state
    check name
      (sameElements expectedKeys keys && sameElements expectedRevisions revisions &&
        keys.length == expectedKeys.length && malformedOk && foreignOk && nonLiveOk)
      s!"keys {repr keys} expected {repr expectedKeys}, \
        revisions {repr revisions} expected {repr expectedRevisions}, \
        malformed {malformedOk}, foreign {foreignOk}, non-live {nonLiveOk}"

/-- The success `type` value a stream-message get response carries. -/
private def kvGetType : String := "io.nats.jetstream.api.v1.stream_msg_get_response"

/-- A stored-value get response with no headers. -/
private def kvStoredValueJson (subject : String) (seq : Nat) : String :=
  "{\"type\":\"" ++ kvGetType ++ "\"," ++
    "\"message\":{\"subject\":\"" ++ subject ++ "\",\"seq\":" ++ toString seq ++
    ",\"time\":\"2026-12-25T00:00:00Z\"}}"

/-- A get response whose stored message carries the raw header block `hdrs`. -/
private def kvStoredHeadersJson (subject : String) (seq : Nat) (hdrs : String) : String :=
  "{\"type\":\"" ++ kvGetType ++ "\"," ++
    "\"message\":{\"subject\":\"" ++ subject ++ "\",\"seq\":" ++ toString seq ++
    ",\"hdrs\":\"" ++ hdrs ++ "\",\"time\":\"2026-12-25T00:00:00Z\"}}"

/-- A get response carrying an API error. -/
private def kvGetErrorJson (code errCode : Nat) (description : String) : String :=
  "{\"type\":\"" ++ kvGetType ++ "\"," ++
    "\"error\":{\"code\":" ++ toString code ++ ",\"err_code\":" ++ toString errCode ++
    ",\"description\":\"" ++ description ++ "\"}}"

/-- The base64 raw header block of a `KV-Operation: DEL` tombstone. -/
private def kvDelHdrsBase64 : String :=
  "TkFUUy8xLjANCktWLU9wZXJhdGlvbjogREVMDQoNCg=="

/-- The base64 raw header block of a `KV-Operation: PURGE` marker. -/
private def kvPurgeHdrsBase64 : String :=
  "TkFUUy8xLjANCktWLU9wZXJhdGlvbjogUFVSR0UNCg0K"

/-- The outcome of one `Client.keyExists` in words, for a failure detail. -/
private def describeKeyExistsResult :
    Except (Client.GetError String) Bool → String
  | .ok present => s!"ok {present}"
  | .error (.invalidRequest message) => s!"invalidRequest ({message})"
  | .error (.request error) => s!"request ({repr error})"
  | .error (.transport error) => s!"transport ({repr error})"
  | .error (.malformed message) => s!"malformed ({message})"
  | .error (.streamNotFound error) => s!"streamNotFound ({repr error})"
  | .error (.badRequest error) => s!"badRequest ({repr error})"
  | .error (.apiError error) => s!"apiError ({repr error})"
  | .error (.missing (.noMessage _)) => "missing noMessage"
  | .error (.missing (.deleted _)) => "missing deleted"

/-- Run one `Client.keyExists` over a scripted fake host and return the
outcome with the exchanges it made. -/
private def runKeyExists (bucket key : String) (answer : Nats.RequestResult) :
    IO (Except (Client.GetError String) Bool × List Client.Exchange) := do
  let exchanges ← IO.mkRef ([] : List Client.Exchange)
  let client : Client String :=
    { host := purgeScriptedHost exchanges answer, timeoutMs := 1234 }
  let result ← Client.keyExists client bucket key
  let recorded ← exchanges.get
  pure (result, recorded)

/-- `Client.keyExists` is one get exchange: a stored value and a stored put
answer true; a no-message answer and stored delete and purge markers answer
false; a missing stream, bad request, other API error, malformed reply, request
failure and transport failure each propagate unchanged; and an invalid key or
bucket makes no exchange. -/
def keyExistsMapping : IO Result := do
  let name :=
    "keyExists answers true for a stored value, false for absent and tombstoned keys, and propagates every other GetError"
  let storedJson := kvStoredValueJson "$KV.orders.a" 42
  let (storedResult, storedExchanges) ←
    runKeyExists "orders" "a" (.ok (purgeReplyMessage storedJson))
  let storedOk :=
    (match storedResult with
     | .ok true => true
     | _ => false) &&
      (match storedExchanges with
       | [exchange] =>
         exchange.subject == "$JS.API.STREAM.MSG.GET.KV_orders" &&
           exchange.timeoutMs == 1234 && exchange.headers == none &&
           String.fromUTF8? exchange.payload ==
             some "{\"last_by_subj\":\"$KV.orders.a\"}"
       | _ => false)
  let (noMessageResult, noMessageExchanges) ←
    runKeyExists "orders" "absent"
      (.ok (purgeReplyMessage (kvGetErrorJson 404 10037 "no message found")))
  let noMessageOk :=
    (match noMessageResult with
     | .ok false => true
     | _ => false) && noMessageExchanges.length == 1
  let (deletedResult, deletedExchanges) ←
    runKeyExists "orders" "gone"
      (.ok (purgeReplyMessage
        (kvStoredHeadersJson "$KV.orders.gone" 9 kvDelHdrsBase64)))
  let deleteMarkerOk :=
    (match deletedResult with
     | .ok false => true
     | _ => false) && deletedExchanges.length == 1
  let (purgedResult, purgedExchanges) ←
    runKeyExists "orders" "purged"
      (.ok (purgeReplyMessage
        (kvStoredHeadersJson "$KV.orders.purged" 10 kvPurgeHdrsBase64)))
  let purgeMarkerOk :=
    (match purgedResult with
     | .ok false => true
     | _ => false) && purgedExchanges.length == 1
  let streamMissing : ApiError :=
    { code := 404, err_code := some 10059, description := some "stream not found" }
  let badRequestError : ApiError :=
    { code := 400, err_code := some 10003, description := some "bad request" }
  let otherError : ApiError :=
    { code := 500, err_code := some 10002, description := some "internal error" }
  let (streamMissingResult, streamMissingExchanges) ←
    runKeyExists "orders" "a"
      (.ok (purgeReplyMessage (kvGetErrorJson 404 10059 "stream not found")))
  let streamMissingOk :=
    (match streamMissingResult with
     | .error (.streamNotFound error) =>
       error == streamMissing && streamMissingExchanges.length == 1
     | _ => false)
  let (badRequestResult, badRequestExchanges) ←
    runKeyExists "orders" "a"
      (.ok (purgeReplyMessage (kvGetErrorJson 400 10003 "bad request")))
  let badRequestOk :=
    (match badRequestResult with
     | .error (.badRequest error) =>
       error == badRequestError && badRequestExchanges.length == 1
     | _ => false)
  let (apiErrorResult, apiErrorExchanges) ←
    runKeyExists "orders" "a"
      (.ok (purgeReplyMessage (kvGetErrorJson 500 10002 "internal error")))
  let apiErrorOk :=
    (match apiErrorResult with
     | .error (.apiError error) =>
       error == otherError && apiErrorExchanges.length == 1
     | _ => false)
  let (malformedResult, malformedExchanges) ←
    runKeyExists "orders" "a" (.ok (purgeReplyMessage "not json"))
  let malformedOk :=
    (match malformedResult with
     | .error (.malformed _) => true
     | _ => false) && malformedExchanges.length == 1
  let (requestResult, requestExchanges) ←
    runKeyExists "orders" "a" (.error .timeout)
  let requestOk :=
    (match requestResult with
     | .error (.request .timeout) => requestExchanges.length == 1
     | _ => false)
  let transportExchanges ← IO.mkRef ([] : List Client.Exchange)
  let transportClient : Client String :=
    { host := purgeTransportHost transportExchanges "socket closed" }
  let transportResult ← Client.keyExists transportClient "orders" "a"
  let transportRecorded ← transportExchanges.get
  let transportOk :=
    (match transportResult with
     | .error (.transport "socket closed") => transportRecorded.length == 1
     | _ => false)
  let (invalidKeyResult, invalidKeyExchanges) ←
    runKeyExists "orders" "a..b" (.ok (purgeReplyMessage storedJson))
  let invalidKeyOk :=
    (match invalidKeyResult with
     | .error (.invalidRequest _) => invalidKeyExchanges.isEmpty
     | _ => false)
  let (invalidBucketResult, invalidBucketExchanges) ←
    runKeyExists "bad.bucket" "a" (.ok (purgeReplyMessage storedJson))
  let invalidBucketOk :=
    (match invalidBucketResult with
     | .error (.invalidRequest _) => invalidBucketExchanges.isEmpty
     | _ => false)
  check name
    (storedOk && noMessageOk && deleteMarkerOk && purgeMarkerOk &&
      streamMissingOk && badRequestOk && apiErrorOk && malformedOk &&
      requestOk && transportOk && invalidKeyOk && invalidBucketOk)
    s!"stored {storedOk} ({describeKeyExistsResult storedResult}), \
      noMessage {noMessageOk} ({describeKeyExistsResult noMessageResult}), \
      delete marker {deleteMarkerOk}, purge marker {purgeMarkerOk}, \
      stream missing {streamMissingOk}, bad request {badRequestOk}, \
      apiError {apiErrorOk}, malformed {malformedOk} \
      ({describeKeyExistsResult malformedResult}), \
      request {requestOk}, transport {transportOk}, \
      invalid key {invalidKeyOk}, invalid bucket {invalidBucketOk}"

/-- The consumer configuration the keys enumeration requests in the fake host:
the caller-named ephemeral pull consumer over the bucket's `$KV.orders.>` filter
at `deliver_policy: all`. -/
private def kvKeysTestConfig (consumer : String) : ConsumerConfig :=
  { name := some consumer
    durable_name := none
    ack_policy := .none
    deliver_policy := .all
    opt_start_seq := none
    opt_start_time := none
    ack_wait := none
    max_deliver := none
    replay_policy := .instant
    filter_subject := some "$KV.orders.>"
    deliver_subject := none
    deliver_group := none
    max_ack_pending := none
    max_waiting := none }

/-- A server-shaped consumer create or info response carrying `pending` pending
messages. -/
private def kvConsumerInfoJson (responseType : String) (pending : Nat) : String :=
  "{\"type\":\"" ++ responseType ++ "\"," ++
    "\"stream_name\":\"KV_orders\",\"name\":\"kr\"," ++
    "\"created\":\"2026-12-25T00:00:00Z\"," ++
    "\"config\":" ++ Json.compress (Lean.toJson (kvKeysTestConfig "kr")) ++ "," ++
    "\"delivered\":{\"consumer_seq\":0,\"stream_seq\":0}," ++
    "\"ack_floor\":{\"consumer_seq\":0,\"stream_seq\":0}," ++
    "\"num_ack_pending\":0,\"num_redelivered\":0,\"num_waiting\":0," ++
    "\"num_pending\":" ++ toString pending ++ "," ++
    "\"ts\":\"2026-12-25T00:00:00Z\"}"

/-- A fake host for the shared keys enumeration: it answers the consumer
create, info and delete exchanges and serves the scripted deliveries one per
pull, recording every exchange and pull. -/
private def kvKeysEnumerationHost
    (exchanges : IO.Ref (List Client.Exchange))
    (pulls : IO.Ref (List (String × String × Fetch.FetchRequest)))
    (deliveries : IO.Ref (List Nats.Msg))
    (pending : Nat) (deleteSuccess : Bool) : Client.Host String :=
  { request := fun exchange => do
      exchanges.modify (fun recorded => recorded ++ [exchange])
      if exchange.subject == "$JS.API.CONSUMER.CREATE.KV_orders.kr" then
        let text := kvConsumerInfoJson
          "io.nats.jetstream.api.v1.consumer_create_response" pending
        return .ok (.ok { subject := viewOfString "reply", payload := viewOfString text })
      else if exchange.subject == "$JS.API.CONSUMER.INFO.KV_orders.kr" then
        let text := kvConsumerInfoJson
          "io.nats.jetstream.api.v1.consumer_info_response" pending
        return .ok (.ok { subject := viewOfString "reply", payload := viewOfString text })
      else if exchange.subject == "$JS.API.CONSUMER.DELETE.KV_orders.kr" then
        let text := "{\"type\":\"io.nats.jetstream.api.v1.consumer_delete_response\"," ++
          "\"success\":" ++ (if deleteSuccess then "true" else "false") ++ "}"
        return .ok (.ok { subject := viewOfString "reply", payload := viewOfString text })
      else
        return .error "unexpected request"
    pullBatch := fun stream consumer request _timeout => do
      pulls.modify (fun recorded => recorded ++ [(stream, consumer, request)])
      let remaining ← deliveries.get
      match remaining with
      | message :: rest =>
        deliveries.set rest
        return .ok { messages := [message], status := none }
      | [] =>
        let batch : Nats.JetStream.Fetch.Batch :=
          { messages := [],
            status := some (.noMessages (viewOfString "no messages")) }
        return .ok batch }

/-- One delivered bucket message with an acknowledgement subject for `seq` and
the operation's stored header block. -/
private def kvDelivery (seq : Nat) (subject : String) (kind : Watch.Kind) : Nats.Msg :=
  let reply := viewOfString s!"$JS.ACK.KV_orders.kr.1.{seq}.{seq}.0.0"
  let headers : Option Headers.HeaderBlock :=
    match kind with
    | .put => none
    | .delete => some { fields := [(viewOfString operationHeader, viewOfString "DEL")] }
    | .purge => some { fields := [(viewOfString operationHeader, viewOfString "PURGE")] }
  { subject := viewOfString subject
    reply := some reply
    headers := headers
    payload := default }

/-- The scripted deliveries of the keys-enumeration fake host: same-key
revisions, a delete, a purge, restoration by a later put and a dotted key. -/
private def kvKeysDeliveries : List Nats.Msg :=
  [ kvDelivery 1 "$KV.orders.a" .put
  , kvDelivery 2 "$KV.orders.a" .put
  , kvDelivery 3 "$KV.orders.b" .put
  , kvDelivery 4 "$KV.orders.b" .delete
  , kvDelivery 5 "$KV.orders.c" .put
  , kvDelivery 6 "$KV.orders.c" .purge
  , kvDelivery 7 "$KV.orders.d" .delete
  , kvDelivery 8 "$KV.orders.d" .put
  , kvDelivery 9 "$KV.orders.x.y" .put ]

/-- The expected consumer-create body of the keys enumeration. -/
private def kvKeysCreateBody? : Option String :=
  match Api.Consumer.CreateRequest.make? "KV_orders" "kr" "KV_orders"
      (kvKeysTestConfig "kr") with
  | .ok request => some (Api.Consumer.CreateRequest.body request).compress
  | .error _ => none

/-- Run one keys or key-revisions enumeration over the scripted fake host and
return its outcome with the recorded exchanges and pulls. -/
private def runKeysEnumeration (revisions : Bool) (pending : Nat)
    (deliveries : List Nats.Msg) (deleteSuccess : Bool) :
    IO (Except (Client.KeysError String) (List String) ×
      Except (Client.KeysError String) (List (String × Nat)) ×
      List Client.Exchange × List (String × String × Nats.JetStream.Fetch.FetchRequest)) := do
  let exchanges ← IO.mkRef ([] : List Client.Exchange)
  let pulls ← IO.mkRef ([] : List (String × String × Nats.JetStream.Fetch.FetchRequest))
  let queue ← IO.mkRef deliveries
  let host := kvKeysEnumerationHost exchanges pulls queue pending deleteSuccess
  let client : Client String := { host := host, timeoutMs := 4321 }
  let namesResult ←
    if revisions then
      pure (.ok ([] : List String))
    else
      Client.keys client "orders" "kr"
  let revisionsResult ←
    if revisions then
      Client.keyRevisions client "orders" "kr"
    else
      pure (.ok ([] : List (String × Nat)))
  let recordedExchanges ← exchanges.get
  let recordedPulls ← pulls.get
  pure (namesResult, revisionsResult, recordedExchanges, recordedPulls)

/-- `Client.keyRevisions` and `Client.keys` reuse the same bounded one-consumer
enumeration: one `CONSUMER.CREATE` with the exact filter body, one
`CONSUMER.INFO`, exactly `num_pending` no-wait single-message pulls, and one
`CONSUMER.DELETE`; both return the same live keys with each key's latest put
revision; a failed pull still deletes the consumer and a delete failure wins as
`KeysError.cleanup`; and a malformed delivered subject is `KeysError.read`
after the consumer is deleted. -/
def keyRevisionsClient : IO Result := do
  let name :=
    "keyRevisions and keys share one bounded consumer read and keep cleanup and malformed-delivery errors typed"
  let expectedRevisions : List (String × Nat) := [("a", 2), ("d", 8), ("x.y", 9)]
  let expectedKeys : List String := ["a", "d", "x.y"]
  let (_, revisionsResult, revisionExchanges, revisionPulls) ←
    runKeysEnumeration true 9 kvKeysDeliveries true
  let (keysResult, _, keysExchanges, keysPulls) ←
    runKeysEnumeration false 9 kvKeysDeliveries true
  let expectedPull : Fetch.FetchRequest := { batch := 1, no_wait := true }
  let exchangeSequence :=
    [ "$JS.API.CONSUMER.CREATE.KV_orders.kr"
    , "$JS.API.CONSUMER.INFO.KV_orders.kr"
    , "$JS.API.CONSUMER.DELETE.KV_orders.kr" ]
  let exchangesOk (recorded : List Client.Exchange) : Bool :=
    recorded.map (fun exchange => exchange.subject) == exchangeSequence &&
      match recorded with
      | [create, info, delete] =>
        create.headers == none && create.timeoutMs == 4321 &&
          String.fromUTF8? create.payload == kvKeysCreateBody? &&
          String.fromUTF8? info.payload == some "{}" &&
          String.fromUTF8? delete.payload == some "{}"
      | _ => false
  let pullsOk (recorded : List (String × String × Fetch.FetchRequest)) : Bool :=
    recorded.length == 9 &&
      recorded.all fun (stream, consumer, request) =>
        stream == "KV_orders" && consumer == "kr" && request == expectedPull
  let revisionsOk :=
    match revisionsResult with
    | .ok revisions => sameElements expectedRevisions revisions
    | .error _ => false
  let keysOk :=
    match keysResult with
    | .ok keysList => sameElements expectedKeys keysList
    | .error _ => false
  let sharedOk :=
    revisionsOk && keysOk &&
      exchangesOk revisionExchanges && exchangesOk keysExchanges &&
      pullsOk revisionPulls && pullsOk keysPulls &&
      (revisionExchanges.map (fun exchange => exchange.subject) ==
        keysExchanges.map (fun exchange => exchange.subject))
  -- A short pull fails `incomplete`, but the cleanup delete failure wins.
  let shortDeliveries := (kvKeysDeliveries.take 2)
  let (_, shortResult, shortExchanges, shortPulls) ←
    runKeysEnumeration true 3 shortDeliveries false
  let cleanupWinsOk :=
    (match shortResult with
     | .error (.cleanup (.notDeleted _)) =>
       shortExchanges.map (fun exchange => exchange.subject) == exchangeSequence &&
         shortPulls.length == 3
     | _ => false)
  -- A malformed delivered subject is `read`, after the consumer was deleted.
  let (_, malformedResult, malformedExchanges, malformedPulls) ←
    runKeysEnumeration true 1 [kvDelivery 1 "$KV.orders.a..b" .put] true
  let malformedReadOk :=
    (match malformedResult with
     | .error (.read (.malformed message)) =>
       message.contains "not a valid KV key" &&
         malformedExchanges.map (fun exchange => exchange.subject) ==
           exchangeSequence &&
         malformedPulls.length == 1
     | _ => false)
  check name
    (sharedOk && cleanupWinsOk && malformedReadOk)
    s!"revisions {revisionsOk}, keys {keysOk}, exchanges ok \
      {exchangesOk revisionExchanges}/{exchangesOk keysExchanges}, pulls ok \
      {pullsOk revisionPulls}/{pullsOk keysPulls}, cleanup wins {cleanupWinsOk} \
      (exchanges {shortExchanges.length}, pulls {shortPulls.length}), malformed \
      read {malformedReadOk} (exchanges {malformedExchanges.length}, pulls \
      {malformedPulls.length})"

/-! ## Configured API prefix -/

/-- The stream configuration an `OBJ`-like bucket stream reports in the
prefix route checks. -/
private def prefixKvStreamConfig : StreamConfig :=
  { name := "KV_orders"
    subjects := #["$KV.orders.>"]
    retention := .limits
    storage := .file
    max_consumers := -1
    max_msgs := -1
    max_msgs_per_subject := 2
    max_bytes := -1
    max_age := 0
    max_msg_size := -1
    discard := .new
    num_replicas := 1
    no_ack := false
    duplicate_window := 0 }

/-- The bucket configuration the prefix route checks create and update. -/
private def prefixKvBucketConfig : BucketConfig :=
  { name := "orders", history := 2, maxAge := 0, storage := .file,
    allowMsgTtl := false }

/-- A stream-info response for the prefix host carrying `subjects` in
`state.subjects` and the given paging totals. -/
private def prefixKvInfoJson (subjects : String) (offset limit total : Nat) : String :=
  "{\"type\":\"io.nats.jetstream.api.v1.stream_info_response\"," ++
    "\"config\":" ++ (StreamConfig.toJson prefixKvStreamConfig).compress ++ "," ++
    "\"created\":\"2026-12-25T00:00:00Z\"," ++
    "\"state\":{\"messages\":1,\"bytes\":5,\"first_seq\":1,\"last_seq\":1," ++
    "\"consumer_count\":0,\"first_ts\":\"2026-12-25T00:00:00Z\"," ++
    "\"last_ts\":\"2026-12-25T00:00:00Z\",\"subjects\":" ++ subjects ++ "}," ++
    "\"ts\":\"2026-12-25T00:00:00Z\"," ++
    "\"total\":" ++ toString total ++ ",\"offset\":" ++ toString offset ++
    ",\"limit\":" ++ toString limit ++ "}"

/-- The consumer configuration the prefix host reports in create and info
responses for `consumer`. -/
private def prefixKvConsumerConfig (consumer : String) : ConsumerConfig :=
  { name := some consumer
    durable_name := none
    ack_policy := .none
    deliver_policy := .all
    opt_start_seq := none
    opt_start_time := none
    ack_wait := none
    max_deliver := none
    replay_policy := .instant
    filter_subject := some "$KV.orders.>"
    deliver_subject := none
    deliver_group := none
    max_ack_pending := none
    max_waiting := none }

/-- A consumer create or info response for `consumer` with no pending
messages. -/
private def prefixKvConsumerInfoJson (responseType consumer : String) : String :=
  "{\"type\":\"io.nats.jetstream.api.v1." ++ responseType ++ "_response\"," ++
    "\"stream_name\":\"KV_orders\",\"name\":\"" ++ consumer ++ "\"," ++
    "\"created\":\"2026-12-25T00:00:00Z\"," ++
    "\"config\":" ++ Json.compress (Lean.toJson (prefixKvConsumerConfig consumer)) ++ "," ++
    "\"delivered\":{\"consumer_seq\":0,\"stream_seq\":0}," ++
    "\"ack_floor\":{\"consumer_seq\":0,\"stream_seq\":0}," ++
    "\"num_ack_pending\":0,\"num_redelivered\":0,\"num_waiting\":0," ++
    "\"num_pending\":0,\"ts\":\"2026-12-25T00:00:00Z\"}"

/-- The generic API error reply the prefix host answers where an operation
only needs its exchange recorded. -/
private def prefixKvSystemErrorJson : String :=
  "{\"type\":\"io.nats.jetstream.api.v1.system_response\"," ++
    "\"error\":{\"code\":400,\"err_code\":10003,\"description\":\"bad request\"}}"

/-- The server's no-message get answer. -/
private def prefixKvGetMissingJson : String :=
  "{\"type\":\"io.nats.jetstream.api.v1.stream_msg_get_response\"," ++
    "\"error\":{\"code\":404,\"err_code\":10037,\"description\":\"no message found\"}}"

/-- A fake host recording each API exchange and pull.  It serves two pages of
each filtered stream-info read, succeeds on consumer create/info/delete and
key publishes, and returns the generic API error elsewhere. -/
private def prefixKvHost (root : String)
    (exchanges : IO.Ref (List Client.Exchange))
    (pulls : IO.Ref (List (String × String × Fetch.FetchRequest × Nat))) :
    Client.Host String :=
  { request := fun exchange => do
      exchanges.modify (fun recorded => recorded ++ [exchange])
      let text := (String.fromUTF8? exchange.payload).getD ""
      let answer :=
        if exchange.subject == root ++ ".STREAM.INFO.KV_orders" then
          if text == "{}" then
            prefixKvInfoJson "{}" 0 0 0
          else if text.contains "\"offset\":1" then
            prefixKvInfoJson "{\"$KV.orders.b\":1}" 1 1 2
          else
            prefixKvInfoJson "{\"$KV.orders.a\":1}" 0 1 2
        else if exchange.subject == root ++ ".STREAM.MSG.GET.KV_orders" then
          prefixKvGetMissingJson
        else if exchange.subject == root ++ ".STREAM.UPDATE.KV_orders" then
          prefixKvSystemErrorJson
        else if exchange.subject == root ++ ".STREAM.DELETE.KV_orders" then
          prefixKvSystemErrorJson
        else if exchange.subject == root ++ ".STREAM.PURGE.KV_orders" then
          prefixKvSystemErrorJson
        else if exchange.subject == root ++ ".STREAM.CREATE.KV_orders" then
          prefixKvSystemErrorJson
        else if exchange.subject.startsWith (root ++ ".CONSUMER.CREATE.KV_orders.") then
          prefixKvConsumerInfoJson "consumer_create"
            ((exchange.subject.drop (root ++ ".CONSUMER.CREATE.KV_orders.").length).toString)
        else if exchange.subject.startsWith (root ++ ".CONSUMER.INFO.KV_orders.") then
          prefixKvConsumerInfoJson "consumer_info"
            ((exchange.subject.drop (root ++ ".CONSUMER.INFO.KV_orders.").length).toString)
        else if exchange.subject.startsWith (root ++ ".CONSUMER.DELETE.KV_orders.") then
          "{\"type\":\"io.nats.jetstream.api.v1.consumer_delete_response\"," ++
            "\"success\":true}"
        else if exchange.subject.startsWith "$KV." then
          "{\"stream\":\"KV_orders\",\"seq\":1}"
        else
          prefixKvSystemErrorJson
      let reply : Nats.Msg :=
        { subject := viewOfString "reply", payload := viewOfString answer }
      return .ok (.ok reply)
    pullBatch := fun stream consumer request timeout => do
      pulls.modify (fun recorded => recorded ++ [(stream, consumer, request, timeout)])
      let batch : Fetch.Batch :=
        { messages := [], status := some (.noMessages (viewOfString "no messages")) }
      return .ok batch }

/-- The exact subjects every KV client request sends under `root`, in the
order the suite issues them; the five `$KV.orders.key` entries are the data
publishes, which stay unprefixed. -/
private def prefixKvSubjects (root : String) : List String :=
  [ root ++ ".STREAM.CREATE.KV_orders"
  , "$KV.orders.key"
  , "$KV.orders.key"
  , "$KV.orders.key"
  , "$KV.orders.key"
  , "$KV.orders.key"
  , root ++ ".STREAM.MSG.GET.KV_orders"
  , root ++ ".STREAM.MSG.GET.KV_orders"
  , root ++ ".STREAM.INFO.KV_orders"
  , root ++ ".STREAM.INFO.KV_orders"
  , root ++ ".STREAM.INFO.KV_orders"
  , root ++ ".STREAM.INFO.KV_orders"
  , root ++ ".STREAM.INFO.KV_orders"
  , root ++ ".STREAM.UPDATE.KV_orders"
  , root ++ ".STREAM.DELETE.KV_orders"
  , root ++ ".STREAM.PURGE.KV_orders"
  , root ++ ".CONSUMER.CREATE.KV_orders.hconsumer"
  , root ++ ".CONSUMER.INFO.KV_orders.hconsumer"
  , root ++ ".CONSUMER.DELETE.KV_orders.hconsumer"
  , root ++ ".CONSUMER.CREATE.KV_orders.kconsumer"
  , root ++ ".CONSUMER.INFO.KV_orders.kconsumer"
  , root ++ ".CONSUMER.DELETE.KV_orders.kconsumer"
  , root ++ ".CONSUMER.CREATE.KV_orders.rconsumer"
  , root ++ ".CONSUMER.INFO.KV_orders.rconsumer"
  , root ++ ".CONSUMER.DELETE.KV_orders.rconsumer"
  , root ++ ".CONSUMER.CREATE.KV_orders.wconsumer"
  , root ++ ".CONSUMER.DELETE.KV_orders.wconsumer" ]

/-- Run every KV client operation once over the recording host under
`apiPrefix` and return its exchanges and pulls. -/
private def runPrefixKvSuite (apiPrefix : ApiPrefix) :
    IO (List Client.Exchange ×
      List (String × String × Fetch.FetchRequest × Nat)) := do
  let exchanges ← IO.mkRef ([] : List Client.Exchange)
  let pulls ← IO.mkRef ([] : List (String × String × Fetch.FetchRequest × Nat))
  let client : Client String :=
    { host := prefixKvHost apiPrefix.prefix exchanges pulls
      timeoutMs := 4321
      apiPrefix := apiPrefix }
  let _ ← Client.createBucket client prefixKvBucketConfig
  let _ ← Client.put client "orders" "key" "v1".toUTF8
  let _ ← Client.createIfAbsent client "orders" "key" "v2".toUTF8
  let _ ← Client.compareAndUpdate client "orders" "key" 3 "v3".toUTF8
  let _ ← Client.delete client "orders" "key"
  let _ ← Client.purge client "orders" "key"
  let _ ← Client.get client "orders" "key"
  let _ ← Client.keyExists client "orders" "key"
  let _ ← Client.bucketInfo client "orders"
  let _ ← Client.bucketStatus client "orders"
  let _ ← Client.updateBucket client prefixKvBucketConfig
  let _ ← Client.deleteBucket client "orders"
  let _ ← Client.purgeBucket client "orders"
  let _ ← Client.history client "orders" "key" "hconsumer"
  let _ ← Client.keys client "orders" "kconsumer"
  let _ ← Client.keyRevisions client "orders" "rconsumer"
  match ← Client.watch client "orders" "wconsumer" (.key "key") 1 with
  | .ok handle =>
    let _ ← Client.watchNext client handle
    let _ ← Client.stopWatch client handle
    pure ()
  | .error _ => pure ()
  let recordedExchanges ← exchanges.get
  let recordedPulls ← pulls.get
  pure (recordedExchanges, recordedPulls)

/-- Every KV client API route uses the configured domain prefix with exact
subjects and both paging subjects, the default stays `$JS.API`, and request
payloads, headers, deadlines, pull arguments and `$KV` data subjects are
byte-identical between the two runs. -/
def configuredPrefixRoutes : IO Result := do
  let name :=
    "every KV client route uses the configured apiPrefix while data subjects, payloads and headers stay unchanged"
  let domain : ApiPrefix :=
    match ApiPrefix.ofDomain? "X" with
    | .ok value => value
    | .error _ => .default
  let (defaultExchanges, defaultPulls) ← runPrefixKvSuite .default
  let (configuredExchanges, configuredPulls) ← runPrefixKvSuite domain
  let defaultSubjects := defaultExchanges.map (fun exchange => exchange.subject)
  let configuredSubjects := configuredExchanges.map (fun exchange => exchange.subject)
  let defaultOk := defaultSubjects == prefixKvSubjects "$JS.API"
  let configuredOk := configuredSubjects == prefixKvSubjects "$JS.X.API"
  let exchangesOk :=
    defaultExchanges.length == configuredExchanges.length &&
      (defaultExchanges.zip configuredExchanges).all fun (defaultOne, configuredOne) =>
        defaultOne.payload == configuredOne.payload &&
          defaultOne.headers == configuredOne.headers &&
          defaultOne.timeoutMs == configuredOne.timeoutMs
  let pullsOk := defaultPulls == configuredPulls && defaultPulls.length == 1
  let dataOk :=
    (List.all ((defaultExchanges.take 6).drop 1) fun exchange =>
        exchange.subject == "$KV.orders.key") &&
      (List.all ((configuredExchanges.take 6).drop 1) fun exchange =>
        exchange.subject == "$KV.orders.key")
  let omittedExchanges ← IO.mkRef ([] : List Client.Exchange)
  let omittedPulls ←
    IO.mkRef ([] : List (String × String × Fetch.FetchRequest × Nat))
  let omittedClient : Client String :=
    { host := prefixKvHost "$JS.API" omittedExchanges omittedPulls
      timeoutMs := 4321 }
  let _ ← Client.createBucket omittedClient prefixKvBucketConfig
  let omittedRecorded ← omittedExchanges.get
  let omittedOk :=
    match omittedRecorded with
    | [exchange] => exchange.subject == "$JS.API.STREAM.CREATE.KV_orders"
    | _ => false
  check name
    (defaultOk && configuredOk && exchangesOk && pullsOk && dataOk &&
      omittedOk)
    s!"default subjects {defaultOk} ({defaultSubjects.length} exchanges), \
      configured subjects {configuredOk} ({configuredSubjects.length} exchanges), \
      payloads/headers/deadlines {exchangesOk}, pulls {pullsOk} \
      ({defaultPulls.length}/{configuredPulls.length}), data subjects {dataOk}, \
      omitted field {omittedOk}"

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
  let bucketPurgeRequestCheck ← bucketPurgeRequest
  let bucketPurgeResultCheck ← bucketPurgeResult
  let purgeBucketClientCheck ← purgeBucketClient
  let bucketStatusProjectionCheck ← bucketStatusProjection
  let entryKeyReductionCheck ← entryKeyReduction
  let keyStateFoldCheck ← keyStateFold
  let keyExistsMappingCheck ← keyExistsMapping
  let keyRevisionsClientCheck ← keyRevisionsClient
  let prefixRoutesCheck ← configuredPrefixRoutes
  return [keyGrammarCheck, bucketMappingCheck, createCheck, updateCheck,
    deleteCheck, purgeCheck, mutationSubjectCheck, ttlWireCheck,
    putHeadersCheck, mutationHeadersWithTtlCheck, wildcardFilterCheck,
    watchTargetPatternCheck, bucketPurgeRequestCheck, bucketPurgeResultCheck,
    purgeBucketClientCheck, bucketStatusProjectionCheck, entryKeyReductionCheck,
    keyStateFoldCheck, keyExistsMappingCheck, keyRevisionsClientCheck,
    prefixRoutesCheck]

end NatsTest.JetStream.Kv
