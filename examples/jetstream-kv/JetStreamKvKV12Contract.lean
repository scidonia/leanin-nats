/-
  KV12: a pattern watch "a.*" delivers exactly its matching keys in stream
  order and excludes deeper and sibling keys, and a pattern watch "a.>" spans
  deeper key tokens while excluding siblings.

  The live scenario runs on one connection through the example's public client.
  It creates a fresh bucket `KV12B` with history 2 and file storage, then
  writes six distinct keys in one fixed order: `a.1`, `a.2`, `a.x.y`, `b.1`,
  `b.2` and `a.3`, binding every acknowledgement.  On that same connection it
  creates the `KV12STAR` watch with pattern `a.*` at start sequence 1 and pulls
  two entries, binding them to the `a.1` and `a.2` puts; after the `b.2` and
  `a.3` writes it pulls one more entry, binding it to `a.3` and asserting it is
  neither the deeper key `a.x.y`'s nor the sibling `b.2`'s sequence, then pulls
  once more for the bounded no-entry check and stops the watch.  It then
  creates the `KV12GT` watch with pattern `a.>` at start sequence 1, pulls the
  four matching entries `a.1`, `a.2`, `a.x.y` and `a.3` in stream order, each
  bound to its own acknowledgement, pulls once more for the bounded no-entry
  check and stops that watch.

  Deterministic `Client.Host String` fakes cover what the live broker cannot: a
  capturing host records the public `Client.watch` request's subject and body
  for five pattern/key/bucket targets and binds each captured consumer-create
  request's `stream_name`, `action` and `config.filter_subject` to that call's
  target; and a counting host checks that five malformed patterns and two
  wildcard key targets are each refused as `.invalidRequest` with the named
  form and make no exchange.

  The driver parses the typed constructors and compares structured fields; it
  never searches printed text for tokens.  A failed relation prints one `FAIL`
  line with the expected and observed values and exits 1.
-/
import JetStreamKvSupport
import Nats.JetStream.Kv.Client

open Lean
open Nats.JetStream
open Nats.JetStream.Kv

namespace JetStreamKvKV12Contract

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream kv: a pattern watch \"a.*\" delivers exactly its matching keys in stream order and excludes deeper and sibling keys, and a pattern watch \"a.>\" spans deeper key tokens while excluding siblings"

/-- The bucket this scenario creates and watches. -/
private def bucketName : String := "KV12B"

/-- The one-token-deep key written first. -/
private def a1Key : String := "a.1"

/-- The second one-token-deep key. -/
private def a2Key : String := "a.2"

/-- The deeper key under `a.` that `a.*` must exclude and `a.>` must deliver. -/
private def axyKey : String := "a.x.y"

/-- The sibling key written before the third `a` match. -/
private def b1Key : String := "b.1"

/-- The sibling key written before the fourth `a.>` match. -/
private def b2Key : String := "b.2"

/-- The last one-token-deep key, written after the siblings. -/
private def a3Key : String := "a.3"

/-- The `a.*` watch consumer's name. -/
private def starConsumer : String := "KV12STAR"

/-- The `a.>` watch consumer's name. -/
private def gtConsumer : String := "KV12GT"

/-- The stream sequence both watches start at. -/
private def startSequence : Nat := 1

/-- The payload bytes of the `a.1` put. -/
private def a1Payload : ByteArray := "KV12 a.1 payload bytes".toUTF8

/-- The payload bytes of the `a.2` put. -/
private def a2Payload : ByteArray := "KV12 a.2 payload bytes".toUTF8

/-- The payload bytes of the `a.x.y` put. -/
private def axyPayload : ByteArray := "KV12 a.x.y payload bytes".toUTF8

/-- The payload bytes of the `b.1` put. -/
private def b1Payload : ByteArray := "KV12 b.1 payload bytes".toUTF8

/-- The payload bytes of the `b.2` put. -/
private def b2Payload : ByteArray := "KV12 b.2 payload bytes".toUTF8

/-- The payload bytes of the `a.3` put. -/
private def a3Payload : ByteArray := "KV12 a.3 payload bytes".toUTF8

/-- The bucket configuration the scenario creates: history 2, no maximum age
and file storage, with `allowMsgTtl` omitted so its default `false` is used. -/
private def config : BucketConfig :=
  { name := bucketName, history := 2, maxAge := 0, storage := .file }

/-- The transport error type the live driver's host reports. -/
private abbrev TransportError := TransportBridge.ClientError

/-- A KV client over the example's LeanIn host. -/
private abbrev KvClient := Client TransportError

/-- The stream a bucket is stored in, from the bucket's name alone. -/
private def streamOf (bucket : String) : String :=
  BucketConfig.streamName { name := bucket }

/-- The relations this scenario binds for one delivered entry: the stream
sequence of the write's own acknowledgement, the key's subject, the submitted
payload bytes and the operation kind. -/
private structure ExpectedEntry where
  streamSeq : Nat
  subject : String
  payload : ByteArray
  kind : Watch.Kind

/-- One row of the fake-host pattern-mapping table: the consumer name, the
target passed to the public watch, and the wire filter subject that target
must produce. -/
private structure MappingRow where
  consumer : String
  target : Watch.Target
  expectedFilter : String

/-- The five mapping rows, with the explicit wire filter subject each target
must produce. -/
private def mappingRows : List MappingRow :=
  [ { consumer := "KV12M0", target := Watch.Target.pattern "a.*",
      expectedFilter := "$KV.KV12B.a.*" },
    { consumer := "KV12M1", target := Watch.Target.pattern "a.>",
      expectedFilter := "$KV.KV12B.a.>" },
    { consumer := "KV12M2", target := Watch.Target.pattern "a.1",
      expectedFilter := "$KV.KV12B.a.1" },
    { consumer := "KV12M3", target := Watch.Target.key "alpha",
      expectedFilter := "$KV.KV12B.alpha" },
    { consumer := "KV12M4", target := Watch.Target.bucket,
      expectedFilter := "$KV.KV12B.>" } ]

/-- The bytes of a value as printable text with their exact size. -/
private def describeBytes (bytes : ByteArray) : String :=
  s!"{bytes.size} bytes {repr (String.fromUTF8? bytes)}"

/-- A delivered entry as its structured fields. -/
private def describeEntry (entry : Watch.Entry) : String :=
  s!"subject {repr entry.subject}, seq {entry.streamSeq}, \
     kind {repr entry.kind}, data {describeBytes entry.payload}"

/-- Why a bucket-create produced no stream description, in words. -/
private def describeCreateError {τ : Type} [Repr τ] :
    Client.CreateError τ → String
  | .invalidRequest message => s!"invalid request: {message}"
  | .request error => s!"request failed: {repr error}"
  | .transport error => s!"transport failed: {repr error}"
  | .malformed message => s!"malformed response: {message}"
  | .apiError error => s!"API error: {repr error}"

/-- Why a write produced no acknowledgement, in words. -/
private def describeMutationError {τ : Type} [Repr τ] :
    Client.MutationError τ → String
  | .invalidRequest message => s!"invalid request: {message}"
  | .request error => s!"request failed: {repr error}"
  | .transport error => s!"transport failed: {repr error}"
  | .malformed message => s!"malformed response: {message}"
  | .apiError error => s!"API error: {repr error}"
  | .conflict error => s!"conflict: {repr error}"

/-- Why a consumer administration exchange produced no typed result, in
words. -/
private def describeConsumerError {τ : Type} [Repr τ] :
    Client.ConsumerError τ → String
  | .invalidRequest message => s!"invalid request: {message}"
  | .request error => s!"request failed: {repr error}"
  | .transport error => s!"transport failed: {repr error}"
  | .malformed message => s!"malformed response: {message}"
  | .apiError error => s!"API error: {repr error}"
  | .notDeleted message => s!"not deleted: {message}"

/-- Why one bounded pull produced no entry, in words. -/
private def describeNextError {τ : Type} [Repr τ] :
    Client.NextError τ → String
  | .invalidRequest message => s!"invalid request: {message}"
  | .request error => s!"request failed: {repr error}"
  | .transport error => s!"transport failed: {repr error}"
  | .malformed message => s!"malformed delivery: {message}"
  | .consumerDeleted => "the consumer was deleted"
  | .unexpectedStatus status => s!"unexpected status: {repr status}"

/-- Fail unless `expected` and `observed` agree, naming both. -/
private def checkEq {α : Type} [BEq α] [Repr α] (label : String)
    (expected observed : α) : ExceptT String IO Unit :=
  if expected == observed then
    pure ()
  else
    throw s!"{label}: expected {repr expected}, observed {repr observed}"

/-- Fail unless `observed` differs from `forbidden`, naming both. -/
private def checkNe {α : Type} [BEq α] [Repr α] (label : String)
    (forbidden observed : α) : ExceptT String IO Unit :=
  if forbidden == observed then
    throw s!"{label}: expected a value other than {repr forbidden}, \
             observed {repr observed}"
  else
    pure ()

/-- Fail unless `text` contains `needle`, naming both. -/
private def checkContains (label : String) (text needle : String) :
    ExceptT String IO Unit :=
  if text.contains needle then
    pure ()
  else
    throw s!"{label}: expected {repr text} to contain {repr needle}"

/-- Fail unless `lower < upper`, naming both. -/
private def checkLt (label : String) (lower upper : Nat) : ExceptT String IO Unit :=
  if lower < upper then
    pure ()
  else
    throw s!"{label}: expected {lower} < {upper}"

/-- Fail unless the entry carries the expected acknowledgement sequence,
subject, payload bytes and kind. -/
private def checkEntry (label : String) (expected : ExpectedEntry)
    (observed : Watch.Entry) : ExceptT String IO Unit := do
  checkEq s!"{label}'s stream sequence" expected.streamSeq observed.streamSeq
  checkEq s!"{label}'s subject" expected.subject observed.subject
  checkEq s!"{label}'s payload bytes" expected.payload observed.payload
  checkEq s!"{label}'s kind" expected.kind observed.kind

/-- Pull one entry from a watch, failing when the bounded pull reports no
entry or its own error. -/
private def nextEntry (client : KvClient) (handle : Watch.Handle)
    (label : String) : ExceptT String IO Watch.Entry := do
  match ← Client.watchNext client handle with
  | .error error =>
    throw s!"{label}: expected one delivered entry, observed {describeNextError error}"
  | .ok none =>
    throw s!"{label}: expected one delivered entry, observed no entry within \
             the bounded wait"
  | .ok (some observed) => pure observed

/-- Assert the bounded pull reports no further entry. -/
private def expectNoMoreEntry (client : KvClient) (handle : Watch.Handle)
    (label : String) : ExceptT String IO Unit := do
  match ← Client.watchNext client handle with
  | .ok none => pure ()
  | .ok (some entry) =>
    throw s!"{label}: expected none within the bounded wait, observed a \
             delivered {describeEntry entry}"
  | .error error =>
    throw s!"{label}: expected none within the bounded wait, observed \
             {describeNextError error}"

/-- Create one named watch and check its handle binds the requested stream,
consumer, target and start sequence. -/
private def createWatch (client : KvClient) (consumer : String)
    (target : Watch.Target) (label : String) : ExceptT String IO Watch.Handle := do
  match ← Client.watch client bucketName consumer target startSequence with
  | .ok handle => do
      checkEq s!"{label}: the handle's stream" (streamOf bucketName) handle.stream
      checkEq s!"{label}: the handle's consumer" consumer handle.consumer
      checkEq s!"{label}: the handle's target" target handle.target
      checkEq s!"{label}: the handle's start sequence"
        startSequence handle.startSequence
      pure handle
  | .error error =>
    throw s!"{label}: expected a watch handle, observed \
             {describeConsumerError error}"

/-- Stop one watch and fail unless the consumer delete succeeded. -/
private def stopWatch (client : KvClient) (handle : Watch.Handle)
    (label : String) : ExceptT String IO Unit := do
  match ← Client.stopWatch client handle with
  | .ok () => pure ()
  | .error error =>
    throw s!"{label}: expected the consumer delete to succeed, observed \
             {describeConsumerError error}"

/-- Put `payload` under `key` and return the acknowledgement, checking its
stream. -/
private def putKey (client : KvClient) (key : String) (payload : ByteArray)
    (label : String) : ExceptT String IO Ack.PubAck := do
  match ← Client.put client bucketName key payload with
  | .ok ack => do
      checkEq s!"{label}: the acknowledgement's stream"
        (streamOf bucketName) ack.stream
      pure ack
  | .error error =>
    throw s!"{label}: expected `.ok ack`, observed \
             {describeMutationError error}"

/-- The live scenario: bucket create and six ordered writes, the `a.*` watch's
matching entries and bounded no-entry check, then the `a.>` watch's four
matching entries and bounded no-entry check, stopping both watches. -/
private def exercise (client : KvClient) : ExceptT String IO Unit := do
  -- 1. Bucket creation.
  match ← Client.createBucket client config with
  | .ok response => do
      checkEq "the bucket's stream name" (streamOf bucketName) response.config.name
      checkEq "the bucket's config subjects"
        #[Key.subjectFilter bucketName] response.config.subjects
  | .error error =>
    throw s!"the bucket create failed: {describeCreateError error}"

  -- 2. Six ordered writes.
  let a1Ack ← putKey client a1Key a1Payload "the put of a.1"
  let a2Ack ← putKey client a2Key a2Payload "the put of a.2"
  let axyAck ← putKey client axyKey axyPayload "the put of a.x.y"
  let b1Ack ← putKey client b1Key b1Payload "the put of b.1"
  checkEq "the first put is the fresh stream's first message"
    startSequence a1Ack.seq
  checkLt "the a.1 and a.2 acknowledgement order" a1Ack.seq a2Ack.seq
  checkLt "the a.2 and a.x.y acknowledgement order" a2Ack.seq axyAck.seq
  checkLt "the a.x.y and b.1 acknowledgement order" axyAck.seq b1Ack.seq

  -- 3. The a.* watch and its first two matching entries.
  let starHandle ← createWatch client starConsumer (Watch.Target.pattern "a.*")
    "the a.* pattern watch"
  let e1 ← nextEntry client starHandle "the a.* watch's first entry"
  checkEntry "the a.* watch's first entry"
    { streamSeq := a1Ack.seq
      subject := Key.subject bucketName a1Key
      payload := a1Payload
      kind := .put } e1
  let e2 ← nextEntry client starHandle "the a.* watch's second entry"
  checkEntry "the a.* watch's second entry"
    { streamSeq := a2Ack.seq
      subject := Key.subject bucketName a2Key
      payload := a2Payload
      kind := .put } e2
  checkLt "the a.* entries' stream order" e1.streamSeq e2.streamSeq

  -- 5. The non-matching writes, then the a.* watch's third entry and none.
  let b2Ack ← putKey client b2Key b2Payload "the put of b.2"
  let a3Ack ← putKey client a3Key a3Payload "the put of a.3"
  checkLt "the b.1 and b.2 acknowledgement order" b1Ack.seq b2Ack.seq
  checkLt "the b.2 and a.3 acknowledgement order" b2Ack.seq a3Ack.seq
  let e3 ← nextEntry client starHandle "the a.* watch's third entry"
  checkEntry "the a.* watch's third entry"
    { streamSeq := a3Ack.seq
      subject := Key.subject bucketName a3Key
      payload := a3Payload
      kind := .put } e3
  checkNe "the a.* third entry's stream sequence, distinct from the sibling \
    b.2 put's" b2Ack.seq e3.streamSeq
  checkNe "the a.* third entry's stream sequence, distinct from the deeper \
    a.x.y put's" axyAck.seq e3.streamSeq
  expectNoMoreEntry client starHandle
    "the a.* watch after its three matching entries"
  stopWatch client starHandle "the a.* watch"

  -- 6. The a.> watch's four matching entries and none.
  let gtHandle ← createWatch client gtConsumer (Watch.Target.pattern "a.>")
    "the a.> pattern watch"
  let g1 ← nextEntry client gtHandle "the a.> watch's first entry"
  checkEntry "the a.> watch's first entry"
    { streamSeq := a1Ack.seq
      subject := Key.subject bucketName a1Key
      payload := a1Payload
      kind := .put } g1
  let g2 ← nextEntry client gtHandle "the a.> watch's second entry"
  checkEntry "the a.> watch's second entry"
    { streamSeq := a2Ack.seq
      subject := Key.subject bucketName a2Key
      payload := a2Payload
      kind := .put } g2
  let g3 ← nextEntry client gtHandle "the a.> watch's third entry"
  checkEntry "the a.> watch's third entry"
    { streamSeq := axyAck.seq
      subject := Key.subject bucketName axyKey
      payload := axyPayload
      kind := .put } g3
  let g4 ← nextEntry client gtHandle "the a.> watch's fourth entry"
  checkEntry "the a.> watch's fourth entry"
    { streamSeq := a3Ack.seq
      subject := Key.subject bucketName a3Key
      payload := a3Payload
      kind := .put } g4
  checkLt "the a.> entries' first and second stream order"
    g1.streamSeq g2.streamSeq
  checkLt "the a.> entries' second and third stream order"
    g2.streamSeq g3.streamSeq
  checkLt "the a.> entries' third and fourth stream order"
    g3.streamSeq g4.streamSeq
  expectNoMoreEntry client gtHandle
    "the a.> watch after its four matching entries"
  stopWatch client gtHandle "the a.> watch"

/-! ## Fake hosts for the deterministic branches -/

/-- A host that counts every exchange and fails it deterministically. -/
private def countingHost (requests : IO.Ref Nat) : Client.Host String :=
  { request := fun _ => do
      requests.modify (fun n => n + 1)
      return .error "unexpected request"
    pullBatch := fun _ _ _ _ =>
      return .error "unexpected pull" }

/-- A host that records each exchange and refuses to reply. -/
private def capturingHost (exchanges : IO.Ref (List Client.Exchange)) :
    Client.Host String :=
  { request := fun exchange => do
      exchanges.modify (fun recorded => recorded ++ [exchange])
      return .error "captured request: no fake reply"
    pullBatch := fun _ _ _ _ =>
      return .error "unexpected pull" }

/-- Assert one JSON object member is a string equal to `expected`. -/
private def checkStrMember (label member : String) (json : Json)
    (expected : String) : ExceptT String IO Unit := do
  match json.getObjVal? member with
  | .error message =>
    throw s!"{label}: expected member {member} to be the string \
             {repr expected}, observed no such member ({message})"
  | .ok value =>
    match value with
    | Json.str observed =>
      checkEq s!"{label}: member {member}" expected observed
    | other =>
      throw s!"{label}: expected member {member} to be the string \
               {repr expected}, observed non-string {other.compress}"

/-- Bind one captured watch exchange to its row's consumer and expected wire
filter: the subject names the consumer, and the parsed body names the stream,
the `create` action and the config's exact `filter_subject`. -/
private def checkMappingExchange (row : MappingRow) (exchange : Client.Exchange) :
    ExceptT String IO Unit := do
  let label := s!"the watch mapping for consumer {row.consumer}"
  checkEq s!"{label}: the exchange subject"
    ("$JS.API.CONSUMER.CREATE." ++ streamOf bucketName ++ "." ++ row.consumer)
    exchange.subject
  let text ←
    match String.fromUTF8? exchange.payload with
    | none => throw s!"{label}: the exchange payload is not UTF-8 text"
    | some text => pure text
  let json ←
    match Lean.Json.parse text with
    | .error message =>
      throw s!"{label}: the exchange payload did not parse: {message}"
    | .ok json => pure json
  checkStrMember label "stream_name" json (streamOf bucketName)
  checkStrMember label "action" json "create"
  match json.getObjVal? "config" with
  | .error message =>
    throw s!"{label}: expected a config object, observed no such member \
             ({message})"
  | .ok config =>
    checkStrMember (label ++ " config") "filter_subject" config
      row.expectedFilter

/-- Call the public watch for each row on the capturing host and check each
result is the typed transport error naming the refused reply. -/
private def runMappingRows (client : Client String) (rows : List MappingRow) :
    ExceptT String IO Unit := do
  match rows with
  | [] => pure ()
  | row :: rest => do
      match ← Client.watch client bucketName row.consumer row.target
          startSequence with
      | .error (.transport message) =>
        checkEq s!"the watch mapping for consumer {row.consumer}: the \
                   transport error" "captured request: no fake reply" message
      | .ok handle =>
        throw s!"the watch mapping for consumer {row.consumer}: expected \
                 `.error (.transport ...)`, observed a watch handle for \
                 consumer {repr handle.consumer}"
      | .error other =>
        throw s!"the watch mapping for consumer {row.consumer}: expected \
                 `.error (.transport ...)`, observed \
                 {describeConsumerError other}"
      runMappingRows client rest

/-- The five-target capturing host binds each public `Client.watch` request's
subject and `config.filter_subject` to that call's target; the host refuses to
reply, so each call returns the typed transport error and captures one
exchange. -/
private def checkPatternMapping : ExceptT String IO Unit := do
  let exchanges ← IO.mkRef ([] : List Client.Exchange)
  let client : Client String := { host := capturingHost exchanges }
  let rows := mappingRows
  runMappingRows client rows
  let recorded ← exchanges.get
  checkEq "the number of captured watch exchanges" 5 recorded.length
  match rows, recorded with
  | [r0, r1, r2, r3, r4], [e0, e1, e2, e3, e4] => do
      checkMappingExchange r0 e0
      checkMappingExchange r1 e1
      checkMappingExchange r2 e2
      checkMappingExchange r3 e3
      checkMappingExchange r4 e4
  | _, _ =>
    throw s!"the pattern-mapping rows and exchanges: expected 5 of each, \
             observed {rows.length} rows and {recorded.length} exchanges"

/-- A watch result expected to be an `.invalidRequest` whose message names
the refused form. -/
private def checkRefusedWatch (client : Client String) (consumer : String)
    (target : Watch.Target) (label needle : String) : ExceptT String IO Unit := do
  match ← Client.watch client bucketName consumer target startSequence with
  | .ok handle =>
    throw s!"{label}: expected `.error (.invalidRequest ...)`, observed a \
             watch handle for consumer {repr handle.consumer}"
  | .error (.invalidRequest message) =>
    checkContains s!"{label}: the refusal message" message needle
  | .error other =>
    throw s!"{label}: expected `.error (.invalidRequest ...)`, observed \
             {describeConsumerError other}"

/-- Malformed patterns and wildcard key targets are refused as
`.invalidRequest` before any exchange, and the host observes no request. -/
private def checkRefusalsBeforeExchange : ExceptT String IO Unit := do
  let requests ← IO.mkRef 0
  let client : Client String := { host := countingHost requests }
  checkRefusedWatch client "KV12BAD0" (Watch.Target.pattern "a..b")
    "the malformed pattern a..b" "valid KV key filter"
  checkRefusedWatch client "KV12BAD1" (Watch.Target.pattern "a.>.*")
    "the malformed pattern a.>.*" "valid KV key filter"
  checkRefusedWatch client "KV12BAD2" (Watch.Target.pattern "a.*b")
    "the malformed pattern a.*b" "valid KV key filter"
  checkRefusedWatch client "KV12BAD3" (Watch.Target.pattern "a b")
    "the malformed pattern a b" "valid KV key filter"
  checkRefusedWatch client "KV12BAD4" (Watch.Target.pattern ".a")
    "the malformed pattern .a" "valid KV key filter"
  checkRefusedWatch client "KV12BAD5" (Watch.Target.key "a.*")
    "the wildcard key a.*" "not a valid KV key"
  checkRefusedWatch client "KV12BAD6" (Watch.Target.key "a.>")
    "the wildcard key a.>" "not a valid KV key"
  let count ← requests.get
  checkEq "the number of host exchanges for the seven refused watches"
    (0 : Nat) count

/-! ## The live scenario and entry point -/

/-- Run the live scenario on the port's broker.  `withClient`'s result is the
`ExceptT` action itself, so the bind propagates its typed failure and yields
`Unit` on success. -/
private def runLive (port : Nat) : ExceptT String IO Unit := do
  let _ ← JetStreamKv.withClient port (fun tcp =>
    exercise (JetStreamKv.client tcp))

/-- The live scenario first, then the deterministic fake-host branches. -/
private def scenario (port : Nat) : ExceptT String IO Unit := do
  runLive port
  checkPatternMapping
  checkRefusalsBeforeExchange

/-- The broker port the harness passes: the first argument, or
`NATS_JETSTREAM_KV_PORT`. -/
private def brokerPort (args : List String) : IO Nat := do
  let portOf : Option String → Option Nat
    | some text => text.toNat?
    | none => none
  match portOf args.head? with
  | some port => pure port
  | none =>
    match portOf (← IO.getEnv "NATS_JETSTREAM_KV_PORT") with
    | some port => pure port
    | none =>
      throw (IO.userError
        "no broker port: pass it as the first argument or set NATS_JETSTREAM_KV_PORT")

/-- Run the scenario once and return the process status. -/
private def run (args : List String) : IO UInt32 := do
  let port ← brokerPort args
  match ← ExceptT.run (scenario port) with
  | .ok () =>
    IO.println s!"PASS  {checkName}"
    return 0
  | .error message =>
    IO.println s!"FAIL  {checkName}\n      {message}"
    return 1

end JetStreamKvKV12Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamKvKV12Contract.run args)
