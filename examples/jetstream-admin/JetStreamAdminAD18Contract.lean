/-
  AD18: stream configuration subject transforms round-trip through the public
  config JSON and the administration client, a stream input transform stores
  matching messages under the transformed subject while an unmatched subject
  is stored unchanged, and a sourced stream carries source transforms through
  create and info.

  Actor: a Lean application using the public `Nats.JetStream.StreamConfig`
  JSON boundary (`ofJsonString?`, `Lean.toJson`), the public
  `Nats.JetStream.Admin.Client` operations (`createStream`, `infoStream`,
  `getMessage`), and the public acknowledged publish path
  `TransportBridge.JetStream.publishWithAck` through this driver.
  Boundary: the public stream config JSON decode/encode, and the public
  administration client exchange over the loopback JetStream broker's
  `$JS.API.STREAM.CREATE.<stream>`, `$JS.API.STREAM.INFO.<stream>` and
  `$JS.API.STREAM.MSG.GET.<stream>` routes, plus acknowledged publishes over
  stream subjects, reached through the example's LeanIn host
  (`JetStreamAdmin.withClient` / `JetStreamAdmin.client` in
  `examples/jetstream-admin/JetStreamAdminSupport.lean`). The state observers
  are `infoStream` with its configuration viewed through the public
  `Lean.toJson info.config` JSON boundary, and `getMessage` stored
  subject/sequence/payload. No fake broker, no external network, no clock.
  Given: literal server-shaped config JSON documents carrying a top-level
  transform, a mirror transform and source transforms beside existing config
  controls and an ignored `description` member; an isolated loopback broker;
  stream `AD18_STREAM` over `subjects:["in.>"]` with the input transform
  `in.raw.>` → `out.cooked.>`; upstream `AD18_UPSTREAM` over
  `subjects:["ad18.raw.>"]`; sourced stream `AD18_SOURCED` carrying
  `subject_transforms` `ad18.raw.>` → `ad18.copy.>`; fixture publishes `raw`
  on `in.raw.a` with message id `ad18-raw` and `other` on `in.other` with
  message id `ad18-other`.
  When: one config round-trip invocation decodes and re-encodes the JSON
  documents, checks member preservation, defaults/omissions and refusal
  controls; then one live invocation creates the streams through
  `createStream`, publishes the two acknowledged messages, reads both stored
  messages through `getMessage`, reads the stored count through `infoStream`,
  and reads the sourced stream's configuration through `infoStream`.
  Then: the re-encoded full config binds the top-level transform, the mirror
  source transform and the source's transform array to their exact parsed
  JSON values, while the existing config controls stay unchanged and the
  unknown `description` member is absent; a minimal config omits the
  transform and sources members, a source without transforms omits
  `subject_transforms`, and ordered source transforms re-encode in order; the
  wrong-typed, null and incompletely-shaped transform forms are refused beside
  accepted counterparts decoded by the same decoder in the same run, with the
  same-run control reported (`same-run control passed: true`) in a failure
  detail. Live, the stored message for `in.raw.a` carries subject
  `out.cooked.a` and payload `raw`, the stored message for `in.other` keeps
  subject `in.other` and payload `other`, `AD18_STREAM` reports two messages,
  and `infoStream "AD18_SOURCED"` re-encodes sources[0].name as
  `AD18_UPSTREAM`, its transform array exactly as submitted, and an empty
  subjects array. The driver names no new Lean config field, so it compiles
  against the pre-change API and fails at its own assertion when the config
  JSON round trip drops the transform members or live storage does not
  transform. A failed relation prints one `FAIL` line with expected and
  observed values and exits 1; a passing run prints one `PASS` line and exits
  0.
-/
import JetStreamAdminSupport
import Nats.JetStream.Admin.Client
import Nats.JetStream.Api.Stream
import Nats.JetStream.Get
import Lean.Data.Json

open Lean
open Nats.JetStream

namespace JetStreamAdminAD18Contract

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream administration: stream subject transforms round-trip through config JSON and the administration client, matching publishes are stored under the transformed subject, and source transforms survive create and info"

/-- The stream whose input transform transforms matching subjects. -/
private def streamName : String := "AD18_STREAM"

/-- The ordinary upstream stream the sourced stream draws from. -/
private def upstreamName : String := "AD18_UPSTREAM"

/-- The sourced stream carrying source subject transforms. -/
private def sourcedName : String := "AD18_SOURCED"

/-- The live stream fixture with the input transform. -/
private def streamConfigJson : String :=
  "{\"name\":\"AD18_STREAM\",\"subjects\":[\"in.>\"]," ++
  "\"subject_transform\":{\"src\":\"in.raw.>\",\"dest\":\"out.cooked.>\"}}"

/-- The live upstream fixture. -/
private def upstreamConfigJson : String :=
  "{\"name\":\"AD18_UPSTREAM\",\"subjects\":[\"ad18.raw.>\"]}"

/-- The live sourced-stream fixture carrying a source transform. -/
private def sourcedConfigJson : String :=
  "{\"name\":\"AD18_SOURCED\",\"sources\":[{\"name\":\"AD18_UPSTREAM\"," ++
  "\"subject_transforms\":[{\"src\":\"ad18.raw.>\",\"dest\":\"ad18.copy.>\"}]}]}"

/-- A server-shaped config carrying every existing control, an unknown
`description`, a mirror transform, source transforms and a top-level
transform. -/
private def fullConfigJson : String :=
  "{\"name\":\"AD18_FULL\"," ++
  "\"subjects\":[\"orders.raw.>\"]," ++
  "\"retention\":\"limits\"," ++
  "\"storage\":\"file\"," ++
  "\"max_msgs\":1000," ++
  "\"discard\":\"old\"," ++
  "\"allow_direct\":true," ++
  "\"mirror_direct\":true," ++
  "\"allow_msg_ttl\":true," ++
  "\"republish\":{\"src\":\"orders.republish.src\",\"dest\":\"orders.republish.dest\",\"headers_only\":false}," ++
  "\"metadata\":{\"owner\":\"ad18\"}," ++
  "\"placement\":{\"cluster\":\"cluster-a\",\"tags\":[\"t1\"]}," ++
  "\"compression\":\"s2\"," ++
  "\"description\":\"ignored\"," ++
  "\"subject_transform\":{\"src\":\"orders.raw.>\",\"dest\":\"orders.cooked.>\"}," ++
  "\"mirror\":{\"name\":\"ORDERS_MIRROR\"," ++
  "\"subject_transforms\":[{\"src\":\"orders.src\",\"dest\":\"orders.mirror\"}]}," ++
  "\"sources\":[{\"name\":\"ORDERS_SOURCE\"," ++
  "\"subject_transforms\":[{\"src\":\"orders.archive.src\",\"dest\":\"orders.archive.dest\"}]}]}"

/-- The same-run control config carrying existing members and an ignored
`description`, with no transform members. -/
private def controlConfigJson : String :=
  "{\"name\":\"AD18_CONTROL\",\"subjects\":[\"control.>\"]," ++
  "\"retention\":\"limits\",\"storage\":\"file\",\"max_msgs\":500," ++
  "\"discard\":\"old\",\"allow_direct\":true,\"mirror_direct\":true," ++
  "\"allow_msg_ttl\":true," ++
  "\"republish\":{\"src\":\"control.republish.src\",\"dest\":\"control.republish.dest\",\"headers_only\":false}," ++
  "\"metadata\":{\"owner\":\"control\"}," ++
  "\"placement\":{\"cluster\":\"cluster-a\",\"tags\":[\"t1\"]}," ++
  "\"compression\":\"none\",\"description\":\"ignored\"}"

/-- A minimal config with only a name. -/
private def minimalConfigJson : String := "{\"name\":\"AD18_MIN\"}"

/-- A config carrying one valid top-level transform. -/
private def acceptTransformConfigJson : String :=
  "{\"name\":\"AD18_ACCEPT_TRANSFORM\"," ++
  "\"subject_transform\":{\"src\":\"x.>\",\"dest\":\"y.>\"}}"

/-- A config with a source carrying no transforms. -/
private def sourceWithoutTransformsJson : String :=
  "{\"name\":\"AD18_NO_TRANSFORMS\",\"sources\":[{\"name\":\"UP\"}]}"

/-- A config with ordered source transforms. -/
private def orderedSourceConfigJson : String :=
  "{\"name\":\"AD18_ORDERED_SOURCE\"," ++
  "\"sources\":[{\"name\":\"UP\",\"subject_transforms\":[" ++
  "{\"src\":\"a.>\",\"dest\":\"b.>\"},{\"src\":\"c.>\",\"dest\":\"d.>\"}]}]}"

/-- A valid source carrying a transform, the accepted counterpart for source
refusals. -/
private def acceptSourceConfigJson : String :=
  "{\"name\":\"AD18_ACCEPT_SOURCE\",\"sources\":[{\"name\":\"UP\"," ++
  "\"subject_transforms\":[{\"src\":\"x.>\",\"dest\":\"y.>\"}]}]}"

/-- A top-level transform refusal wrapper. -/
private def transformRefusalJson (member : String) : String :=
  "{\"name\":\"AD18_BAD_TRANSFORM\"," ++ member ++ "}"

/-- A source transform refusal wrapper. -/
private def sourceRefusalJson (member : String) : String :=
  "{\"name\":\"AD18_BAD_SOURCE\",\"sources\":[{\"name\":\"UP\"," ++
  member ++ "}]}"

/-- The transport error type this driver's host reports. -/
private abbrev TransportError := TransportBridge.ClientError

/-- An administration client over the example's LeanIn host. -/
private abbrev AdminClient := Nats.JetStream.Admin.Client TransportError

/-- Why an administration operation produced no typed response, in words. -/
private def describeError : Nats.JetStream.Admin.Client.Error TransportError → String
  | .invalidRequest message => s!"invalid request: {message}"
  | .request error => s!"request failed: {repr error}"
  | .transport error => s!"transport failed: {repr error}"
  | .malformed message => s!"malformed response: {message}"
  | .apiError error => s!"API error: {repr error}"
  | .notDeleted message => s!"not deleted: {message}"

/-- Parse a JSON document; a malformed fixture is a scaffolding failure. -/
private def parseJson (label text : String) : Except String Json :=
  match Json.parse text with
  | .ok json => pure json
  | .error message => throw s!"{label}: JSON did not parse: {message}"

/-- Decode a stream config through the public config JSON boundary. -/
private def decodeConfig (label text : String) : Except String StreamConfig :=
  match StreamConfig.ofJsonString? text with
  | .ok config => pure config
  | .error message =>
    throw s!"{label}: expected the stream config JSON to decode, observed refusal: {message}"

/-- Re-encode a stream config through the public `ToJson` instance and parse
the emitted text back. -/
private def encodeConfig (label : String) (config : StreamConfig) :
    Except String Json :=
  parseJson label (Lean.toJson config).compress

/-- Require a JSON value to equal an expected parsed value. -/
private def checkJsonValue (label : String) (expected observed : Json) :
    Except String Unit :=
  if expected == observed then
    pure ()
  else
    throw s!"{label}: expected {expected.compress}, observed {observed.compress}"

/-- Bind an observed JSON member to an expected parsed value, printing the
observed object on failure. -/
private def checkJsonMember (label : String) (observed : Json) (key : String)
    (expected : Json) : Except String Unit :=
  match observed.getObjVal? key with
  | .error _ =>
    throw s!"{label} member {key}: expected {expected.compress}, observed absent in {observed.compress}"
  | .ok value =>
    if value == expected then
      pure ()
    else
      throw s!"{label} member {key}: expected {expected.compress}, observed {value.compress} in {observed.compress}"

/-- Bind an observed JSON member to the fixture's parsed member value. -/
private def checkFixtureMember (label : String) (fixture observed : Json)
    (key : String) : Except String Unit := do
  let expected ←
    match fixture.getObjVal? key with
    | .ok value => pure value
    | .error _ => throw s!"{label}: fixture JSON has no member {key}"
  checkJsonMember label observed key expected

/-- Require an observed JSON member to be absent. -/
private def checkAbsentMember (label : String) (observed : Json) (key : String) :
    Except String Unit :=
  match observed.getObjVal? key with
  | .error _ => pure ()
  | .ok value =>
    throw s!"{label} member {key}: expected absent, observed {value.compress} in {observed.compress}"

/-- Require a JSON object member and return its value. -/
private def requireMember (label : String) (json : Json) (key : String) :
    Except String Json :=
  match json.getObjVal? key with
  | .ok value => pure value
  | .error _ =>
    throw s!"{label}: expected member {key}, observed absent in {json.compress}"

/-- Require a JSON object member that is itself an object and return it. -/
private def requireObjectMember (label : String) (json : Json) (key : String) :
    Except String Json := do
  let value ← requireMember label json key
  match value.getObj? with
  | .ok _ => pure value
  | .error _ =>
    throw s!"{label}: expected member {key} to be an object, observed {value.compress}"

/-- Require the first element of an array member to be an object and return
that element. -/
private def requireFirstArrayObject (label : String) (json : Json) (arrayKey : String) :
    Except String Json := do
  let array ← requireMember label json arrayKey
  let elements ←
    match array.getArr? with
    | .ok elements => pure elements
    | .error _ =>
      throw s!"{label}: expected member {arrayKey} to be an array, observed {array.compress}"
  match elements[0]? with
  | none =>
    throw s!"{label}: expected a nonempty array member {arrayKey}, observed {array.compress}"
  | some first =>
    match first.getObj? with
    | .ok _ => pure first
    | .error _ =>
      throw s!"{label}: expected the first element of {arrayKey} to be an object, observed {first.compress}"

/-- Require the first array element's object member and return it. -/
private def requireFirstArrayObjectMember (label : String) (json : Json)
    (arrayKey memberKey : String) : Except String Json := do
  let first ← requireFirstArrayObject label json arrayKey
  requireMember label first memberKey

/-- Require a JSON member of an object member and return it. -/
private def requireObjectMember'sMember (label : String) (json : Json)
    (objectKey memberKey : String) : Except String Json := do
  let object ← requireObjectMember label json objectKey
  requireMember label object memberKey

/-- Require a decode to fail with an error naming the transform member or
transform shape, beside an accepted counterpart decoded by the same decoder. -/
private def checkRefusedBesideAccepted (label invalidJson validJson : String) :
    Except String Unit := do
  match StreamConfig.ofJsonString? invalidJson with
  | .error message =>
    if message.contains "transform" then
      pure ()
    else
      throw s!"{label}: expected refusal naming the transform, observed {repr message}"
  | .ok config =>
    throw s!"{label}: expected refusal, observed decode: {(Lean.toJson config).compress}"
  match StreamConfig.ofJsonString? validJson with
  | .ok _ => pure ()
  | .error message =>
    throw s!"{label}: accepted counterpart was refused: {message}"

/-- Same-run control: existing members decode/re-encode unchanged and the
unknown `description` member is ignored. -/
private def checkSameRunControl : Except String Unit := do
  let fixture ← parseJson "the AD18 control fixture" controlConfigJson
  let config ← decodeConfig "the AD18 control fixture" controlConfigJson
  let observed ← encodeConfig "the AD18 control round trip" config
  for key in ["name", "subjects", "retention", "storage", "max_msgs",
      "discard", "allow_direct", "mirror_direct", "allow_msg_ttl",
      "republish", "metadata", "placement", "compression"] do
    checkFixtureMember "the AD18 control round trip" fixture observed key
  checkAbsentMember "the AD18 control round trip" observed "description"

/-- The pure config round-trip assertions: preservation, defaults/omissions,
ordering and refusal controls. -/
private def pureChecks : Except String Unit := do
  checkSameRunControl
  let controlReport := "same-run control passed: true"
  let assertions : Except String Unit := do
    -- Full server-shaped config.
    let fixture ← parseJson "the AD18 full fixture" fullConfigJson
    let fullConfig ← decodeConfig "the AD18 full fixture" fullConfigJson
    let observed ← encodeConfig "the AD18 full round trip" fullConfig
    for key in ["name", "subjects", "retention", "storage", "max_msgs",
        "discard", "allow_direct", "mirror_direct", "allow_msg_ttl",
        "republish", "metadata", "placement", "compression"] do
      checkFixtureMember "the AD18 full round trip" fixture observed key
    checkAbsentMember "the AD18 full round trip" observed "description"
    checkFixtureMember "the AD18 full round trip" fixture observed
      "subject_transform"
    let expectedMirrorTransforms ← requireObjectMember'sMember
      "the AD18 full fixture" fixture "mirror" "subject_transforms"
    let observedMirrorTransforms ← requireObjectMember'sMember
      "the AD18 full round trip" observed "mirror" "subject_transforms"
    checkJsonValue "the AD18 full round trip mirror transforms"
      expectedMirrorTransforms observedMirrorTransforms
    let expectedSourceTransforms ← requireFirstArrayObjectMember
      "the AD18 full fixture" fixture "sources" "subject_transforms"
    let observedSourceTransforms ← requireFirstArrayObjectMember
      "the AD18 full round trip" observed "sources" "subject_transforms"
    checkJsonValue "the AD18 full round trip source transforms"
      expectedSourceTransforms observedSourceTransforms

    -- Minimal config omits both transform-related members and sources.
    let minimal ← parseJson "the AD18 minimal fixture" minimalConfigJson
    let minimalConfig ← decodeConfig "the AD18 minimal fixture" minimalConfigJson
    let minimalObserved ← encodeConfig "the AD18 minimal round trip" minimalConfig
    checkFixtureMember "the AD18 minimal round trip" minimal minimalObserved "name"
    checkAbsentMember "the AD18 minimal round trip" minimalObserved
      "subject_transform"
    checkAbsentMember "the AD18 minimal round trip" minimalObserved "sources"

    -- A source without transforms omits subject_transforms when re-encoded.
    let noTransformsConfig ← decodeConfig
      "the AD18 source-without-transforms fixture" sourceWithoutTransformsJson
    let noTransformsObserved ← encodeConfig
      "the AD18 source-without-transforms round trip" noTransformsConfig
    let noTransformsFirst ← requireFirstArrayObject
      "the AD18 source-without-transforms round trip" noTransformsObserved "sources"
    checkAbsentMember "the AD18 source-without-transforms round trip"
      noTransformsFirst "subject_transforms"

    -- Ordered source transforms re-encode in order.
    let orderedFixture ← parseJson "the AD18 ordered-source fixture"
      orderedSourceConfigJson
    let orderedConfig ← decodeConfig "the AD18 ordered-source fixture"
      orderedSourceConfigJson
    let orderedObserved ← encodeConfig
      "the AD18 ordered-source round trip" orderedConfig
    let orderedExpected ← requireFirstArrayObjectMember
      "the AD18 ordered-source fixture" orderedFixture "sources"
      "subject_transforms"
    let orderedActual ← requireFirstArrayObjectMember
      "the AD18 ordered-source round trip" orderedObserved "sources"
      "subject_transforms"
    checkJsonValue "the AD18 ordered-source round trip"
      orderedExpected orderedActual

    -- A config with a top-level transform re-encodes it under its key.
    let acceptFixture ← parseJson "the AD18 transform fixture"
      acceptTransformConfigJson
    let acceptConfig ← decodeConfig "the AD18 transform fixture"
      acceptTransformConfigJson
    let acceptObserved ← encodeConfig "the AD18 transform round trip" acceptConfig
    checkFixtureMember "the AD18 transform round trip" acceptFixture
      acceptObserved "subject_transform"

    -- Top-level transform refusals beside an accepted counterpart.
    for (label, member) in [
        ("the AD18 null top-level transform refusal",
          "\"subject_transform\":null"),
        ("the AD18 string top-level transform refusal",
          "\"subject_transform\":\"orders.>\""),
        ("the AD18 number top-level transform refusal",
          "\"subject_transform\":42"),
        ("the AD18 array top-level transform refusal",
          "\"subject_transform\":[]"),
        ("the AD18 empty-object top-level transform refusal",
          "\"subject_transform\":{}"),
        ("the AD18 missing-src top-level transform refusal",
          "\"subject_transform\":{\"dest\":\"d\"}"),
        ("the AD18 missing-dest top-level transform refusal",
          "\"subject_transform\":{\"src\":\"s\"}"),
        ("the AD18 non-string-src top-level transform refusal",
          "\"subject_transform\":{\"src\":1,\"dest\":\"d\"}"),
        ("the AD18 non-string-dest top-level transform refusal",
          "\"subject_transform\":{\"src\":\"s\",\"dest\":1}")] do
      checkRefusedBesideAccepted label (transformRefusalJson member)
        acceptTransformConfigJson

    -- Source transform refusals beside an accepted counterpart.
    for (label, member) in [
        ("the AD18 null source-transform refusal",
          "\"subject_transforms\":null"),
        ("the AD18 string source-transform refusal",
          "\"subject_transforms\":\"orders.>\""),
        ("the AD18 number source-transform refusal",
          "\"subject_transforms\":42"),
        ("the AD18 object source-transform refusal",
          "\"subject_transforms\":{}"),
        ("the AD18 non-object source-transform element refusal",
          "\"subject_transforms\":[1]"),
        ("the AD18 missing-src source-transform refusal",
          "\"subject_transforms\":[{\"dest\":\"d\"}]"),
        ("the AD18 missing-dest source-transform refusal",
          "\"subject_transforms\":[{\"src\":\"s\"}]"),
        ("the AD18 non-string-src source-transform refusal",
          "\"subject_transforms\":[{\"src\":1,\"dest\":\"d\"}]"),
        ("the AD18 non-string-dest source-transform refusal",
          "\"subject_transforms\":[{\"src\":\"s\",\"dest\":1}]")] do
      checkRefusedBesideAccepted label (sourceRefusalJson member)
        acceptSourceConfigJson

    -- A top-level sources array with an element whose transform array has a
    -- malformed element is refused.
    checkRefusedBesideAccepted "the AD18 malformed source element refusal"
      ("{\"name\":\"AD18_BAD_SOURCE_ELEMENT\",\"sources\":[{\"name\":\"UP\"," ++
       "\"subject_transforms\":[{\"src\":\"s\",\"dest\":\"d\"},1]}]}")
      acceptSourceConfigJson
  match assertions with
  | .ok () => pure ()
  | .error message => throw s!"{message}; {controlReport}"

/-- Lift a pure JSON/config check into the IO error monad. -/
private def liftPure {α : Type} (result : Except String α) :
    ExceptT String IO α := do
  match result with
  | .ok value => pure value
  | .error message => throw message

/-- Decode a stream config fixture as a live setup step. -/
private def decodeConfigLive (label text : String) : ExceptT String IO StreamConfig := do
  match StreamConfig.ofJsonString? text with
  | .ok config => pure config
  | .error message =>
    throw s!"{label}: expected the stream config JSON to decode, observed refusal: {message}"

/-- Parse a JSON fixture as a typed check input. -/
private def parseJsonLive (label text : String) : ExceptT String IO Json := do
  match Json.parse text with
  | .ok json => pure json
  | .error message => throw s!"{label}: JSON did not parse: {message}"

/-- Fail unless `expected` and `observed` agree, naming both. -/
private def checkEq {α : Type} [BEq α] [Repr α] (label : String)
    (expected observed : α) : ExceptT String IO Unit :=
  if expected == observed then
    pure ()
  else
    throw s!"{label}: expected {repr expected}, observed {repr observed}"

/-- Require a stream create result to be `.ok`. -/
private def createStreamOk (client : AdminClient) (label : String)
    (config : StreamConfig) : ExceptT String IO Api.Stream.StreamCreateResponse := do
  match ← Nats.JetStream.Admin.Client.createStream client config with
  | .ok response => pure response
  | .error error => throw s!"{label}: the stream create failed: {describeError error}"

/-- Require an `infoStream` result to be `.ok`. -/
private def infoStreamOk (client : AdminClient) (label stream : String) :
    ExceptT String IO Api.Stream.StreamInfoResponse := do
  match ← Nats.JetStream.Admin.Client.infoStream client stream with
  | .ok info => pure info
  | .error error => throw s!"{label}: the stream info failed: {describeError error}"

/-- Publish one acknowledged message with the base four-argument bridge call
and return the stored sequence the acknowledgement reports. -/
private def publishStored (tcp : TransportBridge.Client) (label subject payload
    messageId stream : String) : ExceptT String IO Nat := do
  let outcome ← TransportBridge.JetStream.publishWithAck tcp subject
    payload.toUTF8 messageId
  match outcome with
  | .acknowledged receipt =>
    match receipt with
    | .stored observedStream seq =>
      if observedStream == stream then
        pure seq
      else
        throw s!"{label}: expected the acknowledgement to name stream \
          {repr stream}, observed {repr observedStream}"
    | .duplicate observedStream seq =>
      throw s!"{label}: expected a newly stored message, observed a duplicate \
        at {repr observedStream}:{seq}"
    | .refused apiError =>
      throw s!"{label}: the publish was refused: {repr apiError}"
  | .deadline => throw s!"{label}: the acknowledged publish timed out"
  | .noResponders => throw s!"{label}: the publish had no responders"
  | .closed cause =>
    throw s!"{label}: the client closed during the publish: {repr cause}"

/-- Read one stored message by sequence and bind subject, sequence and
payload bytes. -/
private def checkStoredMessage (client : AdminClient) (label stream : String)
    (seq : Nat) (subject payload : String) : ExceptT String IO Unit := do
  let seq64 := UInt64.ofNat seq
  match ← Nats.JetStream.Admin.Client.getMessage client stream
      { seq := some seq64 } with
  | .ok stored => do
    checkEq s!"{label}: the stored subject" subject stored.subject
    checkEq s!"{label}: the stored sequence" seq64 stored.seq
    checkEq s!"{label}: the stored payload bytes" payload.toUTF8 stored.data
  | .error error =>
    throw s!"{label}: expected .ok stored, observed error: {describeError error}"

/-- The live scenario: create the transformed stream and publish two
messages, read both stored subjects and the count, then create the upstream
and sourced streams and check the sourced stream's configuration round trip. -/
private def live (client : AdminClient) (tcp : TransportBridge.Client) :
    ExceptT String IO Unit := do
  -- AD18_STREAM with its input transform.
  let streamConfig ← decodeConfigLive "the AD18_STREAM fixture" streamConfigJson
  let created ← createStreamOk client "the AD18_STREAM create" streamConfig
  checkEq "the AD18_STREAM create response name" streamName created.config.name

  let rawSeq ← publishStored tcp "the AD18 raw publish" "in.raw.a" "raw"
    "ad18-raw" streamName
  let otherSeq ← publishStored tcp "the AD18 unmodified publish" "in.other"
    "other" "ad18-other" streamName

  checkStoredMessage client "the AD18 transformed stored message" streamName
    rawSeq "out.cooked.a" "raw"
  checkStoredMessage client "the AD18 unmodified stored message" streamName
    otherSeq "in.other" "other"

  let streamInfo ← infoStreamOk client "the AD18_STREAM info" streamName
  checkEq "the AD18_STREAM stored message count" 2 streamInfo.state.messages

  -- AD18_UPSTREAM and AD18_SOURCED with source transforms.
  let upstreamConfig ←
    decodeConfigLive "the AD18_UPSTREAM fixture" upstreamConfigJson
  let upstreamCreated ← createStreamOk client "the AD18_UPSTREAM create"
    upstreamConfig
  checkEq "the AD18_UPSTREAM create response name" upstreamName
    upstreamCreated.config.name

  let sourcedConfig ←
    decodeConfigLive "the AD18_SOURCED fixture" sourcedConfigJson
  let sourcedCreated ← createStreamOk client "the AD18_SOURCED create"
    sourcedConfig
  checkEq "the AD18_SOURCED create response name" sourcedName
    sourcedCreated.config.name

  let sourcedInfo ← infoStreamOk client "the AD18_SOURCED info" sourcedName
  let observedConfig ← liftPure (encodeConfig "the AD18_SOURCED info config"
    sourcedInfo.config)
  let fixture ← parseJsonLive "the AD18_SOURCED fixture" sourcedConfigJson

  let expectedSourceName ← liftPure (requireFirstArrayObjectMember
    "the AD18_SOURCED fixture" fixture "sources" "name")
  let observedSourceName ← liftPure (requireFirstArrayObjectMember
    "the AD18_SOURCED info config" observedConfig "sources" "name")
  liftPure (checkJsonValue "the AD18_SOURCED source name"
    expectedSourceName observedSourceName)

  let expectedSourceTransforms ← liftPure (requireFirstArrayObjectMember
    "the AD18_SOURCED fixture" fixture "sources" "subject_transforms")
  let observedSourceTransforms ← liftPure (requireFirstArrayObjectMember
    "the AD18_SOURCED info config" observedConfig "sources" "subject_transforms")
  liftPure (checkJsonValue "the AD18_SOURCED source transforms"
    expectedSourceTransforms observedSourceTransforms)

  let expectedSubjects ← liftPure (parseJson "the AD18_SOURCED empty subjects"
    "[]")
  let observedSubjects ← liftPure (requireMember
    "the AD18_SOURCED info config" observedConfig "subjects")
  liftPure (checkJsonValue "the AD18_SOURCED empty subjects"
    expectedSubjects observedSubjects)

/-- The broker port the harness passes: the first argument, or
`NATS_JETSTREAM_ADMIN_PORT`. -/
private def brokerPort (args : List String) : IO Nat := do
  let portOf : Option String → Option Nat
    | some text => text.toNat?
    | none => none
  match portOf args.head? with
  | some port => pure port
  | none =>
    match portOf (← IO.getEnv "NATS_JETSTREAM_ADMIN_PORT") with
    | some port => pure port
    | none =>
      throw (IO.userError
        "no broker port: pass it as the first argument or set NATS_JETSTREAM_ADMIN_PORT")

/-- Run the pure config round-trip assertions first, then the live scenario,
and return the process status.  A connection or setup failure is its own
error, not an assertion. -/
private def run (args : List String) : IO UInt32 := do
  match pureChecks with
  | .error message =>
    IO.println s!"FAIL  {checkName}\n      {message}"
    return 1
  | .ok () =>
    let port ← brokerPort args
    match ← JetStreamAdmin.withClient port (fun tcp =>
        live (JetStreamAdmin.client tcp) tcp) with
    | .ok () =>
      IO.println s!"PASS  {checkName}"
      return 0
    | .error message =>
      IO.println s!"FAIL  {checkName}\n      {message}"
      return 1

end JetStreamAdminAD18Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamAdminAD18Contract.run args)
