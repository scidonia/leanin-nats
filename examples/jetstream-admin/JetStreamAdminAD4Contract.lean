/-
  AD4: stream configuration breadth round-trips through the public config JSON
  and through the administration client on the loopback broker.

  Actor: a Lean application using the public `Nats.JetStream.StreamConfig`
  JSON surface (`ofJsonString?`, `Lean.toJson`) and the public
  `Nats.JetStream.Admin.Client` through this driver.
  Boundary: the public config JSON decode/encode, and the public
  `createStream` and `infoStream` operations over the loopback JetStream
  broker.  The broker's own answer to the leaf `STREAM.INFO` request, read
  through `Api.Stream.InfoRequest` on the same loopback connection, is the
  state observer.
  Given: a server-shaped config JSON carrying every modeled #60 member and an
  ordinary-stream control; a mirror config and a sourced config with omitted
  `subjects`; and a fresh broker where an upstream stream, a mirror of it and
  a sourced stream from it are created through the public client.
  When: one config round-trip invocation decodes and re-encodes the JSON
  documents, and then one live invocation creates the three streams through
  `createStream` and reads each through `infoStream` and the leaf observer.
  Then: the re-encoded JSON binds every modeled member to its parsed input
  value, the mirror and sourced configs re-encode `subjects: []` while the
  ordinary control re-encodes `subjects: [name]`; on the broker the upstream
  stream reports its subjects, `max_msgs`, `allow_direct`, `allow_msg_ttl`,
  `compression`, `metadata`, `placement` and `republish` values, the mirror
  reports its mirror name, inherited `mirror_direct`, metadata, compression
  and empty subjects, and the sourced stream reports its source entry with
  its filter and start members, metadata and empty subjects.  The diagnostic
  JSON text of the re-encoded config is the only text the driver parses; it
  never searches printed text for tokens, and a failed relation prints one
  `FAIL` line with the expected and observed values and exits 1.

  The driver names only members that exist in the base public API (`name`,
  `subjects`, `max_msgs` as typed fields) and inspects the widened members
  through the public config JSON boundary, so it compiles against the
  pre-change API and fails at its own assertion when the JSON round trip drops
  a member.
-/
import JetStreamAdminSupport
import Nats.JetStream.Admin.Client

open Lean
open Nats.JetStream

namespace JetStreamAdminAD4Contract

/-- The property this scenario states, as the line a run reports. -/
private def checkName : String :=
  "jetstream administration: stream configuration members round-trip through the public config JSON and the administration client"

/-- A server-shaped config carrying every modeled #60 member and the
ordinary-stream controls `name`, `subjects` and `max_msgs`. -/
private def fullConfigJson : String :=
  "{\"name\":\"AD4_FULL\"," ++
  "\"subjects\":[\"ad4.full.>\"]," ++
  "\"max_msgs\":50," ++
  "\"allow_direct\":true," ++
  "\"mirror_direct\":true," ++
  "\"allow_msg_ttl\":true," ++
  "\"mirror\":{\"name\":\"AD4_UPSTREAM\",\"filter_subject\":\"ad4.mirror.>\"," ++
  "\"opt_start_seq\":7,\"opt_start_time\":\"2024-01-02T03:04:05Z\"}," ++
  "\"sources\":[" ++
  "{\"name\":\"AD4_SOURCE_A\",\"filter_subject\":\"ad4.a.>\"," ++
  "\"opt_start_seq\":3,\"opt_start_time\":\"2024-02-03T04:05:06Z\"}," ++
  "{\"name\":\"AD4_SOURCE_B\"}]," ++
  "\"republish\":{\"src\":\"ad4.full.>\",\"dest\":\"ad4.repub.>\",\"headers_only\":true}," ++
  "\"metadata\":{\"owner\":\"team-a\",\"tier\":\"gold\"}," ++
  "\"placement\":{\"cluster\":\"c1\",\"tags\":[\"az-a\",\"az-b\"]}," ++
  "\"compression\":\"s2\"}"

/-- A server-shaped mirror config with omitted `subjects`. -/
private def mirrorSubjectsJson : String :=
  "{\"name\":\"AD4_MIRROR\",\"mirror\":{\"name\":\"AD4_UPSTREAM\"}," ++
  "\"metadata\":{\"role\":\"mirror\"},\"compression\":\"s2\"}"

/-- A server-shaped sourced config with omitted `subjects`. -/
private def sourcedSubjectsJson : String :=
  "{\"name\":\"AD4_SOURCED\"," ++
  "\"sources\":[{\"name\":\"AD4_UPSTREAM\",\"filter_subject\":\"ad4.orders.created\"," ++
  "\"opt_start_seq\":1}],\"metadata\":{\"role\":\"source\"}}"

/-- An ordinary stream config with omitted `subjects`, whose base control is
the stream name as its single subject. -/
private def ordinarySubjectsJson : String :=
  "{\"name\":\"AD4_ORDINARY\",\"max_msgs\":25}"

/-- The upstream live fixture: a plain stream carrying republish, metadata,
placement, direct and TTL flags, and S2 compression. -/
private def upstreamConfigJson : String :=
  "{\"name\":\"AD4_UPSTREAM\",\"subjects\":[\"ad4.orders.>\"],\"max_msgs\":100," ++
  "\"allow_direct\":true,\"allow_msg_ttl\":true,\"compression\":\"s2\"," ++
  "\"metadata\":{\"owner\":\"team-a\",\"tier\":\"gold\"}," ++
  "\"placement\":{\"cluster\":\"c1\",\"tags\":[\"az-a\"]}," ++
  "\"republish\":{\"src\":\"ad4.orders.>\",\"dest\":\"ad4.republication.>\",\"headers_only\":true}}"

/-- The mirror live fixture: a mirror of the upstream stream with omitted
`subjects`. -/
private def mirrorConfigJson : String :=
  "{\"name\":\"AD4_MIRROR\",\"mirror\":{\"name\":\"AD4_UPSTREAM\"}," ++
  "\"metadata\":{\"role\":\"mirror\"},\"compression\":\"s2\"}"

/-- The sourced live fixture: a source from the upstream stream with omitted
`subjects`. -/
private def sourcedConfigJson : String :=
  "{\"name\":\"AD4_SOURCED\"," ++
  "\"sources\":[{\"name\":\"AD4_UPSTREAM\",\"filter_subject\":\"ad4.orders.created\"," ++
  "\"opt_start_seq\":1}],\"metadata\":{\"role\":\"source\"}}"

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

/-- Fail unless `expected` and `observed` agree, naming both. -/
private def checkEq {α : Type} [BEq α] [Repr α] (label : String)
    (expected observed : α) : ExceptT String IO Unit :=
  if expected == observed then
    pure ()
  else
    throw s!"{label}: expected {repr expected}, observed {repr observed}"

/-- Parse a fixture JSON document; a malformed fixture is a scaffolding
failure rather than a scenario assertion. -/
private def parseFixture (label text : String) : ExceptT String IO Json := do
  match Json.parse text with
  | .ok json => pure json
  | .error message => throw s!"{label}: fixture JSON did not parse: {message}"

/-- Decode a fixture through the public config JSON boundary. -/
private def decodeFixture (label text : String) : ExceptT String IO StreamConfig := do
  match StreamConfig.ofJsonString? text with
  | .ok config => pure config
  | .error message => throw s!"{label}: config JSON did not decode: {message}"

/-- Re-encode a config through the public `ToJson` instance and parse the
emitted text back, so every check reads the JSON the encoder actually wrote. -/
private def encodeConfig (label : String) (config : StreamConfig) :
    ExceptT String IO Json := do
  let text := (Lean.toJson config).compress
  match Json.parse text with
  | .ok json => pure json
  | .error message => throw s!"{label}: re-encoded stream config did not parse: {message}"

/-- Bind an observed JSON member to the exact parsed fixture value (or fail
naming the member and printing the observed re-encoded config). -/
private def checkConfigMember (label : String) (fixture : Json) (observed : Json)
    (key : String) : ExceptT String IO Unit := do
  let expected ←
    match fixture.getObjVal? key with
    | .ok value => pure value
    | .error _ => throw s!"{label}: fixture JSON has no member {key}"
  match observed.getObjVal? key with
  | .error _ =>
    throw s!"{label} member {key}: expected {expected.compress}, observed absent in {observed.compress}"
  | .ok value =>
    if value == expected then
      pure ()
    else
      throw s!"{label} member {key}: expected {expected.compress}, observed {value.compress} in {observed.compress}"

/-- Bind an observed JSON member to an explicitly expected parsed value. -/
private def checkJsonMemberValue (label : String) (observed : Json) (key : String)
    (expected : Json) : ExceptT String IO Unit := do
  match observed.getObjVal? key with
  | .error _ =>
    throw s!"{label} member {key}: expected {expected.compress}, observed absent in {observed.compress}"
  | .ok value =>
    if value == expected then
      pure ()
    else
      throw s!"{label} member {key}: expected {expected.compress}, observed {value.compress} in {observed.compress}"

/-- The broker annotates a stream's metadata with its own `_nats.*` keys, so
the live check binds every submitted pair to its exact value and admits only
those server-internal extra keys, refusing any other unexpected member. -/
private def checkMetadataMember (label : String) (fixture : Json) (observed : Json) :
    ExceptT String IO Unit := do
  let expected ←
    match fixture.getObjVal? "metadata" with
    | .ok value => pure value
    | .error _ => throw s!"{label}: fixture JSON has no member metadata"
  match observed.getObjVal? "metadata" with
  | .error _ =>
    throw s!"{label} member metadata: expected {expected.compress}, observed absent in {observed.compress}"
  | .ok actual =>
    match expected.getObj? with
    | .error message => throw s!"{label}: fixture metadata is not an object: {message}"
    | .ok expectedObj =>
      match actual.getObj? with
      | .error _ =>
        throw s!"{label} member metadata: expected an object, observed {actual.compress}"
      | .ok actualObj =>
        for (key, value) in expectedObj.toList do
          match actualObj.get? key with
          | none =>
            throw s!"{label} metadata member {key}: expected {value.compress}, \
              observed absent in {actual.compress} (full config {observed.compress})"
          | some actualValue =>
            if actualValue == value then
              pure ()
            else
              throw s!"{label} metadata member {key}: expected {value.compress}, \
                observed {actualValue.compress} in {actual.compress}"
        for (key, _) in actualObj.toList do
          match expectedObj.get? key with
          | some _ => pure ()
          | none =>
            if key.startsWith "_nats." then
              pure ()
            else
              throw s!"{label} metadata: unexpected member {key}, \
                observed {actual.compress} (full config {observed.compress})"

/-- Read a required string member of a parsed JSON object. -/
private def memberString (label : String) (json : Json) (key : String) :
    ExceptT String IO String := do
  match json.getObjVal? key with
  | .error _ => throw s!"{label} member {key}: observed absent in {json.compress}"
  | .ok value =>
    match value.getStr? with
    | .ok text => pure text
    | .error _ => throw s!"{label} member {key}: expected a string, observed {value.compress}"

/-- Read the mirror's name from a re-encoded config JSON. -/
private def mirrorNameOf (label : String) (configJson : Json) :
    ExceptT String IO String := do
  match configJson.getObjVal? "mirror" with
  | .error _ => throw s!"{label} member mirror: observed absent in {configJson.compress}"
  | .ok mirrorJson => memberString s!"{label} mirror" mirrorJson "name"

/-- Check one observed stream configuration against the fixture that was
submitted: typed assertions for the existing fields, then parsed-JSON
bindings for the named #60 members.  When `expectEmptySubjects` is true the
mirror/source rule is asserted directly as the empty array. -/
private def checkObservedConfig (label : String) (fixture : Json)
    (fixtureConfig : StreamConfig) (observed : StreamConfig)
    (keys : List String) (expectEmptySubjects : Bool) :
    ExceptT String IO Json := do
  checkEq s!"{label} name" fixtureConfig.name observed.name
  checkEq s!"{label} max_msgs" fixtureConfig.max_msgs observed.max_msgs
  if expectEmptySubjects then
    checkEq s!"{label} subjects" (#[] : Array String) observed.subjects
  else
    checkEq s!"{label} subjects" fixtureConfig.subjects observed.subjects
  let observedJson ← encodeConfig label observed
  if expectEmptySubjects then
    checkJsonMemberValue s!"{label} re-encoded" observedJson "subjects" (Json.arr #[])
  for key in keys do
    checkConfigMember label fixture observedJson key
  pure observedJson

/-- The no-broker config breadth assertion: the full #60 config round trip and
the mirror/source/ordinary subjects rule. -/
private def checkConfigBreadth : ExceptT String IO Unit := do
  -- The full round trip: the existing controls first, then every modeled #60
  -- member, each bound to its exact parsed input value.
  let fullFixture ← parseFixture "the #60 config fixture" fullConfigJson
  let fullConfig ← decodeFixture "the #60 config fixture" fullConfigJson
  let fullObserved ← encodeConfig "the #60 config round trip" fullConfig
  for key in ["name", "subjects", "max_msgs"] do
    checkConfigMember "the #60 config round trip" fullFixture fullObserved key
  for key in ["mirror", "sources", "republish", "allow_direct", "mirror_direct",
      "allow_msg_ttl", "metadata", "placement", "compression"] do
    checkConfigMember "the #60 config round trip" fullFixture fullObserved key

  -- The mirror/source subjects rule: omitted subjects on a mirror or sourced
  -- stream decode and re-encode as the empty array.
  let mirrorConfig ← decodeFixture "the mirror subjects fixture" mirrorSubjectsJson
  let mirrorObserved ← encodeConfig "the mirror subjects round trip" mirrorConfig
  checkJsonMemberValue "the mirror config re-encoded" mirrorObserved "subjects"
    (Json.arr #[])

  let sourcedConfig ← decodeFixture "the sourced subjects fixture" sourcedSubjectsJson
  let sourcedObserved ← encodeConfig "the sourced subjects round trip" sourcedConfig
  checkJsonMemberValue "the sourced config re-encoded" sourcedObserved "subjects"
    (Json.arr #[])

  -- The ordinary-stream base control: omitted subjects still becomes the
  -- stream name as its single subject.
  let ordinaryConfig ← decodeFixture "the ordinary subjects fixture" ordinarySubjectsJson
  let ordinaryObserved ← encodeConfig "the ordinary subjects round trip" ordinaryConfig
  checkJsonMemberValue "the ordinary config re-encoded" ordinaryObserved "subjects"
    (Json.arr #[Json.str "AD4_ORDINARY"])

/-- Ask the broker for `stream` through the leaf `STREAM.INFO` request, the
state observer on the same loopback connection. -/
private def observeStream (tcp : TransportBridge.Client) (stream : String) :
    ExceptT String IO Api.Stream.StreamInfoResponse := do
  let request ←
    match Api.Stream.InfoRequest.make? stream none with
    | .error message =>
      throw s!"the broker stream info request for {repr stream} was refused: {message}"
    | .ok request => pure request
  let message ←
    match ← TransportBridge.Client.request tcp request.subject
        (Api.Stream.InfoRequest.body request).compress.toUTF8 with
    | .error error =>
      throw s!"the broker stream info request for {repr stream} failed: {repr error}"
    | .ok (.error error) =>
      throw s!"the broker stream info request for {repr stream} settled without an answer: {repr error}"
    | .ok (.ok message) => pure message
  let text ←
    match String.fromUTF8? message.payload.toByteArray with
    | none =>
      throw s!"the broker stream info reply for {repr stream} is not UTF-8 text: {message.payload.size} bytes"
    | some text => pure text
  match Api.Stream.InfoResult.ofJsonString? text with
  | .error message =>
    throw s!"the broker stream info reply for {repr stream} did not decode: {message}"
  | .ok (.error apiError) =>
    throw s!"the broker stream info request for {repr stream} was refused: {repr apiError}"
  | .ok (.ok response) => pure response

/-- Create a stream through the public administration client, keeping the
typed result for the caller. -/
private def createStream (client : AdminClient) (label : String)
    (config : StreamConfig) : ExceptT String IO Api.Stream.StreamCreateResponse := do
  match ← Nats.JetStream.Admin.Client.createStream client config with
  | .ok response => pure response
  | .error error => throw s!"{label}: the stream create failed: {describeError error}"

/-- Inspect a stream through the public administration client. -/
private def infoStream (client : AdminClient) (stream : String) :
    ExceptT String IO Api.Stream.StreamInfoResponse := do
  match ← Nats.JetStream.Admin.Client.infoStream client stream with
  | .ok response => pure response
  | .error error =>
    throw s!"the stream info for {repr stream} failed: {describeError error}"

/-- The live round trip: create the upstream, mirror and sourced streams from
JSON through the public client, and check each config through the broker's
leaf `STREAM.INFO` observer and through `infoStream`. -/
private def live (client : AdminClient) (tcp : TransportBridge.Client) :
    ExceptT String IO Unit := do
  let upstreamKeys := ["subjects", "max_msgs", "allow_direct", "allow_msg_ttl",
    "compression", "placement", "republish"]
  let mirrorKeys := ["mirror", "compression"]
  let sourcedKeys := ["sources"]

  -- Upstream: a plain stream carrying republish, metadata, placement, flags
  -- and compression.
  let upstreamFixture ← parseFixture "the upstream fixture" upstreamConfigJson
  let upstreamConfig ← decodeFixture "the upstream fixture" upstreamConfigJson
  let upstreamCreate ← createStream client "the upstream stream create" upstreamConfig
  let upstreamObserved ← observeStream tcp upstreamConfig.name
  let upstreamObservedJson ← checkObservedConfig "the broker upstream stream config"
    upstreamFixture upstreamConfig upstreamObserved.config upstreamKeys false
  checkMetadataMember "the broker upstream stream config" upstreamFixture
    upstreamObservedJson
  let upstreamInfo ← infoStream client upstreamConfig.name
  let upstreamInfoJson ← checkObservedConfig "the info upstream stream config"
    upstreamFixture upstreamConfig upstreamInfo.config upstreamKeys false
  checkMetadataMember "the info upstream stream config" upstreamFixture
    upstreamInfoJson
  checkEq "the upstream stream create response name" upstreamConfig.name
    upstreamCreate.config.name

  -- Mirror of the upstream stream, with omitted subjects.
  let mirrorFixture ← parseFixture "the mirror fixture" mirrorConfigJson
  let mirrorConfig ← decodeFixture "the mirror fixture" mirrorConfigJson
  let mirrorCreate ← createStream client "the mirror stream create" mirrorConfig
  let mirrorObserved ← observeStream tcp mirrorConfig.name
  let mirrorObservedJson ← checkObservedConfig "the broker mirror stream config"
    mirrorFixture mirrorConfig mirrorObserved.config mirrorKeys true
  checkMetadataMember "the broker mirror stream config" mirrorFixture mirrorObservedJson
  checkJsonMemberValue "the broker mirror stream config" mirrorObservedJson
    "mirror_direct" (Json.bool true)
  checkEq "the broker mirror stream mirror name" "AD4_UPSTREAM"
    (← mirrorNameOf "the broker mirror stream config" mirrorObservedJson)
  let mirrorInfo ← infoStream client mirrorConfig.name
  let mirrorInfoJson ← checkObservedConfig "the info mirror stream config"
    mirrorFixture mirrorConfig mirrorInfo.config mirrorKeys true
  checkMetadataMember "the info mirror stream config" mirrorFixture mirrorInfoJson
  checkJsonMemberValue "the info mirror stream config" mirrorInfoJson
    "mirror_direct" (Json.bool true)
  checkEq "the info mirror stream mirror name" "AD4_UPSTREAM"
    (← mirrorNameOf "the info mirror stream config" mirrorInfoJson)
  checkEq "the mirror stream create response name" mirrorConfig.name
    mirrorCreate.config.name

  -- Sourced stream from the upstream stream, with omitted subjects.
  let sourcedFixture ← parseFixture "the sourced fixture" sourcedConfigJson
  let sourcedConfig ← decodeFixture "the sourced fixture" sourcedConfigJson
  let sourcedCreate ← createStream client "the sourced stream create" sourcedConfig
  let sourcedObserved ← observeStream tcp sourcedConfig.name
  let sourcedObservedJson ← checkObservedConfig "the broker sourced stream config"
    sourcedFixture sourcedConfig sourcedObserved.config sourcedKeys true
  checkMetadataMember "the broker sourced stream config" sourcedFixture
    sourcedObservedJson
  let sourcedInfo ← infoStream client sourcedConfig.name
  let sourcedInfoJson ← checkObservedConfig "the info sourced stream config"
    sourcedFixture sourcedConfig sourcedInfo.config sourcedKeys true
  checkMetadataMember "the info sourced stream config" sourcedFixture
    sourcedInfoJson
  checkEq "the sourced stream create response name" sourcedConfig.name
    sourcedCreate.config.name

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

/-- Run the config breadth assertion first, then the live round trip, and
return the process status.  A connection or setup failure is its own error,
not an assertion. -/
private def run (args : List String) : IO UInt32 := do
  match ← checkConfigBreadth with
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

end JetStreamAdminAD4Contract

/-- The scenario's entry point. -/
def main (args : List String) : IO UInt32 :=
  TransportBridge.runMain (JetStreamAdminAD4Contract.run args)
