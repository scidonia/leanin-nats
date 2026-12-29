/-
  Checks for `Nats.JetStream.StreamConfig`: the object
  `$JS.API.STREAM.CREATE.{stream}` carries and `STREAM.INFO` returns.

  The decodes are driven by literal server-shaped JSON whose members all carry
  distinct values, so a decoder that bound a value to the wrong key could not
  pass; `-1` sentinels and the `num_replicas` spelling are checked as their own
  members.  The server-shaped JSON also carries the nested mirror, sources,
  republish, subject-transform, placement and metadata members, and members
  this module does not model that must be skipped whole.  The subject default is checked for
  ordinary, mirror and source streams: absent or empty `subjects` is the stream
  name only for an ordinary stream and stays empty for a mirror or source
  stream, whose re-encoded JSON writes `subjects: []`.  The encode checks assert
  the canonical compressed text for a fully populated record and the exact member set for a
  record at its defaults, pinning every written key and the omission of absent
  optional and empty collection members, and then decode that text back to the
  same record.  Every refusal is paired with the same decoder accepting valid
  input in the same run.
-/
import Nats.JetStream.Config.Stream
import NatsTest.Harness

namespace NatsTest.JetStream.StreamConfig

open NatsTest
open Lean
open Nats.JetStream

/-- A stream config object as a server sends it: every modeled member,
including the stream's `subject_transform` and the mirror and source
`subject_transforms`, plus `description` and `sealed`, which this module does
not model, and the nested source `external` member, which it does not model and
must ignore. -/
private def serverShaped : String :=
  "{\"name\":\"orders\"," ++
  "\"subjects\":[\"orders.created\",\"orders.shipped\"]," ++
  "\"retention\":\"workqueue\"," ++
  "\"storage\":\"memory\"," ++
  "\"max_consumers\":7," ++
  "\"max_msgs\":1000," ++
  "\"max_msgs_per_subject\":25," ++
  "\"max_bytes\":4096," ++
  "\"max_age\":60000000000," ++
  "\"max_msg_size\":1024," ++
  "\"discard\":\"new\"," ++
  "\"num_replicas\":3," ++
  "\"no_ack\":true," ++
  "\"duplicate_window\":30000000000," ++
  "\"allow_direct\":true," ++
  "\"mirror_direct\":true," ++
  "\"allow_msg_ttl\":true," ++
  "\"mirror\":{\"name\":\"orders_upstream\",\"filter_subject\":\"orders.mirror\"," ++
  "\"opt_start_seq\":41,\"opt_start_time\":\"2026-11-29T10:00:00Z\"," ++
  "\"subject_transforms\":[{\"src\":\"orders.src\",\"dest\":\"orders.mirror\"}]}," ++
  "\"sources\":[{\"name\":\"orders_archive\",\"filter_subject\":\"orders.archived\"," ++
  "\"opt_start_seq\":42,\"opt_start_time\":\"2026-11-29T10:00:01Z\"," ++
  "\"subject_transforms\":[{\"src\":\"orders.archive.src\",\"dest\":\"orders.archive.dest\"}]," ++
  "\"external\":{\"api\":\"$JS.API\"}}," ++
  "{\"name\":\"orders_audit\",\"opt_start_seq\":43}]," ++
  "\"republish\":{\"src\":\"orders.>\",\"dest\":\"republished.>\",\"headers_only\":true}," ++
  "\"metadata\":{\"owner\":\"team-a\",\"tier\":\"gold\"}," ++
  "\"placement\":{\"cluster\":\"c1\",\"tags\":[\"az-a\",\"az-b\"]}," ++
  "\"compression\":\"s2\"," ++
  "\"description\":\"ignored\"," ++
  "\"subject_transform\":{\"src\":\"orders.raw.>\",\"dest\":\"orders.cooked.>\"}," ++
  "\"sealed\":true}"

/-- The record `serverShaped` decodes to. -/
private def expected : StreamConfig :=
  { name := "orders"
    subjects := #["orders.created", "orders.shipped"]
    retention := .workqueue
    storage := .memory
    max_consumers := 7
    max_msgs := 1000
    max_msgs_per_subject := 25
    max_bytes := 4096
    max_age := 60000000000
    max_msg_size := 1024
    discard := .new
    num_replicas := 3
    no_ack := true
    duplicate_window := 30000000000
    allow_direct := true
    mirror_direct := true
    allow_msg_ttl := true
    mirror := some
      { name := "orders_upstream"
        filter_subject := some "orders.mirror"
        opt_start_seq := some 41
        opt_start_time := some "2026-11-29T10:00:00Z"
        subject_transforms := #[{ src := "orders.src", dest := "orders.mirror" }] }
    sources :=
      #[{ name := "orders_archive"
          filter_subject := some "orders.archived"
          opt_start_seq := some 42
          opt_start_time := some "2026-11-29T10:00:01Z"
          subject_transforms :=
            #[{ src := "orders.archive.src", dest := "orders.archive.dest" }] },
        { name := "orders_audit"
          opt_start_seq := some 43 }]
    republish := some
      { src := "orders.>"
        dest := "republished.>"
        headers_only := true }
    subject_transform := some
      { src := "orders.raw.>", dest := "orders.cooked.>" }
    metadata := [("owner", "team-a"), ("tier", "gold")]
    placement := some
      { cluster := "c1"
        tags := #["az-a", "az-b"] }
    compression := .s2 }

/-- The canonical compressed form of `expected`. -/
private def expectedText : String :=
  "{\"allow_direct\":true," ++
  "\"allow_msg_ttl\":true," ++
  "\"compression\":\"s2\"," ++
  "\"discard\":\"new\"," ++
  "\"duplicate_window\":30000000000," ++
  "\"max_age\":60000000000," ++
  "\"max_bytes\":4096," ++
  "\"max_consumers\":7," ++
  "\"max_msg_size\":1024," ++
  "\"max_msgs\":1000," ++
  "\"max_msgs_per_subject\":25," ++
  "\"metadata\":{\"owner\":\"team-a\",\"tier\":\"gold\"}," ++
  "\"mirror\":{\"filter_subject\":\"orders.mirror\",\"name\":\"orders_upstream\"," ++
  "\"opt_start_seq\":41,\"opt_start_time\":\"2026-11-29T10:00:00Z\"," ++
  "\"subject_transforms\":[{\"dest\":\"orders.mirror\",\"src\":\"orders.src\"}]}," ++
  "\"mirror_direct\":true," ++
  "\"name\":\"orders\"," ++
  "\"no_ack\":true," ++
  "\"num_replicas\":3," ++
  "\"placement\":{\"cluster\":\"c1\",\"tags\":[\"az-a\",\"az-b\"]}," ++
  "\"republish\":{\"dest\":\"republished.>\",\"headers_only\":true," ++
  "\"src\":\"orders.>\"}," ++
  "\"retention\":\"workqueue\"," ++
  "\"sources\":[{\"filter_subject\":\"orders.archived\",\"name\":\"orders_archive\"," ++
  "\"opt_start_seq\":42,\"opt_start_time\":\"2026-11-29T10:00:01Z\"," ++
  "\"subject_transforms\":[{\"dest\":\"orders.archive.dest\"," ++
  "\"src\":\"orders.archive.src\"}]}," ++
  "{\"name\":\"orders_audit\",\"opt_start_seq\":43}]," ++
  "\"storage\":\"memory\"," ++
  "\"subject_transform\":{\"dest\":\"orders.cooked.>\",\"src\":\"orders.raw.>\"}," ++
  "\"subjects\":[\"orders.created\",\"orders.shipped\"]}"

/-- The record a config carrying only `name` decodes to: every omitted member
takes its server default, and `subjects` becomes the stream name. -/
private def allDefaults : StreamConfig :=
  { name := "orders"
    subjects := #["orders"]
    retention := .limits
    storage := .file
    max_consumers := -1
    max_msgs := -1
    max_msgs_per_subject := -1
    max_bytes := -1
    max_age := 0
    max_msg_size := -1
    discard := .old
    num_replicas := 1
    no_ack := false
    duplicate_window := 120000000000
    allow_direct := false
    mirror_direct := false
    allow_msg_ttl := false
    mirror := none
    sources := #[]
    republish := none
    subject_transform := none
    metadata := []
    placement := none
    compression := .none }

/-- An ordinary stream's absent or explicitly empty `subjects` decodes as the
stream name, while a mirror or source stream keeps `subjects` empty because the
server refuses a mirror with nonempty subjects and omits subjects for mirror
and source streams; re-encoding a mirror or source stream writes
`subjects: []`. -/
def mirrorAndSourceSubjects : IO Result :=
  let name :=
    "absent or empty subjects decode as the stream name only for an ordinary stream and stay empty for mirror and source streams"
  let subjectsOf (text : String) : Option (Array String) :=
    (StreamConfig.ofJsonString? text).toOption.map StreamConfig.subjects
  let ordinaryOmitted := subjectsOf "{\"name\":\"orders\"}"
  let ordinaryEmpty := subjectsOf "{\"name\":\"orders\",\"subjects\":[]}"
  let mirrorOmitted :=
    subjectsOf "{\"name\":\"orders\",\"mirror\":{\"name\":\"upstream\"}}"
  let mirrorEmpty :=
    subjectsOf
      "{\"name\":\"orders\",\"mirror\":{\"name\":\"upstream\"},\"subjects\":[]}"
  let sourceOmitted :=
    subjectsOf "{\"name\":\"orders\",\"sources\":[{\"name\":\"archive\"}]}"
  let sourceEmpty :=
    subjectsOf
      "{\"name\":\"orders\",\"sources\":[{\"name\":\"archive\"}],\"subjects\":[]}"
  let mirrorEncodedSubjects :=
    match StreamConfig.ofJsonString? "{\"name\":\"orders\",\"mirror\":{\"name\":\"upstream\"}}" with
    | .error message => s!"decode failed: {message}"
    | .ok config =>
      match (Lean.toJson config).getObjVal? "subjects" with
      | .ok value => value.compress
      | .error message => s!"missing subjects: {message}"
  let sourceRoundTrip :=
    match StreamConfig.ofJsonString?
        "{\"name\":\"orders\",\"sources\":[{\"name\":\"archive\"}]}" with
    | .error _ => false
    | .ok config =>
      (StreamConfig.ofJson? (Lean.toJson config)).toOption == some config
  let subjectsOk :=
    ordinaryOmitted == some #["orders"] &&
      ordinaryEmpty == some #["orders"] &&
      mirrorOmitted == some #[] &&
      mirrorEmpty == some #[] &&
      sourceOmitted == some #[] &&
      sourceEmpty == some #[]
  check name (subjectsOk && mirrorEncodedSubjects == "[]" && sourceRoundTrip)
    s!"ordinary omitted {repr ordinaryOmitted}, ordinary empty {repr ordinaryEmpty}, \
      mirror omitted {repr mirrorOmitted}, mirror empty {repr mirrorEmpty}, \
      source omitted {repr sourceOmitted}, source empty {repr sourceEmpty}, \
      mirror encoded subjects {mirrorEncodedSubjects}, source round trip {sourceRoundTrip}"

/-- Decode `serverShaped` and compare it with `expected`: each member of the
literal is bound to its own field, including the `-1` spellings elsewhere, the
`num_replicas` key and the nested records. -/
def literalDecode : IO Result :=
  let name :=
    "a server-shaped stream config decodes with every member bound to its own key"
  match StreamConfig.ofJsonString? serverShaped with
  | .error message => check name false s!"decode failed: {message}"
  | .ok config => checkEq name expected config

/-- A config that carries only `name` (and a member this module does not
model) decodes with every other member at the server's documented default,
including two minutes for the duplicate window. -/
def omittedDefaults : IO Result :=
  let name :=
    "a config carrying only name decodes with every omitted member at its server default"
  let text := "{\"name\":\"orders\",\"sealed\":true}"
  match StreamConfig.ofJsonString? text with
  | .error message => check name false s!"decode failed: {message}"
  | .ok config => checkEq name allDefaults config

/-- The server's zero normalization reaches the decoder: a zero limit is the
`-1` unlimited sentinel, zero replicas is `1`, a zero duplicate window is two
minutes, and an explicitly empty `subjects` array is the stream name. -/
def zeroSentinels : IO Result :=
  let name :=
    "zero limits, zero replicas, a zero duplicate window and an empty subjects array decode as the server's normalized values"
  let text :=
    "{\"name\":\"orders\"," ++
    "\"subjects\":[]," ++
    "\"max_consumers\":0," ++
    "\"max_msgs\":0," ++
    "\"max_msgs_per_subject\":0," ++
    "\"max_bytes\":0," ++
    "\"max_msg_size\":0," ++
    "\"max_age\":0," ++
    "\"num_replicas\":0," ++
    "\"duplicate_window\":0}"
  match StreamConfig.ofJsonString? text with
  | .error message => check name false s!"decode failed: {message}"
  | .ok config =>
    check name
      (config.subjects == #["orders"] &&
        config.max_consumers == -1 &&
        config.max_msgs == -1 &&
        config.max_msgs_per_subject == -1 &&
        config.max_bytes == -1 &&
        config.max_msg_size == -1 &&
        config.max_age == 0 &&
        config.num_replicas == 1 &&
        config.duplicate_window == 120000000000)
      s!"decoded {repr config}"

/-- A stream with a nonzero `max_age` shorter than two minutes installs
`max_age` as the duplicate window, both when the member is absent and when it
is zero; a longer `max_age` leaves the two-minute default in place. -/
def shortAgeDefault : IO Result :=
  let name :=
    "an absent or zero duplicate window is clamped to a shorter max_age, and stays two minutes otherwise"
  let decode (text : String) : Option Nat :=
    (StreamConfig.ofJsonString? text).toOption.map StreamConfig.duplicate_window
  let omitted := decode "{\"name\":\"orders\",\"max_age\":60000000000}"
  let zero := decode
    "{\"name\":\"orders\",\"max_age\":60000000000,\"duplicate_window\":0}"
  let longerAge := decode "{\"name\":\"orders\",\"max_age\":400000000000}"
  check name
    (omitted == some 60000000000 &&
      zero == some 60000000000 &&
      longerAge == some 120000000000)
    s!"short age {repr omitted}, zero {repr zero}, longer age {repr longerAge}"

/-- Encoding the decoded record writes the canonical compressed text, and that
text both parses as the same JSON and decodes back to the same record. -/
def canonicalEncode : IO Result :=
  let name :=
    "encoding the decoded config writes canonical JSON that decodes back to it"
  match StreamConfig.ofJsonString? serverShaped with
  | .error message => check name false s!"decode failed: {message}"
  | .ok config =>
    let encoded := Json.compress (Lean.toJson config)
    let textMatches := encoded == expectedText
    let parses := (Json.parse encoded).toOption == some (Lean.toJson config)
    let decodes := (StreamConfig.ofJsonString? encoded).toOption == some config
    check name (textMatches && parses && decodes)
      s!"canonical text {textMatches}, parses {parses}, decodes {decodes}; got {encoded}"

/-- A config at its defaults encodes the three direct and TTL flags and
`compression` always, while omitting the absent optional and empty collection
members `mirror`, `sources`, `republish`, `metadata` and `placement`. -/
def defaultMemberEncoding : IO Result :=
  let name :=
    "encoding a default config writes the direct, ttl and compression members and omits absent optional and empty members"
  match StreamConfig.ofJsonString? "{\"name\":\"orders\"}" with
  | .error message => check name false s!"decode failed: {message}"
  | .ok config =>
    let encoded := Lean.toJson config
    match encoded.getObj? with
    | .error _ => check name false s!"not an object: {encoded.compress}"
    | .ok object =>
      let keys := object.toList.map fun (key, _) => key
      let expectedKeys :=
        ["allow_direct", "allow_msg_ttl", "compression", "discard", "duplicate_window",
          "max_age", "max_bytes", "max_consumers", "max_msg_size", "max_msgs",
          "max_msgs_per_subject", "mirror_direct", "name", "no_ack", "num_replicas",
          "retention", "storage", "subjects"]
      let flags :=
        object.get? "allow_direct" == some (Json.bool false) &&
        object.get? "mirror_direct" == some (Json.bool false) &&
        object.get? "allow_msg_ttl" == some (Json.bool false) &&
        object.get? "compression" == some (Json.str "none")
      let absent :=
        ["mirror", "sources", "republish", "subject_transform", "metadata",
          "placement"].all fun key =>
          (object.get? key).isNone
      check name (keys == expectedKeys && flags && absent)
        s!"keys match {keys == expectedKeys}, flags {flags}, optional absent {absent}; \
          keys {repr keys}"

/-- `SubjectTransform` decodes and encodes its required `src` and `dest`
strings, and both stream and source surfaces default to absent/empty, encode
omitted when absent/empty, round-trip when present, and refuse `null`,
wrong-typed and missing-field forms naming their member key. -/
def subjectTransformSurface : IO Result :=
  let name :=
    "subject_transform and source subject_transforms decode and encode strictly, default absent and refuse malformed forms"
  let transform : SubjectTransform :=
    { src := "in.raw.>", dest := "out.cooked.>" }
  let transformJson := Json.mkObj
    [("src", Json.str "in.raw.>"), ("dest", Json.str "out.cooked.>")]
  let transformDecode : Except String SubjectTransform := Lean.fromJson? transformJson
  let transformEncode := Json.compress (Lean.toJson transform)
  let transformBad : List Json :=
    [ Json.str "in.raw.>", Json.null,
      Json.mkObj [("src", Json.str "in.raw.>")],
      Json.mkObj [("dest", Json.str "out.cooked.>")],
      Json.mkObj [("src", Json.bool true), ("dest", Json.str "out.cooked.>")],
      Json.mkObj [("src", Json.str "in.raw.>"), ("dest", Json.null)] ]
  let transformRefused := transformBad.all fun json =>
    (Lean.fromJson? json : Except String SubjectTransform).toOption.isNone
  let configText :=
    "{\"name\":\"orders\",\"subject_transform\":{\"src\":\"in.raw.>\"," ++
    "\"dest\":\"out.cooked.>\"},\"sources\":[{\"name\":\"archive\"," ++
    "\"subject_transforms\":[{\"src\":\"out.cooked.>\",\"dest\":\"copy.>\"}]}]}"
  let expectedConfig : Option StreamConfig :=
    some
      { name := "orders"
        subjects := #[]
        retention := .limits
        storage := .file
        max_consumers := -1
        max_msgs := -1
        max_msgs_per_subject := -1
        max_bytes := -1
        max_age := 0
        max_msg_size := -1
        discard := .old
        num_replicas := 1
        no_ack := false
        duplicate_window := 120000000000
        allow_direct := false
        mirror_direct := false
        allow_msg_ttl := false
        mirror := none
        sources :=
          #[{ name := "archive"
              subject_transforms :=
                #[{ src := "out.cooked.>", dest := "copy.>" }] }]
        republish := none
        subject_transform := some transform
        metadata := []
        placement := none
        compression := .none }
  let decoded := StreamConfig.ofJsonString? configText
  let decodedOk := decoded.toOption == expectedConfig
  let encodedOk :=
    match decoded with
    | .error _ => false
    | .ok config =>
      let encoded := Lean.toJson config
      let transformMember :=
        (encoded.getObjVal? "subject_transform").toOption.map Json.compress
      let sourcesMember :=
        (encoded.getObjVal? "sources").toOption.map Json.compress
      let roundTrip := (StreamConfig.ofJson? encoded).toOption == some config
      transformMember == some "{\"dest\":\"out.cooked.>\",\"src\":\"in.raw.>\"}" &&
        sourcesMember == some
          "[{\"name\":\"archive\",\"subject_transforms\":[{\"dest\":\"copy.>\",\"src\":\"out.cooked.>\"}]}]" &&
        roundTrip
  let defaultText :=
    "{\"name\":\"orders\",\"sources\":[{\"name\":\"archive\"}]}"
  let defaultsOk :=
    match StreamConfig.ofJsonString? defaultText with
    | .error _ => false
    | .ok config =>
      let encoded := Lean.toJson config
      let transformAbsent :=
        match encoded.getObjVal? "subject_transform" with
        | .error _ => true
        | .ok _ => false
      let sourceTransformsAbsent :=
        match encoded.getObjVal? "sources" with
        | .ok (.arr sources) =>
          sources.all fun element =>
            match element with
            | .obj source =>
              match source.get? "subject_transforms" with
              | none => true
              | some _ => false
            | _ => false
        | _ => false
      config.subject_transform == none &&
        (config.sources.all fun source => source.subject_transforms.isEmpty) &&
        transformAbsent && sourceTransformsAbsent
  let sourceDefaultOk :=
    let source : StreamSource := { name := "archive" }
    let roundTrip :=
      (Lean.fromJson? (Lean.toJson source) : Except String StreamSource).toOption ==
        some source
    let encodedSource := Json.compress (Lean.toJson source)
    roundTrip && encodedSource == "{\"name\":\"archive\"}"
  let badConfigs : List String :=
    [ "{\"name\":\"orders\",\"subject_transform\":null}"
    , "{\"name\":\"orders\",\"subject_transform\":\"in.raw.>\"}"
    , "{\"name\":\"orders\",\"subject_transform\":[]}"
    , "{\"name\":\"orders\",\"subject_transform\":{}}"
    , "{\"name\":\"orders\",\"subject_transform\":{\"src\":\"in.raw.>\"}}"
    , "{\"name\":\"orders\",\"subject_transform\":{\"dest\":\"out.cooked.>\"}}"
    , "{\"name\":\"orders\",\"subject_transform\":{\"src\":1,\"dest\":\"out.cooked.>\"}}"
    , "{\"name\":\"orders\",\"sources\":[{\"name\":\"archive\",\"subject_transforms\":null}]}"
    , "{\"name\":\"orders\",\"sources\":[{\"name\":\"archive\",\"subject_transforms\":\"copy.>\"}]}"
    , "{\"name\":\"orders\",\"sources\":[{\"name\":\"archive\",\"subject_transforms\":[42]}]}"
    , "{\"name\":\"orders\",\"sources\":[{\"name\":\"archive\",\"subject_transforms\":[null]}]}"
    , "{\"name\":\"orders\",\"sources\":[{\"name\":\"archive\",\"subject_transforms\":[{\"src\":\"a\"}]}]}" ]
  let badRefused := badConfigs.all fun text =>
    match StreamConfig.ofJsonString? text with
    | .error message =>
      if text.contains "\"subject_transform\"" then
        message.startsWith "stream config member subject_transform"
      else
        message.startsWith "stream config member sources"
    | .ok _ => false
  let badSource :=
    [ "{\"name\":\"archive\",\"subject_transforms\":null}"
    , "{\"name\":\"archive\",\"subject_transforms\":{\"src\":\"a\",\"dest\":\"b\"}}"
    , "{\"name\":\"archive\",\"subject_transforms\":[{\"dest\":\"b\"}]}" ]
  let badSourceRefused := badSource.all fun text =>
    match Json.parse text with
    | .error _ => false
    | .ok json =>
      match (Lean.fromJson? json : Except String StreamSource) with
      | .error message => message.startsWith "stream source member subject_transforms"
      | .ok _ => false
  check name
    (transformDecode.toOption == some transform &&
      transformEncode == "{\"dest\":\"out.cooked.>\",\"src\":\"in.raw.>\"}" &&
      transformRefused && decodedOk && encodedOk && defaultsOk &&
      sourceDefaultOk && badRefused && badSourceRefused)
    s!"transform decode {repr transformDecode}, encode {repr transformEncode}, \
      transform refused {transformRefused}, decoded {decodedOk}, encoded {encodedOk}, \
      defaults {defaultsOk}, source default {sourceDefaultOk}, \
      bad configs {badRefused}, bad sources {badSourceRefused}"

/-- The nested `StreamSource`, `Republish` and `Placement` records encode only
the present options, write `headers_only` always, and decode back to the same
record; an absent option or an empty placement decodes to its default. -/
def nestedRoundTrip : IO Result :=
  let name :=
    "nested stream source, republish and placement records write present members deterministically and round-trip"
  let fullSource : StreamSource :=
    { name := "upstream"
      filter_subject := some "orders.>"
      opt_start_seq := some 7
      opt_start_time := some "2026-11-29T10:00:00Z" }
  let minimalSource : StreamSource := { name := "upstream" }
  let fullRepublish : Republish :=
    { src := "orders.created"
      dest := "orders.republished"
      headers_only := true }
  let defaultRepublish : Republish :=
    { src := "orders.created", dest := "orders.republished" }
  let fullPlacement : Placement :=
    { cluster := some "c1"
      tags := #["az-a", "az-b"] }
  let emptyPlacement : Placement := {}
  let sourceRoundTrip :=
    (Lean.fromJson? (Lean.toJson fullSource) : Except String StreamSource).toOption ==
      some fullSource
  let minimalSourceRoundTrip :=
    (Lean.fromJson? (Lean.toJson minimalSource) : Except String StreamSource).toOption ==
      some minimalSource
  let republishRoundTrip :=
    (Lean.fromJson? (Lean.toJson fullRepublish) : Except String Republish).toOption ==
      some fullRepublish
  let placementRoundTrip :=
    (Lean.fromJson? (Lean.toJson fullPlacement) : Except String Placement).toOption ==
      some fullPlacement
  let emptyPlacementRoundTrip :=
    (Lean.fromJson? (Lean.toJson emptyPlacement) : Except String Placement).toOption ==
      some emptyPlacement
  let decodedMinimalSource :=
    (Lean.fromJson? (Json.mkObj [("name", Json.str "upstream")]) :
        Except String StreamSource).toOption == some minimalSource
  let decodedDefaultRepublish :=
    (Lean.fromJson? (Json.mkObj [("src", Json.str "orders.created"),
        ("dest", Json.str "orders.republished")]) : Except String Republish).toOption ==
      some defaultRepublish
  let sourceText := Json.compress (Lean.toJson fullSource)
  let minimalSourceText := Json.compress (Lean.toJson minimalSource)
  let republishText := Json.compress (Lean.toJson fullRepublish)
  let defaultRepublishText := Json.compress (Lean.toJson defaultRepublish)
  let placementText := Json.compress (Lean.toJson fullPlacement)
  let emptyPlacementText := Json.compress (Lean.toJson emptyPlacement)
  let texts :=
    sourceText ==
        "{\"filter_subject\":\"orders.>\",\"name\":\"upstream\",\"opt_start_seq\":7," ++
        "\"opt_start_time\":\"2026-11-29T10:00:00Z\"}" &&
      minimalSourceText == "{\"name\":\"upstream\"}" &&
      republishText ==
        "{\"dest\":\"orders.republished\",\"headers_only\":true,\"src\":\"orders.created\"}" &&
      defaultRepublishText ==
        "{\"dest\":\"orders.republished\",\"headers_only\":false,\"src\":\"orders.created\"}" &&
      placementText == "{\"cluster\":\"c1\",\"tags\":[\"az-a\",\"az-b\"]}" &&
      emptyPlacementText == "{}"
  check name
    (sourceRoundTrip && minimalSourceRoundTrip && republishRoundTrip &&
      placementRoundTrip && emptyPlacementRoundTrip && decodedMinimalSource &&
      decodedDefaultRepublish && texts)
    s!"source round trip {sourceRoundTrip}, minimal source {minimalSourceRoundTrip}, \
      republish {republishRoundTrip}, placement {placementRoundTrip}, \
      empty placement {emptyPlacementRoundTrip}, decoded minimal {decodedMinimalSource}, \
      decoded default republish {decodedDefaultRepublish}, text {texts}; \
      source {sourceText}, republish {republishText}, placement {placementText}"

/-- `metadata` is a JSON object of string values: entries decode in the
object's deterministic key order, encode back as a string-valued object, and
the resulting config decodes back to the same record. -/
def metadataRoundTrip : IO Result :=
  let name :=
    "metadata decodes object entries in deterministic key order and re-encodes them as a string object"
  let text := "{\"name\":\"orders\",\"metadata\":{\"tier\":\"gold\",\"owner\":\"team-a\"}}"
  match StreamConfig.ofJsonString? text with
  | .error message => check name false s!"decode failed: {message}"
  | .ok config =>
    let expectedMetadata := [("owner", "team-a"), ("tier", "gold")]
    let encoded := Lean.toJson config
    let encodedMetadata := (encoded.getObjVal? "metadata").toOption.map Json.compress
    let roundTrip := (StreamConfig.ofJson? encoded).toOption == some config
    check name
      (config.metadata == expectedMetadata &&
        encodedMetadata == some "{\"owner\":\"team-a\",\"tier\":\"gold\"}" &&
        roundTrip)
      s!"metadata {repr config.metadata}, encoded {repr encodedMetadata}, \
        round trip {roundTrip}"

/-- Both directions of a policy's wire spelling, reported together. -/
private def wireRoundTrip [BEq α] [Repr α] (name : String) (pairs : List (α × String))
    (toWire : α → String) (ofWire : String → Option α) : IO Result :=
  let rendered := pairs.all fun (policy, spelling) => toWire policy == spelling
  let parsed := pairs.all fun (policy, spelling) => ofWire spelling == some policy
  check name (rendered && parsed)
    s!"rendered {rendered}, parsed {parsed}; pairs {repr pairs}"

/-- Retention spellings. -/
def retentionWire : IO Result :=
  wireRoundTrip "RetentionPolicy writes limits, interest and workqueue and reads them back"
    [(.limits, "limits"), (.interest, "interest"), (.workqueue, "workqueue")]
    RetentionPolicy.toWire RetentionPolicy.ofWire

/-- Storage spellings. -/
def storageWire : IO Result :=
  wireRoundTrip "StoragePolicy writes file and memory and reads them back"
    [(.file, "file"), (.memory, "memory")]
    StoragePolicy.toWire StoragePolicy.ofWire

/-- Discard spellings. -/
def discardWire : IO Result :=
  wireRoundTrip "DiscardPolicy writes old and new and reads them back"
    [(.old, "old"), (.new, "new")]
    DiscardPolicy.toWire DiscardPolicy.ofWire

/-- Compression spellings. -/
def compressionWire : IO Result :=
  wireRoundTrip "CompressionPolicy writes none and s2 and reads them back"
    [(.none, "none"), (.s2, "s2")]
    CompressionPolicy.toWire CompressionPolicy.ofWire

/-- Acknowledgement spellings. -/
def ackWire : IO Result :=
  wireRoundTrip
    "AckPolicy writes none, all, explicit and flow_control and reads them back"
    [(.none, "none"), (.all, "all"), (.explicit, "explicit"),
      (.flowControl, "flow_control")]
    AckPolicy.toWire AckPolicy.ofWire

/-- Delivery spellings, including the ones the protocol spells with underscores. -/
def deliverWire : IO Result :=
  wireRoundTrip
    "DeliverPolicy writes all, last, new, by_start_sequence, by_start_time and last_per_subject"
    [(.all, "all"), (.last, "last"), (.new, "new"),
      (.byStartSequence, "by_start_sequence"), (.byStartTime, "by_start_time"),
      (.lastPerSubject, "last_per_subject")]
    DeliverPolicy.toWire DeliverPolicy.ofWire

/-- Replay spellings. -/
def replayWire : IO Result :=
  wireRoundTrip "ReplayPolicy writes instant and original and reads them back"
    [(.instant, "instant"), (.original, "original")]
    ReplayPolicy.toWire ReplayPolicy.ofWire

/-- The stream policies' JSON instances carry the same spelling: encoding
writes the literal wire string and decoding reads that string back. -/
def policyJson : IO Result :=
  let name := "the stream policy JSON instances carry the exact wire spellings"
  let retentionRendered := Lean.toJson (.workqueue : RetentionPolicy) == Json.str "workqueue"
  let compressionRendered := Lean.toJson (.s2 : CompressionPolicy) == Json.str "s2"
  let storageParsed : Except String StoragePolicy := Lean.fromJson? (Json.str "memory")
  let discardParsed : Except String DiscardPolicy := Lean.fromJson? (Json.str "new")
  let compressionParsed : Except String CompressionPolicy := Lean.fromJson? (Json.str "none")
  check name
    (retentionRendered && compressionRendered &&
      storageParsed.toOption == some .memory &&
      discardParsed.toOption == some .new &&
      compressionParsed.toOption == some .none &&
      (Lean.fromJson? (Json.str "workqueue") : Except String RetentionPolicy).toOption ==
        some .workqueue)
    s!"retention rendered {retentionRendered}, compression rendered {compressionRendered}, \
      storage {repr storageParsed}, discard {repr discardParsed}, \
      compression {repr compressionParsed}"

/-- Each policy parser accepts only this layer's spellings: unsupported
spellings are refused and supported spellings are accepted by the same parser in
the same run.  `undefined` is the server's unmodeled compatibility spelling for
`all`, and `unlimited`, `disk`, `newest`, `timed` and `gzip` are near-misses for
the stream, compression and replay spellings; `flow_control` and
`last_per_subject` are accepted.  The results are read with `Option.isNone` and
`Option.isSome`, so a policy parser that coerced a same-named constructor into
`some` could not pass as a refusal. -/
def policyRefusals : IO Result :=
  let name :=
    "each policy parser refuses an unsupported spelling while accepting a supported one"
  let rejected :=
    (RetentionPolicy.ofWire "unlimited").isNone &&
    (StoragePolicy.ofWire "disk").isNone &&
    (DiscardPolicy.ofWire "newest").isNone &&
    (CompressionPolicy.ofWire "gzip").isNone &&
    (AckPolicy.ofWire "undefined").isNone &&
    (AckPolicy.ofWire "bogus").isNone &&
    (DeliverPolicy.ofWire "undefined").isNone &&
    (DeliverPolicy.ofWire "bogus").isNone &&
    (ReplayPolicy.ofWire "timed").isNone
  let accepted :=
    (RetentionPolicy.ofWire "workqueue").isSome &&
    (StoragePolicy.ofWire "memory").isSome &&
    (DiscardPolicy.ofWire "new").isSome &&
    (CompressionPolicy.ofWire "s2").isSome &&
    (AckPolicy.ofWire "flow_control").isSome &&
    (AckPolicy.ofWire "explicit").isSome &&
    (DeliverPolicy.ofWire "last_per_subject").isSome &&
    (DeliverPolicy.ofWire "last").isSome &&
    (ReplayPolicy.ofWire "original").isSome
  check name (rejected && accepted)
    s!"rejected {rejected}, accepted {accepted}"

/-- Each malformed input is refused and a minimal well-formed change of it is
accepted by the same decoder in the same run, so a refusal is attributable to
the member the pair changes: truncated text, a non-object document, a
wrong-typed member, a wrong-typed `subjects` array, an unknown policy spelling,
a negative value for a nonnegative member, an explicit duplicate window above a
nonzero `max_age`, and an object with no `name`. -/
def refusals : IO Result :=
  let name :=
    "malformed text and wrong members are refused while the same decoder accepts a valid object"
  let cases : List (String × String) :=
    [ ("{\"name\":\"orders\"",
       "{\"name\":\"orders\"}")
    , ("[]", "{\"name\":\"orders\"}")
    , ("{\"name\":\"orders\",\"max_consumers\":\"many\"}",
       "{\"name\":\"orders\",\"max_consumers\":5}")
    , ("{\"name\":\"orders\",\"subjects\":\"orders.*\"}",
       "{\"name\":\"orders\",\"subjects\":[\"orders.*\"]}")
    , ("{\"name\":\"orders\",\"retention\":\"unlimited\"}",
       "{\"name\":\"orders\",\"retention\":\"workqueue\"}")
    , ("{\"name\":\"orders\",\"max_age\":-1}",
       "{\"name\":\"orders\",\"max_age\":1}")
    , ("{\"retention\":\"limits\"}", "{\"name\":\"orders\"}")
    , ("{\"name\":\"orders\",\"max_age\":60000000000,\"duplicate_window\":120000000000}",
       "{\"name\":\"orders\",\"max_age\":60000000000,\"duplicate_window\":60000000000}") ]
  let refused := cases.all fun (text, _) =>
    (StreamConfig.ofJsonString? text).toOption.isNone
  let accepted := cases.all fun (_, text) =>
    (StreamConfig.ofJsonString? text).toOption.isSome
  let rejected := cases.filterMap fun (text, _) =>
    match StreamConfig.ofJsonString? text with
    | .error message => some s!"{text} -> {message}"
    | .ok _ => none
  check name (refused && accepted)
    s!"refused {refused}, accepted {accepted}; messages {repr rejected}"

/-- Every wrong-typed, null, malformed nested and unknown-policy form of a new
member is refused naming its member key, while the same decoder accepts a
valid counterpart and the same key's valid form in the same run. -/
def newMemberRefusals : IO Result :=
  let name :=
    "wrong-typed, null, malformed nested and unknown-policy new members are refused naming the key while valid counterparts decode"
  let validMirror := "{\"name\":\"orders\",\"mirror\":{\"name\":\"upstream\"}}"
  let validMirrorSeq :=
    "{\"name\":\"orders\",\"mirror\":{\"name\":\"upstream\",\"opt_start_seq\":1}}"
  let validMirrorFilter :=
    "{\"name\":\"orders\",\"mirror\":{\"name\":\"upstream\",\"filter_subject\":\"orders.*\"}}"
  let validSources := "{\"name\":\"orders\",\"sources\":[{\"name\":\"source\"}]}"
  let validSourceSeq :=
    "{\"name\":\"orders\",\"sources\":[{\"name\":\"source\",\"opt_start_seq\":1}]}"
  let validSourceFilter :=
    "{\"name\":\"orders\",\"sources\":[{\"name\":\"source\",\"filter_subject\":\"orders.*\"}]}"
  let validRepublish := "{\"name\":\"orders\",\"republish\":{\"src\":\"a\",\"dest\":\"b\"}}"
  let validRepublishHeaders :=
    "{\"name\":\"orders\",\"republish\":{\"src\":\"a\",\"dest\":\"b\",\"headers_only\":true}}"
  let validMetadata := "{\"name\":\"orders\",\"metadata\":{\"owner\":\"team\"}}"
  let validMetadataValue := "{\"name\":\"orders\",\"metadata\":{\"owner\":\"team\"}}"
  let validPlacement := "{\"name\":\"orders\",\"placement\":{\"cluster\":\"c1\"}}"
  let validPlacementCluster := "{\"name\":\"orders\",\"placement\":{\"cluster\":\"c1\"}}"
  let validPlacementTags := "{\"name\":\"orders\",\"placement\":{\"tags\":[\"az-a\"]}}"
  let validCompression := "{\"name\":\"orders\",\"compression\":\"s2\"}"
  let validCompressionNone := "{\"name\":\"orders\",\"compression\":\"none\"}"
  let validAllowDirect := "{\"name\":\"orders\",\"allow_direct\":true}"
  let validMirrorDirect := "{\"name\":\"orders\",\"mirror_direct\":true}"
  let validAllowMsgTtl := "{\"name\":\"orders\",\"allow_msg_ttl\":true}"
  let cases : List (String × String × String) :=
    [ ("{\"name\":\"orders\",\"mirror\":\"upstream\"}", validMirror, "mirror")
    , ("{\"name\":\"orders\",\"mirror\":null}", validMirror, "mirror")
    , ("{\"name\":\"orders\",\"mirror\":{}}", validMirror, "mirror")
    , ("{\"name\":\"orders\",\"mirror\":{\"name\":\"upstream\",\"opt_start_seq\":-1}}",
       validMirrorSeq, "mirror")
    , ("{\"name\":\"orders\",\"mirror\":{\"name\":\"upstream\",\"filter_subject\":42}}",
       validMirrorFilter, "mirror")
    , ("{\"name\":\"orders\",\"sources\":{\"name\":\"source\"}}", validSources, "sources")
    , ("{\"name\":\"orders\",\"sources\":null}", validSources, "sources")
    , ("{\"name\":\"orders\",\"sources\":[42]}", validSources, "sources")
    , ("{\"name\":\"orders\",\"sources\":[{\"filter_subject\":\"a\"}]}",
       validSources, "sources")
    , ("{\"name\":\"orders\",\"sources\":[{\"name\":\"source\",\"opt_start_seq\":-1}]}",
       validSourceSeq, "sources")
    , ("{\"name\":\"orders\",\"sources\":[{\"name\":\"source\",\"filter_subject\":42}]}",
       validSourceFilter, "sources")
    , ("{\"name\":\"orders\",\"sources\":[{\"name\":\"source\",\"filter_subject\":null}]}",
       validSourceFilter, "sources")
    , ("{\"name\":\"orders\",\"republish\":\"orders.republished\"}",
       validRepublish, "republish")
    , ("{\"name\":\"orders\",\"republish\":null}", validRepublish, "republish")
    , ("{\"name\":\"orders\",\"republish\":{\"dest\":\"b\"}}", validRepublish, "republish")
    , ("{\"name\":\"orders\",\"republish\":{\"src\":\"a\"}}", validRepublish, "republish")
    , ("{\"name\":\"orders\",\"republish\":{\"src\":\"a\",\"dest\":\"b\",\"headers_only\":\"yes\"}}",
       validRepublishHeaders, "republish")
    , ("{\"name\":\"orders\",\"metadata\":\"owner=team\"}", validMetadata, "metadata")
    , ("{\"name\":\"orders\",\"metadata\":null}", validMetadata, "metadata")
    , ("{\"name\":\"orders\",\"metadata\":{\"owner\":42}}", validMetadataValue, "metadata")
    , ("{\"name\":\"orders\",\"metadata\":{\"owner\":[\"team\"]}}",
       validMetadataValue, "metadata")
    , ("{\"name\":\"orders\",\"placement\":\"c1\"}", validPlacement, "placement")
    , ("{\"name\":\"orders\",\"placement\":null}", validPlacement, "placement")
    , ("{\"name\":\"orders\",\"placement\":{\"cluster\":42}}",
       validPlacementCluster, "placement")
    , ("{\"name\":\"orders\",\"placement\":{\"tags\":\"az-a\"}}",
       validPlacementTags, "placement")
    , ("{\"name\":\"orders\",\"placement\":{\"tags\":[42]}}", validPlacementTags, "placement")
    , ("{\"name\":\"orders\",\"compression\":42}", validCompression, "compression")
    , ("{\"name\":\"orders\",\"compression\":null}", validCompressionNone, "compression")
    , ("{\"name\":\"orders\",\"compression\":\"gzip\"}", validCompression, "compression")
    , ("{\"name\":\"orders\",\"allow_direct\":\"yes\"}",
       validAllowDirect, "allow_direct")
    , ("{\"name\":\"orders\",\"mirror_direct\":null}",
       validMirrorDirect, "mirror_direct")
    , ("{\"name\":\"orders\",\"allow_msg_ttl\":1}",
       validAllowMsgTtl, "allow_msg_ttl")
    , ("{\"name\":\"orders\",\"subject_transform\":null}",
       "{\"name\":\"orders\",\"subject_transform\":{\"src\":\"a\",\"dest\":\"b\"}}",
       "subject_transform")
    , ("{\"name\":\"orders\",\"subject_transform\":\"a\"}",
       "{\"name\":\"orders\",\"subject_transform\":{\"src\":\"a\",\"dest\":\"b\"}}",
       "subject_transform")
    , ("{\"name\":\"orders\",\"subject_transform\":{}}",
       "{\"name\":\"orders\",\"subject_transform\":{\"src\":\"a\",\"dest\":\"b\"}}",
       "subject_transform")
    , ("{\"name\":\"orders\",\"subject_transform\":{\"src\":\"a\"}}",
       "{\"name\":\"orders\",\"subject_transform\":{\"src\":\"a\",\"dest\":\"b\"}}",
       "subject_transform")
    , ("{\"name\":\"orders\",\"subject_transform\":{\"src\":\"a\",\"dest\":42}}",
       "{\"name\":\"orders\",\"subject_transform\":{\"src\":\"a\",\"dest\":\"b\"}}",
       "subject_transform")
    , ("{\"name\":\"orders\",\"sources\":[{\"name\":\"source\",\"subject_transforms\":null}]}",
       "{\"name\":\"orders\",\"sources\":[{\"name\":\"source\",\"subject_transforms\":[]}]}",
       "sources")
    , ("{\"name\":\"orders\",\"sources\":[{\"name\":\"source\",\"subject_transforms\":{}}]}",
       "{\"name\":\"orders\",\"sources\":[{\"name\":\"source\",\"subject_transforms\":[]}]}",
       "sources")
    , ("{\"name\":\"orders\",\"sources\":[{\"name\":\"source\",\"subject_transforms\":[42]}]}",
       "{\"name\":\"orders\",\"sources\":[{\"name\":\"source\",\"subject_transforms\":[]}]}",
       "sources")
    , ("{\"name\":\"orders\",\"sources\":[{\"name\":\"source\",\"subject_transforms\":[{\"src\":\"a\"}]}]}",
       "{\"name\":\"orders\",\"sources\":[{\"name\":\"source\",\"subject_transforms\":[]}]}",
       "sources") ]
  let refused := cases.all fun (text, _, key) =>
    match StreamConfig.ofJsonString? text with
    | .error message => message.startsWith s!"stream config member {key}"
    | .ok _ => false
  let accepted := cases.all fun (_, text, _) =>
    (StreamConfig.ofJsonString? text).toOption.isSome
  let failures := cases.filterMap fun (text, _, key) =>
    match StreamConfig.ofJsonString? text with
    | .error message =>
      if message.startsWith s!"stream config member {key}" then none
      else some s!"{text} -> {message}"
    | .ok _ => some s!"{text} decoded"
  check name (refused && accepted)
    s!"refused naming key {refused}, accepted {accepted}; failures {repr failures}"

/-- Every stream config check. -/
def run : IO (List Result) := do
  let literal ← literalDecode
  let omitted ← omittedDefaults
  let zero ← zeroSentinels
  let shortAge ← shortAgeDefault
  let mirrorSubjects ← mirrorAndSourceSubjects
  let canonical ← canonicalEncode
  let defaultEncoding ← defaultMemberEncoding
  let nested ← nestedRoundTrip
  let transforms ← subjectTransformSurface
  let metadata ← metadataRoundTrip
  let retention ← retentionWire
  let storage ← storageWire
  let discard ← discardWire
  let compression ← compressionWire
  let ack ← ackWire
  let deliver ← deliverWire
  let replay ← replayWire
  let policy ← policyJson
  let policyRefused ← policyRefusals
  let refused ← refusals
  let newRefused ← newMemberRefusals
  return [literal, omitted, zero, shortAge, mirrorSubjects, canonical,
    defaultEncoding, nested, transforms, metadata, retention, storage, discard,
    compression, ack, deliver, replay, policy, policyRefused, refused, newRefused]

end NatsTest.JetStream.StreamConfig
