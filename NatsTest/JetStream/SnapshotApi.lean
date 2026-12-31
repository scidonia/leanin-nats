/-
  Checks for the snapshot and restore wire layer in
  `Nats.JetStream.Api.Stream`: the snapshot and restore subjects, their
  request bodies, the direct response decoders and the stream-state encoder.

  Each subject and body fixture uses a different stream or option set, so a
  builder wired to another operation, to a fixed name, or to a fixed member
  set cannot pass.  The subject checks cover the default prefix and both a
  domain-configured and a remapped prefix; the request refusals are paired
  with the same constructors accepting valid inputs in the same run.

  The snapshot body checks bind the exact compressed body for an option-less
  request (only `deliver_subject`), for each option alone, and for every
  option together, so a false flag or absent option cannot be written as
  `false`, `0` or `null` and a present option cannot be dropped.  The restore
  body check binds `config` and `state` to their own members and re-decodes
  both through the existing `FromJson` instances.

  The response decodes are driven by literal server-shaped JSON whose members
  carry distinct values, including an unmodelled member that is ignored.  A
  present `error` decides the outcome whatever the `type` and success members
  say; another operation's type, a missing or non-string `type`, malformed
  JSON and missing or wrong-typed members are refused while the same decoders
  accept valid responses in the same run.  The stream-state checks bind the
  exact encoding of the seven modeled members and round-trip both a nonempty
  state and the zero state with Go's zero timestamps; the existing
  `StreamSubject.purge?` and `InfoResult` controls are rechecked beside them.
-/
import Nats.JetStream.Api.Stream
import NatsTest.Harness

namespace NatsTest.JetStream.SnapshotApi

open NatsTest
open Lean
open Nats.JetStream
open Nats.JetStream.Api.Stream

/-! ## Fixtures -/

/-- The configuration a snapshot response reports and a restore request
carries; every modeled member differs from the server defaults. -/
private def ordersConfig : StreamConfig :=
  { name := "ORDERS"
    subjects := #["orders.created", "orders.shipped"]
    retention := .workqueue
    storage := .memory
    max_consumers := 3
    max_msgs := 100
    max_msgs_per_subject := 10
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
    mirror := none
    sources := #[]
    republish := none
    subject_transform := none
    metadata := [("owner", "orders-team")]
    placement := none
    compression := .none }

/-- The state a snapshot response reports. -/
private def snapshotState : StreamState :=
  { messages := 11
    bytes := 4096
    first_seq := 5
    last_seq := 17
    consumer_count := 4
    first_ts := "2026-11-29T10:00:02.000000003Z"
    last_ts := "2026-11-29T10:00:07.000000004Z" }

/-- A server-shaped stream state with a distinct value in every modeled field
and one member this layer does not model. -/
private def snapshotStateJson : String :=
  "{\"messages\":11,\"bytes\":4096,\"first_seq\":5,\"last_seq\":17," ++
  "\"consumer_count\":4,\"first_ts\":\"2026-11-29T10:00:02.000000003Z\"," ++
  "\"last_ts\":\"2026-11-29T10:00:07.000000004Z\",\"num_subjects\":2}"

/-- The state a restore request carries, distinct from every field of
`snapshotState`. -/
private def restoreState : StreamState :=
  { messages := 3
    bytes := 512
    first_seq := 1
    last_seq := 3
    consumer_count := 1
    first_ts := "2026-11-29T10:00:00.000000001Z"
    last_ts := "2026-11-29T10:00:03.000000002Z" }

/-- The success `type` value a stream snapshot response carries. -/
private def snapshotType : String :=
  "io.nats.jetstream.api.v1.stream_snapshot_response"

/-- A server-shaped stream snapshot response, with an unmodelled `domain`
member. -/
private def snapshotResponseJson : String :=
  "{\"type\":\"" ++ snapshotType ++ "\",\"config\":" ++
  Json.compress (StreamConfig.toJson ordersConfig) ++
  ",\"state\":" ++ snapshotStateJson ++ ",\"domain\":\"acc-eu\"}"

/-- The success `type` value a stream restore response carries. -/
private def restoreType : String :=
  "io.nats.jetstream.api.v1.stream_restore_response"

/-- A server-shaped stream restore response, with an unmodelled `domain`
member. -/
private def restoreResponseJson : String :=
  "{\"type\":\"" ++ restoreType ++ "\"," ++
  "\"deliver_subject\":\"$JS.SNAPSHOT.RESTORE.ORDERS.abc123\"," ++
  "\"domain\":\"acc-eu\"}"

/-- The API error a generic `system_response` carries. -/
private def noResponders : ApiError :=
  { code := 503, err_code := some 10039, description := some "no responders" }

/-- The API error a missing-stream refusal carries. -/
private def streamNotFound : ApiError :=
  { code := 404, err_code := none, description := some "stream not found" }

/-! ## Subjects -/

/-- Each snapshot and restore subject appends its stream as the final token
under the default prefix, a configured domain prefix and a remapped prefix;
the fixtures use different streams throughout. -/
def subjects : IO Result :=
  let name :=
    "stream snapshot and restore subjects append their stream under the default, domain and remapped prefix"
  let snapshotDefault := (StreamSubject.snapshot? "ORDERS").toOption
  let restoreDefault := (StreamSubject.restore? "PAYMENTS").toOption
  let domain := (ApiPrefix.ofDomain? "EU").toOption
  let snapshotDomain := domain.bind fun apiPrefix =>
    (StreamSubject.snapshot? "INVOICES" apiPrefix).toOption
  let restoreDomain := domain.bind fun apiPrefix =>
    (StreamSubject.restore? "ORDERS" apiPrefix).toOption
  let remapped := (ApiPrefix.ofPrefix? "$JS.MINE.API").toOption
  let snapshotRemapped := remapped.bind fun apiPrefix =>
    (StreamSubject.snapshot? "PAYMENTS" apiPrefix).toOption
  let restoreRemapped := remapped.bind fun apiPrefix =>
    (StreamSubject.restore? "INVOICES" apiPrefix).toOption
  check name
    (snapshotDefault == some "$JS.API.STREAM.SNAPSHOT.ORDERS" &&
      restoreDefault == some "$JS.API.STREAM.RESTORE.PAYMENTS" &&
      snapshotDomain == some "$JS.EU.API.STREAM.SNAPSHOT.INVOICES" &&
      restoreDomain == some "$JS.EU.API.STREAM.RESTORE.ORDERS" &&
      snapshotRemapped == some "$JS.MINE.API.STREAM.SNAPSHOT.PAYMENTS" &&
      restoreRemapped == some "$JS.MINE.API.STREAM.RESTORE.INVOICES")
    s!"snapshot default {repr snapshotDefault}, restore default {repr restoreDefault}, \
      snapshot domain {repr snapshotDomain}, restore domain {repr restoreDomain}, \
      snapshot remapped {repr snapshotRemapped}, restore remapped {repr restoreRemapped}"

/-- A name that is not a single subject token is refused by both the snapshot
and the restore subject constructor, while the same constructors accept a
plain token in the same run.  The empty name, a name carrying the subject
separator, both wildcards and a name with a space are the refusals; `ORDERS`
and `PAYMENTS` are the controls. -/
def subjectRefusals : IO Result :=
  let name :=
    "stream snapshot and restore subject constructors refuse a name that is not one subject token"
  let invalid := ["", "OR.DERS", "*", ">", "OR DERS"]
  let refused := invalid.all fun stream =>
    (StreamSubject.snapshot? stream).isOk == false &&
      (StreamSubject.restore? stream).isOk == false
  let accepted :=
    (StreamSubject.snapshot? "ORDERS").isOk &&
      (StreamSubject.restore? "PAYMENTS").isOk
  check name (refused && accepted) s!"refused {refused}, accepted {accepted}"

/-! ## Request bodies -/

/-- Build a snapshot request and return its subject and exact compressed body. -/
private def encodeSnapshot? (stream : String) (deliver_subject : String)
    (no_consumers : Bool := false) (chunk_size : Option Nat := none)
    (window_size : Option Nat := none) (jsck : Bool := false)
    (apiPrefix : ApiPrefix := .default) : Option (String × String) :=
  match SnapshotRequest.make? stream deliver_subject no_consumers chunk_size
      window_size jsck apiPrefix with
  | .error _ => none
  | .ok request => some (request.subject, (SnapshotRequest.body request).compress)

/-- A snapshot request always writes `deliver_subject`, writes `no_consumers`
and `jsck` only when true and `chunk_size` and `window_size` only when
present.  The absent option set, each option alone, every option together and
explicit `false` flags are all compressed bodies, and a configured prefix
reaches the request subject. -/
def snapshotRequestBody : IO Result :=
  let name :=
    "a stream snapshot request writes deliver_subject and omits false or absent options"
  let absent := encodeSnapshot? "ORDERS" "orders.snap"
  let every := encodeSnapshot? "PAYMENTS" "payments.snap" (no_consumers := true)
    (chunk_size := some 4096) (window_size := some 65536) (jsck := true)
  let consumers := encodeSnapshot? "INVOICES" "invoices.snap" (no_consumers := true)
  let chunk := encodeSnapshot? "ORDERS" "orders.snap" (chunk_size := some 1024)
  let window := encodeSnapshot? "PAYMENTS" "payments.snap" (window_size := some 8192)
  let checksums := encodeSnapshot? "INVOICES" "invoices.snap" (jsck := true)
  let explicitFalse := encodeSnapshot? "ORDERS" "orders.snap"
    (no_consumers := false) (jsck := false)
  let domainRequest := (ApiPrefix.ofDomain? "EU").toOption.bind fun apiPrefix =>
    encodeSnapshot? "INVOICES" "invoices.snap" (apiPrefix := apiPrefix)
  check name
    (absent == some ("$JS.API.STREAM.SNAPSHOT.ORDERS",
        "{\"deliver_subject\":\"orders.snap\"}") &&
      every == some ("$JS.API.STREAM.SNAPSHOT.PAYMENTS",
        "{\"chunk_size\":4096,\"deliver_subject\":\"payments.snap\"," ++
          "\"jsck\":true,\"no_consumers\":true,\"window_size\":65536}") &&
      consumers == some ("$JS.API.STREAM.SNAPSHOT.INVOICES",
        "{\"deliver_subject\":\"invoices.snap\",\"no_consumers\":true}") &&
      chunk == some ("$JS.API.STREAM.SNAPSHOT.ORDERS",
        "{\"chunk_size\":1024,\"deliver_subject\":\"orders.snap\"}") &&
      window == some ("$JS.API.STREAM.SNAPSHOT.PAYMENTS",
        "{\"deliver_subject\":\"payments.snap\",\"window_size\":8192}") &&
      checksums == some ("$JS.API.STREAM.SNAPSHOT.INVOICES",
        "{\"deliver_subject\":\"invoices.snap\",\"jsck\":true}") &&
      explicitFalse == absent &&
      domainRequest == some ("$JS.EU.API.STREAM.SNAPSHOT.INVOICES",
        "{\"deliver_subject\":\"invoices.snap\"}"))
    s!"absent {repr absent}, every {repr every}, consumers {repr consumers}, \
      chunk {repr chunk}, window {repr window}, checksums {repr checksums}, \
      explicit false same as absent {explicitFalse == absent}, \
      domain {repr domainRequest}"

/-- A snapshot request refuses a delivery subject that is not a publish
subject and a stream name that is not one subject token, while the matching
valid pair builds in the same run. -/
def snapshotRequestRefusals : IO Result :=
  let name :=
    "a stream snapshot request refuses a non-publish deliver subject and a non-token stream"
  let invalidDeliver :=
    ["", "*", ">", "orders.*", "orders.>", "orders..snap", "orders.", ".orders", "or ders"]
  let refusedDeliver := invalidDeliver.all fun deliver =>
    (SnapshotRequest.make? "ORDERS" deliver).isOk == false
  let badStream := (SnapshotRequest.make? "OR.DERS" "orders.snap").isOk == false
  let accepted := (SnapshotRequest.make? "ORDERS" "orders.snap").isOk
  check name (refusedDeliver && badStream && accepted)
    s!"invalid deliver refused {refusedDeliver}, bad stream {badStream}, \
      control {accepted}"

/-- A restore request binds the subject's stream to `config.name`, encodes
exactly `config` and `state`, and both members re-decode through the existing
`FromJson` instances.  The default prefix and both a domain-configured and a
remapped prefix reach the request subject, while the body stays bound to the
same configuration and state members. -/
def restoreRequestBody : IO Result :=
  let name :=
    "a stream restore request binds the stream to the configuration and encodes config and state"
  match RestoreRequest.make? "ORDERS" ordersConfig restoreState with
  | .error message => check name false s!"build failed: {message}"
  | .ok request =>
    let body := RestoreRequest.body request
    let configMember := (body.getObjVal? "config").toOption
    let stateMember := (body.getObjVal? "state").toOption
    let configRoundTrip := configMember.bind fun json => (StreamConfig.ofJson? json).toOption
    let stateRoundTrip := stateMember.bind fun json => (StreamState.ofJson? json).toOption
    let expected :=
      "{\"config\":" ++ Json.compress (StreamConfig.toJson ordersConfig) ++
        ",\"state\":" ++ Json.compress (StreamState.toJson restoreState) ++ "}"
    let encodeUnder (apiPrefix : ApiPrefix) : Option (String × String) :=
      match RestoreRequest.make? "ORDERS" ordersConfig restoreState apiPrefix with
      | .error _ => none
      | .ok prefixed => some (prefixed.subject, (RestoreRequest.body prefixed).compress)
    let domainRequest := (ApiPrefix.ofDomain? "EU").toOption.bind encodeUnder
    let remappedRequest := (ApiPrefix.ofPrefix? "$JS.MINE.API").toOption.bind encodeUnder
    check name
      (request.subject == "$JS.API.STREAM.RESTORE.ORDERS" &&
        body.compress == expected &&
        configRoundTrip == some ordersConfig &&
        stateRoundTrip == some restoreState &&
        domainRequest == some ("$JS.EU.API.STREAM.RESTORE.ORDERS", expected) &&
        remappedRequest == some ("$JS.MINE.API.STREAM.RESTORE.ORDERS", expected))
      s!"subject {repr request.subject}, body {body.compress}, \
        config round-trip {configRoundTrip == some ordersConfig}, \
        state round-trip {stateRoundTrip == some restoreState}, \
        domain {repr domainRequest}, remapped {repr remappedRequest}"

/-- A restore request refuses a configuration whose name is another stream or
is empty, and a stream name that is not one subject token; the matching pair
builds in the same run. -/
def restoreRequestRefusals : IO Result :=
  let name :=
    "a stream restore request refuses a stream with configuration name mismatch and a non-token stream"
  let mismatched :=
    (RestoreRequest.make? "ORDERS" { ordersConfig with name := "PAYMENTS" } restoreState).isOk == false
  let emptyName :=
    (RestoreRequest.make? "ORDERS" { ordersConfig with name := "" } restoreState).isOk == false
  let badStream :=
    (RestoreRequest.make? "OR.DERS" ordersConfig restoreState).isOk == false
  let matched := (RestoreRequest.make? "ORDERS" ordersConfig restoreState).isOk
  check name (mismatched && emptyName && badStream && matched)
    s!"mismatched {mismatched}, empty name {emptyName}, bad stream {badStream}, \
      control {matched}"

/-! ## Responses -/

/-- A stream snapshot response binds its configuration and state to their own
members and ignores a member this layer does not model. -/
def snapshotResponse : IO Result :=
  let name := "a stream snapshot response decodes its config and state to the snapshot result"
  match SnapshotResult.ofJsonString? snapshotResponseJson with
  | .error message => check name false s!"decode failed: {message}"
  | .ok result => checkEq name (.ok { config := ordersConfig, state := snapshotState }) result

/-- A present `error` decides a stream snapshot response's outcome whatever
the type and success members say, keeping the whole `ApiError`; a missing or
non-string `type` is refused and the same decoder accepts a success in the
same run. -/
def snapshotErrorFirst : IO Result :=
  let name :=
    "a present error decides a stream snapshot response whatever its type and members say"
  let generic :=
    (SnapshotResult.ofJsonString?
      ("{\"type\":\"io.nats.jetstream.api.v1.system_response\"," ++
        "\"config\":\"ORDERS\",\"state\":42,\"error\":" ++
        Json.compress (Lean.toJson noResponders) ++ "}")).toOption
  let ownType :=
    (SnapshotResult.ofJsonString?
      ("{\"type\":\"" ++ snapshotType ++ "\",\"error\":" ++
        Json.compress (Lean.toJson streamNotFound) ++ "}")).toOption
  let missingTypeRefused :=
    (SnapshotResult.ofJsonString?
      "{\"error\":{\"code\":503,\"description\":\"no responders\"}}").toOption.isNone
  let typedTypeRefused :=
    (SnapshotResult.ofJsonString? "{\"type\":42,\"error\":{\"code\":503}}").toOption.isNone
  let control := (SnapshotResult.ofJsonString? snapshotResponseJson).toOption
  check name
    (generic == some (.error noResponders) &&
      ownType == some (.error streamNotFound) &&
      missingTypeRefused && typedTypeRefused &&
      control == some (.ok { config := ordersConfig, state := snapshotState }))
    s!"generic {repr generic}, own type {repr ownType}, \
      missing type {missingTypeRefused}, non-string type {typedTypeRefused}, \
      control {repr control}"

/-- A snapshot success of another operation's type, one with no `type` and
one whose `type` is not a string are refused; the same decoder accepts the
correct type in the same run. -/
def snapshotWrongType : IO Result :=
  let name :=
    "a stream snapshot response requires its own success type and a string type member"
  let members :=
    "\"config\":" ++ Json.compress (StreamConfig.toJson ordersConfig) ++
      ",\"state\":" ++ snapshotStateJson
  let otherOperation :=
    "{\"type\":\"io.nats.jetstream.api.v1.stream_restore_response\"," ++ members ++ "}"
  let noType := "{" ++ members ++ "}"
  let notAString := "{\"type\":42," ++ members ++ "}"
  let otherRefused := (SnapshotResult.ofJsonString? otherOperation).toOption.isNone
  let missingRefused := (SnapshotResult.ofJsonString? noType).toOption.isNone
  let typedRefused := (SnapshotResult.ofJsonString? notAString).toOption.isNone
  let accepted := (SnapshotResult.ofJsonString? snapshotResponseJson).isOk
  check name (otherRefused && missingRefused && typedRefused && accepted)
    s!"other operation {otherRefused}, missing type {missingRefused}, \
      non-string type {typedRefused}, control {accepted}"

/-- Truncated text, a non-object document, a missing or wrong-typed
configuration or state, and a negative state count are refused, while the
same decoder accepts a valid response in the same run. -/
def snapshotMalformed : IO Result :=
  let name :=
    "malformed and wrongly typed stream snapshot responses are refused while valid ones decode"
  let configText := Json.compress (StreamConfig.toJson ordersConfig)
  let truncated :=
    (SnapshotResult.ofJsonString? ("{\"type\":\"" ++ snapshotType ++ "\"")).toOption.isNone
  let notObject := (SnapshotResult.ofJsonString? "[]").toOption.isNone
  let missingConfig :=
    (SnapshotResult.ofJsonString?
      ("{\"type\":\"" ++ snapshotType ++ "\",\"state\":" ++ snapshotStateJson ++ "}")).toOption.isNone
  let missingState :=
    (SnapshotResult.ofJsonString?
      ("{\"type\":\"" ++ snapshotType ++ "\",\"config\":" ++ configText ++ "}")).toOption.isNone
  let wrongConfig :=
    (SnapshotResult.ofJsonString?
      ("{\"type\":\"" ++ snapshotType ++ "\",\"config\":\"ORDERS\",\"state\":" ++
        snapshotStateJson ++ "}")).toOption.isNone
  let wrongState :=
    (SnapshotResult.ofJsonString?
      ("{\"type\":\"" ++ snapshotType ++ "\",\"config\":" ++ configText ++
        ",\"state\":\"empty\"}")).toOption.isNone
  let negativeState :=
    "{\"messages\":-1,\"bytes\":4096,\"first_seq\":5,\"last_seq\":17," ++
      "\"consumer_count\":4,\"first_ts\":\"a\",\"last_ts\":\"b\"}"
  let negativeCount :=
    (SnapshotResult.ofJsonString?
      ("{\"type\":\"" ++ snapshotType ++ "\",\"config\":" ++ configText ++
        ",\"state\":" ++ negativeState ++ "}")).toOption.isNone
  let accepted :=
    (SnapshotResult.ofJsonString? snapshotResponseJson).toOption ==
      some (.ok { config := ordersConfig, state := snapshotState })
  check name
    (truncated && notObject && missingConfig && missingState && wrongConfig &&
      wrongState && negativeCount && accepted)
    s!"truncated {truncated}, not an object {notObject}, \
      missing config {missingConfig}, missing state {missingState}, \
      wrong config {wrongConfig}, wrong state {wrongState}, \
      negative count {negativeCount}, control {accepted}"

/-- A stream restore response binds its deliver subject to its own member and
ignores a member this layer does not model. -/
def restoreResponse : IO Result :=
  let name := "a stream restore response decodes its deliver subject to the restore result"
  match RestoreResult.ofJsonString? restoreResponseJson with
  | .error message => check name false s!"decode failed: {message}"
  | .ok result =>
    checkEq name (.ok { deliver_subject := "$JS.SNAPSHOT.RESTORE.ORDERS.abc123" }) result

/-- A present `error` decides a stream restore response's outcome whatever the
type and deliver subject say, keeping the whole `ApiError`; a missing or
non-string `type` is refused and the same decoder accepts a success in the
same run. -/
def restoreErrorFirst : IO Result :=
  let name :=
    "a present error decides a stream restore response whatever its type and deliver subject say"
  let generic :=
    (RestoreResult.ofJsonString?
      ("{\"type\":\"io.nats.jetstream.api.v1.system_response\"," ++
        "\"deliver_subject\":42,\"error\":" ++
        Json.compress (Lean.toJson noResponders) ++ "}")).toOption
  let ownType :=
    (RestoreResult.ofJsonString?
      ("{\"type\":\"" ++ restoreType ++ "\"," ++
        "\"deliver_subject\":\"$JS.SNAPSHOT.RESTORE.ORDERS.abc123\",\"error\":" ++
        Json.compress (Lean.toJson streamNotFound) ++ "}")).toOption
  let missingTypeRefused :=
    (RestoreResult.ofJsonString?
      "{\"error\":{\"code\":503,\"description\":\"no responders\"}}").toOption.isNone
  let typedTypeRefused :=
    (RestoreResult.ofJsonString? "{\"type\":42,\"error\":{\"code\":503}}").toOption.isNone
  let control := (RestoreResult.ofJsonString? restoreResponseJson).toOption
  check name
    (generic == some (.error noResponders) &&
      ownType == some (.error streamNotFound) &&
      missingTypeRefused && typedTypeRefused &&
      control == some (.ok { deliver_subject := "$JS.SNAPSHOT.RESTORE.ORDERS.abc123" }))
    s!"generic {repr generic}, own type {repr ownType}, \
      missing type {missingTypeRefused}, non-string type {typedTypeRefused}, \
      control {repr control}"

/-- A restore success of another operation's type, one with no `type` and one
whose `type` is not a string are refused; the same decoder accepts the correct
type in the same run. -/
def restoreWrongType : IO Result :=
  let name :=
    "a stream restore response requires its own success type and a string type member"
  let deliver := "\"deliver_subject\":\"$JS.SNAPSHOT.RESTORE.ORDERS.abc123\""
  let otherOperation :=
    "{\"type\":\"io.nats.jetstream.api.v1.stream_snapshot_response\"," ++ deliver ++ "}"
  let noType := "{" ++ deliver ++ "}"
  let notAString := "{\"type\":42," ++ deliver ++ "}"
  let otherRefused := (RestoreResult.ofJsonString? otherOperation).toOption.isNone
  let missingRefused := (RestoreResult.ofJsonString? noType).toOption.isNone
  let typedRefused := (RestoreResult.ofJsonString? notAString).toOption.isNone
  let accepted := (RestoreResult.ofJsonString? restoreResponseJson).isOk
  check name (otherRefused && missingRefused && typedRefused && accepted)
    s!"other operation {otherRefused}, missing type {missingRefused}, \
      non-string type {typedRefused}, control {accepted}"

/-- Truncated text, a non-object document, a missing, null or non-string
deliver subject are refused, while the same decoder accepts a valid response
in the same run. -/
def restoreMalformed : IO Result :=
  let name :=
    "malformed and wrongly typed stream restore responses are refused while valid ones decode"
  let truncated :=
    (RestoreResult.ofJsonString? ("{\"type\":\"" ++ restoreType ++ "\"")).toOption.isNone
  let notObject := (RestoreResult.ofJsonString? "[]").toOption.isNone
  let missingDeliver :=
    (RestoreResult.ofJsonString? ("{\"type\":\"" ++ restoreType ++ "\"}")).toOption.isNone
  let nullDeliver :=
    (RestoreResult.ofJsonString?
      ("{\"type\":\"" ++ restoreType ++ "\",\"deliver_subject\":null}")).toOption.isNone
  let numericDeliver :=
    (RestoreResult.ofJsonString?
      ("{\"type\":\"" ++ restoreType ++ "\",\"deliver_subject\":42}")).toOption.isNone
  let accepted :=
    (RestoreResult.ofJsonString? restoreResponseJson).toOption ==
      some (.ok { deliver_subject := "$JS.SNAPSHOT.RESTORE.ORDERS.abc123" })
  check name
    (truncated && notObject && missingDeliver && nullDeliver &&
      numericDeliver && accepted)
    s!"truncated {truncated}, not an object {notObject}, \
      missing deliver_subject {missingDeliver}, null deliver_subject {nullDeliver}, \
      numeric deliver_subject {numericDeliver}, control {accepted}"

/-! ## Stream state encoding -/

/-- A stream state encodes exactly its seven modeled members and round-trips
through the existing `FromJson` decoder, for a nonempty state and for
`StreamState.empty` with Go's zero timestamps.  The `ToJson` instance encodes
the same bytes as `StreamState.toJson`. -/
def streamStateEncode : IO Result :=
  let name :=
    "a stream state encodes its seven modeled members and round-trips through decoding"
  let expected :=
    "{\"bytes\":512,\"consumer_count\":1,\"first_seq\":1," ++
      "\"first_ts\":\"2026-11-29T10:00:00.000000001Z\",\"last_seq\":3," ++
      "\"last_ts\":\"2026-11-29T10:00:03.000000002Z\",\"messages\":3}"
  let encoded := (StreamState.toJson restoreState).compress
  let roundTrip := (StreamState.ofJsonString? encoded).toOption
  let viaInstance := (Lean.toJson restoreState).compress == encoded
  let emptyEncoded := (StreamState.toJson StreamState.empty).compress
  let emptyExpected :=
    "{\"bytes\":0,\"consumer_count\":0,\"first_seq\":0," ++
      "\"first_ts\":\"0001-01-01T00:00:00Z\",\"last_seq\":0," ++
      "\"last_ts\":\"0001-01-01T00:00:00Z\",\"messages\":0}"
  let emptyRoundTrip := (StreamState.ofJsonString? emptyEncoded).toOption
  check name
    (encoded == expected && roundTrip == some restoreState && viaInstance &&
      emptyEncoded == emptyExpected && emptyRoundTrip == some StreamState.empty)
    s!"encoded {encoded}, round-trip {repr roundTrip}, \
      instance matches {viaInstance}, empty encoded {emptyEncoded}, \
      empty round-trip {repr emptyRoundTrip}"

/-! ## Existing controls -/

/-- A server-shaped `STREAM.INFO` response built from the same configuration
and state fixtures. -/
private def infoResponseJson : String :=
  "{\"type\":\"io.nats.jetstream.api.v1.stream_info_response\"," ++
    "\"config\":" ++ Json.compress (StreamConfig.toJson ordersConfig) ++ "," ++
    "\"created\":\"2026-11-29T10:00:00Z\",\"state\":" ++ snapshotStateJson ++ "," ++
    "\"ts\":\"2026-11-29T10:00:01Z\",\"total\":3,\"offset\":1,\"limit\":10}"

/-- Existing stream subjects and the info response decoder behave unchanged
beside the snapshot and restore layer. -/
def existingControls : IO Result :=
  let name :=
    "existing stream subjects and info responses behave unchanged beside the snapshot and restore layer"
  let purge := (StreamSubject.purge? "ORDERS").toOption == some "$JS.API.STREAM.PURGE.ORDERS"
  let create := (StreamSubject.create? "PAYMENTS").toOption == some "$JS.API.STREAM.CREATE.PAYMENTS"
  let info :=
    (InfoResult.ofJsonString? infoResponseJson).toOption == some (.ok
      { config := ordersConfig
        created := "2026-11-29T10:00:00Z"
        state := snapshotState
        ts := "2026-11-29T10:00:01Z"
        total := 3
        offset := 1
        limit := 10 })
  check name (purge && create && info)
    s!"purge control {purge}, create control {create}, info control {info}"

/-- Every snapshot and restore wire-layer check. -/
def run : IO (List Result) := do
  let subject ← subjects
  let subjectRefused ← subjectRefusals
  let snapshotBodies ← snapshotRequestBody
  let snapshotRefused ← snapshotRequestRefusals
  let restoreBodies ← restoreRequestBody
  let restoreRefused ← restoreRequestRefusals
  let snapshotResult ← snapshotResponse
  let snapshotError ← snapshotErrorFirst
  let snapshotTypeResult ← snapshotWrongType
  let snapshotBadInput ← snapshotMalformed
  let restoreResult ← restoreResponse
  let restoreError ← restoreErrorFirst
  let restoreTypeResult ← restoreWrongType
  let restoreBadInput ← restoreMalformed
  let stateEncode ← streamStateEncode
  let controls ← existingControls
  return [subject, subjectRefused, snapshotBodies, snapshotRefused, restoreBodies,
    restoreRefused, snapshotResult, snapshotError, snapshotTypeResult,
    snapshotBadInput, restoreResult, restoreError, restoreTypeResult,
    restoreBadInput, stateEncode, controls]

end NatsTest.JetStream.SnapshotApi
