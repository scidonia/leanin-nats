/-
  Checks for `Nats.JetStream.Api.Stream`: the stream administration subjects,
  their request bodies and their typed responses.

  Each subject fixture uses a different stream name, so a constructor wired to
  another operation or to a fixed name cannot pass.  The subject refusals are
  paired with the same constructors accepting a plain token in the same run.

  The create and update request checks bind the subject's stream to the
  configuration the request encodes and round-trip every modeled member,
  including mirror, sources, republish, subject transforms, the direct-access
  flags, metadata, placement and compression; the mismatch refusal is paired with the matching
  pair being accepted in the same run.  The info request check asserts the
  exact compressed body for an absent option set and for two different present
  member sets, so an omitted member cannot be written as `null` and a present
  member cannot be dropped.  A minimal response configuration decodes with the
  server defaults for every new member.

  The response decodes are driven by literal server-shaped JSON whose members
  all carry distinct values, including a distinct stream state for the create
  and info responses, and members this layer does not model.  A success
  response of another operation's type, a missing `type`, and a non-string
  `type` are refused while the correct type is accepted in the same run.  A
  generic `system_response` type and a `success: false` beside an `error`
  decode as `ApiError` failures, and the same delete decoder accepts a success
  beside them.

  The purge checks bind the purge subject and the exact compressed body for
  each present `seq`, `filter` and `keep` member, including the combined
  `filter`+`seq` and `filter`+`keep` bodies and the empty full-purge body; the
  refusal of a request setting both `seq` and `keep`, and of a non-token stream
  name, is paired with valid bounds being accepted in the same run.  The purge
  response decode binds `success` and `purged` to their own members, decides a
  present `error` first whatever the type and success members say, and refuses
  another operation's type, a missing or non-string type, and missing,
  wrong-typed or negative members while the same decoder accepts valid
  responses in the same run.
-/
import Nats.JetStream.Api.Stream
import NatsTest.Harness

namespace NatsTest.JetStream.StreamApi

open NatsTest
open Lean
open Nats.JetStream
open Nats.JetStream.Api.Stream

/-! ## Subjects -/

/-- Each administration subject appends its own stream name as the final
token; the fixtures use three different streams. -/
def subjects : IO Result :=
  let create := (StreamSubject.create? "ORDERS").toOption
  let info := (StreamSubject.info? "PAYMENTS").toOption
  let delete := (StreamSubject.delete? "INVOICES").toOption
  check "stream create, info and delete subjects append their own stream at the name position"
    (create == some "$JS.API.STREAM.CREATE.ORDERS" &&
      info == some "$JS.API.STREAM.INFO.PAYMENTS" &&
      delete == some "$JS.API.STREAM.DELETE.INVOICES")
    s!"create {repr create}, info {repr info}, delete {repr delete}"

/-- A name that is not a single subject token is refused by every subject
constructor, while the same constructors accept a plain token in the same run.
The empty name, a name carrying the subject separator, both wildcards and a
name with a space are the refusals; `ORDERS` is the control. -/
def subjectRefusals : IO Result :=
  let name := "every stream subject constructor refuses a name that is not one subject token"
  let invalid := ["", "OR.DERS", "*", ">", "OR DERS"]
  let refused := invalid.all fun stream =>
    (StreamSubject.create? stream).isOk == false &&
      (StreamSubject.info? stream).isOk == false &&
      (StreamSubject.delete? stream).isOk == false
  let accepted :=
    (StreamSubject.create? "ORDERS").isOk &&
      (StreamSubject.info? "ORDERS").isOk &&
      (StreamSubject.delete? "ORDERS").isOk
  check name (refused && accepted) s!"refused {refused}, accepted {accepted}"

/-! ## Request bodies -/

/-- The configuration a create request carries; every member differs from the
server default. -/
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
    mirror := some
      { name := "ORDERS_UPSTREAM"
        filter_subject := some "orders.mirror"
        opt_start_seq := some 21
        opt_start_time := some "2026-11-29T10:00:00Z"
        subject_transforms :=
          #[{ src := "orders.mirror.src", dest := "orders.mirror.dest" }] }
    sources :=
      #[{ name := "ORDERS_ARCHIVE"
          filter_subject := some "orders.archived"
          opt_start_seq := some 22
          opt_start_time := some "2026-11-29T10:00:01Z"
          subject_transforms :=
            #[{ src := "orders.archive.src", dest := "orders.archive.dest" }] }]
    republish := some
      { src := "orders.>"
        dest := "republished.orders.>"
        headers_only := true }
    subject_transform := some
      { src := "orders.raw.>", dest := "orders.cooked.>" }
    metadata := [("owner", "orders-team"), ("tier", "silver")]
    placement := some
      { cluster := "c1"
        tags := #["az-a"] }
    compression := .s2 }

/-- A create request's subject names the stream the encoded configuration
names. -/
def createRequest : IO Result :=
  let name := "a stream create request binds the subject's stream to the configuration it encodes"
  match CreateRequest.make? "ORDERS" ordersConfig with
  | .error message => check name false s!"build failed: {message}"
  | .ok request =>
    let body := CreateRequest.body request
    let bodyName := (body.getObjVal? "name").toOption
    let reparsed := (StreamConfig.ofJson? body).toOption
    check name
      (request.subject == "$JS.API.STREAM.CREATE.ORDERS" &&
        bodyName == some (Json.str "ORDERS") &&
        reparsed == some ordersConfig)
      s!"subject {repr request.subject}, \
        body name matches {bodyName == some (Json.str "ORDERS")}, \
        reparsed to the configuration {reparsed == some ordersConfig}"

/-- A create request refuses a configuration naming another stream and a name
that is not a single subject token, while the matching pair is accepted in the
same run. -/
def createRequestRefusals : IO Result :=
  let name := "a stream create request refuses a configuration naming another stream"
  let mismatched := (CreateRequest.make? "ORDERS" { ordersConfig with name := "PAYMENTS" }).isOk
  let matched := (CreateRequest.make? "ORDERS" ordersConfig).isOk
  let badSubject := (CreateRequest.make? "OR.DERS" { ordersConfig with name := "OR.DERS" }).isOk
  check name (!mismatched && matched && !badSubject)
    s!"mismatched {mismatched}, matched {matched}, bad subject {badSubject}"

/-- An update request binds the subject's stream to the configuration it encodes
and round-trips every modeled member, including the nested records. -/
def updateRequest : IO Result :=
  let name :=
    "a stream update request binds the subject's stream to the configuration it encodes"
  match UpdateRequest.make? "ORDERS" ordersConfig with
  | .error message => check name false s!"build failed: {message}"
  | .ok request =>
    let body := UpdateRequest.body request
    let bodyName := (body.getObjVal? "name").toOption
    let reparsed := (StreamConfig.ofJson? body).toOption
    check name
      (request.subject == "$JS.API.STREAM.UPDATE.ORDERS" &&
        bodyName == some (Json.str "ORDERS") &&
        reparsed == some ordersConfig)
      s!"subject {repr request.subject}, \
        body name matches {bodyName == some (Json.str "ORDERS")}, \
        reparsed to the configuration {reparsed == some ordersConfig}"

/-- A stream info request writes only the members that are present; an absent
option set is the empty object. -/
def infoRequest : IO Result :=
  let name := "a stream info request omits absent options and encodes the present ones"
  let absent :=
    match InfoRequest.make? "ORDERS" none with
    | .error message => s!"build failed: {message}"
    | .ok request => (InfoRequest.body request).compress
  let details :=
    match InfoRequest.make? "PAYMENTS" (some { deleted_details := some true, offset := some 5 }) with
    | .error message => s!"build failed: {message}"
    | .ok request => (InfoRequest.body request).compress
  let filter :=
    match InfoRequest.make? "INVOICES" (some { subjects_filter := some "orders.*" }) with
    | .error message => s!"build failed: {message}"
    | .ok request => (InfoRequest.body request).compress
  check name
    (absent == "{}" &&
      details == "{\"deleted_details\":true,\"offset\":5}" &&
      filter == "{\"subjects_filter\":\"orders.*\"}")
    s!"absent {absent}, details {details}, filter {filter}"

/-- A stream delete request carries the delete subject and an empty body. -/
def deleteRequest : IO Result :=
  let name := "a stream delete request carries the delete subject and an empty body"
  match DeleteRequest.make? "INVOICES" with
  | .error message => check name false s!"build failed: {message}"
  | .ok request =>
    let body := (DeleteRequest.body request).compress
    check name
      (request.subject == "$JS.API.STREAM.DELETE.INVOICES" && body == "{}")
      s!"subject {repr request.subject}, body {body}"

/-! ## Responses -/

/-- A stream state as the server sends it, with a distinct value in every
modeled field and one member this layer does not model. -/
private def stateJson : String :=
  "{\"messages\":7,\"bytes\":2048,\"first_seq\":3,\"last_seq\":11," ++
  "\"consumer_count\":2,\"first_ts\":\"2026-11-29T10:00:00.000000001Z\"," ++
  "\"last_ts\":\"2026-11-29T10:00:09.000000002Z\"," ++
  "\"num_subjects\":5}"

/-- The state `stateJson` decodes to. -/
private def stateExpected : StreamState :=
  { messages := 7
    bytes := 2048
    first_seq := 3
    last_seq := 11
    consumer_count := 2
    first_ts := "2026-11-29T10:00:00.000000001Z"
    last_ts := "2026-11-29T10:00:09.000000002Z" }

/-- A stream state binds each count and timestamp to its own member. -/
def streamState : IO Result :=
  let name := "a stream state binds its counts and timestamps to their own members"
  match StreamState.ofJsonString? stateJson with
  | .error message => check name false s!"decode failed: {message}"
  | .ok state => checkEq name stateExpected state

/-- The state a create response reports; every field differs from the info
response's state. -/
private def createStateJson : String :=
  "{\"messages\":11,\"bytes\":4096,\"first_seq\":5,\"last_seq\":17," ++
  "\"consumer_count\":4,\"first_ts\":\"2026-11-29T10:00:02.000000003Z\"," ++
  "\"last_ts\":\"2026-11-29T10:00:07.000000004Z\"}"

/-- The state `createStateJson` decodes to. -/
private def createState : StreamState :=
  { messages := 11
    bytes := 4096
    first_seq := 5
    last_seq := 17
    consumer_count := 4
    first_ts := "2026-11-29T10:00:02.000000003Z"
    last_ts := "2026-11-29T10:00:07.000000004Z" }

/-- The create response's success members without `did_create`, plus `domain`
and `cluster`, which this layer does not model. -/
private def createBaseMembers : String :=
  "\"config\":" ++ Json.compress (Lean.toJson ordersConfig) ++ "," ++
  "\"created\":\"2026-11-29T10:00:00Z\"," ++
  "\"state\":" ++ createStateJson ++ "," ++
  "\"ts\":\"2026-11-29T10:00:01Z\"," ++
  "\"domain\":\"acc-eu\",\"cluster\":{\"name\":\"c1\"}"

/-- The success members of a create response, without the `type` member. -/
private def createMembers : String :=
  createBaseMembers ++ ",\"did_create\":true"

/-- A server-shaped create response. -/
private def createResponseJson : String :=
  "{\"type\":\"io.nats.jetstream.api.v1.stream_create_response\"," ++
  createMembers ++ "}"

/-- The create response a given `did_create` value decodes to. -/
private def createShape (didCreate : Bool) : StreamCreateResponse :=
  { config := ordersConfig
    created := "2026-11-29T10:00:00Z"
    state := createState
    ts := "2026-11-29T10:00:01Z"
    did_create := didCreate }

/-- The response `createResponseJson` decodes to. -/
private def createExpected : CreateResult :=
  .ok (createShape true)

/-- A create response binds its configuration, creation time, state, response
time and creation flag to their own members. -/
def createResponse : IO Result :=
  let name := "a stream create response decodes its typed success shape"
  match CreateResult.ofJsonString? createResponseJson with
  | .error message => check name false s!"decode failed: {message}"
  | .ok result => checkEq name createExpected result

/-- `did_create` is optional: an omitted member and an explicit `false` both
decode as `false`, an explicit `true` decodes as `true`, and a non-boolean
member is refused while the omitted member is accepted by the same decoder in
the same run. -/
def createDidCreate : IO Result :=
  let name := "an omitted or false did_create decodes as false while true stays true"
  let decode (members : String) : Option CreateResult :=
    (CreateResult.ofJsonString?
      ("{\"type\":\"io.nats.jetstream.api.v1.stream_create_response\"," ++
        members ++ "}")).toOption
  let omitted := decode createBaseMembers == some (.ok (createShape false))
  let explicitFalse :=
    decode (createBaseMembers ++ ",\"did_create\":false") == some (.ok (createShape false))
  let explicitTrue := decode createMembers == some (.ok (createShape true))
  let wrongTyped := decode (createBaseMembers ++ ",\"did_create\":\"yes\"") == none
  check name (omitted && explicitFalse && explicitTrue && wrongTyped)
    s!"omitted and accepted {omitted}, explicit false {explicitFalse}, \
      explicit true {explicitTrue}, non-boolean refused {wrongTyped}"

/-- The configuration an info response reports; every member differs from the
create request's configuration. -/
private def paymentsConfig : StreamConfig :=
  { name := "PAYMENTS"
    subjects := #["payments.authorized", "payments.settled"]
    retention := .interest
    storage := .file
    max_consumers := 5
    max_msgs := 500
    max_msgs_per_subject := 50
    max_bytes := 8192
    max_age := 120000000000
    max_msg_size := 2048
    discard := .old
    num_replicas := 2
    no_ack := false
    duplicate_window := 60000000000
    allow_direct := false
    mirror_direct := false
    allow_msg_ttl := false
    mirror := some
      { name := "PAYMENTS_SOURCE"
        opt_start_seq := some 31 }
    sources :=
      #[{ name := "PAYMENTS_ARCHIVE"
          filter_subject := some "payments.archived"
          opt_start_time := some "2026-11-29T09:00:02Z"
          subject_transforms :=
            #[{ src := "payments.archive.src", dest := "payments.archive.dest" }] }]
    republish := some
      { src := "payments.>"
        dest := "republished.payments.>"
        headers_only := false }
    subject_transform := some
      { src := "payments.raw.>", dest := "payments.cooked.>" }
    metadata := [("owner", "payments-team")]
    placement := some
      { tags := #["az-b", "az-c"] }
    compression := .none }

/-- The state an info response reports; every field differs from the create
response's state. -/
private def infoStateJson : String :=
  "{\"messages\":23,\"bytes\":8192,\"first_seq\":8,\"last_seq\":30," ++
  "\"consumer_count\":6,\"first_ts\":\"2026-11-29T09:00:03.000000005Z\"," ++
  "\"last_ts\":\"2026-11-29T09:00:08.000000006Z\"}"

/-- The state `infoStateJson` decodes to. -/
private def infoState : StreamState :=
  { messages := 23
    bytes := 8192
    first_seq := 8
    last_seq := 30
    consumer_count := 6
    first_ts := "2026-11-29T09:00:03.000000005Z"
    last_ts := "2026-11-29T09:00:08.000000006Z" }

/-- A server-shaped info response, with distinct paging values and top-level
`mirror` and `sources` members this layer does not model. -/
private def infoResponseJson : String :=
  "{\"type\":\"io.nats.jetstream.api.v1.stream_info_response\"," ++
  "\"config\":" ++ Json.compress (Lean.toJson paymentsConfig) ++ "," ++
  "\"created\":\"2026-11-29T09:00:00Z\"," ++
  "\"state\":" ++ infoStateJson ++ "," ++
  "\"ts\":\"2026-11-29T09:00:01Z\"," ++
  "\"total\":42,\"offset\":7,\"limit\":100," ++
  "\"mirror\":{\"name\":\"upstream\"},\"sources\":[]}"

/-- The response `infoResponseJson` decodes to. -/
private def infoExpected : InfoResult :=
  .ok { config := paymentsConfig
        created := "2026-11-29T09:00:00Z"
        state := infoState
        ts := "2026-11-29T09:00:01Z"
        total := 42
        offset := 7
        limit := 100 }

/-- An info response binds its configuration, creation time, state, response
time and paging members to their own members. -/
def infoResponse : IO Result :=
  let name := "a stream info response decodes its typed success shape"
  match InfoResult.ofJsonString? infoResponseJson with
  | .error message => check name false s!"decode failed: {message}"
  | .ok result => checkEq name infoExpected result

/-- A configuration carrying only `name` as the server returns it. -/
private def minimalConfig : StreamConfig :=
  { name := "MINIMAL"
    subjects := #["MINIMAL"]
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
    metadata := []
    placement := none
    compression := .none }

/-- A minimal info response whose config carries only `name`. -/
private def minimalInfoResponseJson : String :=
  "{\"type\":\"io.nats.jetstream.api.v1.stream_info_response\"," ++
  "\"config\":{\"name\":\"MINIMAL\"}," ++
  "\"created\":\"2026-11-29T09:00:00Z\"," ++
  "\"state\":{\"messages\":0,\"bytes\":0,\"first_seq\":0,\"last_seq\":0," ++
  "\"consumer_count\":0,\"first_ts\":\"1970-01-01T00:00:00Z\"," ++
  "\"last_ts\":\"1970-01-01T00:00:00Z\"}," ++
  "\"ts\":\"2026-11-29T09:00:01Z\",\"total\":0,\"offset\":0,\"limit\":0}"

/-- A response configuration that omits every new member decodes them at the
server defaults through the info response decoder. -/
def responseConfigDefaults : IO Result :=
  let name := "an info response config omitting the new members decodes them at their server defaults"
  match InfoResult.ofJsonString? minimalInfoResponseJson with
  | .error message => check name false s!"decode failed: {message}"
  | .ok (.error apiError) => check name false s!"API error: {repr apiError}"
  | .ok (.ok response) => checkEq name minimalConfig response.config

/-- A server-shaped delete response. -/
private def deleteResponseJson : String :=
  "{\"type\":\"io.nats.jetstream.api.v1.stream_delete_response\",\"success\":true}"

/-- A delete response binds its success flag to its own member. -/
def deleteResponse : IO Result :=
  let name := "a stream delete response decodes its success flag"
  match DeleteResult.ofJsonString? deleteResponseJson with
  | .error message => check name false s!"decode failed: {message}"
  | .ok result => checkEq name (.ok { success := true }) result

/-- A success response of another operation's type, one with no `type`, and one
whose `type` is not a string are refused; the same decoder accepts the correct
type in the same run. -/
def wrongType : IO Result :=
  let name := "a stream response requires its own success type and a string type member"
  let otherOperation :=
    "{\"type\":\"io.nats.jetstream.api.v1.stream_info_response\"," ++ createMembers ++ "}"
  let noType := "{" ++ createMembers ++ "}"
  let notAString := "{\"type\":42," ++ createMembers ++ "}"
  let otherRefused := (CreateResult.ofJsonString? otherOperation).toOption.isNone
  let missingRefused := (CreateResult.ofJsonString? noType).toOption.isNone
  let typedRefused := (CreateResult.ofJsonString? notAString).toOption.isNone
  let accepted := (CreateResult.ofJsonString? createResponseJson).isOk
  check name (otherRefused && missingRefused && typedRefused && accepted)
    s!"other operation {otherRefused}, missing type {missingRefused}, \
      non-string type {typedRefused}, control {accepted}"

/-- The API error a generic `system_response` carries. -/
private def noResponders : ApiError :=
  { code := 503, err_code := some 10039, description := some "no responders" }

/-- The API error a delete failure carries. -/
private def streamNotFound : ApiError :=
  { code := 404, err_code := none, description := some "stream not found" }

/-- A present `error` decides a response's outcome whatever its `type` says, for
all three operations: the same generic `system_response` envelope decoded as a
create response and as an info response is `noResponders`, and the operation's
own delete type beside `success: false` is `streamNotFound`.  Each operation's
decoder accepts a success in the same run.  The `type` is still required to be
a string on an error response: an error envelope with no `type` and one with a
non-string `type` are refused, and the same decoder accepts the generic
envelope above. -/
def errorResponses : IO Result :=
  let name := "a server error decodes as an API error failure whatever the response type says"
  let genericJson :=
    "{\"type\":\"io.nats.jetstream.api.v1.system_response\"," ++
    "\"error\":{\"code\":503,\"err_code\":10039,\"description\":\"no responders\"}}"
  let createError :=
    match CreateResult.ofJsonString? genericJson with
    | .error message => s!"refused: {message}"
    | .ok result => if result == .error noResponders then "failure" else "not the failure"
  let infoError :=
    match InfoResult.ofJsonString? genericJson with
    | .error message => s!"refused: {message}"
    | .ok result => if result == .error noResponders then "failure" else "not the failure"
  let withSuccessJson :=
    "{\"type\":\"io.nats.jetstream.api.v1.stream_delete_response\",\"success\":false," ++
    "\"error\":{\"code\":404,\"description\":\"stream not found\"}}"
  let withSuccess :=
    match DeleteResult.ofJsonString? withSuccessJson with
    | .error message => s!"refused: {message}"
    | .ok result => if result == .error streamNotFound then "failure" else "not the failure"
  let missingTypeRefused :=
    (CreateResult.ofJsonString?
      "{\"error\":{\"code\":503,\"description\":\"no responders\"}}").toOption.isNone
  let typedTypeRefused :=
    (CreateResult.ofJsonString? "{\"type\":42,\"error\":{\"code\":503}}").toOption.isNone
  let deleteControl := (DeleteResult.ofJsonString? deleteResponseJson).isOk
  let infoControl := (InfoResult.ofJsonString? infoResponseJson).toOption == some infoExpected
  check name
    (createError == "failure" && infoError == "failure" && withSuccess == "failure" &&
      missingTypeRefused && typedTypeRefused && deleteControl && infoControl)
    s!"generic create {createError}, generic info {infoError}, \
      with success false {withSuccess}, missing type {missingTypeRefused}, \
      non-string type {typedTypeRefused}, delete control {deleteControl}, \
      info control {infoControl}"

/-- Truncated text, a non-object document, a missing `type`, a non-string
`type`, a wrong-typed configuration, a negative count, and a non-boolean
`success` are refused, while the same decoders accept valid responses in the
same run. -/
def malformed : IO Result :=
  let name := "malformed and wrongly typed stream responses are refused while valid ones decode"
  let truncated :=
    (CreateResult.ofJsonString?
      "{\"type\":\"io.nats.jetstream.api.v1.stream_create_response\"").toOption.isNone
  let notObject := (CreateResult.ofJsonString? "[]").toOption.isNone
  let noType := (CreateResult.ofJsonString? ("{" ++ createMembers ++ "}")).toOption.isNone
  let wrongTypedType :=
    (CreateResult.ofJsonString? ("{\"type\":42," ++ createMembers ++ "}")).toOption.isNone
  let wrongConfig :=
    (CreateResult.ofJsonString?
      ("{\"type\":\"io.nats.jetstream.api.v1.stream_create_response\"," ++
        "\"config\":\"ORDERS\",\"created\":\"2026-11-29T10:00:00Z\"," ++
        "\"state\":" ++ createStateJson ++ ",\"ts\":\"2026-11-29T10:00:01Z\"," ++
        "\"did_create\":true}")).toOption.isNone
  let negativeCount :=
    (CreateResult.ofJsonString?
      ("{\"type\":\"io.nats.jetstream.api.v1.stream_create_response\",\"config\":" ++
        Json.compress (Lean.toJson ordersConfig) ++
        ",\"created\":\"2026-11-29T10:00:00Z\"," ++
        "\"state\":{\"messages\":-1,\"bytes\":4096,\"first_seq\":5,\"last_seq\":17," ++
        "\"consumer_count\":4,\"first_ts\":\"a\",\"last_ts\":\"b\"}," ++
        "\"ts\":\"2026-11-29T10:00:01Z\",\"did_create\":true}")).toOption.isNone
  let wrongSuccess :=
    (DeleteResult.ofJsonString?
      "{\"type\":\"io.nats.jetstream.api.v1.stream_delete_response\",\"success\":\"yes\"}").toOption.isNone
  let accepted :=
    (CreateResult.ofJsonString? createResponseJson).isOk &&
      (DeleteResult.ofJsonString? deleteResponseJson).isOk
  check name
    (truncated && notObject && noType && wrongTypedType && wrongConfig &&
      negativeCount && wrongSuccess && accepted)
    s!"truncated {truncated}, not an object {notObject}, missing type {noType}, \
      non-string type {wrongTypedType}, wrong config {wrongConfig}, \
      negative count {negativeCount}, non-boolean success {wrongSuccess}, \
      control {accepted}"

/-! ## Purge -/

/-- The purge subject appends the requested stream name as its final token and
refuses a name that is not one subject token, while accepting plain names in
the same run. -/
def purgeSubject : IO Result :=
  let name :=
    "a stream purge subject appends the requested stream name and refuses a non-token name"
  let orders := (StreamSubject.purge? "ORDERS").toOption
  let payments := (StreamSubject.purge? "PAYMENTS").toOption
  let invalid := ["", "OR.DERS", "*", ">", "OR DERS"]
  let refused := invalid.all fun stream => (StreamSubject.purge? stream).isOk == false
  let accepted := (StreamSubject.purge? "ORDERS").isOk &&
    (StreamSubject.purge? "PAYMENTS").isOk
  check name
    (orders == some "$JS.API.STREAM.PURGE.ORDERS" &&
      payments == some "$JS.API.STREAM.PURGE.PAYMENTS" &&
      refused && accepted)
    s!"ORDERS {repr orders}, PAYMENTS {repr payments}, \
      refused {refused}, accepted {accepted}"

/-- Build a purge request and return its subject and exact compressed body. -/
private def encodePurge? (stream : String) (seq : Option UInt64 := none)
    (filter : Option String := none) (keep : Option UInt64 := none) :
    Option (String × String) :=
  match StreamPurgeRequest.make? stream seq filter keep with
  | .error _ => none
  | .ok request => some (request.subject, (StreamPurgeRequest.body request).compress)

/-- A purge request writes only the present members of `seq`, `filter` and
`keep`, with `seq` and `keep` as unsigned decimals, and an absent option set is
the empty object. -/
def purgeRequestBodies : IO Result :=
  let name := "a stream purge body writes only present seq, filter and keep members"
  let seqOnly := encodePurge? "ORDERS" (seq := some 3)
  let filterOnly := encodePurge? "PAYMENTS" (filter := some "orders.*")
  let keepOnly := encodePurge? "INVOICES" (keep := some 2)
  let filterSeq := encodePurge? "ORDERS" (seq := some 7) (filter := some "orders.>")
  let filterKeep := encodePurge? "INVOICES" (filter := some "orders.>") (keep := some 2)
  let full := encodePurge? "ORDERS"
  check name
    (seqOnly == some ("$JS.API.STREAM.PURGE.ORDERS", "{\"seq\":3}") &&
      filterOnly == some ("$JS.API.STREAM.PURGE.PAYMENTS",
        "{\"filter\":\"orders.*\"}") &&
      keepOnly == some ("$JS.API.STREAM.PURGE.INVOICES", "{\"keep\":2}") &&
      filterSeq == some ("$JS.API.STREAM.PURGE.ORDERS",
        "{\"filter\":\"orders.>\",\"seq\":7}") &&
      filterKeep == some ("$JS.API.STREAM.PURGE.INVOICES",
        "{\"filter\":\"orders.>\",\"keep\":2}") &&
      full == some ("$JS.API.STREAM.PURGE.ORDERS", "{}"))
    s!"seq {repr seqOnly}, filter {repr filterOnly}, keep {repr keepOnly}, \
      filter+seq {repr filterSeq}, filter+keep {repr filterKeep}, full {repr full}"

/-- A purge request refuses a request setting both `seq` and `keep` and a
stream name that is not one subject token, while valid bounds build in the
same run. -/
def purgeRequestRefusals : IO Result :=
  let name :=
    "a stream purge request refuses seq with keep and a non-token stream while valid bounds build"
  let both := (StreamPurgeRequest.make? "ORDERS" (seq := some 3) (keep := some 1)).isOk
  let badStream := (StreamPurgeRequest.make? "OR.DERS" (seq := some 3)).isOk
  let seqControl := (StreamPurgeRequest.make? "ORDERS" (seq := some 3)).isOk
  let keepControl := (StreamPurgeRequest.make? "ORDERS" (keep := some 1)).isOk
  let filterControl := (StreamPurgeRequest.make? "ORDERS" (filter := some "orders.>")).isOk
  check name (!both && !badStream && seqControl && keepControl && filterControl)
    s!"seq with keep {both}, bad stream {badStream}, seq control {seqControl}, \
      keep control {keepControl}, filter control {filterControl}"

/-- The success `type` value a stream purge response carries. -/
private def purgeType : String :=
  "io.nats.jetstream.api.v1.stream_purge_response"

/-- A server-shaped purge success, with a member this layer does not model. -/
private def purgeSuccessJson : String :=
  "{\"type\":\"" ++ purgeType ++ "\",\"success\":true,\"purged\":42," ++
  "\"domain\":\"acc-eu\"}"

/-- A server-shaped purge response reporting `success: false`. -/
private def purgeFailedJson : String :=
  "{\"type\":\"" ++ purgeType ++ "\",\"success\":false,\"purged\":7}"

/-- The result `purgeSuccessJson` decodes to. -/
private def purgeSuccessResult : PurgeResult :=
  .ok { success := true, purged := 42 }

/-- A purge response binds its `success` flag and `purged` count to their own
members, for both a successful and a `success: false` response, and ignores a
member it does not model. -/
def purgeResponse : IO Result :=
  let name := "a stream purge response binds its success flag and purged message count"
  let accepted := (PurgeResult.ofJsonString? purgeSuccessJson).toOption
  let failed := (PurgeResult.ofJsonString? purgeFailedJson).toOption
  check name
    (accepted == some purgeSuccessResult &&
      failed == some (.ok { success := false, purged := 7 }))
    s!"success {repr accepted}, success false {repr failed}"

/-- A present `error` decides a purge response's outcome whatever the type,
`success` and `purged` say, keeping the whole `ApiError`; error envelopes with a
missing or non-string `type` are refused and the same decoder accepts a
success in the same run. -/
def purgeErrorFirst : IO Result :=
  let name :=
    "a present error decides a stream purge response whatever its type and success say"
  let generic :=
    (PurgeResult.ofJsonString?
      ("{\"type\":\"io.nats.jetstream.api.v1.system_response\"," ++
        "\"success\":true,\"purged\":5,\"error\":" ++
        Json.compress (Lean.toJson noResponders) ++ "}")).toOption
  let ownType :=
    (PurgeResult.ofJsonString?
      ("{\"type\":\"" ++ purgeType ++ "\",\"success\":false,\"purged\":3,\"error\":" ++
        Json.compress (Lean.toJson streamNotFound) ++ "}")).toOption
  let missingTypeRefused :=
    (PurgeResult.ofJsonString?
      "{\"error\":{\"code\":503,\"description\":\"no responders\"}}").toOption.isNone
  let typedTypeRefused :=
    (PurgeResult.ofJsonString? "{\"type\":42,\"error\":{\"code\":503}}").toOption.isNone
  let control := (PurgeResult.ofJsonString? purgeSuccessJson).toOption
  check name
    (generic == some (.error noResponders) &&
      ownType == some (.error streamNotFound) &&
      missingTypeRefused && typedTypeRefused &&
      control == some purgeSuccessResult)
    s!"generic {repr generic}, own type {repr ownType}, \
      missing type {missingTypeRefused}, non-string type {typedTypeRefused}, \
      control {repr control}"

/-- A success response of another operation's type, one with no `type`, and one
whose `type` is not a string are refused; the same decoder accepts the correct
type in the same run. -/
def purgeWrongType : IO Result :=
  let name := "a stream purge response requires its own success type and a string type member"
  let otherOperation :=
    "{\"type\":\"io.nats.jetstream.api.v1.stream_delete_response\"," ++
      "\"success\":true,\"purged\":1}"
  let noType := "{\"success\":true,\"purged\":1}"
  let notAString := "{\"type\":42,\"success\":true,\"purged\":1}"
  let otherRefused := (PurgeResult.ofJsonString? otherOperation).toOption.isNone
  let missingRefused := (PurgeResult.ofJsonString? noType).toOption.isNone
  let typedRefused := (PurgeResult.ofJsonString? notAString).toOption.isNone
  let accepted := (PurgeResult.ofJsonString? purgeSuccessJson).isOk
  check name (otherRefused && missingRefused && typedRefused && accepted)
    s!"other operation {otherRefused}, missing type {missingRefused}, \
      non-string type {typedRefused}, control {accepted}"

/-- Truncated text, a non-object document, missing `success` or `purged`, a
non-boolean `success`, a non-integer `purged` and a negative `purged` are
refused, while the same decoder accepts valid responses in the same run. -/
def purgeMalformed : IO Result :=
  let name :=
    "malformed and wrongly typed stream purge responses are refused while valid ones decode"
  let truncated :=
    (PurgeResult.ofJsonString? ("{\"type\":\"" ++ purgeType ++ "\"")).toOption.isNone
  let notObject := (PurgeResult.ofJsonString? "[]").toOption.isNone
  let missingSuccess :=
    (PurgeResult.ofJsonString?
      ("{\"type\":\"" ++ purgeType ++ "\",\"purged\":1}")).toOption.isNone
  let missingPurged :=
    (PurgeResult.ofJsonString?
      ("{\"type\":\"" ++ purgeType ++ "\",\"success\":true}")).toOption.isNone
  let stringSuccess :=
    (PurgeResult.ofJsonString?
      ("{\"type\":\"" ++ purgeType ++ "\",\"success\":\"yes\",\"purged\":1}")).toOption.isNone
  let stringPurged :=
    (PurgeResult.ofJsonString?
      ("{\"type\":\"" ++ purgeType ++ "\",\"success\":true,\"purged\":\"1\"}")).toOption.isNone
  let negativePurged :=
    (PurgeResult.ofJsonString?
      ("{\"type\":\"" ++ purgeType ++ "\",\"success\":true,\"purged\":-1}")).toOption.isNone
  let accepted :=
    (PurgeResult.ofJsonString? purgeSuccessJson).isOk &&
      (PurgeResult.ofJsonString? purgeFailedJson).isOk
  check name
    (truncated && notObject && missingSuccess && missingPurged &&
      stringSuccess && stringPurged && negativePurged && accepted)
    s!"truncated {truncated}, not an object {notObject}, \
      missing success {missingSuccess}, missing purged {missingPurged}, \
      string success {stringSuccess}, string purged {stringPurged}, \
      negative purged {negativePurged}, control {accepted}"

/-- Every stream administration check. -/
def run : IO (List Result) := do
  let subject ← subjects
  let subjectRefused ← subjectRefusals
  let create ← createRequest
  let createRefused ← createRequestRefusals
  let update ← updateRequest
  let info ← infoRequest
  let delete ← deleteRequest
  let state ← streamState
  let createResult ← createResponse
  let createFlag ← createDidCreate
  let infoResult ← infoResponse
  let defaults ← responseConfigDefaults
  let deleteResult ← deleteResponse
  let otherType ← wrongType
  let error ← errorResponses
  let badInput ← malformed
  let purgeSub ← purgeSubject
  let purgeBodies ← purgeRequestBodies
  let purgeRefused ← purgeRequestRefusals
  let purgeResult ← purgeResponse
  let purgeError ← purgeErrorFirst
  let purgeTypeResult ← purgeWrongType
  let purgeBadInput ← purgeMalformed
  return [subject, subjectRefused, create, createRefused, update, info, delete, state,
    createResult, createFlag, infoResult, defaults, deleteResult, otherType, error,
    badInput, purgeSub, purgeBodies, purgeRefused, purgeResult, purgeError,
    purgeTypeResult, purgeBadInput]

end NatsTest.JetStream.StreamApi
