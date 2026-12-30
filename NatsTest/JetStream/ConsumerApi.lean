/-
  Checks for `Nats.JetStream.Api.Consumer`: the consumer administration
  subjects, their request bodies and their typed responses.

  Each subject fixture uses a different stream and consumer name, so a
  constructor wired to another operation or to a fixed name cannot pass.  The
  subject refusals try an invalid stream name and an invalid consumer name
  through every constructor, while the same constructors accept plain tokens
  in the same run.

  The create request check binds the subject's stream to the body's
  `stream_name` member, asserts the encoded configuration and the literal
  `create` action, and asserts the parsed body has exactly those three
  members.  The refusal check pairs a body naming another stream and a
  configuration naming another consumer with matching controls accepted by the
  same constructor in the same run; a configuration that names no consumer is
  accepted too.  The info and delete requests are checked for their empty
  object body.

  The pause checks bind the pause subject and its refusal beside the other
  subject constructors, the empty object body for a resume and the
  `pause_until` member for a pause, and the pause response's `paused`,
  `pause_until` and optional `pause_remaining` members including the zero-time
  resume string.  A present `error` decides a pause response whatever its type
  says, wrong types and wrongly typed or missing members are refused, and a
  success control decodes in the same run.  The consumer info decode is also
  checked with its `paused` and `pause_remaining` members present, absent and
  wrongly typed beside the existing structured fields, and with its
  `priority_groups` member absent, present as typed `PriorityGroupState`
  entries and wrongly typed.

  The response decodes are driven by literal server-shaped JSON whose members
  all carry distinct values, including distinct `delivered` and `ack_floor`
  sequence info with a present `last_active` beside an absent one, and members
  this layer does not model.  A success response of another operation's type,
  a missing `type`, and a non-string `type` are refused while the correct
  types are accepted in the same run.  A generic `system_response` type on the
  create decoder, an info type beside its own `error`, and a delete type
  carrying `success: false` beside an `error` decode as `ApiError` failures,
  each paired with a success control from the same decoder.  Malformed and
  wrongly typed members are refused.
-/
import Nats.JetStream.Api.Consumer
import NatsTest.Harness

namespace NatsTest.JetStream.ConsumerApi

open NatsTest
open Lean
open Nats.JetStream
open Nats.JetStream.Api.Consumer

/-! ## Subjects -/

/-- Each administration subject appends its own stream and consumer names as
the final two tokens; the fixtures use distinct pairs. -/
def subjects : IO Result :=
  let create := (ConsumerSubject.create? "ORDERS" "worker").toOption
  let info := (ConsumerSubject.info? "PAYMENTS" "auditor").toOption
  let delete := (ConsumerSubject.delete? "INVOICES" "reaper").toOption
  let pause := (ConsumerSubject.pause? "ACCOUNTS" "pauser").toOption
  check "consumer create, info, delete and pause subjects append their own stream and consumer names"
    (create == some "$JS.API.CONSUMER.CREATE.ORDERS.worker" &&
      info == some "$JS.API.CONSUMER.INFO.PAYMENTS.auditor" &&
      delete == some "$JS.API.CONSUMER.DELETE.INVOICES.reaper" &&
      pause == some "$JS.API.CONSUMER.PAUSE.ACCOUNTS.pauser")
    s!"create {repr create}, info {repr info}, delete {repr delete}, \
      pause {repr pause}"

/-- A name that is not a single subject token is refused in either position of
every subject constructor, while the same constructors accept plain tokens in
the same run.  The empty name, a name carrying the subject separator, both
wildcards and a name with a space are the refusals; plain tokens are the
controls. -/
def subjectRefusals : IO Result :=
  let name := "every consumer subject constructor refuses a name that is not one subject token"
  let invalid := ["", "OR.DERS", "*", ">", "OR DERS"]
  let badStreams := invalid.all fun stream =>
    (ConsumerSubject.create? stream "worker").isOk == false &&
      (ConsumerSubject.info? stream "auditor").isOk == false &&
      (ConsumerSubject.delete? stream "reaper").isOk == false &&
      (ConsumerSubject.pause? stream "pauser").isOk == false
  let badConsumers := invalid.all fun consumer =>
    (ConsumerSubject.create? "ORDERS" consumer).isOk == false &&
      (ConsumerSubject.info? "PAYMENTS" consumer).isOk == false &&
      (ConsumerSubject.delete? "INVOICES" consumer).isOk == false &&
      (ConsumerSubject.pause? "ACCOUNTS" consumer).isOk == false
  let accepted :=
    (ConsumerSubject.create? "ORDERS" "worker").isOk &&
      (ConsumerSubject.info? "PAYMENTS" "auditor").isOk &&
      (ConsumerSubject.delete? "INVOICES" "reaper").isOk &&
      (ConsumerSubject.pause? "ACCOUNTS" "pauser").isOk
  check name (badStreams && badConsumers && accepted)
    s!"bad streams {badStreams}, bad consumers {badConsumers}, accepted {accepted}"

/-! ## Request bodies -/

/-- The configuration a create request carries; every modeled member is set
and calls for a pull consumer named by both name members. -/
private def workerConfig : ConsumerConfig :=
  { name := some "worker"
    durable_name := some "worker"
    ack_policy := .explicit
    deliver_policy := .all
    opt_start_seq := none
    opt_start_time := none
    ack_wait := some 30000000000
    max_deliver := some 5
    replay_policy := .instant
    filter_subject := some "orders.created"
    deliver_subject := none
    deliver_group := none
    max_ack_pending := some 100
    max_waiting := some 512
    backoff := #[1000000000]
    filter_subjects := #["orders.created", "orders.updated"]
    max_batch := some 25
    flow_control := true
    idle_heartbeat := some 1000000000 }

/-- A create request's subject names the consumer, its body names the stream the
subject belongs to, and the body is exactly the `stream_name`, `config` and
`action` members, carrying the configuration and the create action. -/
def createRequest : IO Result :=
  let name :=
    "a consumer create request binds the subject's stream, configuration and action into an exact three-member body"
  match CreateRequest.make? "ORDERS" "worker" "ORDERS" workerConfig with
  | .error message => check name false s!"build failed: {message}"
  | .ok request =>
    let body := CreateRequest.body request
    let keys :=
      match body.getObj? with
      | .ok members => some members.keys
      | .error _ => none
    let streamName := (body.getObjVal? "stream_name").toOption
    let action := (body.getObjVal? "action").toOption
    let config :=
      ((body.getObjVal? "config").toOption.bind fun json =>
        (ConsumerConfig.ofJson? json).toOption)
    check name
      (request.subject == "$JS.API.CONSUMER.CREATE.ORDERS.worker" &&
        request.stream_name == "ORDERS" &&
        keys == some ["action", "config", "stream_name"] &&
        streamName == some (Json.str "ORDERS") &&
        action == some (Json.str "create") &&
        config == some workerConfig)
      s!"subject {repr request.subject}, body keys {repr keys}, \
        stream_name {streamName}, action {action}, \
        config decodes to the configuration {config == some workerConfig}"

/-- A create request refuses a body naming another stream, a `name` or
`durable_name` naming another consumer, while the same constructor accepts the
matching pairs and a configuration that names no consumer in the same run. -/
def createRequestRefusals : IO Result :=
  let name := "a consumer create request refuses a body or configuration naming another stream or consumer"
  let ephemeralConfig : ConsumerConfig := { workerConfig with name := none, durable_name := none }
  let durableOnlyConfig : ConsumerConfig := { workerConfig with name := none }
  let mismatchedStream := (CreateRequest.make? "ORDERS" "worker" "PAYMENTS" workerConfig).isOk
  let matchedStream := (CreateRequest.make? "ORDERS" "worker" "ORDERS" workerConfig).isOk
  let mismatchedName :=
    (CreateRequest.make? "ORDERS" "worker" "ORDERS"
      { workerConfig with name := some "clerk" }).isOk
  let matchedName :=
    (CreateRequest.make? "ORDERS" "worker" "ORDERS"
      { workerConfig with name := some "worker" }).isOk
  let mismatchedDurable :=
    (CreateRequest.make? "ORDERS" "worker" "ORDERS"
      { workerConfig with durable_name := some "clerk" }).isOk
  let ephemeral := (CreateRequest.make? "ORDERS" "worker" "ORDERS" ephemeralConfig).isOk
  let durableOnly := (CreateRequest.make? "ORDERS" "worker" "ORDERS" durableOnlyConfig).isOk
  check name
    (!mismatchedStream && matchedStream && !mismatchedName && matchedName &&
      !mismatchedDurable && ephemeral && durableOnly)
    s!"wrong stream {mismatchedStream}, matched stream {matchedStream}, \
      wrong name {mismatchedName}, matched name {matchedName}, \
      wrong durable {mismatchedDurable}, ephemeral {ephemeral}, \
      durable only {durableOnly}"

/-- A consumer info request carries the info subject and an empty object. -/
def infoRequest : IO Result :=
  let name := "a consumer info request carries the info subject and an empty body"
  match InfoRequest.make? "PAYMENTS" "auditor" with
  | .error message => check name false s!"build failed: {message}"
  | .ok request =>
    let body := (InfoRequest.body request).compress
    check name
      (request.subject == "$JS.API.CONSUMER.INFO.PAYMENTS.auditor" && body == "{}")
      s!"subject {repr request.subject}, body {body}"

/-- A consumer delete request carries the delete subject and an empty object. -/
def deleteRequest : IO Result :=
  let name := "a consumer delete request carries the delete subject and an empty body"
  match DeleteRequest.make? "INVOICES" "reaper" with
  | .error message => check name false s!"build failed: {message}"
  | .ok request =>
    let body := (DeleteRequest.body request).compress
    check name
      (request.subject == "$JS.API.CONSUMER.DELETE.INVOICES.reaper" && body == "{}")
      s!"subject {repr request.subject}, body {body}"

/-- A consumer pause request carries the pause subject, the `pause_until`
member when present and the empty object when absent; the default argument
builds the same resume body as an explicit `none`.  Names that are not single
subject tokens are refused while valid names are accepted in the same run. -/
def pauseRequest : IO Result :=
  let name :=
    "a consumer pause request sends pause_until only when present and the empty object when absent"
  let refused :=
    (PauseRequest.make? "OR.DERS" "worker" (some "2099-01-01T00:00:00Z")).isOk == false &&
      (PauseRequest.make? "ORDERS" "*" (some "2099-01-01T00:00:00Z")).isOk == false &&
      (PauseRequest.make? "ORDERS" "worker").isOk
  match (PauseRequest.make? "ORDERS" "worker" none,
      PauseRequest.make? "PAYMENTS" "auditor" (some "2099-01-01T00:00:00Z"),
      PauseRequest.make? "INVOICES" "reaper") with
  | (.ok resume, .ok pause, .ok defaultResume) =>
    let resumeBody := (PauseRequest.body resume).compress
    let pauseBody := (PauseRequest.body pause).compress
    let defaultBody := (PauseRequest.body defaultResume).compress
    let subjectsOk :=
      resume.subject == "$JS.API.CONSUMER.PAUSE.ORDERS.worker" &&
        pause.subject == "$JS.API.CONSUMER.PAUSE.PAYMENTS.auditor" &&
        defaultResume.subject == "$JS.API.CONSUMER.PAUSE.INVOICES.reaper"
    let fieldsOk :=
      resume.pause_until == none &&
        pause.pause_until == some "2099-01-01T00:00:00Z" &&
        defaultResume.pause_until == none
    let bodiesOk :=
      resumeBody == "{}" &&
        pauseBody == "{\"pause_until\":\"2099-01-01T00:00:00Z\"}" &&
        defaultBody == "{}"
    check name (refused && subjectsOk && fieldsOk && bodiesOk)
      s!"refused {refused}, subjects {subjectsOk}, fields {fieldsOk}, \
        bodies {repr (resumeBody, pauseBody, defaultBody)}"
  | _ => check name false "build failed"

/-! ## Responses -/

/-- The create response's success `type` member. -/
private def createTypePrefix : String :=
  "\"type\":\"io.nats.jetstream.api.v1.consumer_create_response\","

/-- The configuration the create response reports. -/
private def createConfigJson : String :=
  Json.compress (Lean.toJson workerConfig)

/-- The create response's `delivered` member, which reports a `last_active`
timestamp. -/
private def createDeliveredJson : String :=
  "{\"consumer_seq\":3,\"stream_seq\":5," ++
    "\"last_active\":\"2026-11-29T12:00:02.000000003Z\"}"

/-- The create response's `ack_floor` member, which reports no `last_active`
timestamp. -/
private def createAckFloorJson : String :=
  "{\"consumer_seq\":1,\"stream_seq\":2}"

/-- The create response's members after `stream_name`, so a check can substitute
a wrongly typed, negative or missing stream name, delivery position or pending
count. -/
private def createTail (delivered pending : String) : String :=
  "\"name\":\"worker\",\"created\":\"2026-11-29T12:00:00.000000001Z\"," ++
  "\"config\":" ++ createConfigJson ++ "," ++
  "\"delivered\":" ++ delivered ++ "," ++
  "\"ack_floor\":" ++ createAckFloorJson ++ "," ++
  "\"num_ack_pending\":4,\"num_redelivered\":6,\"num_waiting\":8," ++
  "\"num_pending\":" ++ pending ++ "," ++
  "\"ts\":\"2026-11-29T12:00:01.000000002Z\"," ++
  "\"cluster\":{\"name\":\"c1\"},\"push_bound\":true"

/-- A create response body with the given stream name, delivery position and
pending count. -/
private def createBody (streamName delivered pending : String) : String :=
  "\"stream_name\":" ++ streamName ++ "," ++ createTail delivered pending

/-- A server-shaped create response; the configuration, the two sequence
positions and the four counters all carry distinct values, and `cluster` and
`push_bound` are members this layer does not model. -/
private def createResponseJson : String :=
  "{" ++ createTypePrefix ++ createBody "\"ORDERS\"" createDeliveredJson "10" ++ "}"

/-- The response `createResponseJson` decodes to. -/
private def createExpected : CreateResult :=
  .ok
    { stream_name := "ORDERS"
      name := "worker"
      created := "2026-11-29T12:00:00.000000001Z"
      config := workerConfig
      delivered :=
        { consumer_seq := 3
          stream_seq := 5
          last_active := some "2026-11-29T12:00:02.000000003Z" }
      ack_floor := { consumer_seq := 1, stream_seq := 2, last_active := none }
      num_ack_pending := 4
      num_redelivered := 6
      num_waiting := 8
      num_pending := 10
      ts := "2026-11-29T12:00:01.000000002Z" }

/-- A create response binds its stream and consumer names, creation time,
configuration, delivery positions, counters and response time to their own
members, reading a present `last_active` as some and an absent one as none. -/
def createResponse : IO Result :=
  let name := "a consumer create response decodes its typed success shape"
  match CreateResult.ofJsonString? createResponseJson with
  | .error message => check name false s!"decode failed: {message}"
  | .ok result => checkEq name createExpected result

/-- The configuration an info response reports; every member differs from the
create request's configuration. -/
private def auditorConfig : ConsumerConfig :=
  { name := some "auditor"
    durable_name := none
    ack_policy := .all
    deliver_policy := .byStartSequence
    opt_start_seq := some 42
    opt_start_time := none
    ack_wait := some 45000000000
    max_deliver := some 7
    replay_policy := .original
    filter_subject := some "payments.created"
    deliver_subject := some "audit.inbox"
    deliver_group := some "auditors"
    max_ack_pending := some 250
    max_waiting := none
    backoff := #[500000000, 2000000000]
    filter_subjects := #["payments.created"]
    max_batch := some 10
    flow_control := false
    idle_heartbeat := some 2000000000 }

/-- The members an info response carries before its pause members: the
configuration, the two sequence positions and the four counters all carry
values distinct from the create response's, `delivered` reports no
`last_active` and `ack_floor` reports one. -/
private def infoMembersJson : String :=
  "\"stream_name\":\"PAYMENTS\",\"name\":\"auditor\"," ++
  "\"created\":\"2026-11-29T13:00:00.000000001Z\"," ++
  "\"config\":" ++ Json.compress (Lean.toJson auditorConfig) ++ "," ++
  "\"delivered\":{\"consumer_seq\":12,\"stream_seq\":20}," ++
  "\"ack_floor\":{\"consumer_seq\":9,\"stream_seq\":15," ++
    "\"last_active\":\"2026-11-29T13:00:04.000000005Z\"}," ++
  "\"num_ack_pending\":2,\"num_redelivered\":5,\"num_waiting\":7," ++
  "\"num_pending\":11,\"ts\":\"2026-11-29T13:00:01.000000002Z\""

/-- A server-shaped info response carrying the info type and the given
members after the common structured fields. -/
private def infoJsonWith (tail : String) : String :=
  "{\"type\":\"io.nats.jetstream.api.v1.consumer_info_response\"," ++
  infoMembersJson ++ tail ++ "}"

/-- The typed priority-group state an info response reports: one pinned group
and the wire members the server emits for it. -/
private def infoPriorityGroupsJson : String :=
  ",\"priority_groups\":[{\"group\":\"auditors\"," ++
    "\"pinned_client_id\":\"client-9\"," ++
    "\"pinned_ts\":\"2026-11-29T13:00:02Z\"}]"

/-- A server-shaped info response reporting an unpaused consumer, a present
`paused: false` member beside an absent `pause_remaining`, and a typed
`priority_groups` array. -/
private def infoResponseJson : String :=
  infoJsonWith (",\"paused\":false" ++ infoPriorityGroupsJson)

/-- A server-shaped info response reporting a paused consumer with a
remaining duration beside the existing structured fields. -/
private def infoPausedJson : String :=
  infoJsonWith (",\"paused\":true,\"pause_remaining\":5000000000" ++
    infoPriorityGroupsJson)

/-- A server-shaped info response that omits both pause members. -/
private def infoUnpausedAbsentJson : String :=
  infoJsonWith infoPriorityGroupsJson

/-- The response `infoResponseJson` decodes to. -/
private def infoExpected : InfoResult :=
  .ok
    { stream_name := "PAYMENTS"
      name := "auditor"
      created := "2026-11-29T13:00:00.000000001Z"
      config := auditorConfig
      delivered := { consumer_seq := 12, stream_seq := 20, last_active := none }
      ack_floor :=
        { consumer_seq := 9
          stream_seq := 15
          last_active := some "2026-11-29T13:00:04.000000005Z" }
      num_ack_pending := 2
      num_redelivered := 5
      num_waiting := 7
      num_pending := 11
      ts := "2026-11-29T13:00:01.000000002Z"
      priority_groups :=
        #[{ group := "auditors"
            pinned_client_id := some "client-9"
            pinned_ts := some "2026-11-29T13:00:02Z" }] }

/-- An info response binds its stream and consumer names, creation time,
configuration, delivery positions, counters and response time to their own
members, reading an absent `last_active` as none beside a present one. -/
def infoResponse : IO Result :=
  let name := "a consumer info response decodes its typed success shape"
  match InfoResult.ofJsonString? infoResponseJson with
  | .error message => check name false s!"decode failed: {message}"
  | .ok result => checkEq name infoExpected result

/-- A consumer info response decodes a present `paused: true` and
`pause_remaining` beside its structured fields, an absent `paused` as `false`
and absent `pause_remaining` as `none`, while wrongly typed or negative pause
members are refused and the same decoder accepts valid responses in the same
run. -/
def infoPauseFields : IO Result :=
  let name :=
    "a consumer info response decodes present and absent pause fields beside its structured fields and refuses wrongly typed ones"
  let expectedPaused : InfoResult :=
    match infoExpected with
    | .ok info => .ok { info with paused := true, pause_remaining := some 5000000000 }
    | .error error => .error error
  let paused := (InfoResult.ofJsonString? infoPausedJson).toOption
  let absent := (InfoResult.ofJsonString? infoUnpausedAbsentJson).toOption
  let existing := (InfoResult.ofJsonString? infoResponseJson).toOption
  let stringPaused :=
    (InfoResult.ofJsonString? (infoJsonWith ",\"paused\":\"yes\"")).toOption.isNone
  let numericPaused :=
    (InfoResult.ofJsonString? (infoJsonWith ",\"paused\":1")).toOption.isNone
  let stringRemaining :=
    (InfoResult.ofJsonString? (infoJsonWith ",\"pause_remaining\":\"5\"")).toOption.isNone
  let negativeRemaining :=
    (InfoResult.ofJsonString? (infoJsonWith ",\"pause_remaining\":-1")).toOption.isNone
  let boolRemaining :=
    (InfoResult.ofJsonString?
      (infoJsonWith ",\"paused\":true,\"pause_remaining\":true")).toOption.isNone
  check name
    (paused == some expectedPaused &&
      absent == some infoExpected &&
      existing == some infoExpected &&
      stringPaused && numericPaused && stringRemaining && negativeRemaining &&
      boolRemaining)
    s!"paused {repr paused}, absent matches {absent == some infoExpected}, \
      existing matches {existing == some infoExpected}, \
      string paused {stringPaused}, numeric paused {numericPaused}, \
      string remaining {stringRemaining}, negative remaining {negativeRemaining}, \
      bool remaining {boolRemaining}"

/-- A consumer info response decodes `priority_groups` as typed group states:
an absent member is empty, a present array decodes each entry's required
`group` and optional pinned members (including the server's zero-time pin
timestamp), and wrongly typed or missing members are refused while the same
decoder accepts valid entries in the same run. -/
def infoPriorityGroups : IO Result :=
  let name :=
    "a consumer info response decodes priority_groups as typed entries, defaults absent to empty and refuses malformed entries"
  let absent := (InfoResult.ofJsonString? (infoJsonWith ",\"paused\":false")).toOption
  let expectedAbsent : InfoResult :=
    match infoExpected with
    | .ok info => .ok { info with priority_groups := #[] }
    | .error error => .error error
  let groupJson :=
    ",\"priority_groups\":[" ++
      "{\"group\":\"g1\",\"pinned_ts\":\"0001-01-01T00:00:00Z\"}," ++
      "{\"group\":\"g2\",\"pinned_client_id\":\"client-9\"," ++
        "\"pinned_ts\":\"2026-11-29T13:00:02Z\"}," ++
      "{\"group\":\"g3\"}]"
  let groupsPresent := (InfoResult.ofJsonString? (infoJsonWith groupJson)).toOption
  let expectedGroups : InfoResult :=
    match infoExpected with
    | .ok info =>
      .ok { info with
        priority_groups :=
          #[{ group := "g1", pinned_ts := some "0001-01-01T00:00:00Z" },
            { group := "g2", pinned_client_id := some "client-9",
              pinned_ts := some "2026-11-29T13:00:02Z" },
            { group := "g3" }] }
    | .error error => .error error
  let malformed : List String :=
    [ ",\"priority_groups\":null"
    , ",\"priority_groups\":\"g1\""
    , ",\"priority_groups\":[\"g1\"]"
    , ",\"priority_groups\":[null]"
    , ",\"priority_groups\":[{}]"
    , ",\"priority_groups\":[{\"group\":1}]"
    , ",\"priority_groups\":[{\"group\":null}]"
    , ",\"priority_groups\":[{\"group\":\"g1\",\"pinned_client_id\":1}]"
    , ",\"priority_groups\":[{\"group\":\"g1\",\"pinned_client_id\":null}]"
    , ",\"priority_groups\":[{\"group\":\"g1\",\"pinned_ts\":1}]"
    , ",\"priority_groups\":[{\"group\":\"g1\",\"pinned_ts\":null}]" ]
  let refused := malformed.all fun tail =>
    (InfoResult.ofJsonString? (infoJsonWith tail)).toOption.isNone
  let accepted :=
    (InfoResult.ofJsonString? infoResponseJson).isOk &&
      (InfoResult.ofJsonString? (infoJsonWith groupJson)).isOk
  check name
    (absent == some expectedAbsent &&
      groupsPresent == some expectedGroups && refused && accepted)
    s!"absent matches {absent == some expectedAbsent}, \
      present matches {groupsPresent == some expectedGroups}, \
      refused {malformed.map fun tail => (InfoResult.ofJsonString? (infoJsonWith tail)).toOption.isNone}, \
      accepted {accepted}"

/-- A server-shaped delete response reporting a deletion. -/
private def deleteResponseJson : String :=
  "{\"type\":\"io.nats.jetstream.api.v1.consumer_delete_response\",\"success\":true}"

/-- A server-shaped delete response reporting nothing deleted. -/
private def deleteRetainedJson : String :=
  "{\"type\":\"io.nats.jetstream.api.v1.consumer_delete_response\",\"success\":false}"

/-- A delete response binds its success flag to its own member. -/
def deleteResponse : IO Result :=
  let name := "a consumer delete response binds its success flag"
  let deleted := (DeleteResult.ofJsonString? deleteResponseJson).toOption
  let retained := (DeleteResult.ofJsonString? deleteRetainedJson).toOption
  check name
    (deleted == some (.ok { success := true }) &&
      retained == some (.ok { success := false }))
    s!"deleted {repr deleted}, retained {repr retained}"

/-- The pause response's success `type` member. -/
private def pauseTypePrefix : String :=
  "\"type\":\"io.nats.jetstream.api.v1.consumer_pause_response\","

/-- A server-shaped pause response reporting a paused consumer with a
remaining duration and a member this layer does not model. -/
private def pauseResponseJson : String :=
  "{" ++ pauseTypePrefix ++
    "\"paused\":true,\"pause_until\":\"2099-01-01T00:00:00Z\"," ++
    "\"pause_remaining\":1234567890,\"domain\":\"acc-eu\"}"

/-- A server-shaped pause response reporting a resumed consumer with the
zero-time `pause_until` string and no `pause_remaining` member. -/
private def resumeResponseJson : String :=
  "{" ++ pauseTypePrefix ++
    "\"paused\":false,\"pause_until\":\"0001-01-01T00:00:00Z\"}"

/-- The response `pauseResponseJson` decodes to. -/
private def pauseExpected : PauseResult :=
  .ok { paused := true
        pause_until := "2099-01-01T00:00:00Z"
        pause_remaining := some 1234567890 }

/-- The response `resumeResponseJson` decodes to. -/
private def resumeExpected : PauseResult :=
  .ok { paused := false
        pause_until := "0001-01-01T00:00:00Z"
        pause_remaining := none }

/-- A pause response binds `paused`, `pause_until` and the optional
`pause_remaining` to their own members, reading an absent `pause_remaining` as
`none` and the zero-time resume string as its text. -/
def pauseResponse : IO Result :=
  let name :=
    "a consumer pause response decodes paused, pause_until and an optional pause_remaining"
  let paused := (PauseResult.ofJsonString? pauseResponseJson).toOption
  let resumed := (PauseResult.ofJsonString? resumeResponseJson).toOption
  check name (paused == some pauseExpected && resumed == some resumeExpected)
    s!"paused {repr paused}, resumed {repr resumed}"

/-- A success response of another operation's type is refused by each decoder,
and a response with no `type` or a non-string `type` is refused by the create
decoder, while the same decoders accept their own types in the same run. -/
def wrongType : IO Result :=
  let name := "a consumer response requires its own success type and a string type member"
  let createOfInfo := (CreateResult.ofJsonString? infoResponseJson).toOption.isNone
  let infoOfCreate := (InfoResult.ofJsonString? createResponseJson).toOption.isNone
  let deleteOfInfo := (DeleteResult.ofJsonString? infoResponseJson).toOption.isNone
  let pauseOfInfo := (PauseResult.ofJsonString? infoResponseJson).toOption.isNone
  let infoOfPause := (InfoResult.ofJsonString? pauseResponseJson).toOption.isNone
  let noType :=
    (CreateResult.ofJsonString? ("{" ++ createTail createDeliveredJson "10" ++ "}")).toOption.isNone
  let notAString :=
    (CreateResult.ofJsonString?
      ("{\"type\":42," ++ createBody "\"ORDERS\"" createDeliveredJson "10" ++ "}")).toOption.isNone
  let accepted :=
    (CreateResult.ofJsonString? createResponseJson).isOk &&
      (InfoResult.ofJsonString? infoResponseJson).isOk &&
      (DeleteResult.ofJsonString? deleteResponseJson).isOk &&
      (PauseResult.ofJsonString? pauseResponseJson).isOk
  check name
    (createOfInfo && infoOfCreate && deleteOfInfo && pauseOfInfo && infoOfPause &&
      noType && notAString && accepted)
    s!"create of info {createOfInfo}, info of create {infoOfCreate}, \
      delete of info {deleteOfInfo}, pause of info {pauseOfInfo}, \
      info of pause {infoOfPause}, missing type {noType}, \
      non-string type {notAString}, controls {accepted}"

/-- The API error a generic `system_response` carries. -/
private def noResponders : ApiError :=
  { code := 503, err_code := some 10039, description := some "no responders" }

/-- The API error a delete failure carries. -/
private def consumerNotFound : ApiError :=
  { code := 404, err_code := none, description := some "consumer not found" }

/-- The API error a pause failure carries for a missing consumer:
`(404, 10014)`. -/
private def pauseConsumerNotFound : ApiError :=
  { code := 404, err_code := some 10014, description := some "consumer not found" }

/-- A pause response keeps a present `error` as the `ApiError` whatever its
`type` says, retaining the `consumer_not_found` code, while wrong success
types, missing or non-string types, missing members and wrongly typed or
negative members are refused and the same decoder accepts valid responses in
the same run. -/
def pauseErrorsAndMalformed : IO Result :=
  let name :=
    "a consumer pause response keeps an error first and refuses wrong types and wrongly typed members"
  let ownTypeErrorJson :=
    "{" ++ pauseTypePrefix ++
      "\"paused\":true,\"pause_until\":\"2099-01-01T00:00:00Z\"," ++
      "\"error\":{\"code\":404,\"err_code\":10014," ++
        "\"description\":\"consumer not found\"}}"
  let genericErrorJson :=
    "{\"type\":\"io.nats.jetstream.api.v1.system_response\"," ++
      "\"error\":{\"code\":503,\"err_code\":10039,\"description\":\"no responders\"}}"
  let ownError :=
    match PauseResult.ofJsonString? ownTypeErrorJson with
    | .ok (.error error) => error == pauseConsumerNotFound
    | _ => false
  let genericError :=
    match PauseResult.ofJsonString? genericErrorJson with
    | .ok (.error error) => error == noResponders
    | _ => false
  let wrongType :=
    (PauseResult.ofJsonString?
      ("{\"type\":\"io.nats.jetstream.api.v1.consumer_info_response\"," ++
        "\"paused\":true,\"pause_until\":\"2099-01-01T00:00:00Z\"}")).toOption.isNone
  let missingType :=
    (PauseResult.ofJsonString?
      "{\"paused\":true,\"pause_until\":\"2099-01-01T00:00:00Z\"}").toOption.isNone
  let nonStringType :=
    (PauseResult.ofJsonString?
      ("{\"type\":42,\"paused\":true," ++
        "\"pause_until\":\"2099-01-01T00:00:00Z\"}")).toOption.isNone
  let missingPaused :=
    (PauseResult.ofJsonString?
      ("{" ++ pauseTypePrefix ++ "\"pause_until\":\"2099-01-01T00:00:00Z\"}")).toOption.isNone
  let stringPaused :=
    (PauseResult.ofJsonString?
      ("{" ++ pauseTypePrefix ++
        "\"paused\":\"yes\",\"pause_until\":\"2099-01-01T00:00:00Z\"}")).toOption.isNone
  let missingPauseUntil :=
    (PauseResult.ofJsonString?
      ("{" ++ pauseTypePrefix ++ "\"paused\":true}")).toOption.isNone
  let numericPauseUntil :=
    (PauseResult.ofJsonString?
      ("{" ++ pauseTypePrefix ++ "\"paused\":true,\"pause_until\":42}")).toOption.isNone
  let stringRemaining :=
    (PauseResult.ofJsonString?
      ("{" ++ pauseTypePrefix ++ "\"paused\":true," ++
        "\"pause_until\":\"2099-01-01T00:00:00Z\",\"pause_remaining\":\"10\"}")).toOption.isNone
  let negativeRemaining :=
    (PauseResult.ofJsonString?
      ("{" ++ pauseTypePrefix ++ "\"paused\":true," ++
        "\"pause_until\":\"2099-01-01T00:00:00Z\",\"pause_remaining\":-1}")).toOption.isNone
  let notObject := (PauseResult.ofJsonString? "[]").toOption.isNone
  let accepted :=
    (PauseResult.ofJsonString? pauseResponseJson).isOk &&
      (PauseResult.ofJsonString? resumeResponseJson).isOk
  check name
    (ownError && genericError && wrongType && missingType && nonStringType &&
      missingPaused && stringPaused && missingPauseUntil && numericPauseUntil &&
      stringRemaining && negativeRemaining && notObject && accepted)
    s!"own error {ownError}, generic error {genericError}, \
      wrong type {wrongType}, missing type {missingType}, \
      non-string type {nonStringType}, missing paused {missingPaused}, \
      string paused {stringPaused}, missing pause_until {missingPauseUntil}, \
      numeric pause_until {numericPauseUntil}, string remaining {stringRemaining}, \
      negative remaining {negativeRemaining}, not an object {notObject}, \
      controls {accepted}"

/-- The API error an info failure carries; distinct from the other fixtures so
a decoder cannot pass by returning one of them instead. -/
private def jetStreamUnavailable : ApiError :=
  { code := 500, err_code := some 10077, description := some "jetstream unavailable" }

/-- A present `error` decides a response's outcome whatever its `type` says: a
generic `system_response` type on the create subject, the operation's own info
type beside its own error, and the operation's own delete type beside
`success: false` all decode as `ApiError` failures, while the same info and
delete decoders accept a success in the same run.  The `type` is still
required to be a string on an error response: an error envelope with no `type`
and one with a non-string `type` are refused, and the same decoder accepts the
generic envelope above. -/
def errorResponses : IO Result :=
  let name := "a consumer server error decodes as an API error failure whatever the response type says"
  let genericJson :=
    "{\"type\":\"io.nats.jetstream.api.v1.system_response\"," ++
    "\"error\":{\"code\":503,\"err_code\":10039,\"description\":\"no responders\"}}"
  let generic :=
    match CreateResult.ofJsonString? genericJson with
    | .error message => s!"refused: {message}"
    | .ok result => if result == .error noResponders then "failure" else "not the failure"
  let infoErrorJson :=
    "{\"type\":\"io.nats.jetstream.api.v1.consumer_info_response\"," ++
    "\"error\":{\"code\":500,\"err_code\":10077,\"description\":\"jetstream unavailable\"}}"
  let infoError :=
    match InfoResult.ofJsonString? infoErrorJson with
    | .error message => s!"refused: {message}"
    | .ok result =>
      if result == .error jetStreamUnavailable then "failure" else "not the failure"
  let withSuccessJson :=
    "{\"type\":\"io.nats.jetstream.api.v1.consumer_delete_response\",\"success\":false," ++
    "\"error\":{\"code\":404,\"description\":\"consumer not found\"}}"
  let withSuccess :=
    match DeleteResult.ofJsonString? withSuccessJson with
    | .error message => s!"refused: {message}"
    | .ok result =>
      if result == .error consumerNotFound then "failure" else "not the failure"
  let missingTypeRefused :=
    (CreateResult.ofJsonString?
      "{\"error\":{\"code\":503,\"description\":\"no responders\"}}").toOption.isNone
  let typedTypeRefused :=
    (CreateResult.ofJsonString? "{\"type\":42,\"error\":{\"code\":503}}").toOption.isNone
  let infoControl := (InfoResult.ofJsonString? infoResponseJson).isOk
  let deleteControl := (DeleteResult.ofJsonString? deleteResponseJson).isOk
  check name
    (generic == "failure" && infoError == "failure" && withSuccess == "failure" &&
      missingTypeRefused && typedTypeRefused && infoControl && deleteControl)
    s!"generic {generic}, info {infoError}, with success false {withSuccess}, \
      missing type {missingTypeRefused}, non-string type {typedTypeRefused}, \
      info control {infoControl}, delete control {deleteControl}"

/-- Truncated text, a non-object document, a missing or wrongly typed stream
name, a wrongly typed delivery position, a negative pending count, a
wrongly typed configuration and a non-boolean `success` are refused, while the
same decoders accept valid responses in the same run. -/
def malformed : IO Result :=
  let name := "malformed and wrongly typed consumer responses are refused while valid ones decode"
  let truncated :=
    (CreateResult.ofJsonString?
      ("{" ++ createTypePrefix ++ "\"stream_name\":\"ORDERS\"")).toOption.isNone
  let notObject := (CreateResult.ofJsonString? "[]").toOption.isNone
  let missingStreamName :=
    (CreateResult.ofJsonString?
      ("{" ++ createTypePrefix ++ createTail createDeliveredJson "10" ++ "}")).toOption.isNone
  let wrongStreamName :=
    (CreateResult.ofJsonString?
      ("{" ++ createTypePrefix ++ createBody "42" createDeliveredJson "10" ++
        "}")).toOption.isNone
  let wrongDelivered :=
    (CreateResult.ofJsonString?
      ("{" ++ createTypePrefix ++ createBody "\"ORDERS\"" "\"3\"" "10" ++
        "}")).toOption.isNone
  let negativePending :=
    (CreateResult.ofJsonString?
      ("{" ++ createTypePrefix ++ createBody "\"ORDERS\"" createDeliveredJson "-1" ++
        "}")).toOption.isNone
  let wrongConfig :=
    (CreateResult.ofJsonString?
      ("{" ++ createTypePrefix ++
        "\"stream_name\":\"ORDERS\",\"name\":\"worker\"," ++
        "\"created\":\"2026-11-29T12:00:00.000000001Z\",\"config\":\"worker\"," ++
        "\"delivered\":" ++ createDeliveredJson ++ ",\"ack_floor\":" ++
        createAckFloorJson ++ ",\"num_ack_pending\":4,\"num_redelivered\":6," ++
        "\"num_waiting\":8,\"num_pending\":10," ++
        "\"ts\":\"2026-11-29T12:00:01.000000002Z\"}")).toOption.isNone
  let wrongSuccess :=
    (DeleteResult.ofJsonString?
      "{\"type\":\"io.nats.jetstream.api.v1.consumer_delete_response\",\"success\":\"yes\"}").toOption.isNone
  let accepted :=
    (CreateResult.ofJsonString? createResponseJson).isOk &&
      (InfoResult.ofJsonString? infoResponseJson).isOk &&
      (DeleteResult.ofJsonString? deleteResponseJson).isOk
  check name
    (truncated && notObject && missingStreamName && wrongStreamName &&
      wrongDelivered && negativePending && wrongConfig && wrongSuccess && accepted)
    s!"truncated {truncated}, not an object {notObject}, \
      missing stream_name {missingStreamName}, wrong stream_name {wrongStreamName}, \
      wrong delivered {wrongDelivered}, negative pending {negativePending}, \
      wrong config {wrongConfig}, non-boolean success {wrongSuccess}, \
      controls {accepted}"

/-- Every consumer administration check. -/
def run : IO (List Result) := do
  let subject ← subjects
  let subjectRefused ← subjectRefusals
  let create ← createRequest
  let createRefused ← createRequestRefusals
  let info ← infoRequest
  let delete ← deleteRequest
  let pause ← pauseRequest
  let createResult ← createResponse
  let infoResult ← infoResponse
  let infoPause ← infoPauseFields
  let infoGroups ← infoPriorityGroups
  let deleteResult ← deleteResponse
  let pauseResult ← pauseResponse
  let pauseBad ← pauseErrorsAndMalformed
  let otherType ← wrongType
  let error ← errorResponses
  let badInput ← malformed
  return [subject, subjectRefused, create, createRefused, info, delete,
    pause, createResult, infoResult, infoPause, infoGroups, deleteResult,
    pauseResult, pauseBad, otherType, error, badInput]

end NatsTest.JetStream.ConsumerApi
