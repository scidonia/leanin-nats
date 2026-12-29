/-
  Checks for `Nats.JetStream.ConsumerConfig`: the `config` object inside a
  `$JS.API.CONSUMER.CREATE.{stream}.{consumer}` request and a `CONSUMER.INFO`
  response.

  The decodes are driven by literal server-shaped JSON whose members carry
  distinct values, so a decoder that bound a value to the wrong key could not
  pass.  The two name members necessarily carry the same value when both are
  present — the server requires them to agree — so a separate durable-only
  literal binds `durable_name` on its own.  The encode check asserts the
  canonical compressed text, which pins every key's spelling and that a `none`
  member is omitted, and then decodes that text back to the same record.
  Omission, zero sentinels, policy defaults and unknown-key tolerance have
  their own checks, and every refusal is paired with a minimal well-formed
  change of the same input accepted by the same decoder in the same run.
  The pause deadline, priority groups, priority policy and priority timeout
  each have their own decode, encode, default, normalization and refusal
  checks.
-/
import Nats.JetStream.Config.Consumer
import NatsTest.Harness

namespace NatsTest.JetStream.ConsumerConfig

open NatsTest
open Lean
open Nats.JetStream

/-- A consumer config object as a server sends it: every modeled member, both
name members equal as the server requires, plus `description`, which this
module does not model and must ignore. -/
private def serverShaped : String :=
  "{\"name\":\"consumer-7\"," ++
  "\"durable_name\":\"consumer-7\"," ++
  "\"ack_policy\":\"explicit\"," ++
  "\"deliver_policy\":\"by_start_sequence\"," ++
  "\"opt_start_seq\":42," ++
  "\"opt_start_time\":\"2026-11-29T20:33:56Z\"," ++
  "\"ack_wait\":30000000000," ++
  "\"max_deliver\":5," ++
  "\"replay_policy\":\"original\"," ++
  "\"filter_subject\":\"orders.created\"," ++
  "\"deliver_subject\":\"deliver.orders\"," ++
  "\"deliver_group\":\"workers\"," ++
  "\"max_ack_pending\":1000," ++
  "\"max_waiting\":512," ++
  "\"backoff\":[1000000000,2000000000]," ++
  "\"filter_subjects\":[\"orders.created\",\"orders.updated\"]," ++
  "\"max_batch\":50," ++
  "\"flow_control\":true," ++
  "\"idle_heartbeat\":1000000000," ++
  "\"pause_until\":\"2099-01-01T00:00:00Z\"," ++
  "\"priority_groups\":[\"workers\",\"auditors\"]," ++
  "\"priority_policy\":\"pinned_client\"," ++
  "\"priority_timeout\":120000000000," ++
  "\"description\":\"ignored\"}"

/-- The record `serverShaped` decodes to. -/
private def expected : ConsumerConfig :=
  { name := some "consumer-7"
    durable_name := some "consumer-7"
    ack_policy := .explicit
    deliver_policy := .byStartSequence
    opt_start_seq := some 42
    opt_start_time := some "2026-11-29T20:33:56Z"
    ack_wait := some 30000000000
    max_deliver := some 5
    replay_policy := .original
    filter_subject := some "orders.created"
    deliver_subject := some "deliver.orders"
    deliver_group := some "workers"
    max_ack_pending := some 1000
    max_waiting := some 512
    backoff := #[1000000000, 2000000000]
    filter_subjects := #["orders.created", "orders.updated"]
    max_batch := some 50
    flow_control := true
    idle_heartbeat := some 1000000000
    pause_until := some "2099-01-01T00:00:00Z"
    priority_groups := #["workers", "auditors"]
    priority_policy := .pinnedClient
    priority_timeout := some 120000000000 }

/-- The canonical compressed form of `expected`. -/
private def expectedText : String :=
  "{\"ack_policy\":\"explicit\"," ++
  "\"ack_wait\":30000000000," ++
  "\"backoff\":[1000000000,2000000000]," ++
  "\"deliver_group\":\"workers\"," ++
  "\"deliver_policy\":\"by_start_sequence\"," ++
  "\"deliver_subject\":\"deliver.orders\"," ++
  "\"durable_name\":\"consumer-7\"," ++
  "\"filter_subject\":\"orders.created\"," ++
  "\"filter_subjects\":[\"orders.created\",\"orders.updated\"]," ++
  "\"flow_control\":true," ++
  "\"idle_heartbeat\":1000000000," ++
  "\"max_ack_pending\":1000," ++
  "\"max_batch\":50," ++
  "\"max_deliver\":5," ++
  "\"max_waiting\":512," ++
  "\"name\":\"consumer-7\"," ++
  "\"opt_start_seq\":42," ++
  "\"opt_start_time\":\"2026-11-29T20:33:56Z\"," ++
  "\"pause_until\":\"2099-01-01T00:00:00Z\"," ++
  "\"priority_groups\":[\"workers\",\"auditors\"]," ++
  "\"priority_policy\":\"pinned_client\"," ++
  "\"priority_timeout\":120000000000," ++
  "\"replay_policy\":\"original\"}"

/-- The record an empty consumer config decodes to: the four policy members
take the server's defaults, every `Option` member stays `none`, the three
arrays stay empty and `flow_control` stays `false`. -/
private def allDefaults : ConsumerConfig :=
  { name := none
    durable_name := none
    ack_policy := .none
    deliver_policy := .all
    opt_start_seq := none
    opt_start_time := none
    ack_wait := none
    max_deliver := none
    replay_policy := .instant
    filter_subject := none
    deliver_subject := none
    deliver_group := none
    max_ack_pending := none
    max_waiting := none
    backoff := #[]
    filter_subjects := #[]
    max_batch := none
    flow_control := false
    idle_heartbeat := none
    pause_until := none
    priority_groups := #[]
    priority_policy := .none
    priority_timeout := none }

/-- The canonical compressed form of `allDefaults`: every `none` member is
omitted and the empty arrays are omitted, leaving the four non-optional
policy members and the always-written `flow_control` flag. -/
private def defaultsText : String :=
  "{\"ack_policy\":\"none\",\"deliver_policy\":\"all\",\"flow_control\":false," ++
  "\"priority_policy\":\"none\",\"replay_policy\":\"instant\"}"

/-- Decode `serverShaped` and compare it with `expected`: each member of the
literal is bound to its own field, including the two name members and every
`Option`. -/
def literalDecode : IO Result :=
  let name :=
    "a server-shaped consumer config decodes with every member bound to its own key"
  match ConsumerConfig.ofJsonString? serverShaped with
  | .error message => check name false s!"decode failed: {message}"
  | .ok config => checkEq name expected config

/-- Encoding the decoded record writes the canonical compressed text, which
carries every modeled key and no `none` key, and that text both parses as the
same JSON and decodes back to the same record. -/
def canonicalEncode : IO Result :=
  let name :=
    "encoding the decoded consumer config writes canonical JSON that decodes back to it"
  match ConsumerConfig.ofJsonString? serverShaped with
  | .error message => check name false s!"decode failed: {message}"
  | .ok config =>
    let encoded := Json.compress (Lean.toJson config)
    let textMatches := encoded == expectedText
    let parses := (Json.parse encoded).toOption == some (Lean.toJson config)
    let decodes := (ConsumerConfig.ofJsonString? encoded).toOption == some config
    check name (textMatches && parses && decodes)
      s!"canonical text {textMatches}, parses {parses}, decodes {decodes}; got {encoded}"

/-- An object with no members and an object carrying only unknown members both
decode as the policy defaults with no overrides, and that record encodes to the
four policy members and the `flow_control` flag alone. -/
def omittedDefaults : IO Result :=
  let name :=
    "an empty consumer config decodes with the policy defaults and no overrides, ignoring unknown members"
  let unknownOnly :=
    "{\"description\":\"ignored\",\"max_bytes\":1024,\"paused\":true}"
  let empty := ConsumerConfig.ofJsonString? "{}"
  let unknown := ConsumerConfig.ofJsonString? unknownOnly
  let encoded := empty.toOption.map fun config => Json.compress (Lean.toJson config)
  check name
    (empty.toOption == some allDefaults &&
      unknown.toOption == some allDefaults &&
      encoded == some defaultsText)
    s!"empty {repr empty}, unknown {repr unknown}, encoded {repr encoded}"

/-- A consumer config's policy members decode from and encode to their exact
wire spellings; the decode and the re-encoding are compared through the
canonical text, so a config that read one policy as another could not pass. -/
def policySpellings : IO Result :=
  let name :=
    "a consumer config's policy members write and read their exact wire spellings"
  let ackCase (spelling : String) : String × String :=
    ("{\"ack_policy\":\"" ++ spelling ++ "\"}",
      "{\"ack_policy\":\"" ++ spelling ++
        "\",\"deliver_policy\":\"all\",\"flow_control\":false," ++
        "\"priority_policy\":\"none\",\"replay_policy\":\"instant\"}")
  let deliverCase (spelling : String) : String × String :=
    ("{\"deliver_policy\":\"" ++ spelling ++ "\"}",
      "{\"ack_policy\":\"none\",\"deliver_policy\":\"" ++ spelling ++
        "\",\"flow_control\":false,\"priority_policy\":\"none\"," ++
        "\"replay_policy\":\"instant\"}")
  let replayCase (spelling : String) : String × String :=
    ("{\"replay_policy\":\"" ++ spelling ++ "\"}",
      "{\"ack_policy\":\"none\",\"deliver_policy\":\"all\",\"flow_control\":false," ++
        "\"priority_policy\":\"none\",\"replay_policy\":\"" ++ spelling ++ "\"}")
  let cases : List (String × String) :=
    [ackCase "none", ackCase "all", ackCase "explicit", ackCase "flow_control",
      deliverCase "all", deliverCase "last", deliverCase "new",
      deliverCase "by_start_sequence", deliverCase "by_start_time",
      deliverCase "last_per_subject",
      replayCase "instant", replayCase "original"]
  let outcomes := cases.map fun (text, expectedText) =>
    match ConsumerConfig.ofJsonString? text with
    | .error _ => false
    | .ok config => Json.compress (Lean.toJson config) == expectedText
  check name (outcomes.all id) s!"cases {repr cases}, outcomes {repr outcomes}"

/-- The six optional numeric members encode the server's "no override":
absent and zero both decode as `none`, while a nonzero value — including the
`-1` unlimited `max_deliver` — is kept as sent.  The zero record encodes with
those keys omitted. -/
def zeroSentinels : IO Result :=
  let name :=
    "absent or zero optional limits decode as none while nonzero sentinels are kept"
  let zeroText :=
    "{\"name\":\"consumer-7\"," ++
    "\"ack_wait\":0,\"max_deliver\":0,\"max_ack_pending\":0,\"max_waiting\":0," ++
    "\"max_batch\":0,\"idle_heartbeat\":0}"
  let sentinelText :=
    "{\"name\":\"consumer-7\"," ++
    "\"ack_wait\":30000000000,\"max_deliver\":-1," ++
    "\"max_ack_pending\":1000,\"max_waiting\":512," ++
    "\"max_batch\":25,\"idle_heartbeat\":1000000000}"
  match ConsumerConfig.ofJsonString? zeroText,
      ConsumerConfig.ofJsonString? sentinelText with
  | .ok zero, .ok sentinels =>
    let zeroEncoded := Json.compress (Lean.toJson zero)
    let zeroTextExact : String :=
      "{\"ack_policy\":\"none\",\"deliver_policy\":\"all\",\"flow_control\":false," ++
      "\"name\":\"consumer-7\",\"priority_policy\":\"none\",\"replay_policy\":\"instant\"}"
    check name
      (zero.ack_wait == none &&
        zero.max_deliver == none &&
        zero.max_ack_pending == none &&
        zero.max_waiting == none &&
        zero.max_batch == none &&
        zero.idle_heartbeat == none &&
        zeroEncoded == zeroTextExact &&
        sentinels.ack_wait == some 30000000000 &&
        sentinels.max_deliver == some (-1) &&
        sentinels.max_ack_pending == some 1000 &&
        sentinels.max_waiting == some 512 &&
        sentinels.max_batch == some 25 &&
        sentinels.idle_heartbeat == some 1000000000)
      s!"zero {repr zero}, encoded {zeroEncoded}, sentinels {repr sentinels}"
  | _, _ => check name false "a fixture failed to decode"

/-- A push consumer carries a `deliver_subject` and a pull consumer does not;
that member is what tells the two kinds apart, and the present spelling is the
control showing the decoder does not answer `none` unconditionally. -/
def pushPull : IO Result :=
  let name :=
    "a push consumer is told from a pull consumer by whether deliver_subject is present"
  let push :=
    (ConsumerConfig.ofJsonString? "{\"deliver_subject\":\"deliver.orders.worker\"}").toOption
  let pull := (ConsumerConfig.ofJsonString? "{\"durable_name\":\"orders-pull\"}").toOption
  let subject (config : Option ConsumerConfig) : Option String :=
    config.bind fun c => c.deliver_subject
  check name
    (subject push == some "deliver.orders.worker" && subject pull == none)
    s!"push {repr (subject push)}, pull {repr (subject pull)}"

/-- The two name members are one name when both are present: `durable_name`
alone decodes on its own, both equal names decode together, and two different
names are refused while the equal pair is accepted by the same decoder. -/
def nameRelation : IO Result :=
  let name :=
    "a consumer config's two names must match when both are present, and one may stand alone"
  let durableOnly := ConsumerConfig.ofJsonString? "{\"durable_name\":\"durable-9\"}"
  let ephemeralOnly := ConsumerConfig.ofJsonString? "{\"name\":\"ephemeral-4\"}"
  let equalBoth := ConsumerConfig.ofJsonString?
    "{\"name\":\"consumer-7\",\"durable_name\":\"consumer-7\"}"
  let mismatch := ConsumerConfig.ofJsonString?
    "{\"name\":\"consumer-7\",\"durable_name\":\"consumer-8\"}"
  let durableOk := durableOnly.toOption.map fun config =>
    config.name == none && config.durable_name == some "durable-9"
  let ephemeralOk := ephemeralOnly.toOption.map fun config =>
    config.name == some "ephemeral-4" && config.durable_name == none
  let equalOk := equalBoth.toOption.map fun config =>
    config.name == some "consumer-7" && config.durable_name == some "consumer-7"
  check name
    (durableOk == some true &&
      ephemeralOk == some true &&
      equalOk == some true &&
      mismatch.toOption.isNone)
    s!"durable only {repr durableOnly}, ephemeral only {repr ephemeralOnly}, \
      equal {repr equalBoth}, mismatch {repr mismatch}"

/-- Truncated text, a non-object document, a wrong-typed duration, wrong-typed
policy members, a wrong-typed signed limit, a `null` where a string belongs,
and a negative start sequence are refused, and a minimal well-formed change of
each one is accepted by the same decoder in the same run. -/
def refusals : IO Result :=
  let name :=
    "malformed text and wrong members are refused while the same decoder accepts valid input"
  let cases : List (String × String) :=
    [ ("{\"name\":\"consumer-7\"", "{\"name\":\"consumer-7\"}")
    , ("[]", "{\"name\":\"consumer-7\"}")
    , ("{\"ack_wait\":\"30s\"}", "{\"ack_wait\":30000000000}")
    , ("{\"ack_policy\":1}", "{\"ack_policy\":\"explicit\"}")
    , ("{\"deliver_policy\":[]}", "{\"deliver_policy\":\"last\"}")
    , ("{\"max_deliver\":0.5}", "{\"max_deliver\":1}")
    , ("{\"max_waiting\":true}", "{\"max_waiting\":5}")
    , ("{\"name\":null}", "{\"name\":\"consumer-7\"}")
    , ("{\"opt_start_seq\":-1}", "{\"opt_start_seq\":1}") ]
  let refused := cases.all fun (text, _) =>
    (ConsumerConfig.ofJsonString? text).toOption.isNone
  let accepted := cases.all fun (_, text) =>
    (ConsumerConfig.ofJsonString? text).toOption.isSome
  let rejected := cases.filterMap fun (text, _) =>
    match ConsumerConfig.ofJsonString? text with
    | .error message => some s!"{text} -> {message}"
    | .ok _ => none
  check name (refused && accepted)
    s!"refused {refused}, accepted {accepted}; messages {repr rejected}"

/-- An acknowledgement spelling this layer does not support is refused at the
configuration boundary, while the otherwise identical configuration naming a
supported spelling — including `flow_control` — is accepted by the same decoder
in the same run.  The refusal is read with `Option.isNone`, so a parser that
coerced the `.none` constructor into `some` could not pass as a refusal. -/
def unsupportedAckSpelling : IO Result :=
  let name :=
    "a consumer config naming an unsupported ack_policy is refused while the same config with a supported spelling is accepted"
  let refused := ConsumerConfig.ofJsonString? "{\"ack_policy\":\"undefined\"}"
  let acceptedFlow := ConsumerConfig.ofJsonString? "{\"ack_policy\":\"flow_control\"}"
  let accepted := ConsumerConfig.ofJsonString? "{\"ack_policy\":\"explicit\"}"
  let decodedFlow : Option AckPolicy :=
    acceptedFlow.toOption.map fun config => config.ack_policy
  let decodedAck : Option AckPolicy :=
    accepted.toOption.map fun config => config.ack_policy
  check name
    (refused.toOption.isNone &&
      accepted.toOption.isSome &&
      decodedAck == some AckPolicy.explicit &&
      decodedFlow == some AckPolicy.flowControl)
    s!"undefined {repr refused}, flow_control {repr acceptedFlow}, explicit {repr accepted}"

/-- `backoff` decodes a schedule of nonnegative nanosecond delays, defaults to
empty when absent, encodes omitted when empty, and refuses a wrong-typed array,
`null` and a wrong-typed or negative element, each paired with a valid
counterpart accepted by the same decoder in the same run. -/
def backoffMember : IO Result :=
  let name :=
    "backoff decodes a nonnegative nanosecond schedule, defaults to empty and refuses malformed arrays"
  let positive :=
    "{\"ack_policy\":\"none\",\"backoff\":[1000000000,2000000000]," ++
    "\"deliver_policy\":\"all\",\"flow_control\":false," ++
    "\"priority_policy\":\"none\",\"replay_policy\":\"instant\"}"
  let decoded := ConsumerConfig.ofJsonString? "{\"backoff\":[1000000000,2000000000]}"
  let absent := ConsumerConfig.ofJsonString? "{}"
  let empty := ConsumerConfig.ofJsonString? "{\"backoff\":[]}"
  let bad :=
    ["{\"backoff\":\"1s\"}", "{\"backoff\":null}",
      "{\"backoff\":[1000000000,\"two\"]}", "{\"backoff\":[-1]}"]
  let good := ["{\"backoff\":[1000000000]}", "{\"backoff\":[0]}"]
  let decodedOk := decoded.toOption.map fun config =>
    config.backoff == #[1000000000, 2000000000] &&
      Json.compress (Lean.toJson config) == positive
  let absentOk := absent.toOption.map fun config =>
    config.backoff.isEmpty && Json.compress (Lean.toJson config) == defaultsText
  let emptyOk := empty.toOption.map fun config =>
    config.backoff.isEmpty && Json.compress (Lean.toJson config) == defaultsText
  check name
    (decodedOk == some true && absentOk == some true && emptyOk == some true &&
      bad.all (fun text => (ConsumerConfig.ofJsonString? text).toOption.isNone) &&
      good.all (fun text => (ConsumerConfig.ofJsonString? text).toOption.isSome))
    s!"decoded {repr decoded}, absent {repr absent}, empty {repr empty}, \
      refused {bad.map fun text => (ConsumerConfig.ofJsonString? text).toOption.isNone}, \
      accepted {good.map fun text => (ConsumerConfig.ofJsonString? text).toOption.isSome}"

/-- `filter_subjects` decodes an array of subject strings, defaults to empty when
absent, encodes omitted when empty, and refuses a wrong-typed array, `null` and
a wrong-typed element, each paired with a valid counterpart accepted by the
same decoder in the same run. -/
def filterSubjectsMember : IO Result :=
  let name :=
    "filter_subjects decodes subject filters, defaults to empty and refuses malformed arrays"
  let positive :=
    "{\"ack_policy\":\"none\",\"deliver_policy\":\"all\"," ++
    "\"filter_subjects\":[\"orders.created\",\"orders.updated\"]," ++
    "\"flow_control\":false,\"priority_policy\":\"none\",\"replay_policy\":\"instant\"}"
  let decoded :=
    ConsumerConfig.ofJsonString? "{\"filter_subjects\":[\"orders.created\",\"orders.updated\"]}"
  let absent := ConsumerConfig.ofJsonString? "{}"
  let empty := ConsumerConfig.ofJsonString? "{\"filter_subjects\":[]}"
  let bad :=
    ["{\"filter_subjects\":\"orders.*\"}", "{\"filter_subjects\":null}",
      "{\"filter_subjects\":[\"orders.created\",1]}"]
  let good := ["{\"filter_subjects\":[\"orders.*\"]}"]
  let decodedOk := decoded.toOption.map fun config =>
    config.filter_subjects == #["orders.created", "orders.updated"] &&
      Json.compress (Lean.toJson config) == positive
  let absentOk := absent.toOption.map fun config =>
    config.filter_subjects.isEmpty && Json.compress (Lean.toJson config) == defaultsText
  let emptyOk := empty.toOption.map fun config =>
    config.filter_subjects.isEmpty && Json.compress (Lean.toJson config) == defaultsText
  check name
    (decodedOk == some true && absentOk == some true && emptyOk == some true &&
      bad.all (fun text => (ConsumerConfig.ofJsonString? text).toOption.isNone) &&
      good.all (fun text => (ConsumerConfig.ofJsonString? text).toOption.isSome))
    s!"decoded {repr decoded}, absent {repr absent}, empty {repr empty}, \
      refused {bad.map fun text => (ConsumerConfig.ofJsonString? text).toOption.isNone}, \
      accepted {good.map fun text => (ConsumerConfig.ofJsonString? text).toOption.isSome}"

/-- `max_batch` is a nonnegative integer override: absent and zero decode as
`none`, a positive value is kept and encoded, and a negative, fractional,
non-numeric or `null` value is refused, paired with a valid counterpart. -/
def maxBatchMember : IO Result :=
  let name :=
    "max_batch decodes a positive batch size, treats absent or zero as none and refuses negative or wrong-typed values"
  let positive :=
    "{\"ack_policy\":\"none\",\"deliver_policy\":\"all\",\"flow_control\":false," ++
    "\"max_batch\":25,\"priority_policy\":\"none\",\"replay_policy\":\"instant\"}"
  let decoded := ConsumerConfig.ofJsonString? "{\"max_batch\":25}"
  let zero := ConsumerConfig.ofJsonString? "{\"max_batch\":0}"
  let absent := ConsumerConfig.ofJsonString? "{}"
  let bad :=
    ["{\"max_batch\":-1}", "{\"max_batch\":\"25\"}", "{\"max_batch\":null}",
      "{\"max_batch\":0.5}"]
  let good := ["{\"max_batch\":1}", "{\"max_batch\":0}"]
  let decodedOk := decoded.toOption.map fun config =>
    config.max_batch == some 25 && Json.compress (Lean.toJson config) == positive
  let zeroOk := zero.toOption.map fun config =>
    config.max_batch == none && Json.compress (Lean.toJson config) == defaultsText
  let absentOk := absent.toOption.map fun config =>
    config.max_batch == none && Json.compress (Lean.toJson config) == defaultsText
  check name
    (decodedOk == some true && zeroOk == some true && absentOk == some true &&
      bad.all (fun text => (ConsumerConfig.ofJsonString? text).toOption.isNone) &&
      good.all (fun text => (ConsumerConfig.ofJsonString? text).toOption.isSome))
    s!"decoded {repr decoded}, zero {repr zero}, absent {repr absent}, \
      refused {bad.map fun text => (ConsumerConfig.ofJsonString? text).toOption.isNone}, \
      accepted {good.map fun text => (ConsumerConfig.ofJsonString? text).toOption.isSome}"

/-- `flow_control` is a boolean flag: absent decodes as `false`, a present
boolean is kept, it is written even when `false`, and a wrong-typed or `null`
value is refused, paired with a valid counterpart. -/
def flowControlMember : IO Result :=
  let name :=
    "flow_control decodes a boolean, defaults to false, is always written and refuses wrong-typed values"
  let trueText :=
    "{\"ack_policy\":\"none\",\"deliver_policy\":\"all\",\"flow_control\":true," ++
    "\"priority_policy\":\"none\",\"replay_policy\":\"instant\"}"
  let decodedTrue := ConsumerConfig.ofJsonString? "{\"flow_control\":true}"
  let decodedFalse := ConsumerConfig.ofJsonString? "{\"flow_control\":false}"
  let absent := ConsumerConfig.ofJsonString? "{}"
  let bad :=
    ["{\"flow_control\":1}", "{\"flow_control\":null}", "{\"flow_control\":\"true\"}",
      "{\"flow_control\":[]}"]
  let good := ["{\"flow_control\":true}", "{\"flow_control\":false}"]
  let trueOk := decodedTrue.toOption.map fun config =>
    config.flow_control == true && Json.compress (Lean.toJson config) == trueText
  let falseOk := decodedFalse.toOption.map fun config =>
    config.flow_control == false && Json.compress (Lean.toJson config) == defaultsText
  let absentOk := absent.toOption.map fun config =>
    config.flow_control == false && Json.compress (Lean.toJson config) == defaultsText
  check name
    (trueOk == some true && falseOk == some true && absentOk == some true &&
      bad.all (fun text => (ConsumerConfig.ofJsonString? text).toOption.isNone) &&
      good.all (fun text => (ConsumerConfig.ofJsonString? text).toOption.isSome))
    s!"true {repr decodedTrue}, false {repr decodedFalse}, absent {repr absent}, \
      refused {bad.map fun text => (ConsumerConfig.ofJsonString? text).toOption.isNone}, \
      accepted {good.map fun text => (ConsumerConfig.ofJsonString? text).toOption.isSome}"

/-- `idle_heartbeat` is a nonnegative nanosecond override: absent and zero decode
as `none`, a positive value is kept and encoded, and a negative, fractional,
non-numeric or `null` value is refused, paired with a valid counterpart. -/
def idleHeartbeatMember : IO Result :=
  let name :=
    "idle_heartbeat decodes a positive heartbeat interval, treats absent or zero as none and refuses negative or wrong-typed values"
  let positive :=
    "{\"ack_policy\":\"none\",\"deliver_policy\":\"all\",\"flow_control\":false," ++
    "\"idle_heartbeat\":1000000000,\"priority_policy\":\"none\"," ++
    "\"replay_policy\":\"instant\"}"
  let decoded := ConsumerConfig.ofJsonString? "{\"idle_heartbeat\":1000000000}"
  let zero := ConsumerConfig.ofJsonString? "{\"idle_heartbeat\":0}"
  let absent := ConsumerConfig.ofJsonString? "{}"
  let bad :=
    ["{\"idle_heartbeat\":-1}", "{\"idle_heartbeat\":\"1s\"}",
      "{\"idle_heartbeat\":null}", "{\"idle_heartbeat\":0.5}"]
  let good := ["{\"idle_heartbeat\":1}", "{\"idle_heartbeat\":0}"]
  let decodedOk := decoded.toOption.map fun config =>
    config.idle_heartbeat == some 1000000000 &&
      Json.compress (Lean.toJson config) == positive
  let zeroOk := zero.toOption.map fun config =>
    config.idle_heartbeat == none && Json.compress (Lean.toJson config) == defaultsText
  let absentOk := absent.toOption.map fun config =>
    config.idle_heartbeat == none && Json.compress (Lean.toJson config) == defaultsText
  check name
    (decodedOk == some true && zeroOk == some true && absentOk == some true &&
      bad.all (fun text => (ConsumerConfig.ofJsonString? text).toOption.isNone) &&
      good.all (fun text => (ConsumerConfig.ofJsonString? text).toOption.isSome))
    s!"decoded {repr decoded}, zero {repr zero}, absent {repr absent}, \
      refused {bad.map fun text => (ConsumerConfig.ofJsonString? text).toOption.isNone}, \
      accepted {good.map fun text => (ConsumerConfig.ofJsonString? text).toOption.isSome}"

/-- A server-shaped flow-control consumer combines `ack_policy: flow_control`,
`deliver_policy: last_per_subject`, `filter_subjects`, `max_batch`,
`flow_control: true` and `idle_heartbeat`: every setting decodes to its own
field and the re-encoded text decodes back to the same record. -/
def flowControlConsumer : IO Result :=
  let name :=
    "a flow-control last_per_subject consumer decodes its settings and round-trips through JSON"
  let text :=
    "{\"durable_name\":\"fc\"," ++
    "\"ack_policy\":\"flow_control\"," ++
    "\"deliver_policy\":\"last_per_subject\"," ++
    "\"filter_subjects\":[\"orders.created\",\"orders.updated\"]," ++
    "\"max_batch\":50," ++
    "\"deliver_subject\":\"deliver.orders\"," ++
    "\"max_ack_pending\":1000," ++
    "\"flow_control\":true," ++
    "\"idle_heartbeat\":1000000000}"
  match ConsumerConfig.ofJsonString? text with
  | .error message => check name false s!"decode failed: {message}"
  | .ok config =>
    let encoded := Json.compress (Lean.toJson config)
    let roundTrip := (ConsumerConfig.ofJsonString? encoded).toOption == some config
    check name
      (config.ack_policy == .flowControl &&
        config.deliver_policy == .lastPerSubject &&
        config.filter_subjects == #["orders.created", "orders.updated"] &&
        config.max_batch == some 50 &&
        config.flow_control == true &&
        config.idle_heartbeat == some 1000000000 &&
        roundTrip)
      s!"config {repr config}, encoded {encoded}, round trip {roundTrip}"

/-- `pause_until` is an optional RFC 3339 string: absent decodes as `none`, a
present string is kept and encoded, and `null` or a wrong-typed value is
refused, paired with a valid counterpart. -/
def pauseUntilMember : IO Result :=
  let name :=
    "pause_until decodes an RFC 3339 string, defaults to none, encodes only when present and refuses wrong-typed values"
  let positive :=
    "{\"ack_policy\":\"none\",\"deliver_policy\":\"all\",\"flow_control\":false," ++
    "\"pause_until\":\"2099-01-01T00:00:00Z\",\"priority_policy\":\"none\"," ++
    "\"replay_policy\":\"instant\"}"
  let decoded := ConsumerConfig.ofJsonString? "{\"pause_until\":\"2099-01-01T00:00:00Z\"}"
  let absent := ConsumerConfig.ofJsonString? "{}"
  let bad :=
    ["{\"pause_until\":null}", "{\"pause_until\":42}",
      "{\"pause_until\":true}", "{\"pause_until\":[]}"]
  let good := ["{\"pause_until\":\"2099-01-01T00:00:00Z\"}"]
  let decodedOk := decoded.toOption.map fun config =>
    config.pause_until == some "2099-01-01T00:00:00Z" &&
      Json.compress (Lean.toJson config) == positive
  let absentOk := absent.toOption.map fun config =>
    config.pause_until == none && Json.compress (Lean.toJson config) == defaultsText
  check name
    (decodedOk == some true && absentOk == some true &&
      bad.all (fun text => (ConsumerConfig.ofJsonString? text).toOption.isNone) &&
      good.all (fun text => (ConsumerConfig.ofJsonString? text).toOption.isSome))
    s!"decoded {repr decoded}, absent {repr absent}, \
      refused {bad.map fun text => (ConsumerConfig.ofJsonString? text).toOption.isNone}, \
      accepted {good.map fun text => (ConsumerConfig.ofJsonString? text).toOption.isSome}"

/-- `priority_groups` decodes an array of group-name strings, defaults to empty
when absent, encodes omitted when empty, and refuses a wrong-typed array,
`null` and a wrong-typed element, paired with a valid counterpart. -/
def priorityGroupsMember : IO Result :=
  let name :=
    "priority_groups decodes group-name strings, defaults to empty and refuses malformed arrays"
  let positive :=
    "{\"ack_policy\":\"none\",\"deliver_policy\":\"all\",\"flow_control\":false," ++
    "\"priority_groups\":[\"workers\",\"auditors\"],\"priority_policy\":\"none\"," ++
    "\"replay_policy\":\"instant\"}"
  let decoded :=
    ConsumerConfig.ofJsonString? "{\"priority_groups\":[\"workers\",\"auditors\"]}"
  let absent := ConsumerConfig.ofJsonString? "{}"
  let empty := ConsumerConfig.ofJsonString? "{\"priority_groups\":[]}"
  let bad :=
    ["{\"priority_groups\":\"workers\"}", "{\"priority_groups\":null}",
      "{\"priority_groups\":[\"workers\",1]}",
      "{\"priority_groups\":[{\"group\":\"workers\"}]}",
      "{\"priority_groups\":[true]}"]
  let good := ["{\"priority_groups\":[\"workers\"]}", "{\"priority_groups\":[]}"]
  let decodedOk := decoded.toOption.map fun config =>
    config.priority_groups == #["workers", "auditors"] &&
      Json.compress (Lean.toJson config) == positive
  let absentOk := absent.toOption.map fun config =>
    config.priority_groups.isEmpty && Json.compress (Lean.toJson config) == defaultsText
  let emptyOk := empty.toOption.map fun config =>
    config.priority_groups.isEmpty && Json.compress (Lean.toJson config) == defaultsText
  check name
    (decodedOk == some true && absentOk == some true && emptyOk == some true &&
      bad.all (fun text => (ConsumerConfig.ofJsonString? text).toOption.isNone) &&
      good.all (fun text => (ConsumerConfig.ofJsonString? text).toOption.isSome))
    s!"decoded {repr decoded}, absent {repr absent}, empty {repr empty}, \
      refused {bad.map fun text => (ConsumerConfig.ofJsonString? text).toOption.isNone}, \
      accepted {good.map fun text => (ConsumerConfig.ofJsonString? text).toOption.isSome}"

/-- `priority_policy` decodes and encodes the four wire spellings through the
config JSON surface, defaults to `none` when absent, and refuses an unknown
spelling or a wrong-typed value; the protocol helpers name the same spellings
in both directions. -/
def priorityPolicyMember : IO Result :=
  let name :=
    "priority_policy writes and reads its exact wire spellings, defaults to none and refuses unknown spellings"
  let policies : List (PriorityPolicy × String) :=
    [(PriorityPolicy.none, "none"), (.overflow, "overflow"),
      (.pinnedClient, "pinned_client"), (.prioritized, "prioritized")]
  let helperOk :=
    policies.all fun (policy, spelling) =>
      PriorityPolicy.toWire policy == spelling &&
        PriorityPolicy.ofWire spelling == some policy &&
        PriorityPolicy.wireValues.contains spelling
  let cases : List (String × String × PriorityPolicy) :=
    policies.map fun (policy, spelling) =>
      ("{\"priority_policy\":\"" ++ spelling ++ "\"}",
        "{\"ack_policy\":\"none\",\"deliver_policy\":\"all\",\"flow_control\":false," ++
        "\"priority_policy\":\"" ++ spelling ++ "\",\"replay_policy\":\"instant\"}",
        policy)
  let spellingsOk := cases.all fun (text, _, policy) =>
    match ConsumerConfig.ofJsonString? text with
    | .error _ => false
    | .ok config => config.priority_policy == policy
  let roundTrips := cases.all fun (text, expectedText, _) =>
    (ConsumerConfig.ofJsonString? text).toOption.map
      (fun config => Json.compress (Lean.toJson config)) == some expectedText
  let absent := ConsumerConfig.ofJsonString? "{}"
  let absentOk := absent.toOption.map fun config =>
    config.priority_policy == .none &&
      Json.compress (Lean.toJson config) == defaultsText
  let bad :=
    ["{\"priority_policy\":\"bogus\"}", "{\"priority_policy\":\"undefined\"}",
      "{\"priority_policy\":1}", "{\"priority_policy\":null}",
      "{\"priority_policy\":[]}"]
  let good := ["{\"priority_policy\":\"none\"}", "{\"priority_policy\":\"overflow\"}"]
  check name
    (helperOk && PriorityPolicy.ofWire "bogus" == none &&
      spellingsOk && roundTrips && absentOk == some true &&
      bad.all (fun text => (ConsumerConfig.ofJsonString? text).toOption.isNone) &&
      good.all (fun text => (ConsumerConfig.ofJsonString? text).toOption.isSome))
    s!"helper {helperOk}, spellings {spellingsOk}, round trips {roundTrips}, \
      absent {repr absent}, \
      refused {bad.map fun text => (ConsumerConfig.ofJsonString? text).toOption.isNone}, \
      accepted {good.map fun text => (ConsumerConfig.ofJsonString? text).toOption.isSome}"

/-- `priority_timeout` is a nonnegative nanosecond override: absent and zero
decode as `none`, a positive value is kept and encoded, and a negative,
fractional, non-numeric or `null` value is refused, paired with a valid
counterpart. -/
def priorityTimeoutMember : IO Result :=
  let name :=
    "priority_timeout decodes a positive interval, treats absent or zero as none and refuses negative or wrong-typed values"
  let positive :=
    "{\"ack_policy\":\"none\",\"deliver_policy\":\"all\",\"flow_control\":false," ++
    "\"priority_policy\":\"none\",\"priority_timeout\":120000000000," ++
    "\"replay_policy\":\"instant\"}"
  let decoded := ConsumerConfig.ofJsonString? "{\"priority_timeout\":120000000000}"
  let zero := ConsumerConfig.ofJsonString? "{\"priority_timeout\":0}"
  let absent := ConsumerConfig.ofJsonString? "{}"
  let bad :=
    ["{\"priority_timeout\":-1}", "{\"priority_timeout\":\"2m\"}",
      "{\"priority_timeout\":null}", "{\"priority_timeout\":0.5}"]
  let good := ["{\"priority_timeout\":1}", "{\"priority_timeout\":0}"]
  let decodedOk := decoded.toOption.map fun config =>
    config.priority_timeout == some 120000000000 &&
      Json.compress (Lean.toJson config) == positive
  let zeroOk := zero.toOption.map fun config =>
    config.priority_timeout == none &&
      Json.compress (Lean.toJson config) == defaultsText
  let absentOk := absent.toOption.map fun config =>
    config.priority_timeout == none &&
      Json.compress (Lean.toJson config) == defaultsText
  check name
    (decodedOk == some true && zeroOk == some true && absentOk == some true &&
      bad.all (fun text => (ConsumerConfig.ofJsonString? text).toOption.isNone) &&
      good.all (fun text => (ConsumerConfig.ofJsonString? text).toOption.isSome))
    s!"decoded {repr decoded}, zero {repr zero}, absent {repr absent}, \
      refused {bad.map fun text => (ConsumerConfig.ofJsonString? text).toOption.isNone}, \
      accepted {good.map fun text => (ConsumerConfig.ofJsonString? text).toOption.isSome}"

/-- Every consumer config check. -/
def run : IO (List Result) := do
  let literal ← literalDecode
  let canonical ← canonicalEncode
  let defaults ← omittedDefaults
  let policies ← policySpellings
  let zero ← zeroSentinels
  let pushPull ← pushPull
  let names ← nameRelation
  let refused ← refusals
  let ackSpelling ← unsupportedAckSpelling
  let backoff ← backoffMember
  let filterSubjects ← filterSubjectsMember
  let maxBatch ← maxBatchMember
  let flowControl ← flowControlMember
  let idleHeartbeat ← idleHeartbeatMember
  let flowConsumer ← flowControlConsumer
  let pauseUntil ← pauseUntilMember
  let priorityGroups ← priorityGroupsMember
  let priorityPolicy ← priorityPolicyMember
  let priorityTimeout ← priorityTimeoutMember
  return [literal, canonical, defaults, policies, zero, pushPull, names,
    refused, ackSpelling, backoff, filterSubjects, maxBatch, flowControl,
    idleHeartbeat, flowConsumer, pauseUntil, priorityGroups, priorityPolicy,
    priorityTimeout]

end NatsTest.JetStream.ConsumerConfig
