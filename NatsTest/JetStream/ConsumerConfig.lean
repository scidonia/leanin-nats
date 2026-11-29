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
-/
import Nats.JetStream.Config.Consumer
import NatsTest.Harness

namespace NatsTest.JetStream.ConsumerConfig

open NatsTest
open Lean
open Nats.JetStream

/-- A consumer config object as a server sends it: every modeled member, both
name members equal as the server requires, plus `description`, `backoff` and
`priority_groups`, which this module does not model and must ignore. -/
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
  "\"description\":\"ignored\"," ++
  "\"backoff\":[1000000000,2000000000]," ++
  "\"priority_groups\":[{\"group\":\"workers\"}]}"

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
    max_waiting := some 512 }

/-- The canonical compressed form of `expected`. -/
private def expectedText : String :=
  "{\"ack_policy\":\"explicit\"," ++
  "\"ack_wait\":30000000000," ++
  "\"deliver_group\":\"workers\"," ++
  "\"deliver_policy\":\"by_start_sequence\"," ++
  "\"deliver_subject\":\"deliver.orders\"," ++
  "\"durable_name\":\"consumer-7\"," ++
  "\"filter_subject\":\"orders.created\"," ++
  "\"max_ack_pending\":1000," ++
  "\"max_deliver\":5," ++
  "\"max_waiting\":512," ++
  "\"name\":\"consumer-7\"," ++
  "\"opt_start_seq\":42," ++
  "\"opt_start_time\":\"2026-11-29T20:33:56Z\"," ++
  "\"replay_policy\":\"original\"}"

/-- The record an empty consumer config decodes to: the three policy members
take the server's defaults and every `Option` member stays `none`. -/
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
    max_waiting := none }

/-- The canonical compressed form of `allDefaults`: every `none` member is
omitted, leaving only the three non-optional policy members. -/
private def defaultsText : String :=
  "{\"ack_policy\":\"none\",\"deliver_policy\":\"all\",\"replay_policy\":\"instant\"}"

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
three policy members alone. -/
def omittedDefaults : IO Result :=
  let name :=
    "an empty consumer config decodes with the policy defaults and no overrides, ignoring unknown members"
  let unknownOnly :=
    "{\"description\":\"ignored\",\"max_bytes\":1024,\"filter_subjects\":[\"orders.*\"],\"paused\":true}"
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
        "\",\"deliver_policy\":\"all\",\"replay_policy\":\"instant\"}")
  let deliverCase (spelling : String) : String × String :=
    ("{\"deliver_policy\":\"" ++ spelling ++ "\"}",
      "{\"ack_policy\":\"none\",\"deliver_policy\":\"" ++ spelling ++
        "\",\"replay_policy\":\"instant\"}")
  let replayCase (spelling : String) : String × String :=
    ("{\"replay_policy\":\"" ++ spelling ++ "\"}",
      "{\"ack_policy\":\"none\",\"deliver_policy\":\"all\",\"replay_policy\":\"" ++
        spelling ++ "\"}")
  let cases : List (String × String) :=
    [ackCase "none", ackCase "all", ackCase "explicit",
      deliverCase "all", deliverCase "last", deliverCase "new",
      deliverCase "by_start_sequence", deliverCase "by_start_time",
      replayCase "instant", replayCase "original"]
  let outcomes := cases.map fun (text, expectedText) =>
    match ConsumerConfig.ofJsonString? text with
    | .error _ => false
    | .ok config => Json.compress (Lean.toJson config) == expectedText
  check name (outcomes.all id) s!"cases {repr cases}, outcomes {repr outcomes}"

/-- The four optional numeric members encode the server's "no override":
absent and zero both decode as `none`, while a nonzero value — including the
`-1` unlimited `max_deliver` — is kept as sent.  The zero record encodes with
those keys omitted. -/
def zeroSentinels : IO Result :=
  let name :=
    "absent or zero optional limits decode as none while nonzero sentinels are kept"
  let zeroText :=
    "{\"name\":\"consumer-7\"," ++
    "\"ack_wait\":0,\"max_deliver\":0,\"max_ack_pending\":0,\"max_waiting\":0}"
  let sentinelText :=
    "{\"name\":\"consumer-7\"," ++
    "\"ack_wait\":30000000000,\"max_deliver\":-1," ++
    "\"max_ack_pending\":1000,\"max_waiting\":512}"
  match ConsumerConfig.ofJsonString? zeroText,
      ConsumerConfig.ofJsonString? sentinelText with
  | .ok zero, .ok sentinels =>
    let zeroEncoded := Json.compress (Lean.toJson zero)
    let zeroTextExact : String :=
      "{\"ack_policy\":\"none\",\"deliver_policy\":\"all\",\"name\":\"consumer-7\"," ++
      "\"replay_policy\":\"instant\"}"
    check name
      (zero.ack_wait == none &&
        zero.max_deliver == none &&
        zero.max_ack_pending == none &&
        zero.max_waiting == none &&
        zeroEncoded == zeroTextExact &&
        sentinels.ack_wait == some 30000000000 &&
        sentinels.max_deliver == some (-1) &&
        sentinels.max_ack_pending == some 1000 &&
        sentinels.max_waiting == some 512)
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
supported spelling is accepted by the same decoder in the same run.  The
refusal is read with `Option.isNone`, so a parser that coerced the `.none`
constructor into `some` could not pass as a refusal. -/
def unsupportedAckSpelling : IO Result :=
  let name :=
    "a consumer config naming an unsupported ack_policy is refused while the same config with a supported spelling is accepted"
  let refused := ConsumerConfig.ofJsonString? "{\"ack_policy\":\"flow_control\"}"
  let accepted := ConsumerConfig.ofJsonString? "{\"ack_policy\":\"explicit\"}"
  let decodedAck : Option AckPolicy :=
    accepted.toOption.map fun config => config.ack_policy
  check name
    (refused.toOption.isNone &&
      accepted.toOption.isSome &&
      decodedAck == some AckPolicy.explicit)
    s!"flow_control {repr refused}, explicit {repr accepted}"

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
  return [literal, canonical, defaults, policies, zero, pushPull, names,
    refused, ackSpelling]

end NatsTest.JetStream.ConsumerConfig
