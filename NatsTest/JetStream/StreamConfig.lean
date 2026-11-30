/-
  Checks for `Nats.JetStream.StreamConfig`: the object
  `$JS.API.STREAM.CREATE.{stream}` carries and `STREAM.INFO` returns.

  The decodes are driven by literal server-shaped JSON whose members all carry
  distinct values, so a decoder that bound a value to the wrong key could not
  pass; `-1` sentinels and the `num_replicas` spelling are checked as their own
  members.  The encode check asserts the canonical compressed text, which pins
  every key's spelling and the fact that every modeled member is written, and
  then decodes that text back to the same record.  Every refusal is paired with
  the same decoder accepting valid input in the same run.
-/
import Nats.JetStream.Config.Stream
import NatsTest.Harness

namespace NatsTest.JetStream.StreamConfig

open NatsTest
open Lean
open Nats.JetStream

/-- A stream config object as a server sends it: every modeled member, plus
`description`, `placement` and `compression`, which this module does not
model and must ignore. -/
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
  "\"description\":\"ignored\"," ++
  "\"placement\":{\"cluster\":\"c1\"}," ++
  "\"compression\":\"s2\"}"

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
    duplicate_window := 30000000000 }

/-- The canonical compressed form of `expected`. -/
private def expectedText : String :=
  "{\"discard\":\"new\"," ++
  "\"duplicate_window\":30000000000," ++
  "\"max_age\":60000000000," ++
  "\"max_bytes\":4096," ++
  "\"max_consumers\":7," ++
  "\"max_msg_size\":1024," ++
  "\"max_msgs\":1000," ++
  "\"max_msgs_per_subject\":25," ++
  "\"name\":\"orders\"," ++
  "\"no_ack\":true," ++
  "\"num_replicas\":3," ++
  "\"retention\":\"workqueue\"," ++
  "\"storage\":\"memory\"," ++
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
    duplicate_window := 120000000000 }

/-- Decode `serverShaped` and compare it with `expected`: each member of the
literal is bound to its own field, including the `-1` spellings elsewhere and
the `num_replicas` key. -/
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

/-- Acknowledgement spellings. -/
def ackWire : IO Result :=
  wireRoundTrip "AckPolicy writes none, all and explicit and reads them back"
    [(.none, "none"), (.all, "all"), (.explicit, "explicit")]
    AckPolicy.toWire AckPolicy.ofWire

/-- Delivery spellings, including the two the protocol spells with underscores. -/
def deliverWire : IO Result :=
  wireRoundTrip
    "DeliverPolicy writes all, last, new, by_start_sequence and by_start_time"
    [(.all, "all"), (.last, "last"), (.new, "new"),
      (.byStartSequence, "by_start_sequence"), (.byStartTime, "by_start_time")]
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
  let storageParsed : Except String StoragePolicy := Lean.fromJson? (Json.str "memory")
  let discardParsed : Except String DiscardPolicy := Lean.fromJson? (Json.str "new")
  check name
    (retentionRendered &&
      storageParsed.toOption == some .memory &&
      discardParsed.toOption == some .new &&
      (Lean.fromJson? (Json.str "workqueue") : Except String RetentionPolicy).toOption ==
        some .workqueue)
    s!"retention rendered {retentionRendered}, storage {repr storageParsed}, \
      discard {repr discardParsed}"

/-- Each policy parser accepts only this layer's spellings: one unsupported
spelling is refused and a supported spelling is accepted by the same parser in
the same run.  `flow_control` and `last_per_subject` are server values this
layer excludes; `unlimited`, `disk`, `newest` and `timed` are near-misses for
the stream and replay spellings.  The results are read with `Option.isNone` and
`Option.isSome`, so a policy parser that coerced a same-named constructor into
`some` could not pass as a refusal. -/
def policyRefusals : IO Result :=
  let name :=
    "each policy parser refuses an unsupported spelling while accepting a supported one"
  let rejected :=
    (RetentionPolicy.ofWire "unlimited").isNone &&
    (StoragePolicy.ofWire "disk").isNone &&
    (DiscardPolicy.ofWire "newest").isNone &&
    (AckPolicy.ofWire "flow_control").isNone &&
    (DeliverPolicy.ofWire "last_per_subject").isNone &&
    (ReplayPolicy.ofWire "timed").isNone
  let accepted :=
    (RetentionPolicy.ofWire "workqueue").isSome &&
    (StoragePolicy.ofWire "memory").isSome &&
    (DiscardPolicy.ofWire "new").isSome &&
    (AckPolicy.ofWire "explicit").isSome &&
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

/-- Every stream config check. -/
def run : IO (List Result) := do
  let literal ← literalDecode
  let omitted ← omittedDefaults
  let zero ← zeroSentinels
  let shortAge ← shortAgeDefault
  let canonical ← canonicalEncode
  let retention ← retentionWire
  let storage ← storageWire
  let discard ← discardWire
  let ack ← ackWire
  let deliver ← deliverWire
  let replay ← replayWire
  let policy ← policyJson
  let policyRefused ← policyRefusals
  let refused ← refusals
  return [literal, omitted, zero, shortAge, canonical, retention, storage,
    discard, ack, deliver, replay, policy, policyRefused, refused]

end NatsTest.JetStream.StreamConfig
