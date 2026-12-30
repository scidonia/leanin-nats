/-
  A consumer's configuration: the `config` object inside the
  `$JS.API.CONSUMER.CREATE.{stream}.{consumer}` request and inside a
  `CONSUMER.INFO` response.

  The record holds the settings this module models and nothing else; the
  server's own `ConsumerConfig` (`nats-server` `server/consumer.go`) adds
  members between releases, so a member this record does not name is skipped
  whole.  A modeled member with the wrong type, and a JSON text that is not a
  well-formed object, are errors: a wrong-typed member decoded as a default
  would hide what the server actually sent.

  The `Option` members are overrides.  `none` means "no override", so it
  encodes by omitting the key, and an omitted or zero `max_deliver`,
  `ack_wait`, `max_ack_pending`, `max_waiting`, `max_batch`,
  `idle_heartbeat` or `priority_timeout` decodes as `none`, leaving the
  server's contextual default in place (unlimited deliveries, a 30-second ack
  wait for `all`/`explicit`, the stream limit or 1000 for an acknowledged
  consumer subject to the server's own caps, 512 waiting pulls for a pull
  consumer, and the server's batch, heartbeat and pinned-client timeout
  defaults).  A nonzero value, including the `-1` unlimited sentinel of
  `max_deliver`, is kept as sent, so a decoded record never carries a zero
  override.  A present `null` is a wrong-typed member and is refused; only an
  absent key decodes as `none`.  `pause_until` is the one optional string
  override: an RFC 3339 timestamp kept as sent, or `none` when the consumer is
  not paused.

  The three array members default to empty and are omitted when empty:
  `backoff` is a schedule of nonnegative nanosecond delays, `filter_subjects`
  is a list of subject filters, and `priority_groups` is a list of priority
  group names; a present `null`, a wrong-typed array or a wrong-typed element
  is refused.  `flow_control` is the boolean flow-control flag: an absent key
  decodes as `false` and it is written always, like the policy members.
  `idle_heartbeat` is the nanosecond heartbeat interval the server requires
  alongside `flow_control: true`, with the same absent and zero as `none`
  rule as the other durations.

  The four policy members are not optional in the record: an omitted
  `ack_policy` decodes as `"none"`, `deliver_policy` as `"all"`,
  `replay_policy` as `"instant"`, and `priority_policy` as `"none"`, which
  are the server's own defaults.  Each policy value is one of the spellings
  this layer supports: `flow_control` is an acknowledgement policy whose
  acknowledgements settle like `all`, `last_per_subject` is a delivery
  policy, and `priority_policy` is one of `none`, `overflow`, `pinned_client`
  or `prioritized`.  The server's `undefined` compatibility spelling for
  `"all"` remains outside this model.  A spelling outside the supported set is
  not a value of the policy, and the `FromJson` instances this module defines
  reject it.  `priority_policy: pinned_client` with no `priority_timeout` is
  normalized by the server to its two-minute pinned TTL, which a subsequent
  info response reports as `priority_timeout`; the decoder keeps whatever
  value the server sent.

  The server validates priority groups and policy contextually — a non-`none`
  policy needs at least one group and refuses a `deliver_subject`, `none`
  refuses groups and a positive timeout, and group names have a restricted
  spelling.  Those rules are the broker's and are not repeated here, so a
  configuration this module decodes and encodes faithfully reaches the server
  and surfaces its refusal as an API error.

  Two policy values read differently than their names suggest.  `all` and
  `flow_control` acknowledgement are scoped to the consumer's sequence, not to
  a subject: an acknowledgement settles the delivered message and every
  earlier message for that consumer.  `last` delivery starts at the last
  message of the stream, not at the last message of each subject;
  `last_per_subject` starts at the last message of every subject.

  A queue group's cumulative acknowledgement crosses its members: the server
  settles every pending delivery at or below the acknowledgement's consumer
  sequence across all members of the group, so one member's acknowledgement can
  settle a delivery another member holds.  The server also refuses a push
  consumer whose `ack_policy` is `none` and whose `max_ack_pending` is
  positive; `none` acknowledges on delivery and keeps no pending entry to
  bound.

  A consumer has two names and they are the same name when both are present:
  `name` is the ephemeral name and `durable_name` the durable one, and the
  server requires them to match.  A configuration whose two names disagree is
  refused rather than silently preferring one.
-/
import Lean.Data.Json
import Nats.JetStream.Types

namespace Nats
namespace JetStream

open Lean

/-- A consumer's settings.

Field order follows the wire object; the JSON keys are the field names. -/
structure ConsumerConfig where
  /-- The ephemeral consumer's name, when it has one. -/
  name : Option String
  /-- The durable consumer's name, when it has one. -/
  durable_name : Option String
  /-- How the consumer acknowledges deliveries.  `all` and `flow_control`
  settle the delivered message and every earlier message for that consumer —
  consumer-sequence scoped, not per subject. -/
  ack_policy : AckPolicy
  /-- Where the consumer starts in the stream.  `last` starts at the last
  message of the stream, not at the last message of each subject;
  `last_per_subject` starts at the last message of every subject. -/
  deliver_policy : DeliverPolicy
  /-- The start sequence for `by_start_sequence`. -/
  opt_start_seq : Option Nat
  /-- The RFC 3339 timestamp for `by_start_time`. -/
  opt_start_time : Option String
  /-- How long a delivery may stay unacknowledged, in nanoseconds. -/
  ack_wait : Option Nat
  /-- The delivery limit; `-1` is unlimited. -/
  max_deliver : Option Int
  /-- How the consumer spaces out a replay. -/
  replay_policy : ReplayPolicy
  /-- The exact subject filter, when the consumer is filtered. -/
  filter_subject : Option String
  /-- The delivery subject: a push consumer carries a nonempty one and a pull
  consumer omits it.  The spelling is kept as given. -/
  deliver_subject : Option String
  /-- The push queue group. -/
  deliver_group : Option String
  /-- The maximum outstanding acknowledgement count. -/
  max_ack_pending : Option Int
  /-- The maximum waiting pull-request count; meaningful only for a pull
  consumer, one without `deliver_subject`. -/
  max_waiting : Option Int
  /-- A redelivery backoff schedule in nanoseconds; empty omits the key. -/
  backoff : Array Nat := #[]
  /-- The subject filters this consumer draws from; empty omits the key. -/
  filter_subjects : Array String := #[]
  /-- The maximum number of messages a pull request may return; `none`
  omits the key. -/
  max_batch : Option Nat := none
  /-- Whether the server sends flow-control messages to a push consumer;
  written always. -/
  flow_control : Bool := false
  /-- The idle heartbeat interval in nanoseconds; `none` omits the key. -/
  idle_heartbeat : Option Nat := none
  /-- The RFC 3339 timestamp through which the consumer is paused; `none`
  omits the key. -/
  pause_until : Option String := none
  /-- The priority group names; empty omits the key. -/
  priority_groups : Array String := #[]
  /-- How the consumer chooses a priority group; written always. -/
  priority_policy : PriorityPolicy := .none
  /-- How long a pinned client stays pinned, in nanoseconds; `none` omits the
  key. -/
  priority_timeout : Option Nat := none
  deriving Repr, DecidableEq, BEq

/-! ## Policy JSON

Each consumer policy is a JSON string carrying its protocol spelling.  The
`ToJson` and `FromJson` pair is written here so that the policy value module
stays free of `Lean.Data.Json`.
-/

/-- Read a policy from a JSON string of one of its protocol spellings. -/
private def policyFromJson (label : String) (accepted : List String)
    (ofWire : String → Option α) (json : Json) : Except String α := do
  let spelling ←
    match json.getStr? with
    | .ok spelling => pure spelling
    | .error _ => throw s!"{label} must be a JSON string, got {json.compress}"
  match ofWire spelling with
  | some policy => pure policy
  | none =>
    throw s!"not a known {label}: {reprStr spelling}; expected one of \
      {String.intercalate ", " accepted}"

/-- Write a policy as a JSON string of its protocol spelling. -/
private def policyToJson (toWire : α → String) (policy : α) : Json :=
  Json.str (toWire policy)

instance : ToJson AckPolicy :=
  ⟨policyToJson AckPolicy.toWire⟩

instance : FromJson AckPolicy :=
  ⟨policyFromJson "acknowledgement policy" AckPolicy.wireValues
    AckPolicy.ofWire⟩

instance : ToJson DeliverPolicy :=
  ⟨policyToJson DeliverPolicy.toWire⟩

instance : FromJson DeliverPolicy :=
  ⟨policyFromJson "delivery policy" DeliverPolicy.wireValues
    DeliverPolicy.ofWire⟩

instance : ToJson ReplayPolicy :=
  ⟨policyToJson ReplayPolicy.toWire⟩

instance : FromJson ReplayPolicy :=
  ⟨policyFromJson "replay policy" ReplayPolicy.wireValues
    ReplayPolicy.ofWire⟩

instance : ToJson PriorityPolicy :=
  ⟨policyToJson PriorityPolicy.toWire⟩

instance : FromJson PriorityPolicy :=
  ⟨policyFromJson "priority policy" PriorityPolicy.wireValues
    PriorityPolicy.ofWire⟩

/-! ## Decoding and encoding -/

namespace ConsumerConfig

/-- A string member; the error names the key and prints the value it saw. -/
private def asString (key : String) (value : Json) : Except String String :=
  match value.getStr? with
  | .ok string => pure string
  | .error _ => throw s!"consumer config member {key} must be a string, got {value.compress}"

/-- A nonnegative integer member: a negative value is refused rather than
wrapped to `Nat`. -/
private def asNat (key : String) (value : Json) : Except String Nat :=
  match value.getNat? with
  | .ok natural => pure natural
  | .error _ =>
    throw s!"consumer config member {key} must be a nonnegative integer, got {value.compress}"

/-- A signed integer member. -/
private def asInt (key : String) (value : Json) : Except String Int :=
  match value.getInt? with
  | .ok integer => pure integer
  | .error _ => throw s!"consumer config member {key} must be an integer, got {value.compress}"

/-- An array-of-strings member. -/
private def asStrings (key : String) (value : Json) : Except String (Array String) :=
  match value.getArr? with
  | .ok elements => elements.mapM (asString key)
  | .error _ =>
    throw s!"consumer config member {key} must be an array, got {value.compress}"

/-- An array-of-nats member: every element is a nonnegative integer. -/
private def asNats (key : String) (value : Json) : Except String (Array Nat) :=
  match value.getArr? with
  | .ok elements => elements.mapM (asNat key)
  | .error _ =>
    throw s!"consumer config member {key} must be an array, got {value.compress}"

/-- A boolean member. -/
private def asBool (key : String) (value : Json) : Except String Bool :=
  match value.getBool? with
  | .ok boolean => pure boolean
  | .error _ =>
    throw s!"consumer config member {key} must be a boolean, got {value.compress}"

/-- An array-of-strings member; absent is empty. -/
private def stringsMember (json : Json) (key : String) :
    Except String (Array String) :=
  match json.getObjVal? key with
  | .error _ => pure #[]
  | .ok value => asStrings key value

/-- An array-of-nats member; absent is empty. -/
private def natsMember (json : Json) (key : String) : Except String (Array Nat) :=
  match json.getObjVal? key with
  | .error _ => pure #[]
  | .ok value => asNats key value

/-- A boolean member; absent decodes as `absent`. -/
private def boolMember (json : Json) (key : String) (absent : Bool) :
    Except String Bool :=
  match json.getObjVal? key with
  | .error _ => pure absent
  | .ok value => asBool key value

/-- A member decoded by its type's `FromJson` instance, with the key named in a
failure. -/
private def as [FromJson α] (key : String) (value : Json) : Except String α :=
  match fromJson? value with
  | .ok decoded => pure decoded
  | .error message => throw s!"consumer config member {key}: {message}"

/-- An optional string member; absent is `none`. -/
private def optionalString (json : Json) (key : String) :
    Except String (Option String) :=
  match json.getObjVal? key with
  | .ok value => return some (← asString key value)
  | .error _ => pure none

/-- An optional nonnegative member; absent is `none`, zero is kept. -/
private def optionalNat (json : Json) (key : String) : Except String (Option Nat) :=
  match json.getObjVal? key with
  | .ok value => return some (← asNat key value)
  | .error _ => pure none

/-- An optional nonnegative member whose zero is the server's "no override". -/
private def zeroAsNoneNat (json : Json) (key : String) :
    Except String (Option Nat) :=
  match json.getObjVal? key with
  | .ok value => do
    let number ← asNat key value
    pure (if number == 0 then none else some number)
  | .error _ => pure none

/-- An optional signed member whose zero is the server's "no override". -/
private def zeroAsNoneInt (json : Json) (key : String) :
    Except String (Option Int) :=
  match json.getObjVal? key with
  | .ok value => do
    let number ← asInt key value
    pure (if number == 0 then none else some number)
  | .error _ => pure none

/-- A policy member; absent decodes as `absent`. -/
private def policyMember (json : Json) (key : String) (absent : α) [FromJson α] :
    Except String α :=
  match json.getObjVal? key with
  | .ok value => as key value
  | .error _ => pure absent

/-- A consumer's two name fields must agree when both are present. -/
private def checkNames (name durableName : Option String) : Except String Unit :=
  match name, durableName with
  | some name, some durableName =>
    if name == durableName then pure ()
    else
      throw s!"consumer config name {reprStr name} does not match durable_name \
        {reprStr durableName}"
  | _, _ => pure ()

/-- Decode a configuration from a JSON value.

No member is required.  The four policy members take the server's defaults
when absent, every `Option` member decodes as its value or as `none` (with the
numeric limits, `idle_heartbeat` and `priority_timeout` treating absent and
zero alike), the three array members default to empty, `flow_control` defaults
to `false`, and the two name members must match when both are present.  A
member this module does not model is ignored. -/
def ofJson? (json : Json) : Except String ConsumerConfig := do
  match json.getObj? with
  | .ok _ => pure ()
  | .error _ => throw s!"consumer config must be a JSON object; got {json.compress}"
  let name ← optionalString json "name"
  let durableName ← optionalString json "durable_name"
  checkNames name durableName
  let ackPolicy : AckPolicy ← policyMember json "ack_policy" .none
  let deliverPolicy : DeliverPolicy ← policyMember json "deliver_policy" .all
  let optStartSeq ← optionalNat json "opt_start_seq"
  let optStartTime ← optionalString json "opt_start_time"
  let ackWait ← zeroAsNoneNat json "ack_wait"
  let maxDeliver ← zeroAsNoneInt json "max_deliver"
  let replayPolicy : ReplayPolicy ← policyMember json "replay_policy" .instant
  let filterSubject ← optionalString json "filter_subject"
  let deliverSubject ← optionalString json "deliver_subject"
  let deliverGroup ← optionalString json "deliver_group"
  let maxAckPending ← zeroAsNoneInt json "max_ack_pending"
  let maxWaiting ← zeroAsNoneInt json "max_waiting"
  let backoff ← natsMember json "backoff"
  let filterSubjects ← stringsMember json "filter_subjects"
  let maxBatch ← zeroAsNoneNat json "max_batch"
  let flowControl ← boolMember json "flow_control" false
  let idleHeartbeat ← zeroAsNoneNat json "idle_heartbeat"
  let pauseUntil ← optionalString json "pause_until"
  let priorityGroups ← stringsMember json "priority_groups"
  let priorityPolicy : PriorityPolicy ← policyMember json "priority_policy" .none
  let priorityTimeout ← zeroAsNoneNat json "priority_timeout"
  return {
    name := name
    durable_name := durableName
    ack_policy := ackPolicy
    deliver_policy := deliverPolicy
    opt_start_seq := optStartSeq
    opt_start_time := optStartTime
    ack_wait := ackWait
    max_deliver := maxDeliver
    replay_policy := replayPolicy
    filter_subject := filterSubject
    deliver_subject := deliverSubject
    deliver_group := deliverGroup
    max_ack_pending := maxAckPending
    max_waiting := maxWaiting
    backoff := backoff
    filter_subjects := filterSubjects
    max_batch := maxBatch
    flow_control := flowControl
    idle_heartbeat := idleHeartbeat
    pause_until := pauseUntil
    priority_groups := priorityGroups
    priority_policy := priorityPolicy
    priority_timeout := priorityTimeout
  }

/-- Decode a configuration from a JSON document. -/
def ofJsonString? (text : String) : Except String ConsumerConfig :=
  Json.parse text >>= ofJson?

/-- One object member, absent when the value is `none`. -/
private def field (key : String) (value : Option Json) : List (String × Json) :=
  match value with
  | none => []
  | some json => [(key, json)]

/-- Encode a configuration as a JSON object.  A `none` member is omitted, which
is the wire form of "no override", and the three array members are omitted when
empty.  `flow_control` and `priority_policy` are always written. -/
def toJson (config : ConsumerConfig) : Json :=
  Json.mkObj <|
    field "name" (config.name.map Lean.toJson) ++
    field "durable_name" (config.durable_name.map Lean.toJson) ++
    [("ack_policy", Lean.toJson config.ack_policy)] ++
    [("deliver_policy", Lean.toJson config.deliver_policy)] ++
    field "opt_start_seq" (config.opt_start_seq.map Lean.toJson) ++
    field "opt_start_time" (config.opt_start_time.map Lean.toJson) ++
    field "ack_wait" (config.ack_wait.map Lean.toJson) ++
    field "max_deliver" (config.max_deliver.map Lean.toJson) ++
    [("replay_policy", Lean.toJson config.replay_policy)] ++
    field "filter_subject" (config.filter_subject.map Lean.toJson) ++
    field "deliver_subject" (config.deliver_subject.map Lean.toJson) ++
    field "deliver_group" (config.deliver_group.map Lean.toJson) ++
    field "max_ack_pending" (config.max_ack_pending.map Lean.toJson) ++
    field "max_waiting" (config.max_waiting.map Lean.toJson) ++
    (if config.backoff.isEmpty then [] else [("backoff", Lean.toJson config.backoff)]) ++
    (if config.filter_subjects.isEmpty then [] else
      [("filter_subjects", Lean.toJson config.filter_subjects)]) ++
    field "max_batch" (config.max_batch.map Lean.toJson) ++
    [("flow_control", Lean.toJson config.flow_control)] ++
    field "idle_heartbeat" (config.idle_heartbeat.map Lean.toJson) ++
    field "pause_until" (config.pause_until.map Lean.toJson) ++
    (if config.priority_groups.isEmpty then [] else
      [("priority_groups", Lean.toJson config.priority_groups)]) ++
    [("priority_policy", Lean.toJson config.priority_policy)] ++
    field "priority_timeout" (config.priority_timeout.map Lean.toJson)

instance : ToJson ConsumerConfig := ⟨toJson⟩

instance : FromJson ConsumerConfig := ⟨ofJson?⟩

end ConsumerConfig

end JetStream
end Nats
