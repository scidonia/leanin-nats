/-
  The policy values a JetStream stream or consumer configuration carries.

  Each policy below is a closed set of wire spellings: a configuration carries
  the spelling, and the server refuses a value it does not know.  `toWire`
  writes the exact spelling and `ofWire` reads exactly the spellings
  `wireValues` lists, so a caller compares against the protocol's string rather
  than against a Lean constructor name.

  `ToJson` and `FromJson` are not derived here.  A derived JSON instance writes
  a nullary constructor as its name, which would spell `by_start_sequence` as
  `byStartSequence`, so each policy is rendered and parsed explicitly.  This
  module imports nothing: the policy values stay free of `Lean.Data.Json`, so
  the pure consumer model can import them without importing a JSON library.
  The configuration modules that own a policy's JSON surface wrap `toWire` and
  `ofWire` in the `ToJson` and `FromJson` instances for that policy.
-/
namespace Nats
namespace JetStream

/-! ## Stream policies -/

/-- How a stream deletes messages once it is full.

`limits` deletes the oldest message when a limit is reached, `interest`
deletes a message once every consumer bound to its subject has acknowledged
it, and `workqueue` deletes it once any one consumer has acknowledged it. -/
inductive RetentionPolicy where
  /-- Delete at a message or byte limit, oldest first. -/
  | limits
  /-- Delete once every interested consumer has acknowledged. -/
  | interest
  /-- Delete once any consumer has acknowledged. -/
  | workqueue
  deriving Repr, DecidableEq, BEq, Inhabited

/-- The retention spellings the server accepts, in protocol order. -/
def RetentionPolicy.wireValues : List String := ["limits", "interest", "workqueue"]

/-- The protocol spelling of a retention policy. -/
def RetentionPolicy.toWire : RetentionPolicy → String
  | .limits => "limits"
  | .interest => "interest"
  | .workqueue => "workqueue"

/-- Read a retention policy from its protocol spelling. -/
def RetentionPolicy.ofWire : String → Option RetentionPolicy
  | "limits" => some .limits
  | "interest" => some .interest
  | "workqueue" => some .workqueue
  | _ => none

/-- Where a stream keeps its messages.

`file` persists them; `memory` keeps them in memory and loses them when the
server stops. -/
inductive StoragePolicy where
  /-- Persist messages to disk. -/
  | file
  /-- Keep messages in memory only. -/
  | memory
  deriving Repr, DecidableEq, BEq, Inhabited

/-- The storage spellings the server accepts, in protocol order. -/
def StoragePolicy.wireValues : List String := ["file", "memory"]

/-- The protocol spelling of a storage policy. -/
def StoragePolicy.toWire : StoragePolicy → String
  | .file => "file"
  | .memory => "memory"

/-- Read a storage policy from its protocol spelling. -/
def StoragePolicy.ofWire : String → Option StoragePolicy
  | "file" => some .file
  | "memory" => some .memory
  | _ => none

/-- Which message a full stream drops.

`old` drops the oldest stored message to admit a new one; `new` refuses the
new message instead. -/
inductive DiscardPolicy where
  /-- Refuse the incoming message when the stream is full. -/
  | new
  /-- Delete the oldest stored message to admit the incoming one. -/
  | old
  deriving Repr, DecidableEq, BEq, Inhabited

/-- The discard spellings the server accepts, in protocol order. -/
def DiscardPolicy.wireValues : List String := ["old", "new"]

/-- The protocol spelling of a discard policy. -/
def DiscardPolicy.toWire : DiscardPolicy → String
  | .old => "old"
  | .new => "new"

/-- Read a discard policy from its protocol spelling. -/
def DiscardPolicy.ofWire : String → Option DiscardPolicy
  | "old" => some .old
  | "new" => some .new
  | _ => none

/-- How a stream compresses its stored messages.

`none` stores messages uncompressed and `s2` applies the server's S2
compression. -/
inductive CompressionPolicy where
  /-- Store messages uncompressed. -/
  | none
  /-- Store messages with the server's S2 compression. -/
  | s2
  deriving Repr, DecidableEq, BEq, Inhabited

/-- The compression spellings the server accepts, in protocol order. -/
def CompressionPolicy.wireValues : List String := ["none", "s2"]

/-- The protocol spelling of a compression policy. -/
def CompressionPolicy.toWire : CompressionPolicy → String
  | .none => "none"
  | .s2 => "s2"

/-- Read a compression policy from its protocol spelling. -/
def CompressionPolicy.ofWire : String → Option CompressionPolicy
  | "none" => some .none
  | "s2" => some .s2
  | _ => Option.none

/-! ## Consumer policies -/

/-- How a consumer acknowledges the messages it receives.

`none` acknowledges implicitly on delivery, `all` acknowledges the delivered
message and every consumer sequence below it, `explicit` acknowledges each
message on its own, and `flow_control` is the server's flow-control
acknowledgement policy, whose acknowledgements settle like `all`: the server's
`AckFlowControl` path shares the `AckAll` case (`server/consumer.go:362-365,
3914`).  `all` is consumer-sequence scoped, not subject scoped: the server's
`AckAll` acks every sequence below the one being acknowledged. -/
inductive AckPolicy where
  /-- No acknowledgement is required. -/
  | none
  /-- Acknowledge every consumer sequence below the acknowledged one too. -/
  | all
  /-- Acknowledge each message individually. -/
  | explicit
  /-- Flow-control acknowledgement: settles like `all`. -/
  | flowControl
  deriving Repr, DecidableEq, BEq, Inhabited

/-- The acknowledgement spellings this layer supports, in protocol order. -/
def AckPolicy.wireValues : List String := ["none", "all", "explicit", "flow_control"]

/-- The protocol spelling of an acknowledgement policy. -/
def AckPolicy.toWire : AckPolicy → String
  | .none => "none"
  | .all => "all"
  | .explicit => "explicit"
  | .flowControl => "flow_control"

/-- Read an acknowledgement policy from its protocol spelling.  The fallback is
`Option.none`, so the `.none` constructor cannot capture an unknown spelling. -/
def AckPolicy.ofWire : String → Option AckPolicy
  | "none" => some .none
  | "all" => some .all
  | "explicit" => some .explicit
  | "flow_control" => some .flowControl
  | _ => Option.none

/-- Where a new consumer starts in the stream.

`all` starts at the first stored message, `last` at the last stored message,
`new` at the next message to arrive, `by_start_sequence` at a given stream
sequence, `by_start_time` at the first message at or after a given timestamp,
and `last_per_subject` at the last message of every subject.  The server's
compatibility `undefined` spelling for `all` is not modeled and is refused. -/
inductive DeliverPolicy where
  /-- Deliver every stored message. -/
  | all
  /-- Deliver the last stored message (the last sequence received). -/
  | last
  /-- Deliver only messages that arrive after the consumer is created. -/
  | new
  /-- Deliver from a stream sequence given by `opt_start_seq`. -/
  | byStartSequence
  /-- Deliver from a timestamp given by `opt_start_time`. -/
  | byStartTime
  /-- Deliver the last stored message of every subject. -/
  | lastPerSubject
  deriving Repr, DecidableEq, BEq, Inhabited

/-- The delivery spellings this layer supports, in protocol order; the server's
compatibility `undefined` spelling is not modeled. -/
def DeliverPolicy.wireValues : List String :=
  ["all", "last", "new", "by_start_sequence", "by_start_time", "last_per_subject"]

/-- The protocol spelling of a delivery policy. -/
def DeliverPolicy.toWire : DeliverPolicy → String
  | .all => "all"
  | .last => "last"
  | .new => "new"
  | .byStartSequence => "by_start_sequence"
  | .byStartTime => "by_start_time"
  | .lastPerSubject => "last_per_subject"

/-- Read a delivery policy from its protocol spelling. -/
def DeliverPolicy.ofWire : String → Option DeliverPolicy
  | "all" => some .all
  | "last" => some .last
  | "new" => some .new
  | "by_start_sequence" => some .byStartSequence
  | "by_start_time" => some .byStartTime
  | "last_per_subject" => some .lastPerSubject
  | _ => none

/-- How a consumer spaces out a replay.

`instant` delivers stored messages as fast as the consumer accepts them;
`original` preserves the intervals they were originally published with. -/
inductive ReplayPolicy where
  /-- Deliver as fast as the consumer accepts. -/
  | instant
  /-- Preserve the original publish intervals. -/
  | original
  deriving Repr, DecidableEq, BEq, Inhabited

/-- The replay spellings the server accepts, in protocol order. -/
def ReplayPolicy.wireValues : List String := ["instant", "original"]

/-- The protocol spelling of a replay policy. -/
def ReplayPolicy.toWire : ReplayPolicy → String
  | .instant => "instant"
  | .original => "original"

/-- Read a replay policy from its protocol spelling. -/
def ReplayPolicy.ofWire : String → Option ReplayPolicy
  | "instant" => some .instant
  | "original" => some .original
  | _ => none

/-- How a consumer chooses which priority group receives deliveries.

`none` disables priority groups, `overflow` spills deliveries to the next
group when the preferred one is unavailable, `pinned_client` pins deliveries
to one client until its pin expires, and `prioritized` prefers the first
available group. -/
inductive PriorityPolicy where
  /-- Priority groups are disabled. -/
  | none
  /-- Spill deliveries to the next priority group when the preferred one is unavailable. -/
  | overflow
  /-- Pin deliveries to one client until its pin expires. -/
  | pinnedClient
  /-- Prefer the first available priority group. -/
  | prioritized
  deriving Repr, DecidableEq, BEq, Inhabited

/-- The priority-policy spellings the server accepts, in protocol order. -/
def PriorityPolicy.wireValues : List String :=
  ["none", "overflow", "pinned_client", "prioritized"]

/-- The protocol spelling of a priority policy. -/
def PriorityPolicy.toWire : PriorityPolicy → String
  | .none => "none"
  | .overflow => "overflow"
  | .pinnedClient => "pinned_client"
  | .prioritized => "prioritized"

/-- Read a priority policy from its protocol spelling. -/
def PriorityPolicy.ofWire : String → Option PriorityPolicy
  | "none" => some .none
  | "overflow" => some .overflow
  | "pinned_client" => some .pinnedClient
  | "prioritized" => some .prioritized
  | _ => Option.none

end JetStream
end Nats
