/-
  A key-value bucket's stream settings.

  <https://docs.nats.io/nats-concepts/jetstream/key-value-store>

  A bucket is not a separate JetStream object: it is a stream named
  `KV_<bucket>` whose only subject filter is `$KV.<bucket>.>`, so every key is
  one subject and a put is an ordinary publish.  The stream keeps the bucket's
  requested history, maximum age and storage: `history` becomes
  `max_msgs_per_subject` (the revisions kept under each key's subject), the age
  becomes `max_age`, and the storage policy is passed through.  `discard` is
  `new` and `allow_rollup` is on, as the KV layer requires: a full per-subject
  limit refuses the incoming write, and a purge publishes a rollup marker.
  `allow_msg_ttl` is the bucket's `allowMsgTtl`, which opts the stream into
  per-message TTLs; the server default is `false`, and a write carrying
  `Nats-TTL` is refused on a stream that does not allow it.

  The record is local to this module rather than the shared `StreamConfig`:
  `StreamConfig` has no `allow_rollup` member, and this model does not carry the
  stream members a bucket does not decide (replicas, placement, byte limits).
  A caller therefore reads the literal settings this layer maps rather than a
  config whose absent members were filled from somewhere else.

  A bucket's name is mapped as the caller supplies it: the server applies its
  stream-name grammar to `KV_<bucket>` and its subject-token grammar to the
  bucket token in `$KV.<bucket>.>`.  This model maps the name and leaves that
  naming decision to the caller.

  A bucket's `BucketInfo` is the bounded paged `STREAM.INFO` read, and
  `BucketInfo.status` projects it into a `BucketStatus`: the stream's message
  count, byte count and last sequence, its configured history depth
  (`max_msgs_per_subject`, preserving the `-1` unlimited sentinel) and the
  per-subject counts.  The projection performs no exchange, and the underlying
  info remains a sequence of exchanges rather than an atomic snapshot.
-/
import Nats.JetStream.Api.Stream
import Nats.JetStream.Types
import Nats.JetStream.Kv.Key

namespace Nats
namespace JetStream
namespace Kv

/-- The settings a caller requests when it creates a KV bucket.

`history` is the number of revisions kept under each key's subject; a bucket
asks for at least one.  `maxAge` is a duration in nanoseconds, the wire unit,
  with `0` meaning the stream never expires a message.  `storage` chooses file or
  memory backing, and the stream default is `file`.  `allowMsgTtl` opts the
  stream into per-message TTLs when the bucket is created; an update rewrites
  only `max_msgs_per_subject`, `max_age` and `storage`, so the server's current
  `allow_msg_ttl` is preserved by an update. -/
structure BucketConfig where
  /-- The bucket's name; its stream is `KV_<name>`. -/
  name : String
  /-- The revisions kept under each key's subject; a bucket asks for at least
  one. -/
  history : Nat := 1
  /-- The maximum message age in nanoseconds; `0` is unlimited. -/
  maxAge : Nat := 0
  /-- Whether the stream is file- or memory-backed. -/
  storage : StoragePolicy := .file
  /-- Whether the stream accepts per-message TTLs (`allow_msg_ttl`), which a
  write requests with `Nats-TTL`.  The server default is `false`. -/
  allowMsgTtl : Bool := false
  deriving Repr, DecidableEq, BEq

/-- The stream members a bucket decides, named as the wire object names them.

Keeping the protocol spelling (`max_msgs_per_subject`, `max_age`,
`allow_rollup`, `allow_msg_ttl`) makes the mapping from a bucket to its stream
visible field by field, and keeps the record comparable with `StreamConfig`
where the two share a member. -/
structure BucketStreamConfig where
  /-- The stream name: `KV_<bucket>`. -/
  name : String
  /-- The subjects the stream stores: exactly the bucket's key subjects. -/
  subjects : Array String
  /-- When the stream deletes messages. -/
  retention : RetentionPolicy
  /-- Whether messages are file- or memory-backed. -/
  storage : StoragePolicy
  /-- The revisions kept per subject: the bucket's history. -/
  max_msgs_per_subject : Int
  /-- The maximum message age in nanoseconds; `0` is unlimited. -/
  max_age : Nat
  /-- Which message a full stream drops. -/
  discard : DiscardPolicy
  /-- Whether a purge may roll the stream up to the subject's latest message. -/
  allow_rollup : Bool
  /-- Whether a message may carry a per-message TTL (`Nats-TTL`). -/
  allow_msg_ttl : Bool
  deriving Repr, DecidableEq, BEq

/-- A bucket's stream description and the messages the stream holds per subject.

`stream` is the shared typed `STREAM.INFO` response from the first filtered
page: the stream's configuration and state at that exchange.  `subjects`
accumulates the `state.subjects` breakdown across the filtered pages: one entry
per stored subject — for a bucket, one per key's `$KV.<bucket>.<key>` subject —
carrying the number of messages the stream holds for it, in page order and
within each page in the order the parsed object exposes.  A stream with no
matching subjects has an empty array.

  The two members are not an atomic snapshot: `stream` describes the first page's
  exchange while `subjects` spans later exchanges, so a concurrent write, delete
  or retention eviction can change the counts between them. -/
structure BucketInfo where
  /-- The first filtered page's shared typed stream-info response. -/
  stream : Api.Stream.StreamInfoResponse
  /-- The messages held per subject across the filtered pages; empty when none. -/
  subjects : Array (String × Nat)
  deriving Repr, DecidableEq, BEq

/-- A bucket's status: the message totals, configured history depth, last stream
sequence and per-key message counts.

`history` is the server's `max_msgs_per_subject` as a signed `Int`, so the
server's `-1` unlimited sentinel is preserved rather than wrapped into `Nat`.
`subjects` is the per-subject message breakdown across the filtered
`STREAM.INFO` pages, in page order. -/
structure BucketStatus where
  /-- How many messages the stream holds. -/
  messages : Nat
  /-- How many bytes those messages occupy. -/
  bytes : Nat
  /-- The revisions kept per key's subject: `max_msgs_per_subject`, with `-1`
  meaning unlimited. -/
  history : Int
  /-- The stream sequence of the last stored message. -/
  lastSeq : Nat
  /-- The messages held per subject; empty when none. -/
  subjects : Array (String × Nat)
  deriving Repr, DecidableEq, BEq

namespace BucketInfo

/-- Project a bucket description into its status.

Each status field is read from the matching member of `info`: `messages`,
`bytes` and `lastSeq` from the stream's state, `history` from the stream's
configured `max_msgs_per_subject` (preserving its signed value, including the
`-1` unlimited sentinel), and `subjects` from the accumulated per-subject
counts.  This is a projection over the one `BucketInfo` value; it performs no
exchange, and the underlying info remains a bounded sequence of filtered,
offset-paged reads that is not an atomic snapshot. -/
def status (info : BucketInfo) : BucketStatus :=
  { messages := info.stream.state.messages
    bytes := info.stream.state.bytes
    history := info.stream.config.max_msgs_per_subject
    lastSeq := info.stream.state.last_seq
    subjects := info.subjects }

end BucketInfo

namespace BucketConfig

/-- The stream a bucket is stored in: `KV_<bucket>`. -/
def streamName (bucket : BucketConfig) : String := "KV_" ++ bucket.name

/-- The bucket's stream settings.

The stream's name is `KV_<bucket>` and its subject filter is `$KV.<bucket>.>`,
one subject per key.  `max_msgs_per_subject` is the bucket's `history`, so the
requested number of revisions is kept per key; `max_age` is the requested
maximum age; `storage` is the requested policy; `discard` is `new`;
`allow_rollup` is on for purge; and `allow_msg_ttl` is the bucket's
`allowMsgTtl`.  `retention` is `limits`, because a bucket keeps messages until
one of those limits removes them. -/
def streamConfig (bucket : BucketConfig) : BucketStreamConfig :=
  { name := bucket.streamName
    subjects := #[Key.subjectFilter bucket.name]
    retention := .limits
    storage := bucket.storage
    max_msgs_per_subject := Int.ofNat bucket.history
    max_age := bucket.maxAge
    discard := .new
    allow_rollup := true
    allow_msg_ttl := bucket.allowMsgTtl }

end BucketConfig

end Kv
end JetStream
end Nats
