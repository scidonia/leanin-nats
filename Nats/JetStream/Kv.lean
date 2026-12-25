/-
  The key-value mapping a JetStream bucket is built on, and the mutation a write
  or a deletion publishes.

  <https://docs.nats.io/nats-concepts/jetstream/key-value-store>
  <https://docs.nats.io/using-nats/developer/develop_jetstream/model_deep_dive>

  A bucket is a stream named `KV_<bucket>` over the subject filter
  `$KV.<bucket>.>`; every key is one subject under that filter, and the bucket's
  stream settings keep the requested history, age and storage (see
  `Nats.JetStream.Kv.Bucket`).  A key's grammar and its subject live in
  `Nats.JetStream.Kv.Key`.

  This module is the entry point for the KV model and the layer that names the
  publish each mutation makes.  A mutation is data, not a transport action: it
  names the subject to publish on and the header block the publish carries.

  * A create carries `Nats-Expected-Last-Subject-Sequence: 0`, the sequence of a
    subject with no message, so the server accepts the write only when the key
    does not exist yet.
  * An update carries the revision the caller last read in the same header, so
    a concurrent write makes the publish fail rather than be overwritten.
  * A delete carries `KV-Operation: DEL`, a tombstone.  The key keeps its place
    in the subject and its history, and a get distinguishes "deleted" from
    "never existed" by the tombstone.
  * A purge carries `KV-Operation: PURGE` and `Nats-Rollup: sub`, which removes
    the key's older revisions as well and keeps only the purge marker for the
    subject.
  * A bucket purge is a filtered stream purge (`$JS.API.STREAM.PURGE.KV_<bucket>`
    over `$KV.<bucket>.>`): it removes every stored message under the bucket,
    including delete tombstones and purge markers, while the stream, its
    configuration and its consumers remain.  It leaves no per-key marker, so
    a key reads as never written rather than deleted.
  * A write may carry `Nats-TTL: <duration>` to give that stored message a
    per-entry time-to-live, when the bucket's stream permits it
    (`allow_msg_ttl`).  The duration is a Go-style positive duration with a
    one-second minimum; this layer encodes it in seconds, as a whole-second
    count or a decimal fraction.  A delete and a purge carry no TTL.

  Those are the three tombstone policies: a delete keeps the key's `DEL`
  marker as its latest message and in history, a key purge rolls the subject
  up to its `PURGE` marker, and a bucket purge erases all of the bucket's
  messages and markers.  The bucket-purge request and response model live in
  `Nats.JetStream.Kv.Purge` and the operation is `Client.purgeBucket` in
  `Nats.JetStream.Kv.Client`.

  The expected-sequence header is the JetStream optimistic-concurrency header;
  the operation header, the rollup and `Nats-TTL` are the KV layer's.  The
  header block is built here and read back by the check suite through
  `Headers.HeaderBlock.encode` and `Headers.parseHeaders`.
-/
import Nats.Headers
import Nats.JetStream.Kv.Key
import Nats.JetStream.Kv.Bucket

namespace Nats
namespace JetStream
namespace Kv

open Nats.Wire

/-! ## Header names -/

/-- The header carrying the last sequence the caller expects for the subject.

Create publishes `0`; update publishes the revision the caller read. -/
def expectedLastSubjectSequenceHeader : String := "Nats-Expected-Last-Subject-Sequence"

/-- The header carrying a KV tombstone's operation. -/
def operationHeader : String := "KV-Operation"

/-- The header that asks a stream to roll a subject's messages up. -/
def rollupHeader : String := "Nats-Rollup"

/-- The rollup value that keeps only the subject's latest message. -/
def subjectRollup : String := "sub"

/-- The header carrying a per-entry time-to-live for one stored message. -/
def ttlHeader : String := "Nats-TTL"

/-- The smallest per-entry TTL the server accepts, in nanoseconds (one second). -/
def minTtlNs : Nat := 1000000000

/-! ## Per-entry TTL -/

/-- Encode a per-entry TTL as the server's Go-duration wire value.

The server accepts a Go duration of at least one second (`1000000000`
nanoseconds) and refuses anything shorter as an invalid per-message TTL
(`400`, `10165`).  This encoding uses only the seconds unit: a whole-second
value is `<seconds>s`; a fractional value is `<seconds>.<fraction>s`, where the
fraction is the nine-digit nanosecond part with trailing zeros trimmed
(`1000000000 → "1s"`, `1500000000 → "1.5s"`, `1000000001 → "1.000000001s"`,
`60000000000 → "60s"`).  No other unit is emitted. -/
def ttlWire? (ttlNs : Nat) : Except String String :=
  if ttlNs < minTtlNs then
    .error s!"a per-entry TTL is at least one second (1000000000 nanoseconds); \
      got {ttlNs} nanoseconds"
  else
    let seconds := ttlNs / 1000000000
    let remainder := ttlNs % 1000000000
    if remainder == 0 then
      .ok (toString seconds ++ "s")
    else
      let digits := (toString remainder).toList
      let padded := List.replicate (9 - digits.length) '0' ++ digits
      let trimmed := (padded.reverse.dropWhile (fun char => char == '0')).reverse
      .ok (toString seconds ++ "." ++ String.ofList trimmed ++ "s")

/-- The `Nats-TTL` header field for an optional TTL.

No TTL is `none`; a TTL is encoded with `ttlWire?` and paired with the
`Nats-TTL` name.  A refused TTL is the error `ttlWire?` reports. -/
def ttlField? (ttlNs : Option Nat) : Except String (Option (View × View)) :=
  match ttlNs with
  | none => .ok none
  | some ns =>
    match ttlWire? ns with
    | .error message => .error message
    | .ok value => .ok (some (viewOfString ttlHeader, viewOfString value))

/-- The header block a plain put carries for an optional TTL.

A put without a TTL stays headerless, exactly as a put always was.  A put with
a TTL carries exactly one field, `Nats-TTL` with the encoded duration.  A
refused TTL is the error `ttlWire?` reports. -/
def putHeaders? (ttlNs : Option Nat) : Except String (Option Headers.HeaderBlock) :=
  match ttlNs with
  | none => .ok none
  | some ns =>
    match ttlField? (some ns) with
    | .error message => .error message
    | .ok none => .ok none
    | .ok (some ttl) => .ok (some { fields := [ttl] })

/-! ## Mutations -/

/-- The tombstone operation the `KV-Operation` header names.

`DEL` leaves the key's history in place; `PURGE` also asks the stream to roll
the subject up to the purge marker, which removes the earlier revisions. -/
inductive Operation where
  /-- A deleted key: a tombstone that keeps the key's place. -/
  | delete
  /-- A purged key: a tombstone that also removes the key's older revisions. -/
  | purge
  deriving Repr, DecidableEq, BEq

/-- The header value for a tombstone operation. -/
def Operation.toWire : Operation → String
  | .delete => "DEL"
  | .purge => "PURGE"

/-- A mutation of one key in one bucket.

A `create` publishes expecting no existing message for the subject; an `update`
publishes expecting the revision the caller read.  A `delete` and a `purge`
publish tombstones and carry no expected sequence, because the caller is not
comparing against a revision.  The constructor records the caller's intent; the
header block that carries it is `Mutation.headers`, and `Mutation.headersWith?`
adds a per-entry TTL to a create or update. -/
inductive Mutation where
  /-- Create the key, refusing the write when the subject already has a message. -/
  | create (bucket key : String)
  /-- Update the key, expecting `revision` as the subject's last sequence. -/
  | update (bucket key : String) (revision : Nat)
  /-- Delete the key with a tombstone. -/
  | delete (bucket key : String)
  /-- Purge the key, removing its older revisions with a rollup. -/
  | purge (bucket key : String)
  deriving Repr, DecidableEq, BEq

namespace Mutation

/-- The bucket the mutation writes to. -/
def bucket : Mutation → String
  | .create bucket _ => bucket
  | .update bucket _ _ => bucket
  | .delete bucket _ => bucket
  | .purge bucket _ => bucket

/-- The key the mutation writes. -/
def key : Mutation → String
  | .create _ key => key
  | .update _ key _ => key
  | .delete _ key => key
  | .purge _ key => key

/-- The expected last subject sequence a create or update publishes with.

A create expects `0`, the sequence of an empty subject; an update expects the
revision the caller read.  A delete or purge publishes none: its tombstone has
no compare-and-swap precondition. -/
def expectedLastSubjectSequence? : Mutation → Option Nat
  | .create _ _ => some 0
  | .update _ _ revision => some revision
  | .delete _ _ => none
  | .purge _ _ => none

/-- The tombstone operation a delete or purge names, and none for a write. -/
def operation? : Mutation → Option Operation
  | .create _ _ => none
  | .update _ _ _ => none
  | .delete _ _ => some Operation.delete
  | .purge _ _ => some Operation.purge

/-- The subject the mutation publishes on: the key's `$KV.<bucket>.<key>`.

The key is checked with the KV grammar, so a mutation refuses a key that could
not address a stored key; every mutation of a key uses the same subject. -/
def subject? (mutation : Mutation) : Except String String :=
  Key.subject? mutation.bucket mutation.key

/-- One header field, with the exact bytes of its name and value. -/
private def field (name value : String) : View × View :=
  (viewOfString name, viewOfString value)

/-- The header block a mutation's publish carries.

A create carries only `Nats-Expected-Last-Subject-Sequence: 0`; an update only
that header with the caller's revision; a delete only `KV-Operation: DEL`; a
purge `KV-Operation: PURGE` and the purge-only `Nats-Rollup: sub`.  The block is
data, encoded by `Headers.HeaderBlock.encode` when the caller publishes. -/
def headers : Mutation → Headers.HeaderBlock
  | .create _ _ =>
    { fields := [field expectedLastSubjectSequenceHeader "0"] }
  | .update _ _ revision =>
    { fields := [field expectedLastSubjectSequenceHeader (toString revision)] }
  | .delete _ _ =>
    { fields := [field operationHeader (Operation.toWire Operation.delete)] }
  | .purge _ _ =>
    { fields := [field operationHeader (Operation.toWire Operation.purge),
                 field rollupHeader subjectRollup] }

/-- The header block a mutation's publish carries with an optional per-entry
TTL.

No TTL is exactly `Mutation.headers`.  A create or an update with a TTL keeps
its expected-sequence field first and appends `Nats-TTL` second, so the server
evaluates the compare-and-swap precondition and the TTL together.  A delete or
a purge with a TTL is refused: per-entry TTL is exposed only on stored values,
not on tombstone markers. -/
def headersWith? (mutation : Mutation) (ttlNs : Option Nat) :
    Except String Headers.HeaderBlock :=
  match ttlNs with
  | none => .ok mutation.headers
  | some ns =>
    match mutation with
    | .create _ _ | .update _ _ _ =>
      match ttlField? (some ns) with
      | .error message => .error message
      | .ok none => .ok mutation.headers
      | .ok (some ttl) => .ok { fields := mutation.headers.fields ++ [ttl] }
    | .delete _ _ | .purge _ _ =>
      .error "a per-entry TTL is not exposed on a delete or purge marker: \
        publish a value with the TTL instead"

end Mutation

end Kv
end JetStream
end Nats
