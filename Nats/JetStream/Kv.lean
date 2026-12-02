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

  The expected-sequence header is the JetStream optimistic-concurrency header;
  the operation header and the rollup are the KV layer's.  The header block is
  built here and read back by the check suite through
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
header block that carries it is `Mutation.headers`. -/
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

end Mutation

end Kv
end JetStream
end Nats
