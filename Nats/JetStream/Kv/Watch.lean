/-
  The pure model of a key-value watch: what a caller watches, the operation an
  entry reports, one delivered entry, and the pull consumer a watch runs over.

  <https://docs.nats.io/nats-concepts/jetstream/key-value-store>
  <https://docs.nats.io/nats-concepts/jetstream/consumers>

  A watch reads a stream through a pull consumer.  Its target is one key, whose
  filter is the key's `$KV.<bucket>.<key>` subject, a key pattern, whose filter
  is `$KV.<bucket>.<pattern>` with the server's subject wildcards (`*` for one
  key token and a final `>` for that token and deeper tokens), or the whole
  bucket, whose filter is `$KV.<bucket>.>`.  A pull delivery carries no stream sequence
  of its own: the sequence is the stream-sequence field of the message's
  `$JS.ACK` reply subject, and the operation is the message's stored
  `KV-Operation` header — absent for a put, `DEL` for a delete and `PURGE` for a
  purge.  `Entry` carries those two read structurally, beside the delivered
  subject, payload bytes and parsed header block.  It is deliberately not a
  `Get.StoredMessage`: a pull delivery carries no stored `time`, and this model
  does not invent one.

  `Handle` is the consumer a watch owns: the stream, the consumer's name, the
  target and the stream sequence the consumer starts at.  The module also holds
  the pure key reduction and key-state fold a bucket enumeration shares: an
  entry's delivered subject is reduced to its key against a bucket, and a
  delivery-order fold records each key's latest `(revision, kind)` so live key
  names and live revisions are projections of that state.  The module is pure —
  it holds no IO and imports no client and no transport — so a client
  classifies a delivery into these values and a caller reads them without a
  socket.
-/
import Std.Data.HashMap
import Nats.Headers
import Nats.JetStream.Kv

namespace Nats
namespace JetStream
namespace Kv
namespace Watch

open Nats.Wire

/-! ## What a watch reads -/

/-- What a watch reads: one key, a key pattern, or the whole bucket. -/
inductive Target where
  /-- One key, watched at its `$KV.<bucket>.<key>` subject. -/
  | key (keyName : String)
  /-- A key pattern, watched at its `$KV.<bucket>.<pattern>` filter: `*`
  matches one key token and a final `>` matches that token and any deeper
  tokens. -/
  | pattern (pattern : String)
  /-- The whole bucket, watched at its `$KV.<bucket>.>` filter. -/
  | bucket
  deriving Repr, DecidableEq, BEq

namespace Target

/-- The subject filter a target watches in `bucket`.

A key target is checked with the KV key grammar, so a filter that could not
address a stored key is refused rather than watched.  A pattern target is
checked with the KV filter grammar, so `$KV.<bucket>.<pattern>` carries `*`
and a final `>` where the server's subject wildcards allow them.  A bucket
target is the bucket's own `$KV.<bucket>.>` filter. -/
def filter? (bucket : String) : Target → Except String String
  | .key keyName => Key.subject? bucket keyName
  | .pattern keyPattern => Key.filter? bucket keyPattern
  | .bucket => pure (Key.subjectFilter bucket)

end Target

/-! ## The operation an entry reports -/

/-- The operation a delivered entry reports. -/
inductive Kind where
  /-- A stored value: the message carries no `KV-Operation` header. -/
  | put
  /-- A deletion tombstone: `KV-Operation: DEL`. -/
  | delete
  /-- A purge marker: `KV-Operation: PURGE`. -/
  | purge
  deriving Repr, DecidableEq, BEq

namespace Kind

/-- Classify a delivery's parsed stored header block.

An absent `KV-Operation` field is a put, the exact value `DEL` a delete and the
exact value `PURGE` a purge.  Any other value, or more than one `KV-Operation`
field, is refused: the operation is read from the stored header rather than
guessed from the subject or the payload. -/
def ofHeaders? : Option Headers.HeaderBlock → Except String Kind
  | none => pure .put
  | some block =>
    match block.fields.filter (fun field => viewEqString field.1 operationHeader) with
    | [] => pure .put
    | [(_, value)] =>
      if viewEqString value (Operation.toWire Operation.delete) then
        pure .delete
      else if viewEqString value (Operation.toWire Operation.purge) then
        pure .purge
      else
        throw s!"a KV entry carries a KV-Operation header {repr value}; accepted \
          values are DEL and PURGE, and an absent header is a put"
    | fields =>
      throw s!"a KV entry carries {fields.length} KV-Operation headers; a stored \
        message carries at most one"

end Kind

/-! ## A delivered entry -/

/-- One entry a watch delivered.

`streamSeq` is the stream sequence the delivery's acknowledgement subject
carried, and `headers` is the stored header block the message was delivered
with; `kind` is that block's operation.  `subject` and `payload` are the
delivered message's own subject and payload bytes. -/
structure Entry where
  /-- The entry's stream sequence, from its acknowledgement subject. -/
  streamSeq : Nat
  /-- The subject the entry was stored under. -/
  subject : String
  /-- The stored payload bytes. -/
  payload : ByteArray
  /-- The stored header block, when the message carried one. -/
  headers : Option Headers.HeaderBlock
  /-- The operation the entry reports. -/
  kind : Kind
  deriving Repr, BEq

namespace Entry

/-- The key a delivered bucket subject names.

The bucket's `$KV.<bucket>.` prefix is removed and the remainder must be a KV
key, so a dotted key keeps its suffix unchanged.  A subject outside the
bucket's filter and a suffix the key grammar refuses are malformed deliveries
rather than key names. -/
def key? (entry : Entry) (bucket : String) : Except String String := do
  let bucketPrefix := Key.subjectPrefix bucket
  if !entry.subject.startsWith bucketPrefix then
    throw s!"a delivered subject {repr entry.subject} is outside the bucket's \
      {repr (Key.subjectFilter bucket)} filter"
  let key := (entry.subject.drop bucketPrefix.length).toString
  if !Key.valid key then
    throw s!"a delivered subject {repr entry.subject} carries {repr key} after \
      {repr bucketPrefix}, which is not a valid KV key: a key is nonempty, uses only \
      ASCII letters, digits, '-', '_', '=', '.' and '/', does not begin or end \
      with '.', and does not contain two adjacent periods"
  pure key

end Entry

/-! ## Key state -/

/-- A key's latest retained operation in delivery order.

`revision` is the stream sequence of that operation, so a live key's latest put
sequence is its revision, and `kind` is whether the latest operation was a put,
a delete or a purge.  A key is live only when its latest operation is a put. -/
structure KeyState where
  /-- The stream sequence of the key's latest retained operation. -/
  revision : Nat
  /-- The kind of the key's latest retained operation. -/
  kind : Kind
  deriving Repr, DecidableEq, BEq

namespace KeyState

/-- The latest retained operation per key, keyed by the key's name. -/
abbrev Map := Std.HashMap String KeyState

/-- Record one delivery as a key's latest retained operation, replacing the
key's earlier state.  Deliveries arrive in stream sequence order, so the later
delivery's `(revision, kind)` is the key's latest. -/
def step (state : Map) (key : String) (revision : Nat) (kind : Kind) : Map :=
  state.insert key { revision := revision, kind := kind }

/-- Record one delivered entry under its bucket key, refusing a subject that
does not name a valid key of the bucket. -/
def add (bucket : String) (state : Map) (entry : Entry) : Except String Map := do
  let key ← entry.key? bucket
  pure (step state key entry.streamSeq entry.kind)

/-- Fold entries in delivery order into the per-key latest state.  A later
delivery for the same key replaces the earlier state, a delete or purge leaves
the key non-live, and a later put restores it with the later revision.  A
malformed subject ends the fold with the reduction's refusal. -/
def fold (bucket : String) (entries : List Entry) : Except String Map :=
  entries.foldlM (fun state entry => add bucket state entry) ∅

/-- The live key names, in map order (not promised).  A key is live exactly when
its latest retained operation is a put. -/
def liveKeys (state : Map) : List String :=
  state.toList.filterMap fun entry =>
    if entry.2.kind == .put then some entry.1 else none

/-- The live keys with their latest put stream sequence, in map order (not
promised).  A key is live exactly when its latest retained operation is a put. -/
def liveRevisions (state : Map) : List (String × Nat) :=
  state.toList.filterMap fun entry =>
    if entry.2.kind == .put then some (entry.1, entry.2.revision) else none

end KeyState

/-! ## The consumer a watch owns -/

/-- The pull consumer a watch owns and where it starts.

The handle names the consumer a caller's `stopWatch` deletes, so it carries the
stream and consumer names unchanged, and it keeps the caller's target and start
sequence so a caller reads what the watch was asked for. -/
structure Handle where
  /-- The bucket's stream: `KV_<bucket>`. -/
  stream : String
  /-- The consumer's name. -/
  consumer : String
  /-- What the consumer filters. -/
  target : Target
  /-- The stream sequence the consumer starts at. -/
  startSequence : Nat
  deriving Repr, DecidableEq, BEq

end Watch
end Kv
end JetStream
end Nats
