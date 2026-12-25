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
  target and the stream sequence the consumer starts at.  The module is pure —
  it holds no IO and imports no client and no transport — so a client
  classifies a delivery into these values and a caller reads them without a
  socket.
-/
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
