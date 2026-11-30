/-
  The object store's values: one metadata record per object and the shared
  encodings its subjects and digest rest on.

  An object is stored as one metadata message and a sequence of chunk messages.
  The metadata lives on `$O.<bucket>.M.<name>`, where the name is the padded
  base64url of the object name's UTF-8 bytes, and every chunk lives on
  `$O.<bucket>.C.<nuid>`, where `nuid` is the metadata's own identifier.  The
  chunk boundary is fixed at 128 KiB, and the metadata's digest is the SHA-256
  of the complete object, written as `SHA-256=` followed by the padded
  base64url of the 32 digest bytes.  The digest therefore covers the assembled
  content rather than any one chunk.

  The metadata's modification time is not written from the in-memory value.
  This model has no RFC3339 formatter, and an object's read time is the
  metadata message's own broker timestamp rather than a value inside the
  metadata blob, so the wire always carries the zero-time placeholder
  `0001-01-01T00:00:00Z`; the transport layer replaces the in-memory value from
  the message it read.  Every other metadata field round-trips as written.

  This module is pure and imports nothing.  The metadata's JSON surface and
  its subject mapping live in `Nats.JetStream.Object.Meta`; chunking, the chunk
  subject, and the content digest live in `Nats.JetStream.Object.Chunk`.

  <https://github.com/nats-io/nats-architecture-and-design/blob/main/adr/ADR-20.md>
-/
namespace Nats
namespace JetStream
namespace Object

/-- One stored chunk's size: 128 KiB, the object store's fixed chunk boundary. -/
def chunkSize : Nat := 128 * 1024

/-- The RFC3339 text an object metadata document carries for its modification
time.

It is Go's zero time, which the reference client writes when it has no time to
report.  A reader takes the read time from the broker message's timestamp
instead, so this placeholder never becomes an observed modification time. -/
def zeroTime : String := "0001-01-01T00:00:00Z"

/-- One object's metadata.

`nuid` identifies this object's chunk subjects, so the metadata is what ties a
chunk sequence together.  `size` is the object's byte count, `chunks` the
number of stored chunk messages, and `digest` the `SHA-256=` form of the whole
content's SHA-256.  `modified` is the in-memory read time in nanoseconds since
the Unix epoch, or `none` when the document carried no authoritative time;
`toJson` does not write it (see `zeroTime`).  `deleted` marks the metadata as a
tombstone for an object whose chunks have been removed. -/
structure Meta where
  /-- The object's name as the caller gave it, not the encoded subject name. -/
  name : String
  /-- The bucket the object belongs to. -/
  bucket : String
  /-- The identifier whose chunks this metadata names. -/
  nuid : String
  /-- The object's size in bytes. -/
  size : Nat
  /-- The number of stored chunk messages. -/
  chunks : Nat
  /-- The whole content's `SHA-256=` padded base64url digest. -/
  digest : String
  /-- A human-readable description; absent means the empty string. -/
  description : String := ""
  /-- When the object was read, in nanoseconds since the Unix epoch, when the
  reader knows it; the metadata document's own `mtime` is not authoritative. -/
  modified : Option Nat := none
  /-- Whether this metadata is a deletion tombstone. -/
  deleted : Bool := false
  deriving Repr, DecidableEq, BEq

/-- The base64url digit a six-bit value stands for: RFC 4648 §5's alphabet,
which uses `-` and `_` where base64 uses `+` and `/`. -/
private def base64UrlDigit (value : Nat) : Char :=
  if value < 26 then Char.ofNat (0x41 + value)
  else if value < 52 then Char.ofNat (0x61 + (value - 26))
  else if value < 62 then Char.ofNat (0x30 + (value - 52))
  else if value = 62 then '-'
  else '_'

/-- Encode bytes as padded base64url: RFC 4648 §5's alphabet, with the `=`
padding that makes every 24-bit group four digits and every final partial group
its canonical padded length.

The object store uses this form for an object's encoded name and for the
SHA-256 digest, so the encoding is padded even though the `nkeys` base32
encoding elsewhere in this library is not. -/
def base64UrlEncode (bytes : ByteArray) : String :=
  let byteAt (index : Nat) : Nat := (bytes.get! index).toNat
  let groups := bytes.size / 3
  let out := (List.range groups).foldl
    (fun out group =>
      let index := group * 3
      let first := byteAt index
      let second := byteAt (index + 1)
      let third := byteAt (index + 2)
      let out := out.push (base64UrlDigit (first >>> 2))
      let out := out.push
        (base64UrlDigit (((first &&& 0x03) <<< 4) ||| (second >>> 4)))
      let out := out.push
        (base64UrlDigit (((second &&& 0x0F) <<< 2) ||| (third >>> 6)))
      out.push (base64UrlDigit (third &&& 0x3F)))
    ""
  match bytes.size % 3 with
  | 0 => out
  | 1 =>
    let first := byteAt (groups * 3)
    let out := out.push (base64UrlDigit (first >>> 2))
    let out := out.push (base64UrlDigit ((first &&& 0x03) <<< 4))
    (out.push '=').push '='
  | _ =>
    let first := byteAt (groups * 3)
    let second := byteAt (groups * 3 + 1)
    let out := out.push (base64UrlDigit (first >>> 2))
    let out := out.push
      (base64UrlDigit (((first &&& 0x03) <<< 4) ||| (second >>> 4)))
    let out := out.push (base64UrlDigit ((second &&& 0x0F) <<< 2))
    out.push '='

end Object
end JetStream
end Nats
