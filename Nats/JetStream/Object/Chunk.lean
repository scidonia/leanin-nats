/-
  An object's chunk layout, its chunk subject, and its content digest.

  A chunk is one stored message on `$O.<bucket>.C.<nuid>`, where `nuid` is the
  metadata's identifier.  The chunks of one object share that subject; their
  order is the stream sequence order, so the payloads a reader receives in
  order reassemble the object.  A chunk holds at most 128 KiB (131072 bytes),
  and every chunk except the last is exactly that size.

  The digest is one SHA-256 over the complete content, not a digest per chunk:
  `digest` writes it as `SHA-256=` followed by the padded base64url of the 32
  digest bytes, while `chunkDigest` writes the same form for one chunk.
  Re-splitting identical bytes preserves the digest, so it does not check chunk
  boundaries or count; the object contract checks chunk sizes and count
  separately. `Sha256.State` feeds the hash one byte array at a time, so a
  reader or writer never holds the whole object to hash it: `init`, `update`
  and `finalize` apply FIPS 180-4 padding across any split, and `Sha256.digest`
  is the one-shot form of the same computation.

  `ChunkFramer` frames arbitrary input pieces into chunks without buffering
  more than one chunk: `push` emits each complete 128 KiB chunk as soon as it
  fills, and `finish` emits the final remainder (or nothing for an empty
  input or a boundary-exact input).

  SHA-256 is implemented here, in Lean, because the core has no cryptography
  dependency: the constants and rounds are FIPS 180-4's, and every addition is
  `UInt32`'s wrapping addition. Blocks are read directly from the message's
  bytes, and only the pending partial block and the padded tail are copied, so
  a large object's bytes are read once per block.

  This module is pure: no transport, no message type, and no broker.
-/
import Nats.JetStream.Object

namespace Nats
namespace JetStream
namespace Object

/-- The chunk subject of an object: `$O.<bucket>.C.<nuid>`.

Every chunk of one object is published to this one subject; the chunk's order
is the order its messages occupy in the stream. -/
def chunkSubjectFor (bucket nuid : String) : String :=
  s!"$O.{bucket}.C.{nuid}"

/-- The chunk subject an object's metadata names. -/
def Meta.chunkSubject (objectMeta : Meta) : String :=
  chunkSubjectFor objectMeta.bucket objectMeta.nuid

/-- How many chunks an object's byte count takes at the fixed chunk size: zero
for an empty object, otherwise the ceiling of `size / chunkSize`. -/
def chunkCount (data : ByteArray) : Nat :=
  (data.size + chunkSize - 1) / chunkSize

/-- Split content into chunks of at most 128 KiB.

The chunks are in order, each an independent copy so a transport can publish
one without retaining the whole object.  An empty object has no chunks; a
one-byte object has one one-byte chunk; and a size that is an exact multiple of
the boundary has no empty trailing chunk. -/
def chunkify (data : ByteArray) : List ByteArray :=
  (List.range (chunkCount data)).map fun index =>
    data.extract (index * chunkSize)
      (min data.size (index * chunkSize + chunkSize))

/-- Concatenate chunks in order into the content they were split from. -/
def assemble (chunks : List ByteArray) : ByteArray :=
  chunks.foldl (fun out chunk => out ++ chunk) ByteArray.empty

/-! ## Streaming chunk framing -/

/- A framer that turns arbitrary input pieces into the fixed 128 KiB chunks
of an object.

The state holds only the bytes of the chunk being filled, fewer than
`chunkSize`.  `push` returns every complete chunk the piece completes and the
state holding the remainder; `finish` returns the final remainder, if any, and
never an empty trailing chunk. -/
namespace ChunkFramer

/-- The framer's pending partial chunk. -/
structure State where
  /-- The buffered bytes of the chunk being filled; fewer than `chunkSize`. -/
  buffer : ByteArray := ByteArray.empty
  deriving BEq, DecidableEq

/-- How many bytes the framer currently buffers. -/
def State.buffered (state : State) : Nat :=
  state.buffer.size

/-- An empty framer: no buffered bytes and no emitted chunks. -/
def init : State := {}

/-- Feed one input piece to the framer.

Returns the complete `chunkSize`-byte chunks the piece filled, in order, and
the state holding the bytes of the unfinished chunk.  An empty piece changes
nothing; a piece larger than one chunk yields several complete chunks without
buffering the piece. -/
def push (state : State) (piece : ByteArray) : List ByteArray × State :=
  if piece.size == 0 then
    ([], state)
  else if state.buffer.size == 0 then
    let complete := piece.size / chunkSize
    let chunks := (List.range complete).map fun index =>
      piece.extract (index * chunkSize) (index * chunkSize + chunkSize)
    let consumed := complete * chunkSize
    let rest :=
      if consumed == piece.size then ByteArray.empty
      else piece.extract consumed piece.size
    (chunks, { buffer := rest })
  else
    let need := chunkSize - state.buffer.size
    if piece.size < need then
      ([], { buffer := state.buffer ++ piece })
    else
      let first := state.buffer ++ piece.extract 0 need
      let remaining := piece.size - need
      let complete := remaining / chunkSize
      let chunks := (List.range complete).map fun index =>
        piece.extract (need + index * chunkSize)
          (need + (index + 1) * chunkSize)
      let consumed := need + complete * chunkSize
      let rest :=
        if consumed == piece.size then ByteArray.empty
        else piece.extract consumed piece.size
      (first :: chunks, { buffer := rest })

/-- End the input: emit the final partial chunk, or nothing when the input
ended on a chunk boundary or was empty. -/
def finish (state : State) : List ByteArray :=
  if state.buffer.size == 0 then [] else [state.buffer]

/-- Frame a sequence of pieces end to end, including the final remainder. -/
def frame (pieces : List ByteArray) : List ByteArray :=
  let (reversed, state) := pieces.foldl
    (fun (out : List ByteArray × State) piece =>
      let (emitted, next) := push out.2 piece
      (emitted.reverse ++ out.1, next))
    ([], init)
  reversed.reverse ++ finish state

end ChunkFramer

/-! ## SHA-256 -/

/- FIPS 180-4's SHA-256, over this module's bytes. -/
namespace Sha256

/-- The 64 round constants: the first 32 bits of the fractional parts of the
cube roots of the first 64 primes, in FIPS 180-4's order. -/
private def roundConstants : Array UInt32 := #[
  0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5,
  0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
  0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3,
  0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
  0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc,
  0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
  0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
  0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
  0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13,
  0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
  0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3,
  0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
  0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5,
  0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
  0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208,
  0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2]

/-- SHA-256's initial state: the first 32 bits of the fractional parts of the
square roots of the first eight primes. -/
private def initialState : Array UInt32 := #[
  0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a,
  0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19]

/-- Rotate a 32-bit word right by a nonzero count below 32. -/
private def rotateRight (word : UInt32) (places : Nat) : UInt32 :=
  (word >>> UInt32.ofNat places) |||
    (word <<< UInt32.ofNat (32 - places))

/-- One big-endian 32-bit word starting at `offset`. -/
private def wordAt (data : ByteArray) (offset : Nat) : UInt32 :=
  let byteAt (index : Nat) : UInt32 :=
    UInt32.ofNat (data.get! index).toNat
  (byteAt offset <<< 24) ||| (byteAt (offset + 1) <<< 16) |||
    (byteAt (offset + 2) <<< 8) ||| byteAt (offset + 3)

/-- The 64-word message schedule of the 64-byte block starting at `offset`. -/
private def scheduleBlock (data : ByteArray) (offset : Nat) : Array UInt32 :=
  let first := (List.range 16).map fun index =>
    wordAt data (offset + 4 * index)
  (List.range 48).foldl
    (fun (words : Array UInt32) step =>
      let index := step + 16
      let previous15 := words[index - 15]!
      let previous2 := words[index - 2]!
      let sigma0 := rotateRight previous15 7 ^^^ rotateRight previous15 18 ^^^
        (previous15 >>> 3)
      let sigma1 := rotateRight previous2 17 ^^^ rotateRight previous2 19 ^^^
        (previous2 >>> 10)
      words.push (sigma1 + words[index - 7]! + sigma0 +
        words[index - 16]!))
    first.toArray

/-- Compress one 64-byte block into the working state. -/
private def compress (state block : Array UInt32) : Array UInt32 :=
  let initialRound :=
    (state[0]!, state[1]!, state[2]!, state[3]!,
      state[4]!, state[5]!, state[6]!, state[7]!)
  let (a, b, c, d, e, f, g, h) :=
    (List.range 64).foldl
      (fun (round : UInt32 × UInt32 × UInt32 × UInt32 × UInt32 × UInt32 ×
          UInt32 × UInt32) index =>
        let (a, b, c, d, e, f, g, h) := round
        let sigma1 := rotateRight e 6 ^^^ rotateRight e 11 ^^^ rotateRight e 25
        let choose := (e &&& f) ^^^ ((e ^^^ 0xFFFFFFFF) &&& g)
        let temp1 := h + sigma1 + choose + roundConstants[index]! +
          block[index]!
        let sigma0 := rotateRight a 2 ^^^ rotateRight a 13 ^^^ rotateRight a 22
        let majority := (a &&& b) ^^^ (a &&& c) ^^^ (b &&& c)
        let temp2 := sigma0 + majority
        (temp1 + temp2, a, b, c, d + temp1, e, f, g))
      initialRound
  #[state[0]! + a, state[1]! + b, state[2]! + c, state[3]! + d,
    state[4]! + e, state[5]! + f, state[6]! + g, state[7]! + h]

/-- The running state of an incremental SHA-256 computation.

`hash` is the working state after every complete 64-byte block fed so far,
`buffer` holds the trailing bytes of the unfinished block (fewer than 64), and
`length` counts every message byte fed so far, so `finalize` can pad with the
exact bit length across any sequence of updates. -/
structure State where
  /-- The eight working words after the blocks fed so far. -/
  hash : Array UInt32
  /-- The unprocessed bytes of the partial block, fewer than 64. -/
  buffer : ByteArray
  /-- The number of message bytes fed so far. -/
  length : Nat

/-- An empty message's SHA-256 state. -/
def init : State :=
  { hash := initialState, buffer := ByteArray.empty, length := 0 }

/-- Feed one byte array into the running hash.

Complete 64-byte blocks are compressed as they become available; only the
partial block is carried to the next update.  Updating with an empty array
leaves the state unchanged. -/
def update (state : State) (data : ByteArray) : State :=
  if data.size == 0 then
    state
  else
    let totalLength := state.length + data.size
    if state.buffer.size == 0 then
      let blocks := data.size / 64
      let hash := (List.range blocks).foldl
        (fun hash block => compress hash (scheduleBlock data (block * 64)))
        state.hash
      let consumed := blocks * 64
      let buffer :=
        if consumed == data.size then ByteArray.empty
        else data.extract consumed data.size
      { hash, buffer, length := totalLength }
    else
      let need := 64 - state.buffer.size
      if data.size < need then
        { state with buffer := state.buffer ++ data, length := totalLength }
      else
        let firstBlock := state.buffer ++ data.extract 0 need
        let hash0 := compress state.hash (scheduleBlock firstBlock 0)
        let remaining := data.size - need
        let blocks := remaining / 64
        let hash := (List.range blocks).foldl
          (fun hash block =>
            compress hash (scheduleBlock data (need + block * 64)))
          hash0
        let consumed := need + blocks * 64
        let buffer :=
          if consumed == data.size then ByteArray.empty
          else data.extract consumed data.size
        { hash, buffer, length := totalLength }

/-- An 8-byte big-endian encoding of a bit length. -/
private def bitLengthBytes (bits : Nat) : ByteArray :=
  (List.range 8).foldl
    (fun out index =>
      let shift := 8 * (7 - index)
      out.push (UInt8.ofNat (bits >>> shift)))
    ByteArray.empty

/-- The padded final one or two blocks of a message: the buffered trailing
bytes, the `0x80` separator, zeros up to the length field, and the 64-bit
big-endian bit length. -/
private def padTail (buffer : ByteArray) (length : Nat) : ByteArray :=
  let tailSize := if buffer.size < 56 then 64 else 128
  let zeros :=
    ByteArray.mk ((List.replicate (tailSize - buffer.size - 9) (0 : UInt8)).toArray)
  buffer.push (0x80 : UInt8) ++ zeros ++ bitLengthBytes (length * 8)

/-- The 32 digest bytes of the message fed so far, big endian.

FIPS 180-4 padding is applied to the buffered trailing bytes and total byte
length, so the result equals hashing the concatenation of every update in one
piece. -/
def finalize (state : State) : ByteArray :=
  let tail := padTail state.buffer state.length
  let hash := (List.range (tail.size / 64)).foldl
    (fun hash block => compress hash (scheduleBlock tail (block * 64)))
    state.hash
  (List.range 8).foldl
    (fun out index =>
      let word := hash[index]!
      let out := out.push (UInt8.ofNat (word.toNat >>> 24))
      let out := out.push (UInt8.ofNat (word.toNat >>> 16))
      let out := out.push (UInt8.ofNat (word.toNat >>> 8))
      out.push (UInt8.ofNat word.toNat))
    ByteArray.empty

/-- SHA-256 of the complete content.

The message is padded to a multiple of 64 bytes and each block is compressed
in turn; the result is the 32 digest bytes, big endian.  This is the one-shot
form of `finalize (update init data)`. -/
def digest (data : ByteArray) : ByteArray :=
  finalize (update init data)

end Sha256

/-- SHA-256 of the complete content, as the `SHA-256=` metadata digest: the
wire form is the padded base64url of the 32 digest bytes. -/
def digest (data : ByteArray) : String :=
  "SHA-256=" ++ base64UrlEncode (Sha256.digest data)

/-- One chunk's digest in the same `SHA-256=` wire form as the whole object's
digest, so a per-chunk record and a whole-object record compare in one shape. -/
def chunkDigest (chunk : ByteArray) : String :=
  digest chunk

end Object
end JetStream
end Nats
