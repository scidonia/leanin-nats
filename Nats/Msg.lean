/-
  A message delivered to a client subscription.

  This is the delivery-facing value, not the protocol frame: `Nats.Wire.HMsg`
  is what the decoder produces from an `HMSG` body, and this is what a
  subscriber receives.  The header block is parsed here, once, so a subscriber
  reads a status and ordered fields rather than the raw segment, and the payload
  keeps its exact bytes as a view.

  `reply` is the subject a responder answers on, present only when the publisher
  asked for an answer.  `headers` is `some` only for a message that carried a
  header block; a plain `MSG` has none, which is not the same as a header block
  that failed to parse, because a failed parse is a protocol error on the wire
  path and never becomes a `Msg`.

  The byte fields are views over the message's own copy of its frame, so a
  delivered message keeps its bytes after the transport reuses the read buffer,
  and the delivery copies no message bytes.  Equality compares the bytes a view
  covers, not the array it points into, so two messages with the same contents
  are equal wherever they came from.

  The derived `BEq` is `ByteSlice`'s comparison, which copies each view it
  compares to a byte array (`Std.Data.ByteSlice`'s `beq` goes through
  `toByteArray`).  Nothing on the receive, delivery, queue or request path
  compares messages: the instance exists for the byte-level check suite and the
  kernel-checked literal witnesses.  Comparing messages on a hot path would pay
  one copy per compared view, so it is deliberately not part of the runtime
  design.
-/
import Nats.Headers

namespace Nats

open Nats.Wire

/-- A message delivered against a subscription, with its header block parsed. -/
structure Msg where
  /-- The subject the message was published on, as a view. -/
  subject : View
  /-- The subject to answer on, when the publisher asked for one, as a view. -/
  reply : Option View := none
  /-- The parsed header block, when the message carried one. -/
  headers : Option Headers.HeaderBlock := none
  /-- The message body, as a view. -/
  payload : View := default
  deriving Repr, Inhabited, BEq

end Nats
