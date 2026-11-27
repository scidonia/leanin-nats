/-
  A message delivered to a client subscription.

  This is the delivery-facing value, not the protocol frame: `Nats.Wire.HMsg`
  is what the decoder produces from an `HMSG` body, and this is what a
  subscriber receives.  The header block is parsed here, once, so a subscriber
  reads a status and ordered fields rather than the raw segment, and the payload
  keeps its exact bytes.

  `reply` is the subject a responder answers on, present only when the publisher
  asked for an answer.  `headers` is `some` only for a message that carried a
  header block; a plain `MSG` has none, which is not the same as a header block
  that failed to parse, because a failed parse is a protocol error on the wire
  path and never becomes a `Msg`.
-/
import Nats.Headers

namespace Nats

open Nats.Wire

/-- A message delivered against a subscription, with its header block parsed. -/
structure Msg where
  /-- The subject the message was published on. -/
  subject : String
  /-- The subject to answer on, when the publisher asked for one. -/
  reply : Option String := none
  /-- The parsed header block, when the message carried one. -/
  headers : Option Headers.HeaderBlock := none
  /-- The message body, in bytes. -/
  payload : Bytes := default
  deriving Repr, Inhabited, BEq

end Nats
