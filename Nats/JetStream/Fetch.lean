/-
  A pull consumer's fetch request and the typed outcomes of its reply.

  A pull consumer is asked for messages by publishing
  `CONSUMER.MSG.NEXT.{stream}.{consumer}` with a reply inbox.  The request's
  `batch` is the number of messages wanted and is required; `expires` bounds the
  wait, `max_bytes` bounds the bytes returned, `idle_heartbeat` asks the server
  to keep the request alive, and `no_wait` accepts the messages already
  available instead of waiting for the batch to fill.  The two durations are
  nanoseconds, the server's wire unit.

  The server answers on the request's inbox with either an ordinary delivery or
  a header block carrying a status and no payload.  Status 404 means no messages
  are available, 408 that the request's wait expired, 409 that the consumer was
  deleted, and 100 that the consumer is idle and the request remains open.  An
  idle heartbeat is not a delivery and does not count against the batch; any
  other status is not one this model knows, so it is preserved with its code and
  exact description rather than guessed into a delivery.

  This module is pure and free of JSON: it imports the delivered message type
  and the header status that type already carries, and the request's JSON
  surface lives in `Nats.JetStream.Fetch.Json`.  A `Batch` is what a transport
  adapter fills from the messages and statuses it receives; the receive
  transition that decides when a batch is complete lives with the receiver.

  <https://docs.nats.io/nats-concepts/jetstream/consumers#pullconsumers>
-/
import Nats.Msg

namespace Nats
namespace JetStream
namespace Fetch

open Nats.Wire

/-- The body of one pull request, as the caller's options.

`batch` is required and counts the messages the caller wants; the JSON decoder
refuses a value below one.  Every other member is an override whose absence
leaves the server's default in place. -/
structure FetchRequest where
  /-- How many messages the batch may hold; at least one. -/
  batch : Nat
  /-- How long the server may wait for the batch to fill, in nanoseconds. -/
  expires : Option Nat := none
  /-- Return the messages already available instead of waiting. -/
  no_wait : Bool := false
  /-- The largest payload total the batch may return, in bytes. -/
  max_bytes : Option Nat := none
  /-- How often the server may send an idle heartbeat, in nanoseconds. -/
  idle_heartbeat : Option Nat := none
  deriving Repr, DecidableEq, BEq

/-- What a pull reply's status reports when it carries no delivery.

Each constructor keeps the status line's exact description bytes, so a caller
reads what the server sent rather than a description this model invented.  A
status outside this vocabulary keeps its code too, because an unrecognized
status must not be silently turned into a delivery. -/
inductive Status where
  /-- 404: no messages are available. -/
  | noMessages (description : View)
  /-- 408: the request's wait expired before the batch filled. -/
  | requestTimeout (description : View)
  /-- 409: the consumer was deleted while the request was outstanding. -/
  | consumerDeleted (description : View)
  /-- 100: the consumer is idle, and the request remains open. -/
  | idleHeartbeat (description : View)
  /-- A status this model does not know, with its code and description. -/
  | unknown (code : Nat) (description : View)
  deriving Repr, BEq

/-- Whether a status ends a fetch batch.

An idle heartbeat does not: the consumer is still working on the request, so
the batch continues and the heartbeat does not count against it.  Every other
status ends the batch it answers. -/
def Status.endsBatch : Status → Bool
  | .idleHeartbeat _ => false
  | .noMessages _ => true
  | .requestTimeout _ => true
  | .consumerDeleted _ => true
  | .unknown _ _ => true

/-- What one message received on a fetch's reply inbox is. -/
inductive Classification where
  /-- The inbox received a delivered message. -/
  | delivery (message : Msg)
  /-- The inbox received a status header instead of a delivery. -/
  | status (status : Status)
  deriving Repr, BEq

/-- Classify a header status by its code, keeping its description bytes.

The four known codes name their outcome; any other code keeps its number so a
caller can inspect it.  A code is three digits because `Headers` parsed it;
this function does not re-read the status line. -/
def classifyStatus (status : Headers.HeaderStatus) : Status :=
  match status.code with
  | 404 => .noMessages status.description
  | 408 => .requestTimeout status.description
  | 409 => .consumerDeleted status.description
  | 100 => .idleHeartbeat status.description
  | code => .unknown code status.description

/-- Classify a message received on a fetch's reply inbox.

A message whose header block carries no status is a delivery, and so is a
message with no header block at all.  A header status is the typed status it
names: a status reply carries no message payload, so reading it as a delivery
would hand the caller an empty message and consume a batch slot. -/
def classify (message : Msg) : Classification :=
  match message.headers with
  | none => .delivery message
  | some block =>
    match block.status with
    | none => .delivery message
    | some status => .status (classifyStatus status)

/-- The messages a fetch delivered, and the status that ended it when one did.

The adapter appends each delivery in arrival order and records the terminal
status only when the batch ends on one.  An idle heartbeat is not terminal (see
`Status.endsBatch`), so it never appears here. -/
structure Batch where
  /-- The delivered messages, in arrival order. -/
  messages : List Msg := []
  /-- The status that ended the batch, when the batch ended on a status. -/
  status : Option Status := none
  deriving Repr, BEq

end Fetch
end JetStream
end Nats
