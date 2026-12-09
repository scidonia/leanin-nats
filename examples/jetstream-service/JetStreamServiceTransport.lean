/-
  The service example's TCP operations.

  The push and pull runtimes take their transport surface as a parameter, so
  this module supplies the TCP client's operations for those loops and maps
  their settlement commands onto the acknowledgement bodies a consumer's
  delivery address accepts.  It adds no delivery decision of its own: the
  runtime chooses which settlement a handler's outcome publishes, and this
  module only encodes that choice.

  A settlement publishes on the delivery's exact raw reply subject.  The
  runtime passes the subject as received, so nothing is reconstructed from the
  parsed acknowledgement address.

  A consumer that names a queue group is subscribed with
  `Client.subscribeWithQueue`, so the subscription joins that group and the
  consumer's server delivers to the group's interest; a consumer without a
  group keeps the plain `Client.subscribe`.
-/
import NatsTransport
import Nats.JetStream.Delivery
import Nats.JetStream.Ack.Protocol
import Nats.JetStream.Runtime.Push
import Nats.JetStream.Runtime.Pull

namespace JetStreamService

open Nats.Transport.TCP
open Nats.JetStream
open Nats.JetStream.Runtime

/- The acknowledgement body a settlement command publishes. A negative
acknowledgement is immediate and a working acknowledgement keeps the delivery
pending, which is `-NAK` and `+WPI` respectively. -/
def acknowledgementBody : Delivery.Settlement → Nats.Wire.Bytes
  | .ack => Ack.AckKind.body .ack
  | .nak _ => Ack.AckKind.body .nak
  | .working _ => Ack.AckKind.body .inProgress
  | .term => Ack.AckKind.body .term

/-- Publish one settlement command on a delivery's acknowledgement subject. -/
def settle (client : Client) (subject : String) (settlement : Delivery.Settlement) :
    IO (Except ClientError Unit) :=
  client.publish subject (acknowledgementBody settlement)

/-- The transport operations the push runtime drives. -/
def pushOps : Push.Ops Client Subscription ClientError where
  subscribe := fun client subject => client.subscribe subject
  subscribeWithQueue := fun client subject group =>
    match group with
    | none => client.subscribe subject
    | some queueGroup => client.subscribeWithQueue subject queueGroup
  unsubscribe := fun client subscription => client.unsubscribe subscription
  next := fun subscription => Subscription.next subscription
  settle := fun client subject settlement => settle client subject settlement
  nowMs := IO.monoMsNow
  flush := fun client timeoutMs => client.flush timeoutMs
  errorMessage := fun error => error.message

/-- Whether the client has ended, without waiting for it.

`Client.pollClosedDetailed` reads the client's latched terminal snapshot under
its own mutex and returns immediately: `none` while the client is active or
reconnecting, and `some cause` once it has ended.  The pull loop cannot wait on
`waitClosedDetailed` at an admission point, and an asynchronous watcher could
lag the latch, so this synchronous poll is what keeps both `Ops.ended` checks
classifying a close that has already happened as `.closed` rather than
`.transport`. -/
def pullEnded (client : Client) : IO (Option (Option String)) := do
  match ← client.pollClosedDetailed with
  | none => return none
  | some cause => return some (cause.map ClientError.message)

/-- The transport operations the pull runtime drives: the client's one-shot
fetch on the consumer, the settlement publication, the monotonic clock, and the
non-blocking end observation. -/
def pullOps (stream consumer : String) : Pull.Ops Client ClientError where
  fetch := fun client request timeoutMs => client.fetch stream consumer request timeoutMs
  settle := fun client subject settlement => settle client subject settlement
  nowMs := IO.monoMsNow
  ended := pullEnded

end JetStreamService
