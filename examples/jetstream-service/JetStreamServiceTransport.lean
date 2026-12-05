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

The client's `done` promise resolves exactly once, when it ends, and its value
is the typed cause; `Client.waitClosedDetailed` waits on that promise, which the
pull loop cannot do at an admission point.  A resolved promise is therefore the
end, and its cause is mapped to the runtime's words.  A client that is still
open reports `none`, so the loop keeps fetching. -/
def pullEnded (client : Client) : IO (Option (Option String)) := do
  if ← client.done.isResolved then
    match ← IO.wait client.done.result? with
    | some (some error) => return some (some error.message)
    | some none => return some none
    | none =>
      return some (some "the client ended but its recorded cause could not be read")
  else
    return none

/-- The transport operations the pull runtime drives: the client's one-shot
fetch on the consumer, the settlement publication, the monotonic clock, and the
non-blocking end observation. -/
def pullOps (stream consumer : String) : Pull.Ops Client ClientError where
  fetch := fun client request timeoutMs => client.fetch stream consumer request timeoutMs
  settle := fun client subject settlement => settle client subject settlement
  nowMs := IO.monoMsNow
  ended := pullEnded

end JetStreamService
