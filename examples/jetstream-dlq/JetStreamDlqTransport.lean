/-
  The JetStream dead-letter example's LeanIn operations.

  The push runtime takes its transport surface as a parameter, so this module
  supplies the LeanIn client's operations for the loop and maps the loop's
  settlement commands onto the acknowledgement bodies a consumer's delivery
  address accepts.  It adds no delivery decision of its own: the runtime
  chooses which settlement a handler's outcome publishes, and this module only
  encodes that choice.

  A settlement publishes on the delivery's exact raw reply subject.  The
  runtime passes the subject as received, so nothing is reconstructed from the
  parsed acknowledgement address.

  The consumer names no queue group, so the queue-group route delegates to the
  subject-only subscription; the example has one worker.
-/
import TransportBridge
import Nats.JetStream.Delivery
import Nats.JetStream.Ack.Protocol
import Nats.JetStream.Runtime.Push

namespace JetStreamDlq

open TransportBridge
open Nats.JetStream
open Nats.JetStream.Runtime

/-- The acknowledgement body a settlement command publishes.  A negative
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

end JetStreamDlq
