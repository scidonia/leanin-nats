/-
  The service example's TCP operations.

  The push, flow and pull runtimes take their transport surface as a
  parameter, so this module supplies the TCP client's operations for those
  loops and maps their settlement commands onto the acknowledgement bodies a
  consumer's delivery address accepts.  It adds no delivery decision of its
  own: the runtime chooses which settlement a handler's outcome publishes, and
  this module only encodes that choice.

  A settlement publishes on the delivery's exact raw reply subject.  The
  runtime passes the subject as received, so nothing is reconstructed from the
  parsed acknowledgement address.

  The flow loop's bounded read is raced against a timer: a message already in
  the mailbox is taken first, and a timer that wins still yields a message the
  transport had already handed over rather than discarding it.
-/
import NatsTransport
import Nats.JetStream.Delivery
import Nats.JetStream.Ack.Protocol
import Nats.JetStream.Runtime.Push
import Nats.JetStream.Runtime.Flow
import Nats.JetStream.Runtime.Pull

namespace JetStreamService

open Nats.Transport.TCP
open Nats.JetStream
open Nats.JetStream.Runtime
open Std
open Std.Async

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

/-- One bounded read's race: a delivery, the subscription's end, or the timer. -/
private def waitArrival (subscription : Subscription) (timeoutMs : Nat) :
    IO Flow.Arrival := do
  let timer ← Async.block do
    let timer ← Sleep.mk (Std.Time.Millisecond.Offset.ofNat timeoutMs)
    return Sleep.selector timer
  let arriving : Selectable Flow.Arrival :=
    { selector := Std.CloseableChannel.recvSelector subscription.mailbox
      cont := fun
        | some message => pure (.message message)
        | none => pure .ended }
  let expiring : Selectable Flow.Arrival :=
    { selector := timer, cont := fun () => pure .silent }
  Async.block (Selectable.one #[arriving, expiring])

/-- Read the next delivery, giving up after `timeoutMs`.

A message already handed to the subscription is taken before the timer is
armed, and one handed over while the timer is armed is still taken, so the
bound never discards a delivery. -/
def nextWithin (subscription : Subscription) (timeoutMs : Nat) :
    IO (Except ClientError Flow.Arrival) := do
  match ← Std.CloseableChannel.tryRecv subscription.mailbox with
  | some message => return .ok (.message message)
  | none =>
    match ← waitArrival subscription timeoutMs with
    | .silent =>
      match ← Std.CloseableChannel.tryRecv subscription.mailbox with
      | some message => return .ok (.message message)
      | none => return .ok .silent
    | .message message => return .ok (.message message)
    | .ended => return .ok .ended

/-- The transport operations the push runtime drives. -/
def pushOps : Push.Ops Client Subscription ClientError where
  subscribe := fun client subject => client.subscribe subject
  unsubscribe := fun client subscription => client.unsubscribe subscription
  next := fun subscription => Subscription.next subscription
  settle := fun client subject settlement => settle client subject settlement
  nowMs := IO.monoMsNow
  flush := fun client timeoutMs => client.flush timeoutMs
  errorMessage := fun error => error.message

/-- The transport operations the flow loop drives: the push surface, the empty
body that answers a flow-control request, and the bounded read. -/
def flowOps : Flow.Ops Client Subscription ClientError where
  push := pushOps
  reply := fun client subject => client.publish subject ByteArray.empty
  nextWithin := fun subscription timeoutMs => nextWithin subscription timeoutMs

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
