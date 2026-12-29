/-
  The JetStream service example's push worker: a durable push consumer's
  deliveries arrive on a delivery subject, the worker answers each on the
  application inbox the work payload names, and the service binding settles the
  delivery by publishing the handler's outcome on its acknowledgement subject.

  ## The binding, not a flow loop

  The consumer carries a `deliver_subject`, so the server pushes deliveries to
  that subject rather than waiting for a fetch.  The binding runs the push
  runtime over this worker's `pushSpec`: the delivery subject and the queue
  group are derived from `pushConsumer`, so the worker and the administered
  consumer cannot drift on those two route fields.  The delivery configuration
  (`ackPolicy`, `ackWait`, `maxDeliver`, `maxAckPending`) is the worker's own
  and has to be kept in step with the administered consumer by hand; nothing
  derives it.  This consumer names no queue group and configures no in-flight
  window, so the binding subscribes as a single worker without a bound.

  The push runtime owns dispatch, settlement and failure reporting.  This
  consumer configures neither flow control nor heartbeats, so the runtime's
  ordered dispatch is the whole control-message story for this worker.

  ## Where the answer goes, and when the delivery is settled

  A delivery carries two addresses.  Its own `subject` is where the stream
  stored the work, and its `reply` subject is the acknowledgement address the
  runtime publishes the settlement on.  Neither is a route back to the caller.
  The caller's inbox travels in the payload, `{"reply": "<inbox>", "body":
  "<text>"}`, and the worker answers there.

  The handler returns `Reply.answer`, so the binding publishes the answer and
  then publishes `+ACK` on the delivery's own acknowledgement address: the
  settlement happens only after the answer publication succeeded.  A refused
  answer publication is reported and settles `-NAK`, so the consumer redelivers
  the work.  A payload that is not work is terminated, because there is nothing
  to answer and leaving it unacknowledged would redeliver it forever.

  Run a JetStream broker first (`nats-server -js`), then
  `jetstream-service-push-server [port]` (default 4222).  Stop it with Ctrl-C.
-/
import JetStreamServiceSupport
import JetStreamServiceTransport
import Nats.JetStream.Service

namespace JetStreamService

open Nats
open TransportBridge
open Nats.JetStream
open Nats.JetStream.Runtime

/-- The result the push service answers with: its mode and the submitted
body. -/
def pushResult (body : String) : String := s!"push:{body}"

/-- The consumer the push service reads.

The delivery configuration is this worker's, and the two route fields are
derived from `pushConsumer` so the administered consumer and the binding cannot
disagree about the delivery subject or the queue group. -/
def pushSpec : Service.Spec where
  delivery :=
    { ackPolicy := .explicit
      ackWait := 30_000
      maxDeliver := none
      maxAckPending := none }
  deliverSubject := pushConsumer.deliver_subject
  deliverGroup := pushConsumer.deliver_group

/-- Answer one delivery on the inbox its payload names, then settle it.

The binding publishes the answer before it settles the delivery, so the `+ACK`
follows the answer rather than racing it.  A payload that is not work is
settled `.term`, because there is nothing to answer and leaving it
unacknowledged would redeliver it forever. -/
def handleDelivery (message : Nats.Msg) (_address : Option Ack.AckAddress) :
    IO Service.Reply := do
  match decodeWork message with
  | .error problem =>
    IO.eprintln s!"jetstream service (push): dropping a delivery that is not work: {problem}"
    return .settle .term
  | .ok work =>
    return .answer work.reply (pushResult work.body).toUTF8 .ack

/-- A push-runtime failure in words. -/
def describeFailure : Push.Failure ClientError → String
  | .transport error => s!"the transport refused an operation: {error.message}"
  | .handler message => s!"a handler raised: {message}"
  | .missingAcknowledgementAddress =>
    "a delivery carried no acknowledgement address, so no settlement could be published"

/-- The push binding: the consumer's spec, the push runtime over the
transport's operations, the handler, and the publication of its optional
result. -/
def pushBinding (publishResult : ResultPublish) :
    Service.Binding Client TransportBridge.Subscription ClientError where
  spec := pushSpec
  mode := .push pushOps none
  handler := handleDelivery
  publish := fun _ inbox body => publishResult inbox body
  onRefused := fun inbox error =>
    IO.eprintln
      s!"jetstream service (push): publishing the result on {inbox} failed: {error.message}"

/-- Serve push deliveries until the binding's run ends or fails. -/
def servePush (client : Client) (publishResult : ResultPublish) : IO UInt32 := do
  match ← Service.run (pushBinding publishResult) client with
  | .ok _ => return 0
  | .error (.invalidConfiguration message) =>
    IO.eprintln s!"jetstream service (push): {message}"
    return 1
  | .error (.unsupportedOutcome outcome) =>
    IO.eprintln
      s!"jetstream service (push): the handler chose an outcome this binding cannot settle: {repr outcome}"
    return 1
  | .error (.push failure) =>
    IO.eprintln s!"jetstream service (push): {describeFailure failure}"
    return 1
  | .error (.pull failure) =>
    -- `run` reads this binding's push mode, so no pull failure can reach here.
    IO.eprintln
      s!"jetstream service (push): the pull runtime reported a failure in a push binding: {repr failure}"
    return 1

/-- Connect, ensure the stream and the push consumer, and serve deliveries.

The first argument is the port; anything unparseable means the default. -/
def runWith (publisher : Client → ResultPublish) (args : List String) : IO UInt32 := do
  let port := portOf args
  match ← start { host := "127.0.0.1", port } with
  | .error error =>
    IO.eprintln s!"could not connect to nats://127.0.0.1:{port}: {error.message}"
    return 1
  | .ok client =>
    match ← ensureStream client with
    | .error error =>
      IO.eprintln s!"could not ensure the SERVICE stream: {error}"
      let _ ← client.close
      return 1
    | .ok () =>
      match ← ensurePushConsumer client with
      | .error error =>
        IO.eprintln s!"could not ensure the push-worker consumer: {error}"
        let _ ← client.close
        return 1
      | .ok () =>
        IO.println s!"jetstream service (push) on nats://127.0.0.1:{port}: \
          stream SERVICE, durable push consumer push-worker on {pushDeliverySubject}; \
          Ctrl-C to stop"
        (← IO.getStdout).flush
        servePush client (publisher client)

/-- Connect, ensure the stream and the push consumer, and serve deliveries. -/
def run (args : List String) : IO UInt32 := runWith clientResult args

end JetStreamService
