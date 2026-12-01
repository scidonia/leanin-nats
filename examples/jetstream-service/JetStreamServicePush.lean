/-
  The JetStream service example's push worker: a durable push consumer's
  deliveries arrive on a delivery subject, the worker answers each on the
  application inbox the work payload names, and the flow loop settles the
  delivery by publishing the handler's outcome on its acknowledgement subject.

  ## Why the flow loop

  The consumer carries a `deliver_subject`, so the server pushes deliveries to
  that subject rather than waiting for a fetch.  Flow supplies the push
  runtime's ordered dispatch together with the control messages a push
  consumer's delivery stream may carry: a flow-control request is answered on
  the reply subject it names, and an idle heartbeat is recognized rather than
  mistaken for work.

  Heartbeat monitoring is disabled (`heartbeatTimeoutMs := none`).  This
  consumer has no heartbeat configured through raw administration, so no idle
  heartbeat is expected; a configured timeout would report a stall on a quiet
  stream.  Flow's bounded reads are therefore unused here, and each read waits
  for the delivery the server sends.

  ## Where the answer goes, and when the delivery is settled

  A delivery carries two addresses.  Its own `subject` is where the stream
  stored the work, and its `reply` subject is the acknowledgement address the
  runtime publishes the settlement on.  Neither is a route back to the caller.
  The caller's inbox travels in the payload, `{"reply": "<inbox>", "body":
  "<text>"}`, and the worker answers there.

  The handler publishes the answer and returns `.ack`; the flow loop then
  publishes `+ACK` on the delivery's own acknowledgement address.  So the
  settlement happens only after the answer publication succeeded.  A failed
  answer publication returns `.nak` instead of raising: a raised handler ends
  the flow loop, while `.nak` asks the consumer for a fresh delivery so the
  work can be retried.  A payload that is not work is terminated, because
  there is nothing to answer and leaving it unacknowledged would redeliver it
  forever.

  Run a JetStream broker first (`nats-server -js`), then
  `jetstream-service-push-server [port]` (default 4222).  Stop it with Ctrl-C.
-/
import JetStreamServiceSupport
import JetStreamServiceTransport

namespace JetStreamService

open Nats
open Nats.Transport.TCP
open Nats.JetStream
open Nats.JetStream.Runtime

/-- The result the push service answers with: its mode and the submitted
body. -/
def pushResult (body : String) : String := s!"push:{body}"

/-- The flow loop's configuration for the push consumer.

`ackWait` is in the same monotonic millisecond unit as the transport's clock.
The subject is the consumer's delivery subject.  Heartbeat monitoring and
ordered mode are off: no heartbeat is configured on this consumer, and the
flow loop forwards every delivery in arrival order. -/
def pushFlowConfig : Flow.Config where
  push :=
    { delivery :=
        { ackPolicy := .explicit
          ackWait := 30_000
          maxDeliver := none
          maxAckPending := none }
      subject := pushDeliverySubject }
  heartbeatTimeoutMs := none
  orderedFrom := none

/-- Answer one delivery on the inbox its payload names, then settle it.

The answer publication completes before `.ack` is returned, so the flow loop's
`+ACK` follows the answer rather than racing it.  A refused publication returns
`.nak`, which the consumer answers with a fresh delivery. -/
def handleDelivery (publishResult : ResultPublish) (message : Nats.Msg)
    (_address : Option Ack.AckAddress) : IO Push.Outcome := do
  match decodeWork message with
  | .error problem =>
    IO.eprintln s!"jetstream service (push): dropping a delivery that is not work: {problem}"
    return .term
  | .ok work =>
    match ← publishResult work.reply (pushResult work.body).toUTF8 with
    | .error error =>
      IO.eprintln
        s!"jetstream service (push): publishing the result on {work.reply} failed: {error.message}"
      return .nak
    | .ok () =>
      IO.println s!"answered {work.body.toUTF8.size} bytes of work on {work.reply}"
      (← IO.getStdout).flush
      return .ack

/-- A flow-loop failure in words. -/
def describeFailure : Flow.Failure ClientError → String
  | .transport error => s!"the transport refused an operation: {error.message}"
  | .handler message => s!"a handler raised: {message}"
  | .missingAcknowledgementAddress =>
    "a delivery carried no acknowledgement address, so no settlement could be published"
  | .stalled timeoutMs => s!"no idle heartbeat arrived within {timeoutMs} ms"
  | .protocol message => s!"a flow-control message was malformed: {message}"
  | .raised operation message => s!"{operation} raised: {message}"

/-- Serve push deliveries until the subscription ends or the loop fails. -/
def servePush (client : Client) (publishResult : ResultPublish) : IO UInt32 := do
  match ← Flow.run flowOps client pushFlowConfig (handleDelivery publishResult) with
  | .ok _ => return 0
  | .error failure =>
    IO.eprintln s!"jetstream service (push): {describeFailure failure}"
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
