/-
  The JetStream dead-letter example's worker: a durable push consumer's
  deliveries arrive on a delivery subject, the worker answers each on the
  application inbox the work payload names, and the service policy settles the
  delivery.

  ## The policy, not a plain binding

  The consumer carries a `deliver_subject`, so the server pushes deliveries to
  that subject rather than waiting for a fetch.  The worker builds the
  consumer's spec from `pushConsumer` — the delivery subject and the queue group
  are derived from it, so the worker and the administered consumer cannot drift
  on those two route fields — and runs `Policy.run` over a binding whose handler
  is `handleDelivery`.  The policy adds the three decisions this example
  demonstrates:

  - A delivery carrying an `Idempotency-Key` header is recorded when it
    settles, so a later delivery with the same key is settled from the store
    without a second handler invocation.
  - A handler that raises is retried with the configured delay, bounded by the
    configured attempt count read from the delivery's own acknowledgement
    address.
  - An exhausted delivery is published on `policy.dlq` as the policy's
    `DeadLetter` payload — the subject, the failure text and the attempt count —
    and then terminated, so it is neither acknowledged nor redelivered.

  ## Where the answer goes, and when the delivery is settled

  A delivery carries two addresses.  Its own `subject` is where the stream
  stored the work, and its `reply` subject is the acknowledgement address the
  runtime publishes the settlement on.  Neither is a route back to the caller.
  The caller's inbox travels in the payload, `{"reply": "<inbox>", "body":
  "<text>", "fail": <boolean>}`, and the worker answers there.

  The handler returns `Reply.answer`, so the policy publishes the answer and
  then settles the delivery: the settlement happens only after the answer
  publication succeeded.  A refused answer publication is reported and settles
  `-NAK`, so the consumer redelivers the work.  A payload that is not work is
  terminated, because there is nothing to answer and leaving it unacknowledged
  would redeliver it forever.

  Run a JetStream broker first (`nats-server -js`), then
  `jetstream-dlq-server [port]` (default 4222).  Stop it with Ctrl-C.
-/
import JetStreamDlqSupport
import JetStreamDlqTransport
import Nats.JetStream.Service
import Nats.JetStream.Service.Policy

namespace JetStreamDlq

open Nats
open TransportBridge
open Nats.JetStream
open Nats.JetStream.Runtime
open Nats.JetStream.Service
open Nats.JetStream.Service.Policy

/-- The result the service answers a successful delivery with: its name and the
submitted body. -/
def resultText (body : String) : String := s!"dlq:{body}"

/-- The consumer the service reads.

The delivery configuration is the worker's, and the two route fields are
derived from `pushConsumer` so the administered consumer and the binding cannot
disagree about the delivery subject or the queue group. -/
def dlqSpec : Service.Spec where
  delivery :=
    { ackPolicy := .explicit
      ackWait := 30_000
      maxDeliver := none
      maxAckPending := none }
  deliverSubject := pushConsumer.deliver_subject
  deliverGroup := pushConsumer.deliver_group

/-- The policy the server runs with: four recorded decisions, three total
deliveries per attempt, a short retry delay, the example's header as the dedupe
key, and `policy.dlq` as the dead-letter subject. -/
def policyConfig : Nats.JetStream.Service.Policy.Config where
  capacity := 4
  maxAttempts := 3
  delayMs := 50
  key := dedupeKey?
  deadLetter := deadLetterSubject

/-- Answer one delivery on the inbox its payload names, then settle it.

A failed work item raises the example's own failure text, which the policy turns
into a delayed retry and finally a dead letter.  A payload that is not work is
settled `.term`, because there is nothing to answer and leaving it
unacknowledged would redeliver it forever. -/
def handleDelivery (message : Nats.Msg) (_address : Option Ack.AckAddress) :
    IO Service.Reply := do
  match decodeWork message with
  | .error problem =>
    IO.eprintln s!"jetstream dlq (push): dropping a delivery that is not work: {problem}"
    return .settle .term
  | .ok work =>
    if work.fail then
      throw (IO.userError (failureMessage work.body))
    else
      return .answer work.reply (resultText work.body).toUTF8 .ack

/-- A push-runtime failure in words. -/
def describeFailure : Push.Failure ClientError → String
  | .transport error => s!"the transport refused an operation: {error.message}"
  | .handler message => s!"a handler raised: {message}"
  | .missingAcknowledgementAddress =>
    "a delivery carried no acknowledgement address, so no settlement could be published"

/-- The binding the policy wraps: the consumer's spec, the push runtime over the
transport's operations, the handler, and the publication of its optional
result.  The publication surface accepts any subject, so the policy's dead
letter travels through it too. -/
def binding (publishResult : ResultPublish) :
    Service.Binding Client TransportBridge.Subscription ClientError where
  spec := dlqSpec
  mode := .push pushOps none
  handler := handleDelivery
  publish := fun _ subject body => publishResult subject body
  onRefused := fun subject error =>
    IO.eprintln s!"jetstream dlq (push): publishing on {subject} failed: {error.message}"

/-- Serve push deliveries through the policy until its run ends or fails. -/
def serve (client : Client) (publishResult : ResultPublish) : IO UInt32 := do
  let policy ← Policy.new policyConfig
  match ← Policy.run policy (binding publishResult) client with
  | .ok _ => return 0
  | .error (.invalidConfiguration message) =>
    IO.eprintln s!"jetstream dlq (push): {message}"
    return 1
  | .error (.unsupportedOutcome outcome) =>
    IO.eprintln
      s!"jetstream dlq (push): the handler chose an outcome this binding cannot settle: {repr outcome}"
    return 1
  | .error (.push failure) =>
    IO.eprintln s!"jetstream dlq (push): {describeFailure failure}"
    return 1
  | .error (.pull failure) =>
    -- `Policy.run` reads this binding's push mode, so no pull failure can reach
    -- here.
    IO.eprintln s!"jetstream dlq (push): the pull runtime reported a failure in a \
      push binding: {repr failure}"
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
      IO.eprintln s!"could not ensure the DLQ stream: {error}"
      let _ ← client.close
      return 1
    | .ok () =>
      match ← ensurePushConsumer client with
      | .error error =>
        IO.eprintln s!"could not ensure the {pushConsumerName} consumer: {error}"
        let _ ← client.close
        return 1
      | .ok () =>
        IO.println s!"jetstream dlq (push) on nats://127.0.0.1:{port}: \
          stream DLQ, durable push consumer {pushConsumerName} on {pushDeliverySubject}, \
          dead letters on {deadLetterSubject}; Ctrl-C to stop"
        (← IO.getStdout).flush
        serve client (publisher client)

/-- Connect, ensure the stream and the push consumer, and serve deliveries. -/
def run (args : List String) : IO UInt32 := runWith clientResult args

end JetStreamDlq
