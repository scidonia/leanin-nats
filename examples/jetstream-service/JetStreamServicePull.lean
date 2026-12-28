/-
  The JetStream service example's pull worker: a durable pull consumer holds
  work until a fetch asks for it, the worker answers each delivery on the
  application inbox the work payload names, and the service binding settles the
  delivery by publishing the handler's outcome on its acknowledgement subject.

  ## The pull loop, through the binding

  The consumer carries no `deliver_subject`, so the server delivers nothing on
  its own: a batch arrives only in answer to a fetch.  The binding runs the pull
  runtime over the consumer's delivered spec, so the runtime keeps an in-flight
  window filled, issues one fetch at a time for the free capacity, and handles
  the deliveries concurrently.  A slot is held until the handler has returned
  and its settlement publication has completed, so the window is a bound on
  unsettled work rather than on fetches alone.

  The consumer's `max_waiting` bounds the fetch requests the server may hold
  waiting for it.  The runtime issues one fetch at a time, so that bound is not
  what paces this worker; it keeps a burst of waiting requests, such as one
  from another instance sharing the durable, from piling up at the server.

  ## Where the answer goes, and when the delivery is settled

  A delivery carries two addresses.  Its own `subject` is where the stream
  stored the work, and its `reply` subject is the acknowledgement address the
  runtime publishes the settlement on.  Neither is a route back to the caller.
  The caller's inbox travels in the payload, `{"reply": "<inbox>", "body":
  "<text>"}`, and the worker answers there.

  The handler returns `Reply.answer`, so the binding publishes the answer
  before the loop publishes `+ACK` on the delivery's own raw acknowledgement
  subject.  A refused answer publication is reported and settles `-NAK`; this
  pull refusal route is not covered by the example's real-broker scenarios.  A
  payload that is not work is terminated, because there is nothing to answer
  and leaving it unacknowledged would redeliver it forever.

  ## The loop's deadline

  The pull runtime stops at an absolute monotonic deadline and drains the work
  it already accepted.  A long-running service therefore supplies a horizon and
  starts another loop when that horizon passes; the durable consumer keeps its
  position on the server, so a restart between horizons loses no delivery.

  Run a JetStream broker first (`nats-server -js`), then
  `jetstream-service-pull-server [port]` (default 4222).  Stop it with Ctrl-C.
-/
import JetStreamServiceSupport
import JetStreamServiceTransport
import Nats.JetStream.Service

namespace JetStreamService

open Nats
open TransportBridge
open Nats.JetStream
open Nats.JetStream.Runtime

/-- The result the pull service answers with: its mode and the submitted
body. -/
def pullResult (body : String) : String := s!"pull:{body}"

/-- The delivery engine's configuration for the pull consumer.

`ackWait` is in the same monotonic millisecond unit as the transport's clock. -/
def pullDeliveryConfig : Delivery.Config where
  ackPolicy := .explicit
  ackWait := 30_000
  maxDeliver := none
  maxAckPending := none

/-- The consumer the pull service reads.  A pull consumer names no delivery
subject, so the spec carries only the delivery configuration. -/
def pullSpec : Service.Spec where
  delivery := pullDeliveryConfig

/-- The number of deliveries the pull loop holds unsettled at once.

One delivery makes each fetch complete as soon as its message arrives.  The
runtime asks for the window's free capacity and lets the request expire at the
loop's remaining deadline, so a fetch that asked for more than one would hold a
partial batch — and the work in it — until the batch filled or the request
expired.  A window of one keeps the completion pacing visible: the next fetch
starts only after the delivery's settlement has completed. -/
def pullWindow : Nat := 1

/-- How long one pull loop runs before the service starts another, in
milliseconds.

The runtime deadline is an absolute instant, so a service that outlives it
starts a fresh loop with a fresh horizon.  The durable consumer's position is
on the server, so the restart loses nothing. -/
def pullHorizonMs : Nat := 60_000

/-- Answer one delivery on the inbox its payload names, then settle it.

The binding publishes the answer before it settles the delivery, so the `+ACK`
follows the answer rather than racing it.  A payload that is not work is
settled `.term`, because there is nothing to answer and leaving it
unacknowledged would redeliver it forever. -/
def handleDelivery (message : Nats.Msg) (_address : Option Ack.AckAddress) :
    IO Service.Reply := do
  match decodeWork message with
  | .error problem =>
    IO.eprintln s!"jetstream service (pull): dropping a delivery that is not work: {problem}"
    return .settle .term
  | .ok work =>
    return .answer work.reply (pullResult work.body).toUTF8 .ack

/-- A pull-runtime failure in words. -/
def describeFailure : Pull.Failure ClientError → String
  | .transport error => s!"the transport refused an operation: {error.message}"
  | .handler message => s!"a handler raised: {message}"
  | .protocol message => message
  | .raised operation message => s!"{operation} raised: {message}"
  | .unexpectedStatus status => s!"a batch ended on an unexpected status: {repr status}"

/-- The pull binding for one run, with a horizon starting at `nowMs`: the
consumer's spec, the pull runtime over the transport's operations, the handler,
and the publication of its optional result. -/
def pullBinding (nowMs : Nat) (publishResult : ResultPublish) :
    Service.Binding Client TransportBridge.Subscription ClientError where
  spec := pullSpec
  mode :=
    .pull (pullOps serviceStreamName pullConsumerName) pullWindow
      (nowMs + pullHorizonMs)
  handler := handleDelivery
  publish := fun _ inbox body => publishResult inbox body
  onRefused := fun inbox error =>
    IO.eprintln
      s!"jetstream service (pull): publishing the result on {inbox} failed: {error.message}"

/-- Serve pull deliveries until the transport ends or the binding's run fails.

A deadline end drains the accepted work and starts another loop with a fresh
horizon.  A transport end carrying a cause is reported with that cause and
exits nonzero, because an end that names a failure is not a clean stop; a
transport end with no cause is the clean close the service reports as success. -/
partial def servePull (client : Client) (publishResult : ResultPublish) : IO UInt32 := do
  match ← Service.run (pullBinding (← IO.monoMsNow) publishResult) client with
  | .ok .deadline => servePull client publishResult
  | .ok .closed => return 0
  | .ok (.closedWith cause) =>
    IO.eprintln s!"jetstream service (pull): the transport ended: {cause}"
    return 1
  | .error (.invalidConfiguration message) =>
    IO.eprintln s!"jetstream service (pull): {message}"
    return 1
  | .error (.unsupportedOutcome outcome) =>
    IO.eprintln
      s!"jetstream service (pull): the handler chose an outcome this binding cannot settle: {repr outcome}"
    return 1
  | .error (.pull failure) =>
    IO.eprintln s!"jetstream service (pull): {describeFailure failure}"
    return 1
  | .error (.push failure) =>
    -- `run` reads this binding's pull mode, so no push failure can reach here.
    IO.eprintln
      s!"jetstream service (pull): the push runtime reported a failure in a pull binding: {repr failure}"
    return 1

/-- Connect, ensure the stream and the pull consumer, and serve deliveries.

The first argument is the port; anything unparseable means the default. -/
def runWith (publisher : Client → ResultPublish) (args : List String) : IO UInt32 := do
  let port := portOf args
  match ← start { host := "127.0.0.1", port, allowReconnect := false } with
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
      match ← ensurePullConsumer client with
      | .error error =>
        IO.eprintln s!"could not ensure the pull-worker consumer: {error}"
        let _ ← client.close
        return 1
      | .ok () =>
        IO.println s!"jetstream service (pull) on nats://127.0.0.1:{port}: \
          stream {serviceStreamName}, durable pull consumer {pullConsumerName} on \
          service.work.pull (window {pullWindow}, max_waiting {pullMaxWaiting}); \
          Ctrl-C to stop"
        (← IO.getStdout).flush
        servePull client (publisher client)

/-- Connect, ensure the stream and the pull consumer, and serve deliveries. -/
def run (args : List String) : IO UInt32 := runWith clientResult args

end JetStreamService
