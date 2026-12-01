/-
  The JetStream service example's pull worker: a durable pull consumer holds
  work until a fetch asks for it, the worker answers each delivery on the
  application inbox the work payload names, and the completion-paced pull loop
  settles the delivery by publishing the handler's outcome on its
  acknowledgement subject.

  ## Why the pull loop

  The consumer carries no `deliver_subject`, so the server delivers nothing on
  its own: a batch arrives only in answer to a fetch.  The runtime loop keeps an
  in-flight window filled, issues one fetch at a time for the free capacity, and
  handles the deliveries concurrently.  A slot is held until the handler has
  returned and its settlement publication has completed, so the window is a
  bound on unsettled work rather than on fetches alone.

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

  The handler publishes the answer and returns `.ack`; the loop then publishes
  `+ACK` on the delivery's own raw acknowledgement subject after that publication
  succeeds. A failed answer publication returns `.nak` instead of raising, and
  the loop publishes `-NAK`; this pull refusal route is not covered by the
  example's real-broker scenarios. A payload that is not work is terminated,
  because there is nothing to answer and leaving it unacknowledged would
  redeliver it forever.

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

namespace JetStreamService

open Nats
open Nats.Transport.TCP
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

The answer publication completes before `.ack` is returned, so the loop's
`+ACK` follows the answer rather than racing it.  A refused publication returns
`.nak`, which the consumer answers with a fresh delivery. -/
def handleDelivery (publishResult : ResultPublish) (_address : Ack.AckAddress)
    (message : Nats.Msg) : IO Pull.Outcome := do
  match decodeWork message with
  | .error problem =>
    IO.eprintln s!"jetstream service (pull): dropping a delivery that is not work: {problem}"
    return .term
  | .ok work =>
    match ← publishResult work.reply (pullResult work.body).toUTF8 with
    | .error error =>
      IO.eprintln
        s!"jetstream service (pull): publishing the result on {work.reply} failed: {error.message}"
      return .nak
    | .ok () =>
      IO.println s!"answered {work.body.toUTF8.size} bytes of work on {work.reply}"
      (← IO.getStdout).flush
      return .ack

/-- A pull-loop failure in words. -/
def describeFailure : Pull.Failure ClientError → String
  | .transport error => s!"the transport refused an operation: {error.message}"
  | .handler message => s!"a handler raised: {message}"
  | .protocol message => message
  | .raised operation message => s!"{operation} raised: {message}"
  | .unexpectedStatus status => s!"a batch ended on an unexpected status: {repr status}"

/-- The loop configuration for one run, with a horizon starting at `nowMs`. -/
def pullConfig (nowMs : Nat) : Pull.Config where
  delivery := pullDeliveryConfig
  window := pullWindow
  deadlineMs := nowMs + pullHorizonMs

/-- Serve pull deliveries until the transport ends or the loop fails.

A deadline end drains the accepted work and starts another loop with a fresh
horizon.  A transport end carrying a cause is reported with that cause and
exits nonzero, because an end that names a failure is not a clean stop; a
transport end with no cause is the clean close the service reports as success. -/
partial def servePull (client : Client) (publishResult : ResultPublish) : IO UInt32 := do
  match ← Pull.run (pullOps serviceStreamName pullConsumerName) client
      (pullConfig (← IO.monoMsNow)) (handleDelivery publishResult) with
  | .ok (.closed none) => return 0
  | .ok (.closed (some message)) =>
    IO.eprintln s!"jetstream service (pull): the transport ended: {message}"
    return 1
  | .ok .deadline => servePull client publishResult
  | .error failure =>
    IO.eprintln s!"jetstream service (pull): {describeFailure failure}"
    return 1

/-- Connect, ensure the stream and the pull consumer, and serve deliveries.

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
