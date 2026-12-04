/-
  The queue example's worker: a durable push consumer's deliveries arrive on
  its delivery subject, and the advertised run subscribes there without a
  queue group.

  ## The consumer

  The stream `QUEUE` stores messages published on `queue.work`.  The durable
  push consumer `queue-worker` filters that subject and names the delivery
  subject `queue.deliver`, which the stream's subjects do not cover, so a
  delivery is not stored as new work.  Acknowledging is explicit.

  This worker's second argument sets the consumer's `deliver_group` value, but
  that input is not an advertised grouped route: a grouped route is `Push.run`
  driven directly, with a `Push.Config` built from a consumer that names
  `deliver_group` and the caller's own `Push.Ops`.

  The worker ensures the stream and the consumer the same way the service
  example does: `STREAM.INFO` and `CONSUMER.INFO` decide, and only the server's
  404 creates.  A broker store that already holds the consumer keeps its
  existing definition, including its group, so a fresh store is what starts
  over after changing the group.

  ## Where the runtime is driven

  `JetStreamQueueTransport.pushConfigOf` maps the consumer's own settings —
  its delivery subject and `deliver_group` — onto `Push.Config`, and
  `JetStreamQueueTransport.pushOps` supplies the TCP operations.  The direct
  `Push.run` route is what this worker drives; the flow runtime is not used
  here.

  The handler prints the delivery's payload on stdout, flushes it, and returns
  `.ack`, so the runtime publishes one `+ACK` on the delivery's own
  acknowledgement address.  A payload that is not UTF-8 text is still handled:
  this example makes no claim about the payload's shape, so it reports the byte
  count instead of refusing the delivery.
-/
import JetStreamQueueTransport
import Nats.JetStream.Api

namespace JetStreamQueue

open Nats.Transport.TCP
open Nats.JetStream
open Nats.JetStream.Runtime

/-- The stream the example stores work on. -/
def streamName : String := "QUEUE"

/-- The subject a worker's work is published on. -/
def workSubject : String := "queue.work"

/-- The subject the consumer's deliveries arrive on, outside the stream's
subjects. -/
def deliverySubject : String := "queue.deliver"

/-- The durable push consumer's name. -/
def consumerName : String := "queue-worker"

/-- The acknowledgement wait the consumer names, in nanoseconds: the server's
30-second default made explicit. -/
def acknowledgementWaitNs : Nat := 30_000_000_000

/-- The stream the example stores work on.

Retention is `limits` and every limit is unlimited.  Acknowledging a delivery
settles the consumer's pending and redelivery state; it does not delete the
stored message, which remains in the stream and subject to the stream's
limits.  Storage is `file`, so the stream and the durable consumer keep their
state for as long as the broker's store directory does. -/
def queueStream : StreamConfig where
  name := streamName
  subjects := #[workSubject]
  retention := .limits
  storage := .file
  max_consumers := -1
  max_msgs := -1
  max_msgs_per_subject := -1
  max_bytes := -1
  max_age := 0
  max_msg_size := -1
  discard := .old
  num_replicas := 1
  no_ack := false
  duplicate_window := 0

/-- The durable push consumer the worker reads.

`explicit` acknowledgement means the runtime settles each delivery by
publishing the handler's outcome on the delivery's own reply subject.  A
nonempty `deliver_subject` makes this consumer push-based.  The group is
taken from the worker's second argument, and `none` names no group.  The
filter is the example's one work subject, so a delivery is not stored as
new work. -/
def queueConsumer (group : Option String) : ConsumerConfig where
  name := some consumerName
  durable_name := some consumerName
  ack_policy := .explicit
  deliver_policy := .all
  opt_start_seq := none
  opt_start_time := none
  ack_wait := some acknowledgementWaitNs
  max_deliver := none
  replay_policy := .instant
  filter_subject := some workSubject
  deliver_subject := some deliverySubject
  deliver_group := group
  max_ack_pending := none
  max_waiting := none

/-- A JetStream API error in words: its code and, when the server sent one,
its description. -/
def describe (error : ApiError) : String :=
  match error.description with
  | some description => s!"{error.code} ({description})"
  | none => toString error.code

/-- Send one administration request and return the reply's text. -/
def exchange (client : Client) (subject : String) (body : Lean.Json)
    (timeoutMs : Nat) : IO (Except String String) := do
  match ← client.request subject body.compress.toUTF8 timeoutMs with
  | .error error => return .error s!"the request on {subject} was refused: {error.message}"
  | .ok (.ok answer) =>
    match Nats.Wire.viewText? answer.payload with
    | some text => return .ok text
    | none => return .error s!"the answer on {subject} is not UTF-8 text"
  | .ok (.error reason) => return .error s!"no answer on {subject}: {repr reason}"

/-- Ensure the `QUEUE` stream exists.

`STREAM.INFO` decides: a stream description means the stream is already there
and nothing is written, and only the server's 404 creates it. -/
def ensureStream (client : Client) : IO (Except String Unit) := do
  let request ←
    match Api.Stream.InfoRequest.make? streamName none with
    | .ok request => pure request
    | .error message => return .error message
  match ← exchange client request.subject (Api.Stream.InfoRequest.body request) 5000 with
  | .error message => return .error message
  | .ok text =>
    match Api.Stream.InfoResult.ofJsonString? text with
    | .error message => return .error s!"could not decode the QUEUE stream info: {message}"
    | .ok (.ok _) => return .ok ()
    | .ok (.error apiError) =>
      if apiError.code != 404 then
        return .error s!"the QUEUE stream info failed: {describe apiError}"
      let create ←
        match Api.Stream.CreateRequest.make? streamName queueStream with
        | .ok create => pure create
        | .error message => return .error message
      match ← exchange client create.subject (Api.Stream.CreateRequest.body create) 5000 with
      | .error message => return .error message
      | .ok createdText =>
        match Api.Stream.CreateResult.ofJsonString? createdText with
        | .error message =>
          return .error s!"could not decode the QUEUE stream creation: {message}"
        | .ok (.ok _) => return .ok ()
        | .ok (.error createError) =>
          return .error s!"could not create the QUEUE stream: {describe createError}"

/-- Ensure the durable push consumer exists.

As with the stream, `CONSUMER.INFO` decides and a 404 is the only case that
creates, so a store's existing consumer definition is reused rather than
replaced. -/
def ensureConsumer (client : Client) (group : Option String) :
    IO (Except String Unit) := do
  let request ←
    match Api.Consumer.InfoRequest.make? streamName consumerName with
    | .ok request => pure request
    | .error message => return .error message
  match ← exchange client request.subject (Api.Consumer.InfoRequest.body request) 5000 with
  | .error message => return .error message
  | .ok text =>
    match Api.Consumer.InfoResult.ofJsonString? text with
    | .error message =>
      return .error s!"could not decode the {consumerName} consumer info: {message}"
    | .ok (.ok _) => return .ok ()
    | .ok (.error apiError) =>
      if apiError.code != 404 then
        return .error s!"the {consumerName} consumer info failed: {describe apiError}"
      let create ←
        match Api.Consumer.CreateRequest.make? streamName consumerName streamName
            (queueConsumer group) with
        | .ok create => pure create
        | .error message => return .error message
      match ← exchange client create.subject (Api.Consumer.CreateRequest.body create) 5000 with
      | .error message => return .error message
      | .ok createdText =>
        match Api.Consumer.CreateResult.ofJsonString? createdText with
        | .error message =>
          return .error s!"could not decode the {consumerName} consumer creation: {message}"
        | .ok (.ok _) => return .ok ()
        | .ok (.error createError) =>
          return .error s!"could not create the {consumerName} consumer: {describe createError}"

/-- Handle one delivery: report it on stdout and accept it.

The flush completes before `.ack` is returned, so the runtime's settlement
follows the report rather than racing it. -/
def handleDelivery (message : Nats.Msg) (_address : Option Ack.AckAddress) :
    IO Push.Outcome := do
  let body :=
    match Nats.Wire.viewText? message.payload with
    | some text => text
    | none => s!"<{message.payload.size} non-text bytes>"
  IO.println s!"handled {body}"
  (← IO.getStdout).flush
  return .ack

/-- A push-loop failure in words. -/
def describeFailure : Push.Failure ClientError → String
  | .transport error => s!"the transport refused an operation: {error.message}"
  | .handler message => s!"a handler raised: {message}"
  | .missingAcknowledgementAddress =>
    "a delivery carried no acknowledgement address, so no settlement could be published"

/-- The group the second argument names: absent or empty is no group. -/
def groupOf (args : List String) : Option String :=
  match args.drop 1 with
  | group :: _ => if group.isEmpty then none else some group
  | [] => none

/-- The port the first argument names, or 4222. -/
def portOf (args : List String) : UInt16 :=
  ((args.head?.bind String.toNat?).getD 4222).toUInt16

/-- Serve push deliveries until the subscription ends or the loop fails. -/
def serve (client : Client) (group : Option String) : IO UInt32 := do
  match pushConfigOf (queueConsumer group) with
  | .error message =>
    IO.eprintln s!"jetstream queue: {message}"
    return 1
  | .ok config =>
    match ← Push.run pushOps client config handleDelivery with
    | .ok () => return 0
    | .error failure =>
      IO.eprintln s!"jetstream queue: {describeFailure failure}"
      return 1

/-- The group in words, for the worker's startup line.  The advertised run
takes the subject-only subscription; a supplied group is stated as not
independently supported or verified by JQ1, whose grouped claim is the direct
`Push.run` route rather than this worker's adapter. -/
def groupLabel : Option String → String
  | some group =>
    s!"grouped mode (queue group {group}) is not independently supported or \
      verified by JQ1; JQ1 covers direct Push.run instead"
  | none => "no queue group, the subject-only subscription"

/-- Connect, ensure the stream and the consumer, and serve deliveries.

The first argument is the port; the second, when present, sets the consumer's
`deliver_group`.  The advertised run names no group and takes the subject-only
subscription; a grouped route is `Push.run` driven directly with the caller's
own `Push.Config` and `Push.Ops`. -/
def run (args : List String) : IO UInt32 := do
  let port := portOf args
  let group := groupOf args
  match ← start { host := "127.0.0.1", port } with
  | .error error =>
    IO.eprintln s!"could not connect to nats://127.0.0.1:{port}: {error.message}"
    return 1
  | .ok client =>
    match ← ensureStream client with
    | .error error =>
      IO.eprintln s!"could not ensure the QUEUE stream: {error}"
      let _ ← client.close
      return 1
    | .ok () =>
      match ← ensureConsumer client group with
      | .error error =>
        IO.eprintln s!"could not ensure the {consumerName} consumer: {error}"
        let _ ← client.close
        return 1
      | .ok () =>
        IO.println s!"jetstream queue worker on nats://127.0.0.1:{port}: \
          stream {streamName}, durable push consumer {consumerName} on \
          {deliverySubject}, {groupLabel group}; Ctrl-C to stop"
        (← IO.getStdout).flush
        serve client group

end JetStreamQueue
