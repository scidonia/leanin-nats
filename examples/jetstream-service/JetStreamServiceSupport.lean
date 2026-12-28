/-
  The JetStream service example's shared values: the work payload, the stream
  and consumer configuration, and the administration exchanges that ensure
  them.

  ## One stream, one consumer per delivery mode

  The caller submits work on a stream subject and names an application inbox in
  the payload.  A service reads the work through one consumer and answers on
  that inbox.  JetStream keeps one delivery mode per consumer: a consumer with a
  `deliver_subject` is push-based and the server delivers to that subject, while
  a consumer without one is pull-based and a batch arrives only when a fetch
  asks for it.  The two modes therefore need two durable consumers on the one
  stream.  Each mode's work subject is its consumer's filter, so a consumer
  reads only the work submitted for its mode: the push consumer reads
  `service.work.push` and the pull consumer reads `service.work.pull`.  A pull
  consumer also bounds the fetch requests the server may hold waiting for it
  with `max_waiting`, which has no meaning for a push consumer.

  The push delivery subject is `service.deliver.push`, which the stream's
  subjects (`service.work.>`) do not cover.  A push consumer's delivery is a
  publication on that subject; if the stream captured it, the delivery would be
  stored as new work and the consumer would read its own output.

  ## The work payload

  A delivery's own `reply` subject is its acknowledgement address, not a route
  back to the caller.  The route back travels in the payload,
  `{"reply": "<inbox>", "body": "<text>"}`: the caller names an inbox it holds
  and the service publishes the result there.  Only the two members this
  example acts on are read; a member that is present with the wrong type is a
  refusal rather than a default.
-/
import TransportBridge
import Nats.JetStream.Api
import Lean.Data.Json

namespace JetStreamService

open Lean
open TransportBridge
open Nats.JetStream

/-- The work a caller submits: the application inbox to answer on and the body
the service handles. -/
structure Work where
  /-- The application inbox the caller holds. -/
  reply : String
  /-- The text the service handles. -/
  body : String
  deriving Repr, DecidableEq, BEq

namespace Work

/-- Encode the work payload the caller publishes. -/
def toJson (work : Work) : Json :=
  Json.mkObj [("reply", Json.str work.reply), ("body", Json.str work.body)]

/-- Decode a work payload, naming the member that is wrong.

A member with the wrong type is refused rather than defaulted, so a payload
that cannot be answered is not guessed at. -/
def ofJson? (json : Json) : Except String Work := do
  match json.getObj? with
  | .ok _ => pure ()
  | .error _ => throw s!"the work payload must be a JSON object; got {json.compress}"
  let reply ←
    match json.getObjVal? "reply" with
    | .ok value =>
      match value.getStr? with
      | .ok reply => pure reply
      | .error _ =>
        throw s!"the work payload member reply must be a string, got {value.compress}"
    | .error _ => throw "the work payload has no member reply"
  let body ←
    match json.getObjVal? "body" with
    | .ok value =>
      match value.getStr? with
      | .ok body => pure body
      | .error _ =>
        throw s!"the work payload member body must be a string, got {value.compress}"
    | .error _ => throw "the work payload has no member body"
  pure { reply, body }

end Work

/-- Read the work a delivery carries, naming what could not be read. -/
def decodeWork (message : Nats.Msg) : Except String Work := do
  let text ←
    match Nats.Wire.viewText? message.payload with
    | some text => pure text
    | none => throw "the delivery payload is not UTF-8 text"
  let json ←
    match Json.parse text with
    | .ok json => pure json
    | .error message => throw s!"the delivery payload is not JSON: {message}"
  Work.ofJson? json

/-! ## The stream and the consumers -/

/-- The name of the stream the example stores work on. -/
def serviceStreamName : String := "SERVICE"

/-- The stream the example stores work on.

Retention is `limits` and every limit is unlimited.  Acknowledging a delivery
settles the consumer's pending and redelivery state; it does not delete the
stored message, which remains in the stream and subject to the stream's limits.
Storage is `file`: the stream and the durable consumers keep their state for as
long as the broker's store directory does. -/
def serviceStream : StreamConfig where
  name := serviceStreamName
  subjects := #["service.work.>"]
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

/-- The subject the push service's consumer delivers to.  It is outside the
stream's subjects, so a delivery is not stored as new work. -/
def pushDeliverySubject : String := "service.deliver.push"

/-- The durable push consumer the push service reads.

`explicit` acknowledgement means the runtime settles each delivery by publishing
the handler's outcome on the delivery's own reply subject.  A nonempty
`deliver_subject` makes this consumer push-based, so `max_waiting` — a pull-only
setting — is absent.  The filter is the push mode's work subject, so the pull
consumer's work is not delivered here.  A 30-second acknowledgement wait is the
server's default made explicit. -/
def pushConsumer : ConsumerConfig where
  name := some "push-worker"
  durable_name := some "push-worker"
  ack_policy := .explicit
  deliver_policy := .all
  opt_start_seq := none
  opt_start_time := none
  ack_wait := some 30_000_000_000
  max_deliver := none
  replay_policy := .instant
  filter_subject := some "service.work.push"
  deliver_subject := some pushDeliverySubject
  deliver_group := none
  max_ack_pending := none
  max_waiting := none

/-- The durable pull consumer's name. -/
def pullConsumerName : String := "pull-worker"

/-- The pull consumer's bound on fetch requests the server may hold waiting. -/
def pullMaxWaiting : Int := 4

/-- The durable pull consumer the pull service reads.

`explicit` acknowledgement means the runtime settles each delivery by publishing
the handler's outcome on the delivery's own reply subject.  No
`deliver_subject` makes this consumer pull-based, so a delivery arrives only in
answer to a fetch, and `max_waiting` bounds the fetch requests the server may
hold waiting for it.  The filter is the pull mode's work subject, so the push
consumer's work is not delivered here.  A 30-second acknowledgement wait is the
server's default made explicit. -/
def pullConsumer : ConsumerConfig where
  name := some pullConsumerName
  durable_name := some pullConsumerName
  ack_policy := .explicit
  deliver_policy := .all
  opt_start_seq := none
  opt_start_time := none
  ack_wait := some 30_000_000_000
  max_deliver := none
  replay_policy := .instant
  filter_subject := some "service.work.pull"
  deliver_subject := none
  deliver_group := none
  max_ack_pending := none
  max_waiting := some pullMaxWaiting

/-! ## Administration -/

/-- A JetStream API error in words: its code and, when the server sent one,
its description. -/
def describe (error : ApiError) : String :=
  match error.description with
  | some description => s!"{error.code} ({description})"
  | none => toString error.code

/-- Send one administration request and return the reply's text. -/
def exchange (client : Client) (subject : String) (body : Json) (timeoutMs : Nat) :
    IO (Except String String) := do
  match ← client.request subject body.compress.toUTF8 timeoutMs with
  | .error error => return .error s!"the request on {subject} was refused: {error.message}"
  | .ok (.ok answer) =>
    match Nats.Wire.viewText? answer.payload with
    | some text => return .ok text
    | none => return .error s!"the answer on {subject} is not UTF-8 text"
  | .ok (.error reason) => return .error s!"no answer on {subject}: {repr reason}"

/-- Ensure the `SERVICE` stream exists.

`STREAM.INFO` decides: a stream description means the stream is already there
and nothing is written, and only the server's 404 creates it.  A repeated run
therefore reuses the stream instead of deleting state. -/
def ensureStream (client : Client)
    (apiPrefix : Nats.JetStream.ApiPrefix := .default) :
    IO (Except String Unit) := do
  let request ←
    match Api.Stream.InfoRequest.make? "SERVICE" none apiPrefix with
    | .ok request => pure request
    | .error message => return .error message
  match ← exchange client request.subject (Api.Stream.InfoRequest.body request) 5000 with
  | .error message => return .error message
  | .ok text =>
    match Api.Stream.InfoResult.ofJsonString? text with
    | .error message => return .error s!"could not decode the SERVICE stream info: {message}"
    | .ok (.ok _) => return .ok ()
    | .ok (.error apiError) =>
      if apiError.code != 404 then
        return .error s!"the SERVICE stream info failed: {describe apiError}"
      let create ←
        match Api.Stream.CreateRequest.make? "SERVICE" serviceStream apiPrefix with
        | .ok create => pure create
        | .error message => return .error message
      match ← exchange client create.subject (Api.Stream.CreateRequest.body create) 5000 with
      | .error message => return .error message
      | .ok createdText =>
        match Api.Stream.CreateResult.ofJsonString? createdText with
        | .error message =>
          return .error s!"could not decode the SERVICE stream creation: {message}"
        | .ok (.ok _) => return .ok ()
        | .ok (.error createError) =>
          return .error s!"could not create the SERVICE stream: {describe createError}"

/-- Ensure one durable consumer exists on the `SERVICE` stream.

As with the stream, `CONSUMER.INFO` decides and a 404 is the only case that
creates, so the consumer's delivery position survives a restart of the
service. -/
private def ensureConsumerNamed (client : Client) (name : String)
    (config : ConsumerConfig)
    (apiPrefix : Nats.JetStream.ApiPrefix := .default) :
    IO (Except String Unit) := do
  let request ←
    match Api.Consumer.InfoRequest.make? serviceStreamName name apiPrefix with
    | .ok request => pure request
    | .error message => return .error message
  match ← exchange client request.subject (Api.Consumer.InfoRequest.body request) 5000 with
  | .error message => return .error message
  | .ok text =>
    match Api.Consumer.InfoResult.ofJsonString? text with
    | .error message =>
      return .error s!"could not decode the {name} consumer info: {message}"
    | .ok (.ok _) => return .ok ()
    | .ok (.error apiError) =>
      if apiError.code != 404 then
        return .error s!"the {name} consumer info failed: {describe apiError}"
      let create ←
        match Api.Consumer.CreateRequest.make? serviceStreamName name serviceStreamName
          config apiPrefix with
        | .ok create => pure create
        | .error message => return .error message
      match ← exchange client create.subject (Api.Consumer.CreateRequest.body create) 5000 with
      | .error message => return .error message
      | .ok createdText =>
        match Api.Consumer.CreateResult.ofJsonString? createdText with
        | .error message =>
          return .error s!"could not decode the {name} consumer creation: {message}"
        | .ok (.ok _) => return .ok ()
        | .ok (.error createError) =>
          return .error s!"could not create the {name} consumer: {describe createError}"

/-- Ensure the durable push consumer `push-worker` exists. -/
def ensurePushConsumer (client : Client)
    (apiPrefix : Nats.JetStream.ApiPrefix := .default) :
    IO (Except String Unit) :=
  ensureConsumerNamed client "push-worker" pushConsumer apiPrefix

/-- Ensure the durable pull consumer `pull-worker` exists. -/
def ensurePullConsumer (client : Client)
    (apiPrefix : Nats.JetStream.ApiPrefix := .default) :
    IO (Except String Unit) :=
  ensureConsumerNamed client pullConsumerName pullConsumer apiPrefix

/-- The work subject a delivery mode names, or `none` for a mode this example
does not serve.  The two consumers' filters are these two subjects, so the
selected work reaches exactly the matching consumer. -/
def workSubject? : String → Option String
  | "push" => some "service.work.push"
  | "pull" => some "service.work.pull"
  | _ => none

/-! ## Serving shared by both services -/

/-- Publish a result on the application inbox a work payload names, reporting
the transport's typed refusal.

A service publishes through its own client; a test-only build can substitute a
publisher that refuses deterministically, so both run the same receive and
settlement path. -/
abbrev ResultPublish := String → ByteArray → IO (Except ClientError Unit)

/-- Publish a result through the client the service is connected with. -/
def clientResult (client : Client) : ResultPublish :=
  fun subject payload => client.publish subject payload

/-- The port the first argument names, or 4222. -/
def portOf (args : List String) : UInt16 :=
  ((args.head?.bind String.toNat?).getD 4222).toUInt16

end JetStreamService
