/-
  The JetStream dead-letter example's shared values: the work payload, the
  stream and durable push consumer, the dedupe-key reader, the failure text,
  and the administration exchanges that ensure the stream and consumer.

  ## The route

  The caller submits work on `dlq.work.push` and names an application inbox in
  the payload.  The example's durable push consumer reads that subject, and the
  server delivers to `dlq.deliver.push`, which is outside the stream's subjects,
  so a delivery is not stored as new work.  The service runs through
  `Nats.JetStream.Service.Policy`: a delivery carrying an `Idempotency-Key`
  header is recorded when it settles, so a later delivery with the same key is
  settled without a second handler invocation.  A handler that raises is retried
  with a delay, and an exhausted delivery is published on `policy.dlq` as the
  policy's `DeadLetter` payload, carrying the failure text and the attempt
  count.

  ## The work payload

  A delivery's own `reply` subject is its acknowledgement address, not a route
  back to the caller.  The route back travels in the payload,
  `{"reply": "<inbox>", "body": "<text>", "fail": <boolean>}`.  `fail` is
  optional and defaults to `false`; when it is true the example's handler raises
  the example's own failure text, which the policy renders and dead-letters.

  ## The dedupe key

  The key is the `Idempotency-Key` header, not `Nats-Msg-Id`: a zero
  `duplicate_window` means the server's two-minute default, so two publications
  carrying the same `Nats-Msg-Id` would be collapsed by the server and the
  duplicate the service is supposed to detect would never be delivered.  A
  caller-named header is not the server's dedupe id, so both messages are stored
  and both are delivered — which is the situation the policy's store exists for.
-/
import NatsTransport
import Nats.JetStream.Api
import Lean.Data.Json

namespace JetStreamDlq

open Lean
open Nats.Transport.TCP
open Nats.JetStream

/-- The work a caller submits: the application inbox to answer on, the body the
service handles, and whether the example's handler should fail for it. -/
structure Work where
  /-- The application inbox the caller holds. -/
  reply : String
  /-- The text the service handles. -/
  body : String
  /-- Whether the example's handler raises for this delivery instead of
  answering it. -/
  fail : Bool := false
  deriving Repr, DecidableEq, BEq

namespace Work

/-- Encode the work payload the caller publishes. -/
def toJson (work : Work) : Json :=
  Json.mkObj
    [("reply", Json.str work.reply),
     ("body", Json.str work.body),
     ("fail", Json.bool work.fail)]

/-- Decode a work payload, naming the member that is wrong.

A member with the wrong type is refused rather than defaulted, so a payload that
cannot be answered is not guessed at; a missing `fail` member is the `false`
default the field declares. -/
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
  let fail ←
    match json.getObjVal? "fail" with
    | .ok value =>
      match value.getBool? with
      | .ok flag => pure flag
      | .error _ =>
        throw s!"the work payload member fail must be a boolean, got {value.compress}"
    | .error _ => pure false
  pure { reply, body, fail }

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

/-! ## The dedupe key -/

/-- The header the example reads its dedupe key from. -/
def idempotencyKeyField : String := "Idempotency-Key"

/-- The first value of a header field, compared by the field's own text.

The header block keeps wire order and every occurrence of a duplicate key, so
the first occurrence wins and a value that is not text is not a key. -/
def headerValue? (block : Nats.Headers.HeaderBlock) (name : String) : Option String :=
  block.fields.findSome? fun field =>
    match Nats.Wire.viewText? field.1 with
    | some key => if key = name then Nats.Wire.viewText? field.2 else none
    | none => none

/-- The dedupe key a delivery carries: its `Idempotency-Key` header, or `none`
when the delivery is not deduped. -/
def dedupeKey? (message : Nats.Msg) : Option String :=
  message.headers.bind fun block => headerValue? block idempotencyKeyField

/-! ## The failure text -/

/-- The message the example's handler raises with for a delivery it is asked to
fail. -/
def failureMessage (body : String) : String :=
  s!"the example failed the delivery for {body}"

/-- The text the policy renders into the dead letter for a failed delivery: the
raised handler's own text, rendered with `toString` exactly as the policy
renders it. -/
def failureText (body : String) : String :=
  toString (IO.userError (failureMessage body))

/-! ## The stream and the push consumer -/

/-- The name of the stream the example stores work on. -/
def dlqStreamName : String := "DLQ"

/-- The stream the example stores work on.

Retention is `limits` and every limit is unlimited.  Acknowledging a delivery
settles the consumer's pending and redelivery state; it does not delete the
stored message.  Storage is `file`: the stream and the durable consumer keep
their state for as long as the broker's store directory does. -/
def dlqStream : StreamConfig where
  name := dlqStreamName
  subjects := #["dlq.work.>"]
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

/-- The subject the push consumer's server delivers to.  It is outside the
stream's subjects, so a delivery is not stored as new work. -/
def pushDeliverySubject : String := "dlq.deliver.push"

/-- The subject the service's push consumer filters. -/
def workSubject : String := "dlq.work.push"

/-- The durable push consumer's name. -/
def pushConsumerName : String := "dlq-worker"

/-- The durable push consumer the service reads.

`explicit` acknowledgement means the policy settles each delivery by publishing
its outcome on the delivery's own reply subject.  A nonempty `deliver_subject`
makes this consumer push-based, so `max_waiting` — a pull-only setting — is
absent.  `max_deliver` is unlimited: the policy owns the attempt bound and
counts attempts from the address's delivery count, so a server-side delivery
limit must not remove the delivery first.  A 30-second acknowledgement wait is
the server's default made explicit, far above the example's retry delay. -/
def pushConsumer : ConsumerConfig where
  name := some pushConsumerName
  durable_name := some pushConsumerName
  ack_policy := .explicit
  deliver_policy := .all
  opt_start_seq := none
  opt_start_time := none
  ack_wait := some 30_000_000_000
  max_deliver := none
  replay_policy := .instant
  filter_subject := some workSubject
  deliver_subject := some pushDeliverySubject
  deliver_group := none
  max_ack_pending := none
  max_waiting := none

/-- The subject an exhausted delivery's dead letter is published on.  It is
outside the stream's subjects, so the dead letter is not stored as new work. -/
def deadLetterSubject : String := "policy.dlq"

/-! ## Administration -/

/-- A JetStream API error in words: its code and, when the server sent one, its
description. -/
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

/-- Ensure the `DLQ` stream exists.

`STREAM.INFO` decides: a stream description means the stream is already there
and nothing is written, and only the server's 404 creates it.  A repeated run
therefore reuses the stream instead of deleting state. -/
def ensureStream (client : Client) : IO (Except String Unit) := do
  let request ←
    match Api.Stream.InfoRequest.make? dlqStreamName none with
    | .ok request => pure request
    | .error message => return .error message
  match ← exchange client request.subject (Api.Stream.InfoRequest.body request) 5000 with
  | .error message => return .error message
  | .ok text =>
    match Api.Stream.InfoResult.ofJsonString? text with
    | .error message => return .error s!"could not decode the DLQ stream info: {message}"
    | .ok (.ok _) => return .ok ()
    | .ok (.error apiError) =>
      if apiError.code != 404 then
        return .error s!"the DLQ stream info failed: {describe apiError}"
      let create ←
        match Api.Stream.CreateRequest.make? dlqStreamName dlqStream with
        | .ok create => pure create
        | .error message => return .error message
      match ← exchange client create.subject (Api.Stream.CreateRequest.body create) 5000 with
      | .error message => return .error message
      | .ok createdText =>
        match Api.Stream.CreateResult.ofJsonString? createdText with
        | .error message =>
          return .error s!"could not decode the DLQ stream creation: {message}"
        | .ok (.ok _) => return .ok ()
        | .ok (.error createError) =>
          return .error s!"could not create the DLQ stream: {describe createError}"

/-- Ensure the durable push consumer `dlq-worker` exists on the `DLQ` stream.

As with the stream, `CONSUMER.INFO` decides and a 404 is the only case that
creates, so the consumer's delivery position survives a restart of the
service. -/
def ensurePushConsumer (client : Client) : IO (Except String Unit) := do
  let request ←
    match Api.Consumer.InfoRequest.make? dlqStreamName pushConsumerName with
    | .ok request => pure request
    | .error message => return .error message
  match ← exchange client request.subject (Api.Consumer.InfoRequest.body request) 5000 with
  | .error message => return .error message
  | .ok text =>
    match Api.Consumer.InfoResult.ofJsonString? text with
    | .error message =>
      return .error s!"could not decode the {pushConsumerName} consumer info: {message}"
    | .ok (.ok _) => return .ok ()
    | .ok (.error apiError) =>
      if apiError.code != 404 then
        return .error s!"the {pushConsumerName} consumer info failed: {describe apiError}"
      let create ←
        match Api.Consumer.CreateRequest.make? dlqStreamName pushConsumerName dlqStreamName
          pushConsumer with
        | .ok create => pure create
        | .error message => return .error message
      match ← exchange client create.subject (Api.Consumer.CreateRequest.body create) 5000 with
      | .error message => return .error message
      | .ok createdText =>
        match Api.Consumer.CreateResult.ofJsonString? createdText with
        | .error message =>
          return .error s!"could not decode the {pushConsumerName} consumer creation: {message}"
        | .ok (.ok _) => return .ok ()
        | .ok (.error createError) =>
          return .error s!"could not create the {pushConsumerName} consumer: \
            {describe createError}"

/-! ## Publishing a result -/

/-- Publish a result on a subject the service itself names, reporting the
transport's typed refusal.

A service publishes through its own client; a test-only build can substitute a
publisher that refuses deterministically, so both run the same receive and
settlement path.  The subject is the caller's inbox for an answer and the
dead-letter subject for a dead letter, so the same surface carries both. -/
abbrev ResultPublish := String → ByteArray → IO (Except ClientError Unit)

/-- Publish a result through the client the service is connected with. -/
def clientResult (client : Client) : ResultPublish :=
  fun subject payload => client.publish subject payload

/-- The port the first argument names, or 4222. -/
def portOf (args : List String) : UInt16 :=
  ((args.head?.bind String.toNat?).getD 4222).toUInt16

end JetStreamDlq
