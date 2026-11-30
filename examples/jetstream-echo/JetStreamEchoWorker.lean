/-
  The JetStream echo worker example: a durable pull consumer drains work from
  a stream, echoes each item to the inbox its payload names, and acknowledges
  the delivery.

  ## The two addresses of a delivery

  A JetStream delivery carries two addresses and they are not interchangeable.
  Its own `subject` is where the stream stored the message.  Its `reply`
  subject is the acknowledgement address the consumer publishes `+ACK` on — it
  is not a route back to the application.  The route back travels in the work
  payload, `{"reply": "<inbox>", "body": "<text>"}`: the caller subscribes to
  that inbox before it submits the work, and this worker publishes the echo
  there.

  A delivery is acknowledged only after the echo publication succeeded.  That
  order is what keeps a lost echo visible: a delivery whose echo could not be
  published is NAKed and delivered again rather than settled.  A payload this
  worker cannot decode is terminated, because it cannot be echoed and leaving
  it unacknowledged would redeliver it forever.

  ## The stream and the consumer

  The entry point ensures the stream `ECHO` (subjects `echo.>`, limits
  retention, file storage) and then the durable pull consumer `echo-worker`
  (explicit acknowledgement, `all` delivery, filter `echo.>`, no delivery
  subject).  Each is checked with its `INFO` request first and created only
  when the server reports it missing, so a repeated run reuses the same stream
  and consumer instead of deleting state.

  The loop asks for one message per fetch and asks again only after the current
  delivery has been echoed and acknowledged, so the worker never holds messages
  it has not finished with.

  Run a JetStream broker first (`nats-server -js`), then
  `jetstream-echo-server [port]` (default 4222).  Stop it with Ctrl-C.

  This module holds the worker.  `JetStreamEchoServer.lean` is its production
  entry point, and the test-only `JetStreamEchoFaultServer.lean` is the same
  worker with a substituted echo publisher, so both run this settlement path.
-/
import NatsTransport
import Nats.JetStream.Api
import Nats.JetStream.Ack.Protocol
import Nats.JetStream.Fetch
import Lean.Data.Json

open Nats.Transport.TCP

namespace JetStreamEcho

open Lean
open Nats.JetStream

/-- The work a caller submits: the application inbox to answer on and the body
to echo.

The reply subject travels in the payload because a delivery's own `reply`
subject is already its acknowledgement address. -/
structure Work where
  /-- The application inbox the caller subscribed to. -/
  reply : String
  /-- The text to echo back. -/
  body : String
  deriving Repr, DecidableEq, BEq

namespace Work

/-- Decode a work payload, naming the member that is wrong.

Only the two members this worker acts on are read; a member it does not model
is ignored.  A present member with the wrong type is a refusal rather than a
default, so a payload that cannot be echoed is not guessed at. -/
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

/-! ## The stream and the consumer -/

/-- The stream the example reads work from.

Retention is `limits` and every limit is unlimited, so a delivered message
stays until the consumer acknowledges it.  Storage is `file`: the stream and the
durable consumer keep their state for as long as the broker's store directory
does, and the repository's harness gives the broker a temporary store directory
it removes afterwards. -/
def echoStream : StreamConfig where
  name := "ECHO"
  subjects := #["echo.>"]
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

/-- The durable pull consumer the worker drains.

`explicit` acknowledgement means each delivery is settled by the `+ACK` the
worker publishes on its `reply` subject; `all` delivery starts at the first
stored message; the filter is the stream's whole subject space; and no delivery
subject makes the consumer pull-based, so messages arrive only on a fetch.  A
30-second acknowledgement wait is the server's default made explicit: a
delivery that is neither acknowledged nor NAKed is redelivered after it. -/
def echoConsumer : ConsumerConfig where
  name := some "echo-worker"
  durable_name := some "echo-worker"
  ack_policy := .explicit
  deliver_policy := .all
  opt_start_seq := none
  opt_start_time := none
  ack_wait := some 30_000_000_000
  max_deliver := none
  replay_policy := .instant
  filter_subject := some "echo.>"
  deliver_subject := none
  deliver_group := none
  max_ack_pending := none
  max_waiting := none

/-- The pull request the worker sends: one message, with a one-second server
wait so an idle consumer answers regularly instead of holding the request. -/
def pullRequest : Fetch.FetchRequest where
  batch := 1
  expires := some 1_000_000_000

/-! ## Administration -/

/-- A JetStream API error in words: its code and, when the server sent one,
its description. -/
def describe (error : ApiError) : String :=
  match error.description with
  | some description => s!"{error.code} ({description})"
  | none => toString error.code

/-- Send one administration request and return the reply's text.

The request is an ordinary `Client.request`: the server answers on the inbox
that request named, and the answer's payload is the JSON text the typed
decoder reads. -/
def exchange (client : Client) (subject : String) (body : Json) (timeoutMs : Nat) :
    IO (Except String String) := do
  match ← client.request subject body.compress.toUTF8 timeoutMs with
  | .error error => return .error s!"the request on {subject} was refused: {error.message}"
  | .ok (.ok answer) =>
    match Nats.Wire.viewText? answer.payload with
    | some text => return .ok text
    | none => return .error s!"the answer on {subject} is not UTF-8 text"
  | .ok (.error reason) => return .error s!"no answer on {subject}: {repr reason}"

/-- Ensure the `ECHO` stream exists.

`STREAM.INFO` decides: a stream description means the stream is already there
and nothing is written, and only the server's 404 creates it.  That is what
makes a repeated run idempotent, and it is why the worker never deletes the
stream's state to start over. -/
def ensureStream (client : Client) : IO (Except String Unit) := do
  let request ←
    match Api.Stream.InfoRequest.make? "ECHO" none with
    | .ok request => pure request
    | .error message => return .error message
  match ← exchange client request.subject (Api.Stream.InfoRequest.body request) 5000 with
  | .error message => return .error message
  | .ok text =>
    match Api.Stream.InfoResult.ofJsonString? text with
    | .error message => return .error s!"could not decode the ECHO stream info: {message}"
    | .ok (.ok _) => return .ok ()
    | .ok (.error apiError) =>
      if apiError.code != 404 then
        return .error s!"the ECHO stream info failed: {describe apiError}"
      let create ←
        match Api.Stream.CreateRequest.make? "ECHO" echoStream with
        | .ok create => pure create
        | .error message => return .error message
      match ← exchange client create.subject (Api.Stream.CreateRequest.body create) 5000 with
      | .error message => return .error message
      | .ok createdText =>
        match Api.Stream.CreateResult.ofJsonString? createdText with
        | .error message =>
          return .error s!"could not decode the ECHO stream creation: {message}"
        | .ok (.ok _) => return .ok ()
        | .ok (.error createError) =>
          return .error s!"could not create the ECHO stream: {describe createError}"

/-- Ensure the durable pull consumer `echo-worker` exists.

As with the stream, `CONSUMER.INFO` decides and a 404 is the only case that
creates, so the consumer's delivery position survives a restart of the worker. -/
def ensureConsumer (client : Client) : IO (Except String Unit) := do
  let request ←
    match Api.Consumer.InfoRequest.make? "ECHO" "echo-worker" with
    | .ok request => pure request
    | .error message => return .error message
  match ← exchange client request.subject (Api.Consumer.InfoRequest.body request) 5000 with
  | .error message => return .error message
  | .ok text =>
    match Api.Consumer.InfoResult.ofJsonString? text with
    | .error message =>
      return .error s!"could not decode the echo-worker consumer info: {message}"
    | .ok (.ok _) => return .ok ()
    | .ok (.error apiError) =>
      if apiError.code != 404 then
        return .error s!"the echo-worker consumer info failed: {describe apiError}"
      let create ←
        match Api.Consumer.CreateRequest.make? "ECHO" "echo-worker" "ECHO" echoConsumer with
        | .ok create => pure create
        | .error message => return .error message
      match ← exchange client create.subject (Api.Consumer.CreateRequest.body create) 5000 with
      | .error message => return .error message
      | .ok createdText =>
        match Api.Consumer.CreateResult.ofJsonString? createdText with
        | .error message =>
          return .error s!"could not decode the echo-worker consumer creation: {message}"
        | .ok (.ok _) => return .ok ()
        | .ok (.error createError) =>
          return .error s!"could not create the echo-worker consumer: {describe createError}"

/-! ## Serving -/

/-- Publish one acknowledgement command on a delivery's acknowledgement subject. -/
def acknowledge (client : Client) (subject : String) (kind : Ack.AckKind) :
    IO (Except String Unit) := do
  match ← client.publish subject (Ack.AckKind.body kind) with
  | .ok () => return .ok ()
  | .error error =>
    return .error s!"publishing the acknowledgement on {subject} failed: {error.message}"

/-- Read the work a delivery carries. -/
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

/-- Publish one echo on the inbox the work payload names, reporting the
transport's typed refusal.

The production worker publishes through its own client (`clientEcho`); a
test-only build substitutes a publisher that refuses, so the settlement below
has one implementation under both. -/
abbrev EchoPublish := String → ByteArray → IO (Except ClientError Unit)

/-- Publish an echo through the client the worker is connected with. -/
def clientEcho (client : Client) : EchoPublish :=
  fun subject payload => client.publish subject payload

/-- Echo one delivery to the inbox its payload names and acknowledge it.

The order is the contract: the echo publication succeeds first, and only then
is the delivery acknowledged on its own `reply` subject.  A failed echo
publication is NAKed so the consumer delivers the work again.  A payload that
is not work is terminated rather than acknowledged, because there is nothing to
echo and a silent acknowledgement would lose the message.

The echo goes through `echo`, so the one path settles both a publication the
broker receives and one that the publisher refuses. -/
def echoDelivery (client : Client) (echo : EchoPublish) (message : Nats.Msg) :
    IO (Except String Unit) := do
  let some ackSubject := message.reply >>= Nats.Wire.viewText?
    | return .error "the delivery carries no acknowledgement subject"
  match decodeWork message with
  | .error problem =>
    IO.eprintln s!"jetstream echo: dropping a delivery that is not work: {problem}"
    acknowledge client ackSubject .term
  | .ok work =>
    match ← echo work.reply work.body.toUTF8 with
    | .error error =>
      IO.eprintln s!"jetstream echo: publishing the echo on {work.reply} failed: {error.message}"
      acknowledge client ackSubject .nak
    | .ok () =>
      IO.println s!"echoed {work.body.toUTF8.size} bytes on {work.reply}"
      (← IO.getStdout).flush
      acknowledge client ackSubject .ack

/-- Serve deliveries until the client ends or a delivery cannot be handled.

One fetch, one delivery, one echo, one acknowledgement, then the next fetch: a
batch that ended without a message (no messages available, the server's
one-second wait expiring) simply asks again. -/
partial def serve (client : Client) (echo : EchoPublish) : IO UInt32 := do
  match ← client.fetch "ECHO" "echo-worker" pullRequest 5000 with
  | .error error =>
    IO.eprintln s!"jetstream echo: the fetch from ECHO/echo-worker failed: {error.message}"
    return 1
  | .ok batch =>
    match batch.messages with
    | [] =>
      match batch.status with
      | some (.consumerDeleted _) =>
        IO.eprintln "jetstream echo: the echo-worker consumer was deleted"
        return 1
      | _ => serve client echo
    | message :: _ =>
      match ← echoDelivery client echo message with
      | .ok () => serve client echo
      | .error error =>
        IO.eprintln s!"jetstream echo: {error}"
        return 1

/-- The port the first argument names, or 4222. -/
def portOf (args : List String) : UInt16 :=
  ((args.head?.bind String.toNat?).getD 4222).toUInt16

/-- Connect, ensure the stream and consumer, and serve deliveries through the
publisher.

The production worker passes `clientEcho`, so an echo is its client's own
`publish`; a test-only build passes a publisher that refuses deterministically
while everything below — the stream, the consumer, the decode, the settlement
order — stays this one implementation.

The first argument is the port; anything unparseable means the default. -/
def runWith (publisher : Client → EchoPublish) (args : List String) : IO UInt32 := do
  let port := portOf args
  match ← start { host := "127.0.0.1", port } with
  | .error error =>
    IO.eprintln s!"could not connect to nats://127.0.0.1:{port}: {error.message}"
    return 1
  | .ok client =>
    match ← ensureStream client with
    | .error error =>
      IO.eprintln s!"could not ensure the ECHO stream: {error}"
      let _ ← client.close
      return 1
    | .ok () =>
      match ← ensureConsumer client with
      | .error error =>
        IO.eprintln s!"could not ensure the echo-worker consumer: {error}"
        let _ ← client.close
        return 1
      | .ok () =>
        IO.println s!"jetstream echo worker on nats://127.0.0.1:{port}: stream ECHO, durable pull consumer echo-worker; Ctrl-C to stop"
        (← IO.getStdout).flush
        serve client (publisher client)

/-- Connect, ensure the stream and consumer, and serve deliveries.

The first argument is the port; anything unparseable means the default. -/
def run (args : List String) : IO UInt32 := runWith clientEcho args

end JetStreamEcho
