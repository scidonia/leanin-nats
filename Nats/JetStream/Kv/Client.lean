/-
  The JetStream key-value client: bucket creation, writes, reads and deletes
  over a transport-neutral request/reply host.

  <https://docs.nats.io/nats-concepts/jetstream/key-value-store>
  <https://docs.nats.io/using-nats/developer/develop_jetstream/model_deep_dive>

  A KV bucket is the stream `KV_<bucket>` over `$KV.<bucket>.>`, so this layer
  sequences the ordinary JetStream exchanges a bucket is made of:

  * a bucket is created with `$JS.API.STREAM.CREATE.KV_<bucket>` and a minimal
    stream configuration;
  * a write is a publish to the key's `$KV.<bucket>.<key>` subject with a
    reply, and the publish acknowledgement on that reply decides whether the
    store accepted it.  A create and an update carry the expected
    last-subject-sequence header, and a delete carries the `KV-Operation: DEL`
    tombstone header;
  * a read is `$JS.API.STREAM.MSG.GET.KV_<bucket>` with `last_by_subj` set to
    the key's subject, and the response's message or its terminal API error
    decides the outcome.

  The module is transport-neutral.  A `Host` supplies one bounded
  request/reply exchange — subject, payload, timeout and optional header
  block — and returns the transport's own error type or the core's
  `Nats.RequestResult`.  The client owns the sequencing and the classification;
  a transport adapter owns the socket and the connection lifecycle.

  Every write, read and bucket create is exactly one host exchange: there is
  no retry, no implicit read before a write, and no fallback route.  A
  transport timeout, a no-responders answer and a closed client stay the
  request error the core reported rather than being turned into a broker
  outcome, and every malformed response is its own outcome rather than being
  guessed into a missing key or a conflict.
-/
import Lean.Data.Json
import Nats.Headers
import Nats.Request
import Nats.JetStream.Api.Stream
import Nats.JetStream.Get
import Nats.JetStream.Ack
import Nats.JetStream.Kv

namespace Nats
namespace JetStream
namespace Kv

open Lean

namespace Client

/-! ## The transport host -/

/-- One bounded request a KV operation hands to its transport host.

`subject` is the request subject, `payload` the request body, `timeoutMs` the
deadline the host applies to the whole exchange, and `headers` the optional
header block the publish carries.  The header block stays the core's structured
`Headers.HeaderBlock`, so the host encodes it rather than receiving assembled
bytes. -/
structure Exchange where
  /-- The subject the request is published on. -/
  subject : String
  /-- The request body. -/
  payload : ByteArray
  /-- How long the host may wait for the answer, in milliseconds. -/
  timeoutMs : Nat := 5000
  /-- The header block the request carries, when it carries one. -/
  headers : Option Headers.HeaderBlock := none

/-- The transport a KV client runs over.

The single callback performs one bounded request/reply exchange and returns
either the transport's own error or the core's `Nats.RequestResult`.  Keeping
the transport error a type parameter lets the client report it unchanged in
every operation's outcome without importing a transport. -/
structure Host (transportError : Type) where
  /-- Perform one request/reply exchange and return its settled result. -/
  request : Exchange → IO (Except transportError Nats.RequestResult)

end Client

/-- A KV client: the host it runs over and the deadline its requests carry.

`timeoutMs` is the default every operation passes to the host.  A caller that
needs a different bound builds a client with another value, so the deadline is
client configuration rather than a hidden constant; it is never converted into
a broker outcome. -/
structure Client (transportError : Type) where
  /-- The transport that performs the exchanges. -/
  host : Client.Host transportError
  /-- The deadline every request carries, in milliseconds. -/
  timeoutMs : Nat := 5000

namespace Client

/-! ## Outcomes -/

/-- Why a bucket-create operation produced no stream description. -/
inductive CreateError (transportError : Type) where
  /-- The bucket name could not be made into a stream-create subject. -/
  | invalidRequest (message : String)
  /-- The core's request settled without an answer. -/
  | request (error : Nats.RequestError)
  /-- The transport failed the exchange. -/
  | transport (error : transportError)
  /-- The reply was not a decodable stream-create response. -/
  | malformed (message : String)
  /-- The server refused the stream create. -/
  | apiError (error : ApiError)

/-- Why a write produced no publish acknowledgement. -/
inductive MutationError (transportError : Type) where
  /-- The bucket or key could not be made into a publish subject. -/
  | invalidRequest (message : String)
  /-- The core's request settled without an answer. -/
  | request (error : Nats.RequestError)
  /-- The transport failed the exchange. -/
  | transport (error : transportError)
  /-- The reply was not a decodable publish acknowledgement. -/
  | malformed (message : String)
  /-- The server refused the publish for a reason other than a sequence
  conflict. -/
  | apiError (error : ApiError)
  /-- The server refused the publish because the subject's expected last
  sequence did not match: its exact `(code 400, err_code 10071)` error,
  retained whole. -/
  | conflict (error : ApiError)

/-- Why a get found no value.

A never-written key and a deleted key are both absences, but they are
different absences: the first is the server's `(404, 10037)` answer, and the
second is the stored `KV-Operation: DEL` tombstone the get actually returned. -/
inductive Missing where
  /-- No message exists on the key's subject: the server's `(404, 10037)`. -/
  | noMessage (error : ApiError)
  /-- The subject's last message is the delete tombstone. -/
  | deleted (message : Get.StoredMessage)

/-- Why a get produced no value. -/
inductive GetError (transportError : Type) where
  /-- The bucket or key could not be made into a get request. -/
  | invalidRequest (message : String)
  /-- The core's request settled without an answer. -/
  | request (error : Nats.RequestError)
  /-- The transport failed the exchange. -/
  | transport (error : transportError)
  /-- The reply or the stored header block was not decodable. -/
  | malformed (message : String)
  /-- The named stream does not exist: the server's `(404, 10059)`. -/
  | streamNotFound (error : ApiError)
  /-- The request was malformed: the server's `(400, 10003)`. -/
  | badRequest (error : ApiError)
  /-- Any other API failure. -/
  | apiError (error : ApiError)
  /-- The key holds no value, for the reason carried. -/
  | missing (reason : Missing)

/-- The settled exchange results before an operation classifies them.

This is private because it is the shared plumbing of the three public outcome
types, not an outcome a caller reads. -/
private inductive ExchangeError (transportError : Type) where
  /-- The transport failed the exchange. -/
  | transport (error : transportError)
  /-- The core's request settled without an answer. -/
  | request (error : Nats.RequestError)

namespace ExchangeError

/-- The exchange outcome as a bucket-create outcome. -/
private def toCreate : ExchangeError transportError → CreateError transportError
  | .transport error => .transport error
  | .request error => .request error

/-- The exchange outcome as a write outcome. -/
private def toMutation : ExchangeError transportError → MutationError transportError
  | .transport error => .transport error
  | .request error => .request error

/-- The exchange outcome as a get outcome. -/
private def toGet : ExchangeError transportError → GetError transportError
  | .transport error => .transport error
  | .request error => .request error

end ExchangeError

/-! ## Request plumbing -/

/-- Perform one request through the client's host.

The host's transport error and the core's request error stay distinct, so a
caller can tell a socket failure from a timeout or a no-responders answer. -/
private def request (client : Client transportError) (subject : String)
    (payload : ByteArray) (headers : Option Headers.HeaderBlock) :
    IO (Except (ExchangeError transportError) Nats.Msg) := do
  match ← client.host.request
      { subject := subject
        payload := payload
        timeoutMs := client.timeoutMs
        headers := headers } with
  | .error error => return .error (.transport error)
  | .ok (.error error) => return .error (.request error)
  | .ok (.ok message) => return .ok message

/-- The reply's payload as text, or a message naming what could not be read.

The JetStream API answers are JSON documents, so a reply that is not UTF-8 text
is a malformed response rather than an empty or failed result. -/
private def responseText (label : String) (message : Nats.Msg) : Except String String :=
  match String.fromUTF8? message.payload.toByteArray with
  | some text => pure text
  | none =>
    throw s!"{label} is not UTF-8 text: {message.payload.size} bytes"

/-! ## Bucket creation -/

/-- The minimal stream-create body a bucket requests.

The members are the bucket's modeled settings: its stream name, its subject
filter, limits retention, the requested storage, the per-subject history as
`max_msgs_per_subject`, the maximum age and `new` discard.  The rollup member
is the server's wire spelling `allow_rollup_hdrs`; `allow_rollup` is not a
stream-config member the server accepts.  Members the bucket does not decide
are omitted so the server applies its own defaults. -/
private def createBody (config : BucketConfig) : Json :=
  let stream := config.streamConfig
  Json.mkObj [
    ("name", Json.str stream.name),
    ("subjects", Lean.toJson stream.subjects),
    ("retention", Lean.toJson stream.retention),
    ("storage", Lean.toJson stream.storage),
    ("max_msgs_per_subject", Lean.toJson stream.max_msgs_per_subject),
    ("max_age", Lean.toJson stream.max_age),
    ("discard", Lean.toJson stream.discard),
    ("allow_rollup_hdrs", Lean.toJson stream.allow_rollup)
  ]

/-- Create a bucket and return the broker's stream-create result.

The exchange is one `$JS.API.STREAM.CREATE.KV_<bucket>` request whose body is
the bucket's minimal stream configuration.  A successful reply is the decoded
`StreamCreateResponse`; a server refusal is `CreateError.apiError`, and a
reply this layer cannot decode is `CreateError.malformed`.  A transport
failure and a request timeout/no-responders/closed outcome stay their own
`CreateError` cases. -/
def createBucket (client : Client transportError) (config : BucketConfig) :
    IO (Except (CreateError transportError) Api.Stream.StreamCreateResponse) := do
  match Api.Stream.StreamSubject.create? config.streamName with
  | .error message => return .error (.invalidRequest message)
  | .ok subject =>
    match ← request client subject (createBody config).compress.toUTF8 none with
    | .error error => return .error (ExchangeError.toCreate error)
    | .ok message =>
      match responseText "the stream create response" message with
      | .error text => return .error (.malformed text)
      | .ok text =>
        match Api.Stream.CreateResult.ofJsonString? text with
        | .error message => return .error (.malformed message)
        | .ok (.error apiError) => return .error (.apiError apiError)
        | .ok (.ok response) => return .ok response

/-! ## Writes -/

/-- Classify a publish acknowledgement reply.

A `.ok` acknowledgement carries the stream sequence.  A present API error
decides the failure: exactly `code 400` with `err_code 10071` is the typed
sequence conflict and keeps the whole error; every other error stays
`MutationError.apiError`, including a `400` with another `err_code` and a
`10071` under another `code`. -/
private def classifyAck (message : Nats.Msg) :
    Except (MutationError transportError) Ack.PubAck :=
  match responseText "the publish acknowledgement" message with
  | .error text => .error (.malformed text)
  | .ok text =>
    match Ack.PubAckResult.ofJsonString? text with
    | .error message => .error (.malformed message)
    | .ok (.ok ack) => .ok ack
    | .ok (.error error) =>
      if error.code == 400 && error.err_code == some 10071 then
        .error (.conflict error)
      else
        .error (.apiError error)

/-- Publish one key subject with a reply and classify its acknowledgement. -/
private def publish (client : Client transportError) (subject : String)
    (payload : ByteArray) (headers : Option Headers.HeaderBlock) :
    IO (Except (MutationError transportError) Ack.PubAck) := do
  match ← request client subject payload headers with
  | .error error => return .error (ExchangeError.toMutation error)
  | .ok message => return classifyAck message

/-- Publish a modeled mutation's subject, payload and header block. -/
private def publishMutation (client : Client transportError) (mutation : Mutation)
    (payload : ByteArray) : IO (Except (MutationError transportError) Ack.PubAck) := do
  match mutation.subject? with
  | .error message => return .error (.invalidRequest message)
  | .ok subject => publish client subject payload (some mutation.headers)

/-- Put bytes under a key unconditionally and return the publish
acknowledgement.

The exchange is one publish with a reply to the key's `$KV.<bucket>.<key>`
subject, with no expected-sequence header: the latest write wins.  The
acknowledgement's `seq` is the stored sequence the server reported.  A
malformed acknowledgement, a server error, a request failure and a transport
failure each keep their own `MutationError` case. -/
def put (client : Client transportError) (bucket key : String) (payload : ByteArray) :
    IO (Except (MutationError transportError) Ack.PubAck) := do
  match Key.subject? bucket key with
  | .error message => return .error (.invalidRequest message)
  | .ok subject => publish client subject payload none

/-- Create a key only when its subject has no message.

The exchange is one publish to the key's subject carrying
`Nats-Expected-Last-Subject-Sequence: 0`, so the broker accepts it only for a
subject with no stored message.  A publish acknowledgement's `seq` is the
create's stored sequence.  An existing key is the server's exact
`(400, 10071)` refusal, returned as `MutationError.conflict`. -/
def createIfAbsent (client : Client transportError) (bucket key : String)
    (payload : ByteArray) : IO (Except (MutationError transportError) Ack.PubAck) :=
  publishMutation client (.create bucket key) payload

/-- Update a key only when its subject's last sequence is `revision`.

The exchange is one publish to the key's subject carrying the caller's
revision as `Nats-Expected-Last-Subject-Sequence`.  This layer reads no
current sequence and performs no retry: the revision the caller supplies is
the compare-and-swap operand.  A revision that is no longer the subject's last
sequence is the server's exact `(400, 10071)` refusal, returned as
`MutationError.conflict`; a matching revision returns the publish
acknowledgement with the new sequence. -/
def compareAndUpdate (client : Client transportError) (bucket key : String)
    (revision : Nat) (payload : ByteArray) :
    IO (Except (MutationError transportError) Ack.PubAck) :=
  publishMutation client (.update bucket key revision) payload

/-- Delete a key with a tombstone and return the publish acknowledgement.

The exchange is one publish to the key's subject carrying `KV-Operation: DEL`
and an empty payload.  The tombstone keeps the key's place in the subject and
its history; a later get returns the tombstone, which this client reports as
`GetError.missing` with `Missing.deleted`.  The acknowledgement is the
successful deletion's storage confirmation. -/
def delete (client : Client transportError) (bucket key : String) :
    IO (Except (MutationError transportError) Ack.PubAck) :=
  publishMutation client (.delete bucket key) ByteArray.empty

/-! ## Reads -/

/-- The stream that stores a bucket's keys: `KV_<bucket>`.

This is the mapping `BucketConfig.streamName` defines, read here from a bucket
name alone because a get needs no other bucket setting. -/
private def streamName (bucket : String) : String :=
  BucketConfig.streamName { name := bucket }

/-- Classify a successful get's stored message.

The stored header block is parsed structurally.  A parsed block carrying the
exact `KV-Operation: DEL` field is the delete tombstone and is reported as
`Missing.deleted`; a message without headers, or with headers that carry no
such field, is the value.  A header block that does not parse is a malformed
response, never a guessed deletion. -/
private def classifyStored (message : Get.StoredMessage) :
    Except (GetError transportError) Get.StoredMessage :=
  match message.hdrs with
  | none => .ok message
  | some raw =>
    match Headers.parseHeaders (Wire.viewOfBytes raw) with
    | .error error =>
      .error (.malformed s!"the stored message header block is malformed: {repr error}")
    | .ok block =>
      if block.fields.any (fun field =>
          Wire.viewEqString field.1 operationHeader &&
          Wire.viewEqString field.2 (Operation.toWire Operation.delete)) then
        .error (.missing (.deleted message))
      else
        .ok message

/-- Get the last stored message for a key.

The exchange is one `$JS.API.STREAM.MSG.GET.KV_<bucket>` request with
`last_by_subj` set to `$KV.<bucket>.<key>`.  A stored value is the decoded
`StoredMessage`, carrying its subject, sequence and payload bytes.  The
server's `(404, 10037)` no-message answer is `GetError.missing` with
`Missing.noMessage`; a stored `KV-Operation: DEL` tombstone is
`GetError.missing` with `Missing.deleted`; `.streamNotFound`, `.badRequest`
and any other API error keep their own cases with the whole `ApiError`.
Malformed headers/JSON, a request timeout/no-responders/closed outcome and a
transport failure are their own cases and are never reported as missing. -/
def get (client : Client transportError) (bucket key : String) :
    IO (Except (GetError transportError) Get.StoredMessage) := do
  let prepared : Except String (Get.GetRequest × Json) := do
    let keySubject ← Key.subject? bucket key
    let getRequest ←
      Get.GetRequest.make? (streamName bucket) { last_by_subj := some keySubject }
    let body ← getRequest.body?
    pure (getRequest, body)
  match prepared with
  | .error message => return .error (.invalidRequest message)
  | .ok (getRequest, body) =>
    match ← request client getRequest.subject body.compress.toUTF8 none with
    | .error error => return .error (ExchangeError.toGet error)
    | .ok message =>
      match responseText "the stream message get response" message with
      | .error text => return .error (.malformed text)
      | .ok text =>
        match Get.GetResponse.ofJsonString? text with
        | .error message => return .error (.malformed message)
        | .ok (.noMessageFound error) => return .error (.missing (.noMessage error))
        | .ok (.streamNotFound error) => return .error (.streamNotFound error)
        | .ok (.badRequest error) => return .error (.badRequest error)
        | .ok (.apiError error) => return .error (.apiError error)
        | .ok (.success stored) => return classifyStored stored

end Client
end Kv
end JetStream
end Nats
