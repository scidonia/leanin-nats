/-
  The JetStream key-value client: bucket creation, writes, reads, deletes,
  purges, history and watches over a transport-neutral host of bounded
  request/reply exchanges and bounded pulls.

  <https://docs.nats.io/nats-concepts/jetstream/key-value-store>
  <https://docs.nats.io/using-nats/developer/develop_jetstream/model_deep_dive>

  A KV bucket is the stream `KV_<bucket>` over `$KV.<bucket>.>`, so this layer
  sequences the ordinary JetStream exchanges a bucket is made of.  The API
  subjects below are the defaults under `$JS.API`; a configured `apiPrefix`
  replaces only that root, while every data publish stays on `$KV.<bucket>...`:

  * a bucket is created with `$JS.API.STREAM.CREATE.KV_<bucket>` and a minimal
    stream configuration, carrying the bucket's `allow_msg_ttl` flag;
  * a bucket's stream is read with subject-filtered, offset-paged
    `$JS.API.STREAM.INFO.KV_<bucket>` requests, updated with
    `$JS.API.STREAM.UPDATE.KV_<bucket>` carrying the stream's whole current
    configuration with only the requested settings replaced, and deleted with
    `$JS.API.STREAM.DELETE.KV_<bucket>`, which removes the stream's consumers
    with it;
  * a write is a publish to the key's `$KV.<bucket>.<key>` subject with a
    reply, and the publish acknowledgement on that reply decides whether the
    store accepted it.  A create and an update carry the expected
    last-subject-sequence header; a put, a create and an update may also carry
    `Nats-TTL` for a per-entry time-to-live when the bucket's stream allows it
    (`allow_msg_ttl`), encoded by the shared `Nats.JetStream.Ttl` module, with
    the server requiring a duration of at least one second and refusing a
    disabled stream's TTL as `(400, 10166)` and an invalid one as
    `(400, 10165)`.  A delete carries the `KV-Operation: DEL` tombstone header,
    and a delete and a purge carry no TTL;
  * a read is `$JS.API.STREAM.MSG.GET.KV_<bucket>` with `last_by_subj` set to
    the key's subject, and the response's message or its terminal API error
    decides the outcome;
  * a key-existence check is that same single read: a stored value is `true`,
    and the server's no-message answer or a stored delete/purge marker is
    `false`, while every other `GetError` is propagated unchanged rather than
    guessed into absence;
  * a purge is a publish carrying `KV-Operation: PURGE` and `Nats-Rollup: sub`,
    so the stream keeps only the purge marker under the key;
  * a bucket purge is one `$JS.API.STREAM.PURGE.KV_<bucket>` request carrying
    the bucket's `$KV.<bucket>.>` subject filter, which removes every stored
    message under the bucket, including delete and purge markers, while the
    stream, its configuration and its consumers remain;
  * history reads a key's retained revisions through a caller-named ephemeral
    pull consumer, bounded by the consumer's `num_pending` at its info
    response, one no-wait single-message pull per revision;
  * a keys enumeration reads the bucket's retained messages through a
    caller-named ephemeral pull consumer filtered to `$KV.<bucket>.>`, bounded
    by the consumer's `num_pending` at its info response, one no-wait
    single-message pull per message, and reports each subject's latest retained
    operation: a delete or purge marker leaves the key out, and a later put
    makes it live again;
  * a key-revision read is that same bounded enumeration and liveness rule,
    folding each delivery's key and `(streamSeq, kind)` in delivery order and
    reporting one `(key, latest put stream sequence)` per live key;
  * a watch reads one key, a key pattern, or the whole bucket from a
    caller-chosen stream sequence through a caller-named ephemeral pull
    consumer, one bounded pull per entry.  The stream sequence is the delivered
    message's acknowledgement subject's stream-sequence field, and the
    operation is its stored `KV-Operation` header; a pull delivery carries no
    stored `time`, and this client does not invent one.

  Every API request subject is addressed under the client's `apiPrefix`, which
  defaults to `$JS.API` and can be configured to a domain-scoped
  `$JS.<domain>.API` or any imported or remapped prefix.  The prefix changes
  only the JetStream API request subjects: bucket data publishes stay on
  `$KV.<bucket>.<key>`, stored message headers and payloads are unchanged, and
  the application `subjectPrefix` of LeanIn is a separate setting that never
  applies to JetStream protocol subjects.

  The module is transport-neutral.  A `Host` supplies two bounded callbacks.
  One performs a request/reply exchange — subject, payload, timeout and
  optional header block — and returns the transport's own error type or the
  core's `Nats.RequestResult`.  The other performs a bounded pull — stream,
  consumer, fetch request and timeout — and returns that same transport error
  or the core's `Fetch.Batch`: the deliveries that arrived and the terminal
  status, if any, that ended the wait.  A pull delivery is not a request
  reply; the broker publishes it on the message's stored subject, so the pull
  callback owns that receive path and the client classifies its batch per
  pull.  The client owns the sequencing and the classification; a transport
  adapter owns the socket and the connection lifecycle.

  Every write, read, key-existence check, bucket create, bucket delete, bucket
  purge and consumer administration request is exactly one host exchange; a
  bucket info is a bounded sequence of filtered, offset-paged info requests, a
  bucket status is that read projected through `BucketInfo.status`, and a
  bucket update is one info read followed by one update request.  There is no
  retry, no other implicit read before a write, and no fallback route.  A
  history is a bounded sequence of
  consumer administration requests plus single-message no-wait pulls, one per
  retained revision; a watch is a bounded sequence of single-message pulls,
  one per `watchNext`, after its consumer is created.
  Neither is ever an unbounded pull or a background subscription, and each
  pull is one host callback whose batch decides one entry, no entry, or its
  typed failure.  A transport timeout, a no-responders answer and a closed
  client stay the request error the core reported rather than being turned
  into a broker outcome, and every malformed response is its own outcome
  rather than being guessed into a missing key or a conflict.
-/
import Lean.Data.Json
import Nats.Headers
import Nats.Request
import Nats.JetStream.Api.Consumer
import Nats.JetStream.Api.Stream
import Nats.JetStream.ApiPrefix
import Nats.JetStream.Fetch
import Nats.JetStream.Get
import Nats.JetStream.Ack
import Nats.JetStream.Kv
import Nats.JetStream.Kv.Purge
import Nats.JetStream.Kv.Watch

namespace Nats
namespace JetStream
namespace Kv

open Lean

namespace Client

/-! ## The transport host -/

/-- One bounded request/reply exchange a KV operation hands to its transport
host.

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

The first callback performs one bounded request/reply exchange and returns
either the transport's own error or the core's `Nats.RequestResult`.  The
second performs one bounded pull and returns either that same transport error
or the core's `Fetch.Batch`.  Keeping the transport error a type parameter
lets the client report it unchanged in every operation's outcome without
importing a transport. -/
structure Host (transportError : Type) where
  /-- Perform one request/reply exchange and return its settled result. -/
  request : Exchange → IO (Except transportError Nats.RequestResult)
  /-- Perform one bounded pull of `stream`'s `consumer` and return its batch.

  `request` is the pull request body, and `timeoutMs` is the deadline the host
  applies to the whole pull.  The batch holds the deliveries that arrived and
  the terminal status that ended the wait, so the client reads the messages
  and the status separately. -/
  pullBatch : String → String → Fetch.FetchRequest → Nat →
    IO (Except transportError Fetch.Batch)

end Client

/-- A KV client: the host it runs over, the deadline its requests carry and
the JetStream API prefix its administration requests are addressed under.

`timeoutMs` is the default every operation passes to the host.  A caller that
needs a different bound builds a client with another value, so the deadline is
client configuration rather than a hidden constant; it is never converted into
a broker outcome.

`apiPrefix` addresses only JetStream API requests (`STREAM.*`, `CONSUMER.*`,
`STREAM.MSG.GET`); bucket data publishes stay on `$KV.<bucket>.<key>`. -/
structure Client (transportError : Type) where
  /-- The transport that performs the exchanges. -/
  host : Client.Host transportError
  /-- The deadline every request carries, in milliseconds. -/
  timeoutMs : Nat := 5000
  /-- The root subject API requests are addressed under; `$JS.API` by default. -/
  apiPrefix : ApiPrefix := .default

namespace Client

/-! ## Outcomes -/

/-- Why a bucket-create operation produced no stream description. -/
inductive CreateError (transportError : Type) where
  /-- The bucket name could not be made into a stream-create subject, or
  `history` was 0. -/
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
  /-- The bucket or key could not be made into a publish subject, or a
  requested per-entry TTL was refused before an exchange, including one below
  the server's one-second minimum. -/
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

A never-written key and a tombstoned key are both absences, but they are
different absences: the first is the server's `(404, 10037)` answer, and the
second is the stored `KV-Operation` marker the get actually returned.  A
delete keeps the key's history under a `DEL` tombstone, and a purge removes
the key's older revisions and leaves only its `PURGE` marker; neither tombstone
is a value, so both are reported as `deleted`.  A bucket purge removes every
message under the bucket, including both kinds of marker, so a key in a purged
bucket reports `noMessage` rather than `deleted`. -/
inductive Missing where
  /-- No message exists on the key's subject: the server's `(404, 10037)`. -/
  | noMessage (error : ApiError)
  /-- The subject's last message is a delete or purge tombstone, which is not
  a value. -/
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

/-- Why a consumer administration exchange produced no typed result.

`CONSUMER.CREATE`, `CONSUMER.INFO` and `CONSUMER.DELETE` share this outcome
because they share one administration shape: names validated as subject tokens,
one bounded exchange, and a typed response.  `notDeleted` is a delete response
that answered `success: false`, which is not a deletion. -/
inductive ConsumerError (transportError : Type) where
  /-- The stream or consumer name could not be made into an administration
  subject, or an input was refused before an exchange. -/
  | invalidRequest (message : String)
  /-- The core's request settled without an answer. -/
  | request (error : Nats.RequestError)
  /-- The transport failed the exchange. -/
  | transport (error : transportError)
  /-- The reply was not a decodable administration response. -/
  | malformed (message : String)
  /-- The server refused the administration request. -/
  | apiError (error : ApiError)
  /-- The server answered a delete with `success: false`. -/
  | notDeleted (message : String)

/-- Why one bounded pull delivered no entry.

A pull is one `Host.pullBatch` call: one `CONSUMER.MSG.NEXT` exchange the host
performs and reports as a `Fetch.Batch`.  Its answer is either a delivered
message that this client could not turn into an entry (`malformed`), a status
that ends the wait (`consumerDeleted` or another `unexpectedStatus`), or a
transport failure.  "No message within this bounded wait" is a successful
`none`, not an error, so it is not a constructor here. -/
inductive NextError (transportError : Type) where
  /-- The pull request could not be built, or an input was refused. -/
  | invalidRequest (message : String)
  /-- The core's request settled without an answer. -/
  | request (error : Nats.RequestError)
  /-- The transport failed the exchange. -/
  | transport (error : transportError)
  /-- The delivery was not a well-formed acknowledgement-subject delivery for
  this consumer, its stored header block carried no recognizable operation, or
  a keys enumeration's delivery did not name a valid key of the bucket. -/
  | malformed (message : String)
  /-- The server reported the consumer deleted: `409`. -/
  | consumerDeleted
  /-- A status this one-shot pull cannot continue: an idle heartbeat or an
  unrecognized status. -/
  | unexpectedStatus (status : Fetch.Status)

/-- Why history produced no revision list, or why it left its consumer behind.

`create`, `info` and `cleanup` carry the administration failure they came from;
`read` carries one malformed or failed pull; `incomplete` is a pull that
delivered no message before the `num_pending` bound was reached.  When the read
failed and the cleanup delete also failed, the cleanup failure is what is
returned: the consumer left at the broker is the operation's remaining
observable effect, and a second delete is not attempted. -/
inductive HistoryError (transportError : Type) where
  /-- The key could not be made into a filter subject. -/
  | invalidRequest (message : String)
  /-- The history consumer could not be created. -/
  | create (error : ConsumerError transportError)
  /-- The created consumer's info response could not be read. -/
  | info (error : ConsumerError transportError)
  /-- A bounded pull was malformed or failed. -/
  | read (error : NextError transportError)
  /-- The read delivered fewer entries than the consumer reported pending. -/
  | incomplete (expected received : Nat)
  /-- The consumer could not be deleted after the read. -/
  | cleanup (error : ConsumerError transportError)

/-- Why a keys enumeration produced no live key list, or why it left its
consumer behind.

`create`, `info` and `cleanup` carry the consumer-administration failure they
came from; `read` carries one pull that failed, was malformed, or delivered a
subject that did not name a key of this bucket; `incomplete` is a pull that
delivered no message before the `num_pending` bound was reached.  When the read
failed and the cleanup delete also failed, the cleanup failure is what is
returned: the consumer left at the broker is the operation's remaining
observable effect, and a second delete is not attempted. -/
inductive KeysError (transportError : Type) where
  /-- The keys consumer could not be created. -/
  | create (error : ConsumerError transportError)
  /-- The created consumer's info response could not be read. -/
  | info (error : ConsumerError transportError)
  /-- A bounded pull failed or delivered something this enumeration cannot
  read as a key. -/
  | read (error : NextError transportError)
  /-- The read delivered fewer entries than the consumer reported pending. -/
  | incomplete (expected received : Nat)
  /-- The consumer could not be deleted after the read. -/
  | cleanup (error : ConsumerError transportError)

/-- Why a bucket-info operation produced no bucket description.

The outcome is the bucket's `BucketInfo` — the first filtered page's shared
`StreamInfoResponse` and the per-subject message counts accumulated across the
filtered pages — so a failure keeps the stage it came from: the
name-to-subject refusal, the request or transport failure, the reply that was
not a decodable stream-info response or whose `state.subjects` breakdown was
malformed, or the server's refusal as its whole `ApiError`. -/
inductive BucketInfoError (transportError : Type) where
  /-- The bucket name could not be made into a stream-info subject. -/
  | invalidRequest (message : String)
  /-- The core's request settled without an answer. -/
  | request (error : Nats.RequestError)
  /-- The transport failed the exchange. -/
  | transport (error : transportError)
  /-- The reply was not a decodable stream-info response. -/
  | malformed (message : String)
  /-- The server refused the stream info request. -/
  | apiError (error : ApiError)

/-- The three stream settings an update requests and the server reports.

An update changes `max_msgs_per_subject`, `max_age` and `storage`, so these are
the members a confirmed update compares: `max_msgs_per_subject` is the bucket's
`history`, `max_age` is its maximum age in nanoseconds, and `storage` is its
backing.  Every other stream member is the server's own and is preserved rather
than compared. -/
structure UpdateSettings where
  /-- The revisions kept per key's subject. -/
  max_msgs_per_subject : Int
  /-- The maximum message age in nanoseconds; `0` is unlimited. -/
  max_age : Nat
  /-- Whether the stream is file- or memory-backed. -/
  storage : StoragePolicy
  deriving Repr, DecidableEq, BEq

/-- Why a bucket update produced no confirmed stream update.

The update reads the stream's current configuration before it writes, so this
outcome keeps the read stage and the write stage distinct: a server refusal of
the read or of the update is the server's own `ApiError`, unchanged, including
the server's refusal of a storage-type change.  A malformed read reply, a
malformed update reply and a reply that is not this operation's success shape
are `malformed`; neither the request nor the transport failure is turned into
one of them.  A reply that is this operation's success shape but reports other
settings than the ones requested is `settingsMismatch` carrying both the
expected and the observed settings, so a silently unapplied update is never
reported as a success.  A `history` of 0 is refused as `.invalidRequest`
before any exchange. -/
inductive UpdateBucketError (transportError : Type) where
  /-- The bucket name could not be made into a stream subject, or `history`
  was 0. -/
  | invalidRequest (message : String)
  /-- The core's request settled without an answer. -/
  | request (error : Nats.RequestError)
  /-- The transport failed an exchange. -/
  | transport (error : transportError)
  /-- A reply was not decodable, or was not the update's success shape. -/
  | malformed (message : String)
  /-- The server refused the stream info or the stream update request. -/
  | apiError (error : ApiError)
  /-- The server confirmed the update but reported settings other than the
  requested ones. -/
  | settingsMismatch (expected observed : UpdateSettings)

/-- Why a bucket deletion produced no confirmed stream delete.

A delete reply saying `success: false` is not a deletion, so it is its own
case rather than a successful `Unit`; a server refusal keeps its whole
`ApiError`, and a malformed reply is not read as either. -/
inductive DeleteBucketError (transportError : Type) where
  /-- The bucket name could not be made into a stream-delete subject. -/
  | invalidRequest (message : String)
  /-- The core's request settled without an answer. -/
  | request (error : Nats.RequestError)
  /-- The transport failed the exchange. -/
  | transport (error : transportError)
  /-- The reply was not a decodable stream-delete response. -/
  | malformed (message : String)
  /-- The server refused the stream delete. -/
  | apiError (error : ApiError)
  /-- The server answered the delete with `success: false`. -/
  | notDeleted (message : String)

/-- Why a bucket purge produced no purged message count.

A reply saying `success: false` is not a purge, so it is its own case carrying
the count the server reported; a server refusal keeps its whole `ApiError`, and
a malformed reply is not read as either.  A transport failure and a request
failure each keep their own case, and an invalid bucket or stream name is
refused before any exchange. -/
inductive PurgeBucketError (transportError : Type) where
  /-- The bucket name could not be made into a stream-purge subject. -/
  | invalidRequest (message : String)
  /-- The core's request settled without an answer. -/
  | request (error : Nats.RequestError)
  /-- The transport failed the exchange. -/
  | transport (error : transportError)
  /-- The reply was not a decodable stream-purge response. -/
  | malformed (message : String)
  /-- The server refused the stream purge. -/
  | apiError (error : ApiError)
  /-- The server answered the purge with `success: false`, reporting
  `purged` messages, which is not a purge. -/
  | notPurged (purged : Nat) (message : String)

/-- The settled exchange results before an operation classifies them.

This is private because it is the shared plumbing of the public outcome types,
not an outcome a caller reads. -/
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

/-- The exchange outcome as a consumer-administration outcome. -/
private def toConsumer : ExchangeError transportError → ConsumerError transportError
  | .transport error => .transport error
  | .request error => .request error

/-- The exchange outcome as a bucket-info outcome. -/
private def toBucketInfo : ExchangeError transportError → BucketInfoError transportError
  | .transport error => .transport error
  | .request error => .request error

/-- The exchange outcome as a bucket-update outcome. -/
private def toUpdateBucket : ExchangeError transportError → UpdateBucketError transportError
  | .transport error => .transport error
  | .request error => .request error

/-- The exchange outcome as a bucket-delete outcome. -/
private def toDeleteBucket : ExchangeError transportError → DeleteBucketError transportError
  | .transport error => .transport error
  | .request error => .request error

/-- The exchange outcome as a bucket-purge outcome. -/
private def toPurgeBucket : ExchangeError transportError → PurgeBucketError transportError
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
`max_msgs_per_subject`, the maximum age, `new` discard and `allow_msg_ttl`.
The rollup member is the server's wire spelling `allow_rollup_hdrs`;
`allow_rollup` is not a stream-config member the server accepts.  Members the
bucket does not decide are omitted so the server applies its own defaults. -/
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
    ("allow_rollup_hdrs", Lean.toJson stream.allow_rollup),
    ("allow_msg_ttl", Lean.toJson stream.allow_msg_ttl)
  ]

/-- Create a bucket and return the broker's stream-create result.

The exchange is one `$JS.API.STREAM.CREATE.KV_<bucket>` request by default (or
the same route under `client.apiPrefix`) whose body is the bucket's minimal
stream configuration, including its `allow_msg_ttl`
flag.  `allowMsgTtl` is a create-time setting: an update preserves the
server's current `allow_msg_ttl`.  A successful reply is the decoded
`StreamCreateResponse`; a server refusal is `CreateError.apiError`, and a
reply this layer cannot decode is `CreateError.malformed`.  A transport
failure and a request timeout/no-responders/closed outcome stay their own
`CreateError` cases.  A `history` of 0 is `CreateError.invalidRequest` before
any exchange: a bucket asks for at least one revision per key. -/
def createBucket (client : Client transportError) (config : BucketConfig) :
    IO (Except (CreateError transportError) Api.Stream.StreamCreateResponse) := do
  if config.history == 0 then
    return .error (.invalidRequest
      "a bucket asks for at least one revision per key: history is 0")
  match Api.Stream.StreamSubject.create? config.streamName client.apiPrefix with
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

/-- Publish a modeled mutation with an optional per-entry TTL.

The mutation's subject is checked with the key grammar and its header block is
built by `Mutation.headersWith?`, using the shared `Nats.JetStream.Ttl`
encoder, before any exchange: a refused key or a refused TTL is
`MutationError.invalidRequest` and reaches no host callback. -/
private def publishMutationWithTtl (client : Client transportError)
    (mutation : Mutation) (payload : ByteArray) (ttlNs : Option Nat) :
    IO (Except (MutationError transportError) Ack.PubAck) := do
  match mutation.subject? with
  | .error message => return .error (.invalidRequest message)
  | .ok subject =>
    match mutation.headersWith? ttlNs with
    | .error message => return .error (.invalidRequest message)
    | .ok headers => publish client subject payload (some headers)

/-- Publish a modeled mutation's subject, payload and header block. -/
private def publishMutation (client : Client transportError) (mutation : Mutation)
    (payload : ByteArray) : IO (Except (MutationError transportError) Ack.PubAck) :=
  publishMutationWithTtl client mutation payload none

/-- Put bytes under a key unconditionally and return the publish
acknowledgement.

The exchange is one publish with a reply to the key's `$KV.<bucket>.<key>`
subject, with no expected-sequence header: the latest write wins.  Without a
TTL the publish is headerless.  With `ttlNs`, the publish carries
`Nats-TTL: <duration>`; the server requires at least one second and refuses a
shorter duration as `(400, 10165)` and a stream that does not allow per-message
TTLs as `(400, 10166)`, both kept whole as `MutationError.apiError`.  A
sub-second TTL is refused as `MutationError.invalidRequest` before any
exchange.  The acknowledgement's `seq` is the stored sequence the server
reported.  A malformed acknowledgement, a server error, a request failure and a
transport failure each keep their own `MutationError` case. -/
def put (client : Client transportError) (bucket key : String) (payload : ByteArray)
    (ttlNs : Option Nat := none) :
    IO (Except (MutationError transportError) Ack.PubAck) := do
  match Key.subject? bucket key with
  | .error message => return .error (.invalidRequest message)
  | .ok subject =>
    match putHeaders? ttlNs with
    | .error message => return .error (.invalidRequest message)
    | .ok headers => publish client subject payload headers

/-- Create a key only when its subject has no message.

The exchange is one publish to the key's subject carrying
`Nats-Expected-Last-Subject-Sequence: 0`, so the broker accepts it only for a
subject with no stored message.  With `ttlNs`, the same publish also carries
`Nats-TTL`, and the server evaluates the expected sequence and the TTL
together; a sub-second TTL is `MutationError.invalidRequest` before any
exchange, and a server refusal keeps its whole `ApiError` under
`MutationError.apiError`.  A publish acknowledgement's `seq` is the create's
stored sequence.  An existing key is the server's exact `(400, 10071)`
refusal, returned as `MutationError.conflict`. -/
def createIfAbsent (client : Client transportError) (bucket key : String)
    (payload : ByteArray) (ttlNs : Option Nat := none) :
    IO (Except (MutationError transportError) Ack.PubAck) :=
  publishMutationWithTtl client (.create bucket key) payload ttlNs

/-- Update a key only when its subject's last sequence is `revision`.

The exchange is one publish to the key's subject carrying the caller's
revision as `Nats-Expected-Last-Subject-Sequence`.  With `ttlNs`, the same
publish also carries `Nats-TTL` after the expected-sequence header, and the
server evaluates both together; a sub-second TTL is
`MutationError.invalidRequest` before any exchange, and a server refusal keeps
its whole `ApiError` under `MutationError.apiError`.  This layer reads no
current sequence and performs no retry: the revision the caller supplies is
the compare-and-swap operand.  A revision that is no longer the subject's last
sequence is the server's exact `(400, 10071)` refusal, returned as
`MutationError.conflict`; a matching revision returns the publish
acknowledgement with the new sequence. -/
def compareAndUpdate (client : Client transportError) (bucket key : String)
    (revision : Nat) (payload : ByteArray) (ttlNs : Option Nat := none) :
    IO (Except (MutationError transportError) Ack.PubAck) :=
  publishMutationWithTtl client (.update bucket key revision) payload ttlNs

/-- Delete a key with a tombstone and return the publish acknowledgement.

The exchange is one publish to the key's subject carrying `KV-Operation: DEL`
and an empty payload.  The tombstone keeps the key's place in the subject and
its history; a later get returns the tombstone, which this client reports as
`GetError.missing` with `Missing.deleted`, and `keys` omits the key.  This is
the delete half of the tombstone policy: the `DEL` marker stays as the key's
latest message and in its history until a later put, a key purge or a bucket
purge.  The acknowledgement is the successful deletion's storage
confirmation. -/
def delete (client : Client transportError) (bucket key : String) :
    IO (Except (MutationError transportError) Ack.PubAck) :=
  publishMutation client (.delete bucket key) ByteArray.empty

/-- Purge a key, removing its older revisions and keeping only the marker.

The exchange is one publish to the key's subject carrying
`KV-Operation: PURGE` and `Nats-Rollup: sub` with an empty payload.  The rollup
asks the stream to remove the subject's earlier revisions, so the marker is the
only message left under the key; a later get reports it as `GetError.missing`
with `Missing.deleted` rather than as a value, and history lists it as the
key's sole remaining revision with its `.purge` entry kind.  This is the key
purge half of the tombstone policy: the `PURGE` marker remains under the key,
while a bucket purge removes it too.  The acknowledgement is the purge's
storage confirmation. -/
def purge (client : Client transportError) (bucket key : String) :
    IO (Except (MutationError transportError) Ack.PubAck) :=
  publishMutation client (.purge bucket key) ByteArray.empty

/-! ## Reads -/

/-- The stream that stores a bucket's keys: `KV_<bucket>`.

This is the mapping `BucketConfig.streamName` defines, read here from a bucket
name alone because a get needs no other bucket setting. -/
private def streamName (bucket : String) : String :=
  BucketConfig.streamName { name := bucket }

/-- Classify a successful get's stored message.

The stored header block is parsed structurally.  A parsed block carrying the
exact `KV-Operation: DEL` field is the delete tombstone, and one carrying the
exact `KV-Operation: PURGE` field is the purge marker; neither is a value, so
both are reported as `Missing.deleted` with the stored message.  A message
without headers, or with headers that carry neither field, is the value.  A
header block that does not parse is a malformed response, never a guessed
deletion. -/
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
            Wire.viewEqString field.2 (Operation.toWire Operation.delete)) ||
          block.fields.any (fun field =>
            Wire.viewEqString field.1 operationHeader &&
            Wire.viewEqString field.2 (Operation.toWire Operation.purge)) then
        .error (.missing (.deleted message))
      else
        .ok message

/-- Get the last stored message for a key.

The exchange is one `$JS.API.STREAM.MSG.GET.KV_<bucket>` request by default (or
the same route under `client.apiPrefix`) with `last_by_subj` set to
`$KV.<bucket>.<key>`.  A stored value is the decoded
`StoredMessage`, carrying its subject, sequence and payload bytes.  The
server's `(404, 10037)` no-message answer is `GetError.missing` with
`Missing.noMessage`; a stored `KV-Operation: DEL` tombstone and a stored
`KV-Operation: PURGE` marker are both `GetError.missing` with
`Missing.deleted`, never a value.  After a bucket purge the markers are gone
too, so a key that was deleted or key-purged before the bucket purge reads as
`Missing.noMessage`, not `Missing.deleted`.
`.streamNotFound`, `.badRequest` and any other API error keep their own cases
with the whole `ApiError`.  Malformed headers/JSON, a request
timeout/no-responders/closed outcome and a transport failure are their own
cases and are never reported as missing. -/
def get (client : Client transportError) (bucket key : String) :
    IO (Except (GetError transportError) Get.StoredMessage) := do
  let prepared : Except String (Get.GetRequest × Json) := do
    let keySubject ← Key.subject? bucket key
    let getRequest ←
      Get.GetRequest.make? (streamName bucket)
        { last_by_subj := some keySubject } client.apiPrefix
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

/-- Whether a key currently holds a value.

This is the single `STREAM.MSG.GET` read `get` performs, classified for
existence: a stored value is `.ok true`; a never-written key's `(404, 10037)`
no-message answer and a stored `KV-Operation: DEL` or `PURGE` marker are both
`.ok false`, because neither is a live value and `keys` omits them; and every
other `GetError` — an invalid key or bucket, a malformed reply, a missing
stream, a bad request, another API error, a request failure or a transport
failure — is propagated unchanged rather than guessed into absence.  There is
no second exchange and no retry. -/
def keyExists (client : Client transportError) (bucket key : String) :
    IO (Except (GetError transportError) Bool) := do
  match ← get client bucket key with
  | .ok _ => return .ok true
  | .error (.missing _) => return .ok false
  | .error error => return .error error

/-! ## Bucket administration -/

/-- The raw `STREAM.INFO` configuration with the bucket's settings replaced.

`STREAM.UPDATE` applies the whole configuration it is sent, so the update body
starts from the object the server reported and replaces only
`max_msgs_per_subject`, `max_age` and `storage`.  Every other member stays
exactly as the server sent it, including `allow_rollup_hdrs` (which a purge
needs), `allow_msg_ttl` and members the shared `StreamConfig` model does not
name.  The decoded model is therefore never re-encoded into the update body. -/
private def updateConfigJson (configJson : Json) (config : BucketConfig) :
    Except String Json := do
  match configJson.getObj? with
  | .ok _ => pure ()
  | .error _ =>
    throw s!"the stream config must be a JSON object; got {configJson.compress}"
  let withHistory :=
    configJson.setObjVal! "max_msgs_per_subject" (Lean.toJson (Int.ofNat config.history))
  let withAge := withHistory.setObjVal! "max_age" (Lean.toJson config.maxAge)
  pure (withAge.setObjVal! "storage" (Lean.toJson config.storage))

/-- The success `type` value a stream update response carries. -/
private def updateResponseType : String :=
  "io.nats.jetstream.api.v1.stream_update_response"

/-- Validate a stream update response, carrying the server's refusal or its
reported settings when they differ from the request.

A present `error` member decides the outcome whatever the `type` says, and the
whole `ApiError` is returned unchanged, so the caller reports the broker's exact
fields.  Otherwise the `type` must be this operation's success literal and the
reply must carry a configuration naming the updated stream, a `created`
string, a decodable state and a `ts` string: a success `type` alone is not
evidence that the server applied the update.  The configuration's
`max_msgs_per_subject`, `max_age` and `storage` must then equal the requested
ones; a reply reporting other settings is `.settingsMismatch` carrying both,
which is a failed update rather than a malformed reply. -/
private def updateResponse? (config : BucketConfig) (stream : String) (text : String) :
    Except String (Except (UpdateBucketError transportError) Unit) := do
  let json ← Json.parse text
  match json.getObj? with
  | .ok _ => pure ()
  | .error _ =>
    throw s!"the stream update response must be a JSON object; got {json.compress}"
  let typeJson ←
    match json.getObjVal? "type" with
    | .ok value => pure value
    | .error _ => throw "the stream update response has no member type"
  let type ←
    match typeJson.getStr? with
    | .ok value => pure value
    | .error _ =>
      throw s!"the stream update response member type must be a string, got {typeJson.compress}"
  let error? ←
    match json.getObjVal? "error" with
    | .ok errorJson =>
      match (fromJson? errorJson : Except String ApiError) with
      | .ok apiError => pure (some apiError)
      | .error message => throw s!"the stream update response error: {message}"
    | .error _ => pure none
  match error? with
  | some apiError => pure (.error (.apiError apiError))
  | none =>
    if type != updateResponseType then
      throw s!"the stream update response has type {repr type}, \
        expected {repr updateResponseType}"
    let configJson ←
      match json.getObjVal? "config" with
      | .ok value => pure value
      | .error _ => throw "the stream update response has no member config"
    let updated ←
      match StreamConfig.ofJson? configJson with
      | .error message =>
        throw s!"the stream update response member config: {message}"
      | .ok updated => pure updated
    if updated.name != stream then
      throw s!"the stream update response describes stream {repr updated.name}, \
        expected {repr stream}"
    let createdJson ←
      match json.getObjVal? "created" with
      | .ok value => pure value
      | .error _ => throw "the stream update response has no member created"
    match createdJson.getStr? with
    | .ok _ => pure ()
    | .error _ =>
      throw s!"the stream update response member created must be a string, \
        got {createdJson.compress}"
    let stateJson ←
      match json.getObjVal? "state" with
      | .ok value => pure value
      | .error _ => throw "the stream update response has no member state"
    match Api.Stream.StreamState.ofJson? stateJson with
    | .error message =>
      throw s!"the stream update response member state: {message}"
    | .ok _ => pure ()
    let tsJson ←
      match json.getObjVal? "ts" with
      | .ok value => pure value
      | .error _ => throw "the stream update response has no member ts"
    match tsJson.getStr? with
    | .ok _ => pure ()
    | .error _ =>
      throw s!"the stream update response member ts must be a string, got {tsJson.compress}"
    let expected : UpdateSettings :=
      { max_msgs_per_subject := Int.ofNat config.history
        max_age := config.maxAge
        storage := config.storage }
    let observed : UpdateSettings :=
      { max_msgs_per_subject := updated.max_msgs_per_subject
        max_age := updated.max_age
        storage := updated.storage }
    if expected != observed then
      pure (.error (.settingsMismatch expected observed))
    else
      pure (.ok ())

/-- The per-subject message counts a stream-info response reports.

`state.subjects` is the server's breakdown of the stream's stored messages by
subject; for a bucket each entry is a key's `$KV.<bucket>.<key>` subject and the
messages held for it.  The entries keep the order the parsed object exposes —
this parser adds no sort.  An absent, `null` or empty breakdown is no entries.
A breakdown that is not an object, or an entry whose value is not a
nonnegative integer, is a malformed response rather than an empty or partial
list.  The shared `InfoResult` decoder runs over the same document first and
requires a `state`, so a reply that reaches this parser carries one. -/
private def subjectCounts? (json : Json) : Except String (Array (String × Nat)) := do
  let state := json.getObjValD "state"
  match state.getObjVal? "subjects" with
  | .error _ => pure #[]
  | .ok subjects =>
    if subjects.isNull then
      pure #[]
    else
      match subjects.getObj? with
      | .error _ =>
        throw s!"the stream info response member state.subjects must be an \
          object of counts; got {subjects.compress}"
      | .ok object =>
        object.toArray.mapM (fun entry => do
          let count ←
            match entry.2.getNat? with
            | .ok count => pure count
            | .error _ =>
              throw s!"the stream info response member state.subjects \
                {entry.1} must be a nonnegative integer, got {entry.2.compress}"
          pure (entry.1, count))

/-- One filtered `STREAM.INFO` page: the typed response and its subject counts.

The request carries the bucket's subject filter and the page's offset.  The
server reports `state.subjects` only for a filtered request, so the filter is
part of every page request.  The reply is decoded by the shared `InfoResult`
first, then the raw `state.subjects` pairs are read from the same document. -/
private def readInfoPage (client : Client transportError) (stream filter : String)
    (offset : Int) :
    IO (Except (BucketInfoError transportError)
      (Api.Stream.StreamInfoResponse × Array (String × Nat))) := do
  match Api.Stream.InfoRequest.make? stream
      (some ({ subjects_filter := some filter, offset := some offset } :
        Api.Stream.StreamInfoRequest)) client.apiPrefix with
  | .error message => return .error (.invalidRequest message)
  | .ok infoRequest =>
    match ← request client infoRequest.subject
        (Api.Stream.InfoRequest.body infoRequest).compress.toUTF8 none with
    | .error error => return .error (ExchangeError.toBucketInfo error)
    | .ok message =>
      match responseText "the stream info response" message with
      | .error text => return .error (.malformed text)
      | .ok text =>
        match Json.parse text with
        | .error message =>
          return .error (.malformed s!"the stream info response: {message}")
        | .ok json =>
          match Api.Stream.InfoResult.ofJson? json with
          | .error message => return .error (.malformed message)
          | .ok (.error apiError) => return .error (.apiError apiError)
          | .ok (.ok response) =>
            if response.offset != offset then
              return .error (.malformed
                s!"the stream info page expected offset {offset}, \
                  observed offset {response.offset}")
            match subjectCounts? json with
            | .error message => return .error (.malformed message)
            | .ok subjects => return .ok (response, subjects)

/-- Append the remaining filtered `STREAM.INFO` pages until `total` is covered.

The next offset is the page's reported offset plus the number of subjects that
page reported, so a nonempty page advances the walk by its contributions.  A
page whose subjects are empty while `total` still requires more is `malformed`
rather than a request for the same offset again.  Every page's transport,
request, API and malformed failures keep their own case. -/
private partial def collectSubjectPages (client : Client transportError)
    (stream filter : String) (accumulated : Array (String × Nat))
    (page : Api.Stream.StreamInfoResponse) (pageSubjects : Array (String × Nat)) :
    IO (Except (BucketInfoError transportError) (Array (String × Nat))) := do
  let next := page.offset + Int.ofNat pageSubjects.size
  if next >= page.total then
    return .ok accumulated
  else if pageSubjects.isEmpty then
    return .error (.malformed
      s!"the stream info page at offset {page.offset} held no subjects, \
        but {page.total} matching subjects are reported")
  else
    match ← readInfoPage client stream filter next with
    | .error error => return .error error
    | .ok (nextPage, nextSubjects) =>
      collectSubjectPages client stream filter (accumulated ++ nextSubjects)
        nextPage nextSubjects

/-- Read a bucket's stream description and its per-subject message counts.

The reads are `$JS.API.STREAM.INFO.KV_<bucket>` requests by default (or the
same routes under `client.apiPrefix`) filtered to the bucket's
`$KV.<bucket>.>` subjects, paged by offset: the server reports the
`state.subjects` breakdown only for a filtered request, and reports at most
100000 subjects per page.  The first page's typed response is the result's
`stream` — the stream's configuration (the bucket's history as
`max_msgs_per_subject`, its maximum age and storage among the server's other
settings) and its state, including the message totals.  `subjects` accumulates
each page's raw `state.subjects` pairs, one entry per stored subject (for a
bucket, one per key's `$KV.<bucket>.<key>` subject) with the messages held for
it, appended in page order and within each page in the order the parsed object
exposes.

The next offset is the page's reported offset plus the number of entries that
page contributed, and paging stops once that reaches the reported `total`.  A
page that contributes no entries while `total` still requires more is a
malformed reply rather than a request for the same offset again.  A stream with
no matching subjects reports `total` 0 and an empty `subjects`.

The result is not an atomic snapshot: the pages are separate exchanges, so a
concurrent write, delete or per-subject retention eviction can change the
subjects and counts between pages, including making a later page disagree with
the first page's totals.  A server refusal on any page keeps the whole
`ApiError` under `.apiError`; a malformed reply, a request
timeout/no-responders/closed outcome and a transport failure each keep their
own case. -/
def bucketInfo (client : Client transportError) (bucket : String) :
    IO (Except (BucketInfoError transportError) BucketInfo) := do
  let stream := streamName bucket
  let filter := Key.subjectFilter bucket
  match ← readInfoPage client stream filter 0 with
  | .error error => return .error error
  | .ok (first, subjects) =>
    match ← collectSubjectPages client stream filter subjects first subjects with
    | .error error => return .error error
    | .ok all => return .ok { stream := first, subjects := all }

/-- Read a bucket's status: message totals, history depth, last sequence and
per-key counts.

The reads are exactly `bucketInfo`'s bounded sequence of filtered, offset-paged
`$JS.API.STREAM.INFO.KV_<bucket>` requests by default (or the same routes
under `client.apiPrefix`), projected through
`BucketInfo.status`; this adds no exchange sequence and returns the same
`BucketInfoError` cases.  `messages`, `bytes` and `lastSeq` come from the
stream state, `history` is the server's configured `max_msgs_per_subject`
(preserving `-1` for unlimited), and `subjects` is the per-subject message
breakdown accumulated across the pages.  The result is not an atomic snapshot
for the same reason `bucketInfo` is not: the pages are separate exchanges. -/
def bucketStatus (client : Client transportError) (bucket : String) :
    IO (Except (BucketInfoError transportError) BucketStatus) := do
  match ← bucketInfo client bucket with
  | .error error => return .error error
  | .ok info => return .ok info.status

/-- Update a bucket's stream settings and confirm the server applied them.

`config` is the bucket's complete requested settings: `history`, `maxAge` and
`storage` replace those three stream-configuration members, and every other
member of the current configuration is preserved as the server reported it.
`allowMsgTtl` is a create-time setting: an update does not send or compare
`allow_msg_ttl`, so the server's current value is preserved.
The sequence is one `$JS.API.STREAM.INFO.KV_<bucket>` read followed by one
`$JS.API.STREAM.UPDATE.KV_<bucket>` request by default (or the same routes
under `client.apiPrefix`) carrying the whole configuration.

The raw configuration object is carried forward rather than the decoded
`StreamConfig`, because the decoded model does not name every member the
server reports and would drop them on re-encoding, resetting the stream's
unmodeled settings.  `Unit` is returned only after the update reply is
validated as this operation's success shape and its reported
`max_msgs_per_subject`, `max_age` and `storage` are the requested ones; a reply
reporting other settings is `.settingsMismatch` with the expected and the
observed settings.  A server refusal — including a refusal of a storage-type
change — is returned as the server's own whole `ApiError` under `.apiError`,
and no delete-and-recreate route is attempted.  A `history` of 0 is
`.invalidRequest` before either exchange: a bucket asks for at least one
revision per key. -/
def updateBucket (client : Client transportError) (config : BucketConfig) :
    IO (Except (UpdateBucketError transportError) Unit) := do
  if config.history == 0 then
    return .error (.invalidRequest
      "a bucket asks for at least one revision per key: history is 0")
  let stream := BucketConfig.streamName config
  match Api.Stream.StreamSubject.update? stream client.apiPrefix with
  | .error message => return .error (.invalidRequest message)
  | .ok updateSubject =>
    match Api.Stream.InfoRequest.make? stream none client.apiPrefix with
    | .error message => return .error (.invalidRequest message)
    | .ok infoRequest =>
      match ← request client infoRequest.subject
          (Api.Stream.InfoRequest.body infoRequest).compress.toUTF8 none with
      | .error error => return .error (ExchangeError.toUpdateBucket error)
      | .ok message =>
        match responseText "the stream info response" message with
        | .error text => return .error (.malformed text)
        | .ok text =>
          match Json.parse text with
          | .error message =>
            return .error (.malformed s!"the stream info response: {message}")
          | .ok json =>
            match Api.Stream.InfoResult.ofJson? json with
            | .error message => return .error (.malformed message)
            | .ok (.error apiError) => return .error (.apiError apiError)
            | .ok (.ok _) =>
              match json.getObjVal? "config" with
              | .error _ =>
                return .error (.malformed
                  "the stream info response has no member config")
              | .ok configJson =>
                match updateConfigJson configJson config with
                | .error message => return .error (.malformed message)
                | .ok body =>
                  match ← request client updateSubject body.compress.toUTF8 none with
                  | .error error => return .error (ExchangeError.toUpdateBucket error)
                  | .ok message =>
                    match responseText "the stream update response" message with
                    | .error text => return .error (.malformed text)
                    | .ok text =>
                      match updateResponse? config stream text with
                      | .error message => return .error (.malformed message)
                      | .ok (.error error) => return .error error
                      | .ok (.ok ()) => return .ok ()

/-- Delete a bucket's stream and, with it, the stream's consumers.

The exchange is one `$JS.API.STREAM.DELETE.KV_<bucket>` request by default (or
the same route under `client.apiPrefix`) with an empty body.  JetStream
removes a stream's consumers together with the stream, so a
successful delete leaves neither the bucket's stream nor any consumer it held.
A reply with `success: false` is `.notDeleted` rather than a deletion, and a
server refusal keeps the whole `ApiError`. -/
def deleteBucket (client : Client transportError) (bucket : String) :
    IO (Except (DeleteBucketError transportError) Unit) := do
  match Api.Stream.DeleteRequest.make? (streamName bucket) client.apiPrefix with
  | .error message => return .error (.invalidRequest message)
  | .ok deleteRequest =>
    match ← request client deleteRequest.subject
        (Api.Stream.DeleteRequest.body deleteRequest).compress.toUTF8 none with
    | .error error => return .error (ExchangeError.toDeleteBucket error)
    | .ok message =>
      match responseText "the stream delete response" message with
      | .error text => return .error (.malformed text)
      | .ok text =>
        match Api.Stream.DeleteResult.ofJsonString? text with
        | .error message => return .error (.malformed message)
        | .ok (.error apiError) => return .error (.apiError apiError)
        | .ok (.ok response) =>
          if response.success then
            return .ok ()
          else
            return .error (.notDeleted
              "the server answered the stream delete with success false")

/-- Purge every stored message in a bucket and return the purged count.

The exchange is one `$JS.API.STREAM.PURGE.KV_<bucket>` request by default (or
the same route under `client.apiPrefix`) whose body is
`{"filter":"$KV.<bucket>.>"}`, so only the bucket's own subjects are purged.
The server removes every stored message under the bucket, including `DEL`
tombstones and `PURGE` markers, while the stream, its configuration and its
consumers remain; the `purged` count the server reported is returned on
success.

This is the bucket-purge third of the tombstone policy: a key `delete` leaves
its `DEL` marker as the latest message and in history, and a key `purge` rolls
the key's older revisions up leaving only its `PURGE` marker; a bucket purge
erases all of a bucket's messages and markers and leaves no per-key tombstone
behind.  Afterward a key that was never written, deleted or key-purged reads
the same way: `get` reports `Missing.noMessage` with the server's `(404,
10037)`, `history` is empty, `keys` is empty, and a later put works.

A reply with `success: false` is `PurgeBucketError.notPurged` carrying the
reported count rather than a purge, a server refusal keeps the whole `ApiError`
under `.apiError`, and a malformed reply, a request failure and a transport
failure each keep their own case.  A bucket whose stream name is not a single
subject token is `.invalidRequest` before any exchange. -/
def purgeBucket (client : Client transportError) (bucket : String) :
    IO (Except (PurgeBucketError transportError) Nat) := do
  match BucketPurgeRequest.make? bucket client.apiPrefix with
  | .error message => return .error (.invalidRequest message)
  | .ok purgeRequest =>
    match ← request client purgeRequest.subject
        (BucketPurgeRequest.body purgeRequest).compress.toUTF8 none with
    | .error error => return .error (ExchangeError.toPurgeBucket error)
    | .ok message =>
      match responseText "the stream purge response" message with
      | .error text => return .error (.malformed text)
      | .ok text =>
        match BucketPurgeResult.ofJsonString? text with
        | .error message => return .error (.malformed message)
        | .ok (.error apiError) => return .error (.apiError apiError)
        | .ok (.ok purged) => return .ok purged
        | .ok (.notPurged purged) =>
          return .error (.notPurged purged
            "the server answered the stream purge with success false")

/-! ## Consumer administration -/

/-- Create the named ephemeral pull consumer a history read or a watch runs
over.

`config` decides the start policy, filter and acknowledgement policy; this
helper performs one checked `$JS.API.CONSUMER.CREATE.{stream}.{consumer}`
exchange by default (or the same route under `client.apiPrefix`) and decodes
its typed result.  The subject constructor refuses a
stream or consumer name that is not a single subject token and a configuration
naming another consumer, and the response's consumer description is returned
so a caller reads the settings the server applied. -/
private def createConsumer (client : Client transportError) (stream consumer : String)
    (config : ConsumerConfig) :
    IO (Except (ConsumerError transportError) Api.Consumer.ConsumerInfo) := do
  match Api.Consumer.CreateRequest.make? stream consumer stream config client.apiPrefix with
  | .error message => return .error (.invalidRequest message)
  | .ok createRequest =>
    match ← request client createRequest.subject
        (Api.Consumer.CreateRequest.body createRequest).compress.toUTF8 none with
    | .error error => return .error (ExchangeError.toConsumer error)
    | .ok message =>
      match responseText "the consumer create response" message with
      | .error text => return .error (.malformed text)
      | .ok text =>
        match Api.Consumer.CreateResult.ofJsonString? text with
        | .error message => return .error (.malformed message)
        | .ok (.error apiError) => return .error (.apiError apiError)
        | .ok (.ok info) => return .ok info

/-- Read a consumer's typed description.

The exchange is one `$JS.API.CONSUMER.INFO.{stream}.{consumer}` request by
default (or the same route under `client.apiPrefix`) with an empty body.
History reads `num_pending` from the answer as its finite bound;
a refusal, a malformed answer and a transport or request failure each keep
their own `ConsumerError` case. -/
private def consumerInfo (client : Client transportError) (stream consumer : String) :
    IO (Except (ConsumerError transportError) Api.Consumer.ConsumerInfo) := do
  match Api.Consumer.InfoRequest.make? stream consumer client.apiPrefix with
  | .error message => return .error (.invalidRequest message)
  | .ok infoRequest =>
    match ← request client infoRequest.subject
        (Api.Consumer.InfoRequest.body infoRequest).compress.toUTF8 none with
    | .error error => return .error (ExchangeError.toConsumer error)
    | .ok message =>
      match responseText "the consumer info response" message with
      | .error text => return .error (.malformed text)
      | .ok text =>
        match Api.Consumer.InfoResult.ofJsonString? text with
        | .error message => return .error (.malformed message)
        | .ok (.error apiError) => return .error (.apiError apiError)
        | .ok (.ok info) => return .ok info

/-- Delete a consumer and require the server to report it deleted.

The exchange is one `$JS.API.CONSUMER.DELETE.{stream}.{consumer}` request by
default (or the same route under `client.apiPrefix`) with an empty body.  A
success `type` carrying `success: true` is the deletion; a
`success: false` answer is `ConsumerError.notDeleted` and an `error` member is
the typed API error, so an undeleted consumer is never reported as stopped. -/
private def deleteConsumer (client : Client transportError) (stream consumer : String) :
    IO (Except (ConsumerError transportError) Unit) := do
  match Api.Consumer.DeleteRequest.make? stream consumer client.apiPrefix with
  | .error message => return .error (.invalidRequest message)
  | .ok deleteRequest =>
    match ← request client deleteRequest.subject
        (Api.Consumer.DeleteRequest.body deleteRequest).compress.toUTF8 none with
    | .error error => return .error (ExchangeError.toConsumer error)
    | .ok message =>
      match responseText "the consumer delete response" message with
      | .error text => return .error (.malformed text)
      | .ok text =>
        match Api.Consumer.DeleteResult.ofJsonString? text with
        | .error message => return .error (.malformed message)
        | .ok (.error apiError) => return .error (.apiError apiError)
        | .ok (.ok response) =>
          if response.success then
            return .ok ()
          else
            return .error (.notDeleted
              "the server answered the consumer delete with success false")

/-! ## Bounded pulls -/

/-- Read one delivered pull message as a watch entry.

The stream sequence is the `$JS.ACK` reply subject's stream-sequence field, and
the reply's stream and consumer names must be the pull's own: a delivery
addressed to another consumer is a malformed answer to this request, not an
entry.  The operation is the delivery's parsed `KV-Operation` header; an
unrecognized or repeated operation is malformed rather than guessed.  A
delivery with no reply subject, a reply that is not an acknowledgement subject,
or a subject that is not UTF-8 text is malformed too.  No stored `time` is
manufactured: a pull delivery does not carry one. -/
private def parseDelivery (stream consumer : String) (message : Nats.Msg) :
    Except (NextError transportError) Watch.Entry := do
  let subject ←
    match String.fromUTF8? message.subject.toByteArray with
    | some text => pure text
    | none =>
      throw (.malformed "a delivered KV message carries a subject that is not UTF-8 text")
  let reply ←
    match message.reply with
    | none =>
      throw (.malformed "a delivered KV message carries no reply subject, \
        so its stream sequence is unknown")
    | some replyView =>
      match String.fromUTF8? replyView.toByteArray with
      | some text => pure text
      | none =>
        throw (.malformed "a delivered KV message carries an acknowledgement \
          subject that is not UTF-8 text")
  let address ←
    match Ack.AckAddress.parse reply with
    | .error text =>
      throw (.malformed s!"a delivered KV message carries a malformed \
        acknowledgement subject: {text}")
    | .ok address => pure address
  if address.stream != stream then
    throw (.malformed s!"a delivered KV message is addressed to stream \
      {repr address.stream}, expected {repr stream}")
  if address.consumer != consumer then
    throw (.malformed s!"a delivered KV message is addressed to consumer \
      {repr address.consumer}, expected {repr consumer}")
  let kind ←
    match Watch.Kind.ofHeaders? message.headers with
    | .error text => throw (.malformed text)
    | .ok kind => pure kind
  pure
    { streamSeq := address.streamSeq
      subject
      payload := message.payload.toByteArray
      headers := message.headers
      kind }

/-- Classify one bounded pull's batch as at most one entry, no entry, or a
typed failure.

A one-message request accepts at most one message: more than one is malformed,
and so is a delivery accompanied by a terminal status, because that status
cannot say what ended a wait that already delivered.  One message alone is the
delivery, parsed as one entry.  With no message, a 404 (no message available)
and a 408 (the request's wait expired) both mean no entry was delivered within
this bounded pull, so they are `none`; a 409 is the consumer's deletion, and
every other status — an idle heartbeat or one this model does not know — is
`unexpectedStatus` rather than a fabricated absence.  A batch with neither a
message nor a terminal status is malformed too: the host's deadline elapsed
with nothing to report, so no broker answer was read. -/
private def classifyBatch (stream consumer : String) (batch : Fetch.Batch) :
    Except (NextError transportError) (Option Watch.Entry) :=
  match batch.messages with
  | [] =>
    match batch.status with
    | none =>
      .error (.malformed
        "a bounded pull returned neither a delivery nor a terminal status")
    | some (.noMessages _) => .ok none
    | some (.requestTimeout _) => .ok none
    | some (.consumerDeleted _) => .error .consumerDeleted
    | some status => .error (.unexpectedStatus status)
  | [message] =>
    match batch.status with
    | none =>
      match parseDelivery stream consumer message with
      | .error error => .error error
      | .ok entry => .ok (some entry)
    | some _ =>
      .error (.malformed
        "a bounded pull returned a delivery and a terminal status: a status \
          cannot end a batch that already delivered")
  | messages =>
    .error (.malformed s!"a single-message pull returned {messages.length} \
      messages, at most one is accepted")

/-- Perform one bounded pull and classify its batch.

The pull is one `client.host.pullBatch` call carrying the stream, the consumer,
`fetchRequest` and the client's deadline, so the batch size, the wait and
`no_wait` are the caller's and the host owns the receive path.  A transport
failure keeps its own error.  A delivered message is parsed as one entry; 404
and 408 from the broker mean no entry was delivered within this bounded pull
and are `none`; 409 is `consumerDeleted`, and any other status or a batch shape
this one-message pull does not accept is its own typed failure, never a
fabricated absence. -/
private def pull (client : Client transportError) (stream consumer : String)
    (fetchRequest : Fetch.FetchRequest) :
    IO (Except (NextError transportError) (Option Watch.Entry)) := do
  match ← client.host.pullBatch stream consumer fetchRequest client.timeoutMs with
  | .error error => return .error (.transport error)
  | .ok batch => return classifyBatch stream consumer batch

/-! ## History -/

/-- The named ephemeral pull consumer a history read or a watch uses.

A history consumer starts at `deliver_policy: all`; a watch consumer starts at
`deliver_policy: by_start_sequence` with the caller's sequence.  Both are
ephemeral (`name` set, no `durable_name`), pull (no `deliver_subject`), replay
`.instant`, acknowledge none, and filter their single subject.
-/
private def consumerConfig (consumer filterSubject : String) (deliverPolicy : DeliverPolicy)
    (startSequence : Option Nat) : ConsumerConfig :=
  { name := some consumer
    durable_name := none
    ack_policy := .none
    deliver_policy := deliverPolicy
    opt_start_seq := startSequence
    opt_start_time := none
    ack_wait := none
    max_deliver := none
    replay_policy := .instant
    filter_subject := some filterSubject
    deliver_subject := none
    deliver_group := none
    max_ack_pending := none
    max_waiting := none }

/-- Read `remaining` more entries into `entries`, in delivery order.

The consumer's `num_pending` from the info response is the bound: exactly that
many single-message no-wait pulls are made.  A pull that delivered no message
before the bound was reached ends the read as `incomplete`, so a snapshot is
never silently short. -/
private partial def readHistory (client : Client transportError) (stream consumer : String)
    (expected : Nat) :
    Nat → List Watch.Entry → IO (Except (HistoryError transportError) (List Watch.Entry))
  | 0, entries => pure (.ok entries.reverse)
  | remaining + 1, entries => do
    match ← pull client stream consumer { batch := 1, no_wait := true } with
    | .error error => pure (.error (.read error))
    | .ok none => pure (.error (.incomplete expected entries.length))
    | .ok (some entry) =>
      readHistory client stream consumer expected remaining (entry :: entries)

/-- Delete the history consumer after a failure and report what happened.

The delete is attempted after every successful creation, so a failed info read
or a failed pull does not leave the ephemeral consumer behind.  When the delete
itself fails, that failure is returned instead of `failure`: a consumer left at
the broker is the operation's remaining observable effect. -/
private def finishHistory (client : Client transportError) (stream consumer : String)
    (failure : HistoryError transportError) :
    IO (Except (HistoryError transportError) α) := do
  match ← deleteConsumer client stream consumer with
  | .error error => return .error (.cleanup error)
  | .ok () => return .error failure

/-- Read a key's retained revisions in stream sequence order.

The exchange sequence is one `CONSUMER.CREATE`, one `CONSUMER.INFO`, exactly
`num_pending` no-wait single-message pulls, and one `CONSUMER.DELETE`.  The
consumer is the caller's named ephemeral pull consumer with a key filter and
`deliver_policy: all`, so the info response's `num_pending` bounds the snapshot:
later appends are not included, and the read stops at that count.  The entries
are the key's revisions in broker delivery order, each typed as a put, delete
or purge by its stored header.  A bucket purge removes every stored message
under the bucket, markers included, so a purged bucket's history is empty.

A client-supplied consumer name is required: the administration API addresses
named consumers and this client has no name generator or mutable identity
source, so the caller owns the name and must not reuse a live one.  A key that
cannot name a filter subject is `HistoryError.invalidRequest`, and a bucket
whose stream name cannot be a subject token is the create's
`ConsumerError.invalidRequest`; a pull that delivered fewer messages than the
bound or a malformed delivery is its own case; the consumer is deleted after
every successful creation, and a delete failure is `HistoryError.cleanup`. -/
def history (client : Client transportError) (bucket key consumer : String) :
    IO (Except (HistoryError transportError) (List Watch.Entry)) := do
  let stream := streamName bucket
  match Key.subject? bucket key with
  | .error message => return .error (.invalidRequest message)
  | .ok filterSubject =>
    match ← createConsumer client stream consumer
        (consumerConfig consumer filterSubject .all none) with
    | .error error => return .error (.create error)
    | .ok _ =>
      match ← consumerInfo client stream consumer with
      | .error error => finishHistory client stream consumer (.info error)
      | .ok info =>
        match ← readHistory client stream consumer info.num_pending
            info.num_pending [] with
        | .error error => finishHistory client stream consumer error
        | .ok entries =>
          match ← deleteConsumer client stream consumer with
          | .error error => return .error (.cleanup error)
          | .ok () => return .ok entries

/-! ## Keys -/

/-- Read `remaining` more entries, folding each delivery's key and
`(streamSeq, kind)` into `state`.

The consumer's `num_pending` from the info response is the bound: at most that
many single-message no-wait pulls are made, and `received` counts the deliveries
so far.  A pull that delivered no message before the bound was reached ends the
read as `incomplete`, so an enumeration is never silently short.  Each
delivery's subject is reduced to its key before its latest state entry is
recorded, so the map holds one entry per key rather than every retained
revision, and a subject outside the bucket's filter or a suffix the key grammar
refuses ends the read as `read` rather than being dropped.  The consumer
delivers in stream sequence order, so recording each delivery under its key
leaves that key's latest `(streamSeq, kind)` in the map.
-/
private partial def readKeys (client : Client transportError)
    (bucket stream consumer : String) (expected : Nat) :
    Nat → Nat → Watch.KeyState.Map →
    IO (Except (KeysError transportError) Watch.KeyState.Map)
  | 0, _, state => pure (.ok state)
  | remaining + 1, received, state => do
    match ← pull client stream consumer { batch := 1, no_wait := true } with
    | .error error => pure (.error (.read error))
    | .ok none => pure (.error (.incomplete expected received))
    | .ok (some entry) =>
      match entry.key? bucket with
      | .error message => pure (.error (.read (.malformed message)))
      | .ok key =>
        readKeys client bucket stream consumer expected remaining (received + 1)
          (Watch.KeyState.step state key entry.streamSeq entry.kind)

/-- Delete the keys consumer after a failure and report what happened.

The delete is attempted after every successful creation, so a failed info read,
a failed pull or an unreadable delivery does not leave the ephemeral consumer
behind.  When the delete itself fails, that failure is returned instead of
`failure`: a consumer left at the broker is the operation's remaining
observable effect. -/
private def finishKeys (client : Client transportError) (stream consumer : String)
    (failure : KeysError transportError) :
    IO (Except (KeysError transportError) α) := do
  match ← deleteConsumer client stream consumer with
  | .error error => return .error (.cleanup error)
  | .ok () => return .error failure

/-- Read the bucket's latest-operation state through one bounded enumeration.

This is the shared exchange sequence of `keys` and `keyRevisions`: one
`CONSUMER.CREATE` for the caller's named ephemeral pull consumer filtered to
the bucket's `$KV.<bucket>.>`, one `CONSUMER.INFO`, up to `num_pending`
no-wait single-message pulls, and one `CONSUMER.DELETE`.  The info response's
`num_pending` bounds the read count: at most that many single-message pulls are
made.  It is not an atomic snapshot.  A concurrent write can change what the
consumer's pending set holds, including a per-subject retention eviction that
drops a revision before it is delivered, so concurrent writes are outside this
enumeration's guarantee.

Each subject's latest retained operation is recorded in the folded key state: a
`KV-Operation: DEL` tombstone and a `PURGE` marker both leave the key non-live,
and a put under the same subject after either marker is a later sequence and
makes the key live again with that put's sequence.  A bucket purge removes every
retained message under the bucket, markers included, so a purged bucket has no
keys.  The bucket prefix is removed and the rest is the key, so a dotted key
keeps its suffix unchanged; a delivered subject outside the bucket's filter or
carrying a suffix the key grammar refuses is `KeysError.read`.

A client-supplied consumer name is required: the administration API addresses
named consumers and this client has no name generator or mutable identity
source, so the caller owns the name and must not reuse a live one.  An invalid
bucket stream name is the create's `ConsumerError.invalidRequest`.  The
consumer is deleted after every successful creation, so a failed info read, a
failed pull or an unreadable delivery does not leave it behind; a cleanup
delete failure is `KeysError.cleanup` and is reported instead of the failure
that preceded it. -/
private def keysConsumerState (client : Client transportError) (bucket consumer : String) :
    IO (Except (KeysError transportError) Watch.KeyState.Map) := do
  let stream := streamName bucket
  match ← createConsumer client stream consumer
      (consumerConfig consumer (Key.subjectFilter bucket) .all none) with
  | .error error => return .error (.create error)
  | .ok _ =>
    match ← consumerInfo client stream consumer with
    | .error error => finishKeys client stream consumer (.info error)
    | .ok info =>
      match ← readKeys client bucket stream consumer info.num_pending info.num_pending 0 ∅ with
      | .error error => finishKeys client stream consumer error
      | .ok state =>
        match ← deleteConsumer client stream consumer with
        | .error error => return .error (.cleanup error)
        | .ok () => return .ok state

/-- List a bucket's live key names.

The enumeration is `keysConsumerState`'s bounded read and liveness rule: each
subject's latest retained operation decides whether the key is live, a
`KV-Operation: DEL` tombstone and a `PURGE` marker both leave the key out, and a
later put makes it live again.  The names are unique, the bucket prefix is
removed so a dotted key keeps its suffix, and their order is not promised; a
delivered subject outside the bucket's filter or carrying a suffix the key
grammar refuses is `KeysError.read`.  A failed read still deletes the consumer,
and a cleanup delete failure is `KeysError.cleanup` instead of the preceding
failure. -/
def keys (client : Client transportError) (bucket consumer : String) :
    IO (Except (KeysError transportError) (List String)) := do
  match ← keysConsumerState client bucket consumer with
  | .error error => return .error error
  | .ok state => return .ok (Watch.KeyState.liveKeys state)

/-- List each live key with its latest put stream sequence.

This is the same bounded enumeration and liveness rule as `keys`
(`keysConsumerState`): one `CONSUMER.CREATE` filtered to `$KV.<bucket>.>`, one
`CONSUMER.INFO`, up to `num_pending` no-wait single-message pulls, and one
`CONSUMER.DELETE`, with the same error outcomes and cleanup ordering.  Each
delivery's key and `(streamSeq, kind)` are folded in delivery order, so the
returned pair for a live key is `(key, stream sequence of its latest put)`.
Exactly one pair is returned per live key, in no promised order; a key whose
latest retained operation is a delete or purge marker is omitted, and a later
put restores it with the later sequence.  Dotted keys keep their suffix, and a
malformed delivered subject is `KeysError.read`.  The read is bounded by
`num_pending` and is not an atomic snapshot, so concurrent writes are outside
its guarantee. -/
def keyRevisions (client : Client transportError) (bucket consumer : String) :
    IO (Except (KeysError transportError) (List (String × Nat))) := do
  match ← keysConsumerState client bucket consumer with
  | .error error => return .error error
  | .ok state => return .ok (Watch.KeyState.liveRevisions state)

/-! ## Watches -/

/-- Start watching a target from a caller-chosen stream sequence.

The exchange is one `CONSUMER.CREATE` for the caller's named ephemeral pull
consumer: a key target filters the key's `$KV.<bucket>.<key>` subject, a
pattern target filters `$KV.<bucket>.<pattern>` (with `*` matching one key
token and a final `>` matching that token and deeper tokens), a bucket target
filters `$KV.<bucket>.>`, and the consumer starts at `startSequence` with
`deliver_policy: by_start_sequence`, `.instant` replay and acknowledgements
off.  `startSequence` must be positive: zero is not a stream sequence, and the
server's by-start-sequence consumer starts at one.  The returned `Handle`
carries the stream, consumer, target and start sequence the subsequent
`watchNext` and `stopWatch` calls use. -/
def watch (client : Client transportError) (bucket consumer : String)
    (target : Watch.Target) (startSequence : Nat) :
    IO (Except (ConsumerError transportError) Watch.Handle) := do
  if startSequence == 0 then
    return .error (.invalidRequest
      "a watch needs a positive start sequence: 0 is not a stream sequence")
  let stream := streamName bucket
  match target.filter? bucket with
  | .error message => return .error (.invalidRequest message)
  | .ok filterSubject =>
    match ← createConsumer client stream consumer
        (consumerConfig consumer filterSubject .byStartSequence (some startSequence)) with
    | .error error => return .error error
    | .ok _ => return .ok { stream, consumer, target, startSequence }

/-- Pull at most one entry from a watch, bounded by the client's deadline.

The pull is one `CONSUMER.MSG.NEXT` batch request with `batch: 1`, no idle
heartbeat and `expires` half the client's `timeoutMs` converted from
milliseconds to nanoseconds, so the broker's wait expires before the host's
own deadline and its 408 answer is observable.  The host's bounded pull
performs the exchange and reports its batch.  A 404 or 408 is `none`; a
deleted consumer and any other status are typed failures.  A zero client
deadline cannot bound a pull, so it is invalid input. -/
def watchNext (client : Client transportError) (handle : Watch.Handle) :
    IO (Except (NextError transportError) (Option Watch.Entry)) := do
  if client.timeoutMs == 0 then
    return .error (.invalidRequest
      "a watch needs a positive host deadline: 0 cannot bound a pull")
  return (← pull client handle.stream handle.consumer
    { batch := 1, expires := some (client.timeoutMs * 500000), no_wait := false })

/-- Stop a watch by deleting its consumer.

The exchange is one `CONSUMER.DELETE.{stream}.{consumer}` request; the watch is
stopped only when the response says `success: true`.  A response saying it did
not delete is `ConsumerError.notDeleted`, and a refusal keeps the whole
`ApiError`, so a consumer that remains is never reported as stopped. -/
def stopWatch (client : Client transportError) (handle : Watch.Handle) :
    IO (Except (ConsumerError transportError) Unit) :=
  deleteConsumer client handle.stream handle.consumer

end Client
end Kv
end JetStream
end Nats
