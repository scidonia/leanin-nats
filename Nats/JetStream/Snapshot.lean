/-
  The JetStream stream snapshot and restore client: the chunked snapshot
  transfer on `$JS.API.STREAM.SNAPSHOT.{stream}` and the chunked restore on
  `$JS.API.STREAM.RESTORE.{stream}`, over a transport-neutral host of bounded
  request/reply exchanges, publishes, subscriptions and bounded receives.

  The module is transport-neutral.  A `Host` supplies three callbacks: one
  bounded request/reply exchange, one publish of a subject and payload, and one
  subscribe that returns a `Subscription`.  The subscription supplies a bounded
  receive, `nextWithin`, that reports a message, a silence when its bound
  elapsed, or an ended subscription, and an `unsubscribe`.  Every callback
  carries the transport's own error type, which stays a type parameter so the
  client reports it unchanged without importing a transport.  The client owns
  request construction, sequencing and classification; a transport adapter owns
  the socket and connection lifecycle.

  Every request subject is addressed under the client's `apiPrefix`, which
  defaults to `$JS.API` and can be configured to a domain-scoped
  `$JS.<domain>.API` or any imported or remapped prefix.  The prefix changes
  only the API request subjects.  The server's snapshot ack reply subjects and
  restore deliver subject are used verbatim as the server returned them,
  never rebuilt from the prefix or stream name.

  The protocol follows nats-server v2.15.3:

  * A snapshot request mirrors `JSApiStreamSnapshotRequest`: a required
    `deliver_subject` that must be a publish subject (reserved destinations
    remain the server's refusal), `no_consumers`, `chunk_size` (the server
    defaults to 128 KiB and clamps to 1 KiB..1 MiB), `window_size` (the server
    defaults to 8 MiB and clamps to 1 KiB..32 MiB) and `jsck` ("check all
    message's checksums prior to snapshot").  The server answers the request
    with a `stream_snapshot_response` carrying `config` and `state`, or an
    `error` envelope, and then streams chunks on the delivery subject.  The
    server sizes its in-flight window to `max(window_size, chunk_size)` and
    sends at most `maxInflight = wndSize / chunk_size` data chunks without
    waiting for acknowledgements, including a reply-less trailing partial chunk
    on a slot, followed by the empty terminal message without a slot.  A host's
    delivery subscription must therefore be able to queue at least
    `maxInflight + 1` messages; `maxSubscriptionCapacity` (`32769`, the worst
    case over the v2.15.3 clamps `32 MiB / 1 KiB + 1`) is that bound.
  * Snapshot data chunks are core messages on the delivery subject.  A chunk on
    the normal read path carries the reply subject
    `$JS.SNAPSHOT.ACK.<stream>.<nuid>.<len>.<index>` and is acknowledged by
    publishing an empty payload on that exact reply subject.  The final partial
    chunk read with an error and bytes is sent with no reply subject and no
    header, so it is a valid data chunk and is not acknowledged.
  * The terminal snapshot message is an empty payload whose header carries no
    status on streams that sent no normal-path chunk, or status `204` once one
    was sent; either is success.  A terminal `408 No Interest`, `408 No Flow
    Response` or `500 <error>` status is reported as a protocol status with its
    exact code and description.  nats-server v2.15.3 accepts and forwards
    `jsck`, and its v2 snapshot verifies each record's checksum while reading
    and aborts on a corrupt record, so a checksum or abort failure arrives as a
    server-reported `ApiError` before streaming or as a terminal `500` status
    mid-stream; this client does not parse the archive or verify checksums.
  * A restore request mirrors `JSApiStreamRestoreRequest` and carries `config`
    and `state`.  The server requires the subject's stream token to match
    `config.name`, refuses path separators and an existing stream with an API
    error, and answers with a `stream_restore_response` whose `deliver_subject`
    it generated (`$JS.SNAPSHOT.RESTORE.<stream>.<nuid>`) or an `error`
    envelope.
  * The restore protocol requires a reply subject on every client chunk.  Each
    chunk is one bounded request on the server-returned deliver subject; the
    server answers with an empty payload as a flow acknowledgement, or with a
    `stream_create_response` error envelope when a write fails.  An empty
    payload chunk ends the transfer, and the server answers that final empty
    request on its reply subject with the `stream_create_response` carrying the
    restored stream's info or an `error` envelope.

  Every exchange and every bounded receive uses the client's `timeoutMs`: a
  direct request, each snapshot chunk receive, each restore chunk request and
  the final restore request.  There is no overall deadline, no blocking sleep
  and no hidden timeout constant; a caller expecting slow delivery raises
  `timeoutMs` on its client.

  After a successful snapshot subscribe, the subscription is released exactly
  once on every exit path.  The primary failure is preserved when one exists,
  and a release failure after a successful snapshot is reported as a transport
  failure.  No acknowledgement, chunk or terminator is published after a
  failure.
-/
import Lean.Data.Json
import Nats.Headers
import Nats.Msg
import Nats.Request
import Nats.Subject
import Nats.JetStream.ApiPrefix
import Nats.JetStream.Api.Error
import Nats.JetStream.Api.Stream

namespace Nats
namespace JetStream
namespace Snapshot

open Lean

/-! ## Transport surface -/

/-- The number of messages a snapshot delivery subscription must be able to
queue without dropping any of the server's worst-case offered burst.

On nats-server v2.15.3 a snapshot request's `chunk_size` is clamped to
1 KiB..1 MiB and `window_size` to 1 KiB..32 MiB, with server defaults of
128 KiB and 8 MiB.  The server sets its in-flight window `wndSize` to
`max(window_size, chunk_size)` and its `maxInflight` to
`wndSize / chunk_size`, which is at most `32 MiB / 1 KiB = 32768`.  It then
sends at most `maxInflight` data chunks without waiting for an
acknowledgement, including a reply-less trailing partial chunk on a slot,
followed by the empty terminal message sent without a slot: `maxInflight + 1`
messages in all.  The worst case over the offered option space is therefore
`32768 + 1 = 32769` messages, which is this constant's value.

A host must size a snapshot delivery subscription's queue to at least
`maxSubscriptionCapacity` messages, or otherwise guarantee that no delivered
message is dropped: the client's default 64-message queue is far smaller and
drops silently.  The bound is scoped to nats-server v2.15.3's clamps; if those
clamps change, this constant and its documentation are the single place to
update. -/
def maxSubscriptionCapacity : Nat := 32769

/-- What one bounded receive produced. -/
inductive Arrival where
  /-- A message arrived within the bound. -/
  | message (message : Nats.Msg)
  /-- The bound elapsed with no message. -/
  | silent
  /-- The subscription ended before the bound elapsed. -/
  | ended
  deriving Repr

/-- One bounded request/reply exchange a snapshot or restore operation hands
to its transport host.

`subject` is the request subject, `payload` the request body, and `timeoutMs`
the deadline the host applies to the whole exchange.  Snapshot and restore
requests carry no header block. -/
structure Exchange where
  /-- The subject the request is published on. -/
  subject : String
  /-- The request body. -/
  payload : ByteArray
  /-- How long the host may wait for the answer, in milliseconds. -/
  timeoutMs : Nat := 5000
  deriving Repr, DecidableEq, BEq

/-- A live delivery subscription a snapshot operation receives messages on.

`nextWithin` waits at most the given milliseconds for the next message and
reports a message, `silent` when the bound elapsed, or `ended` when the
subscription ended.  `unsubscribe` releases the subscription and reports the
transport's error when the release fails.

A snapshot delivery subscription must be able to hold at least
`maxSubscriptionCapacity` messages without dropping any: a snapshot can offer
the whole worst-case in-flight burst plus the terminal message before the
caller drains or acknowledges them, and a queue drop is invisible to
`nextWithin`. -/
structure Subscription (transportError : Type) where
  /-- Read the next delivery, giving up after the given milliseconds. -/
  nextWithin : Nat → IO (Except transportError Arrival)
  /-- Release the subscription. -/
  unsubscribe : IO (Except transportError Unit)

/-- The transport a snapshot or restore client runs over.

`request` performs one bounded request/reply exchange and returns either the
transport's own error or the core's `Nats.RequestResult`.  `publish` publishes
one payload on a subject, used for the empty acknowledgement of a snapshot
chunk.  `subscribe` subscribes to a subject and returns the bounded subscription
the snapshot operation receives its chunks on.  Keeping the transport error a
type parameter lets the client report it unchanged in every outcome without
importing a transport. -/
structure Host (transportError : Type) where
  /-- Perform one request/reply exchange and return its settled result. -/
  request : Exchange → IO (Except transportError Nats.RequestResult)
  /-- Publish a payload on a subject. -/
  publish : String → ByteArray → IO (Except transportError Unit)
  /-- Subscribe to a subject and return the bounded subscription.

  The host must size a snapshot delivery subscription's queue to at least
  `maxSubscriptionCapacity` messages (or otherwise guarantee that no delivered
  message is dropped), because a snapshot can offer up to `maxInflight + 1`
  messages before the caller acknowledges them and queue drops are invisible
  to `nextWithin`. -/
  subscribe : String → IO (Except transportError (Subscription transportError))

/-- A snapshot and restore client: the host it runs over, the deadline every
exchange and bounded receive carries, and the JetStream API prefix its request
subjects are addressed under.

`timeoutMs` is the default every direct request, snapshot chunk receive,
restore chunk request and restore completion request carries.  A caller that
needs a different bound builds a client with another value, so the deadline is
client configuration rather than a hidden constant; it is never converted into
a broker outcome.

`apiPrefix` is the root every API request subject is built from: `$JS.API` by
default, or a configured domain/imported prefix.  It addresses API requests
only; server-returned ack reply subjects and restore deliver subjects are used
verbatim. -/
structure Client (transportError : Type) where
  /-- The transport that performs the exchanges, publishes and subscription. -/
  host : Host transportError
  /-- The deadline every exchange and bounded receive carries, in milliseconds. -/
  timeoutMs : Nat := 5000
  /-- The root subject API requests are addressed under; `$JS.API` by default. -/
  apiPrefix : ApiPrefix := .default

/-! ## Outcomes -/

/-- Why a bounded snapshot receive ended before the terminal message. -/
inductive Incomplete where
  /-- The bounded receive elapsed after the given milliseconds with no message. -/
  | timedOut (timeoutMs : Nat)
  /-- The delivery subscription ended before the terminal message. -/
  | ended
  deriving Repr, DecidableEq, BEq, Inhabited

/-- Why a snapshot or restore operation produced no completion.

The cases stay distinct so a caller can tell a refused input from a transport
failure, a request that settled without an answer, a reply this layer could not
decode, a server refusal, a snapshot terminal status and an incomplete bounded
receive. -/
inductive Error (transportError : Type) where
  /-- A stream name, delivery subject, configuration or chunk input was refused
  locally before anything was sent. -/
  | invalidRequest (message : String)
  /-- The core's request settled without an answer. -/
  | request (error : Nats.RequestError)
  /-- The transport failed an exchange, publish, subscribe, receive or release. -/
  | transport (error : transportError)
  /-- A reply or chunk was not a decodable or valid shape. -/
  | malformed (message : String)
  /-- The server refused the request in a response error envelope. -/
  | apiError (error : ApiError)
  /-- The snapshot's terminal message carried a status other than success. -/
  | protocolStatus (code : Nat) (description : String)
  /-- A bounded snapshot receive timed out or the subscription ended. -/
  | incomplete (incomplete : Incomplete)

/-- What a snapshot operation requests: the delivery subject and the server's
optional snapshot preferences. -/
structure SnapshotOptions where
  /-- The subject the server streams snapshot chunks to. -/
  deliver_subject : String
  /-- Exclude the stream's consumers from the snapshot. -/
  no_consumers : Bool := false
  /-- The preferred snapshot chunk size in bytes. -/
  chunk_size : Option Nat := none
  /-- The preferred in-flight snapshot window size in bytes. -/
  window_size : Option Nat := none
  /-- Ask the server to check message checksums before the snapshot. -/
  jsck : Bool := false
  deriving Repr, DecidableEq, BEq

/-- A completed snapshot: the stream's configuration and state reported by the
direct response, and the number and total bytes of the data chunks received. -/
structure SnapshotCompletion where
  /-- The configuration of the snapshotted stream. -/
  config : StreamConfig
  /-- The stream's state when the snapshot was taken. -/
  state : Api.Stream.StreamState
  /-- How many data chunks were received; the terminal message is not a chunk. -/
  chunks : Nat
  /-- The total payload bytes of the received data chunks. -/
  bytes : Nat
  deriving Repr, DecidableEq, BEq

/-- What a restore operation submits: the stream configuration, the starting
state and the snapshot archive chunks.

`state` defaults to the empty stream state.  An empty chunk is refused before
any host call because an empty payload is the server's end-of-transfer marker. -/
structure RestoreOptions where
  /-- The configuration of the stream to restore; its `name` is the stream. -/
  config : StreamConfig
  /-- The state the restored stream starts from. -/
  state : Api.Stream.StreamState := Api.Stream.StreamState.empty
  /-- The archive chunks to stream in order. -/
  chunks : Array ByteArray
  deriving Repr, DecidableEq, BEq

/-- A completed restore: the server's stream-create response and the number and
total bytes of the chunks it accepted with a flow acknowledgement. -/
structure RestoreCompletion where
  /-- The stream-create response the server returned for the final request. -/
  response : Api.Stream.StreamCreateResponse
  /-- How many chunks the server acknowledged before the terminator. -/
  chunks : Nat
  /-- The total payload bytes of the acknowledged chunks. -/
  bytes : Nat
  deriving Repr, DecidableEq, BEq

/-! ## Request plumbing -/

/-- Perform one bounded request through the client's host.

The host's transport error and the core's request error stay distinct, so a
caller can tell a socket failure from a timeout, a no-responders answer or a
closed client. -/
private def performRequest (client : Client transportError) (subject : String)
    (payload : ByteArray) :
    IO (Except (Error transportError) Nats.Msg) := do
  match ← client.host.request
      { subject := subject, payload := payload, timeoutMs := client.timeoutMs } with
  | .error error => return .error (.transport error)
  | .ok (.error error) => return .error (.request error)
  | .ok (.ok message) => return .ok message

/-- A reply's payload as JSON, or a message naming what could not be read.

A JetStream API response is a JSON document, so a reply that is not UTF-8 text
or not JSON is malformed rather than an empty or failed result. -/
private def responseJson (label : String) (message : Nats.Msg) :
    Except String Json :=
  match String.fromUTF8? message.payload.toByteArray with
  | none => .error s!"{label} is not UTF-8 text: {message.payload.size} bytes"
  | some text =>
    match Json.parse text with
    | .error message => .error message
    | .ok json => .ok json

/-- A status description decoded from its wire bytes as UTF-8, or empty when
the bytes are not valid UTF-8. -/
private def statusDescription (status : Nats.Headers.HeaderStatus) : String :=
  match String.fromUTF8? status.description.toByteArray with
  | some description => description
  | none => ""

/-! ## Snapshot -/

/-- The snapshot receive loop's unsettled outcome, before the subscription is
released exactly once by the caller. -/
private inductive SnapshotOutcome (transportError : Type) where
  /-- The terminal message succeeded with the accumulated chunk counts. -/
  | done (completion : SnapshotCompletion)
  /-- The snapshot failed with its primary typed error. -/
  | failed (error : Error transportError)

/-- Receive snapshot deliveries until the terminal message or a failure.

A non-empty payload is a data chunk.  A chunk carrying a status header, a
non-UTF-8 reply subject or a reply subject that is not a publish subject is
malformed.  A chunk carrying a reply subject is acknowledged with an empty
payload on that exact reply subject; a chunk with no reply subject is the
server's trailing partial chunk and is not acknowledged.  An empty payload is
the terminal message: no header, no status, or status `204` succeeds, while any
other status is a protocol status.  Every receive is bounded by
`client.timeoutMs`. -/
private partial def receiveChunks {transportError : Type}
    (client : Client transportError)
    (subscription : Subscription transportError)
    (config : StreamConfig) (state : Api.Stream.StreamState)
    (chunks bytes : Nat) :
    IO (SnapshotOutcome transportError) := do
  match ← subscription.nextWithin client.timeoutMs with
  | .error error => return .failed (.transport error)
  | .ok .silent => return .failed (.incomplete (.timedOut client.timeoutMs))
  | .ok .ended => return .failed (.incomplete .ended)
  | .ok (.message message) =>
    if message.payload.size == 0 then
      match message.headers with
      | none => return .done { config, state, chunks, bytes }
      | some headers =>
        match headers.status with
        | none => return .done { config, state, chunks, bytes }
        | some status =>
          if status.code == 204 then
            return .done { config, state, chunks, bytes }
          else
            return .failed (.protocolStatus status.code (statusDescription status))
    else
      let carriesStatus :=
        match message.headers with
        | some headers => headers.status.isSome
        | none => false
      if carriesStatus then
        return .failed (.malformed
          s!"a snapshot data chunk carried a terminal status header; only the empty terminal message may carry one")
      else
        let nextChunks := chunks + 1
        let nextBytes := bytes + message.payload.size
        match message.reply with
        | none =>
          receiveChunks client subscription config state nextChunks nextBytes
        | some reply =>
          match String.fromUTF8? reply.toByteArray with
          | none => return .failed (.malformed
              s!"a snapshot data chunk reply subject is not UTF-8 text: {reply.size} bytes")
          | some subject =>
            if !isPublishSubject subject then
              return .failed (.malformed
                s!"a snapshot data chunk reply subject {repr subject} is not a publish subject")
            else
              match ← client.host.publish subject ByteArray.empty with
              | .error error => return .failed (.transport error)
              | .ok () =>
                receiveChunks client subscription config state nextChunks nextBytes

/-- Take a snapshot of `stream` and report the stream's configuration and
state together with the received chunk count and bytes.

The request is one `$JS.API.STREAM.SNAPSHOT.{stream}` exchange by default (or
the same route under `client.apiPrefix`) whose body carries the checked
`SnapshotOptions`; an invalid stream name or delivery subject is refused as
`invalidRequest` before any host call.  The subscription to the delivery
subject is created before the request is sent, and the host must size its
queue to at least `maxSubscriptionCapacity` messages (or otherwise guarantee
no drop).  After a successful subscribe, the subscription is released exactly
once on every exit path: the primary error
is preserved when one exists, and a release failure after the snapshot
completed is reported as `.transport`. -/
def snapshotStream (client : Client transportError) (stream : String)
    (options : SnapshotOptions) :
    IO (Except (Error transportError) SnapshotCompletion) := do
  match Api.Stream.SnapshotRequest.make? stream options.deliver_subject
      options.no_consumers options.chunk_size options.window_size options.jsck
      client.apiPrefix with
  | .error message => return .error (.invalidRequest message)
  | .ok snapshotRequest =>
    match ← client.host.subscribe snapshotRequest.deliver_subject with
    | .error error => return .error (.transport error)
    | .ok subscription =>
      let outcome : SnapshotOutcome transportError ←
        match ← performRequest client snapshotRequest.subject
            (Api.Stream.SnapshotRequest.body snapshotRequest).compress.toUTF8 with
        | .error error => pure (.failed error)
        | .ok message =>
          match responseJson "the stream snapshot response" message with
          | .error message => pure (.failed (.malformed message))
          | .ok json =>
            match Api.Stream.SnapshotResult.ofJson? json with
            | .error message => pure (.failed (.malformed message))
            | .ok (.error apiError) => pure (.failed (.apiError apiError))
            | .ok (.ok response) =>
              receiveChunks client subscription response.config response.state 0 0
      match ← subscription.unsubscribe with
      | .error error =>
        match outcome with
        | .done _ => return .error (.transport error)
        | .failed primary => return .error primary
      | .ok () =>
        match outcome with
        | .done completion => return .ok completion
        | .failed primary => return .error primary

/-! ## Restore -/

/-- Send restore chunks in order, stopping at the first failure.

Each chunk is one bounded request on the server-returned deliver subject.  An
empty reply is the server's flow acknowledgement and counts the chunk and its
bytes; a non-empty reply is decoded as a stream-create response, where an
`error` envelope is `.apiError` and an unexpected success, wrong type, malformed
JSON or non-UTF-8 text is `.malformed`.  On any failure neither the remaining
chunks nor the terminator are sent. -/
private partial def sendRestoreChunks {transportError : Type}
    (client : Client transportError) (deliverSubject : String)
    (remaining : List ByteArray) (chunks bytes : Nat) :
    IO (Except (Error transportError) (Nat × Nat)) := do
  match remaining with
  | [] => return .ok (chunks, bytes)
  | chunk :: rest =>
    match ← performRequest client deliverSubject chunk with
    | .error error => return .error error
    | .ok message =>
      if message.payload.size == 0 then
        sendRestoreChunks client deliverSubject rest (chunks + 1) (bytes + chunk.size)
      else
        match responseJson "the stream restore chunk reply" message with
        | .error message => return .error (.malformed message)
        | .ok json =>
          match Api.Stream.CreateResult.ofJson? json with
          | .error message => return .error (.malformed message)
          | .ok (.error apiError) => return .error (.apiError apiError)
          | .ok (.ok _) => return .error (.malformed
              "the stream restore chunk reply carried a stream-create success instead of an empty flow acknowledgement or an error envelope")

/-- Restore `stream` from `options.chunks` and return the server's stream-create
response together with the count and bytes of the chunks it acknowledged.

Validation happens before any host call: the stream name must be a token, the
configuration's `name` must be the stream, and no chunk may be empty because an
empty payload is the server's end-of-transfer marker.  The request is one
`$JS.API.STREAM.RESTORE.{stream}` exchange by default (or the same route under
`client.apiPrefix`) carrying `config` and `state`.  On success its
`deliver_subject` is used verbatim for every chunk and for the final empty
terminator request; a missing or non-publishable deliver subject is
`malformed`.  The final reply is decoded as a stream-create response, where an
`error` envelope is `.apiError` and a wrong type, malformed JSON or non-UTF-8
text is `.malformed`.  No restore subscription is created client-side; the
server owns the deliver subscription, and every request is bounded by
`client.timeoutMs`. -/
def restoreStream (client : Client transportError) (stream : String)
    (options : RestoreOptions) :
    IO (Except (Error transportError) RestoreCompletion) := do
  match Api.Stream.RestoreRequest.make? stream options.config options.state
      client.apiPrefix with
  | .error message => return .error (.invalidRequest message)
  | .ok restoreRequest =>
    match options.chunks.find? (fun chunk => chunk.size == 0) with
    | some _ => return .error (.invalidRequest
        "a restore chunk is empty: an empty payload ends the server's restore transfer")
    | none =>
      match ← performRequest client restoreRequest.subject
          (Api.Stream.RestoreRequest.body restoreRequest).compress.toUTF8 with
      | .error error => return .error error
      | .ok message =>
        match responseJson "the stream restore response" message with
        | .error message => return .error (.malformed message)
        | .ok json =>
          match Api.Stream.RestoreResult.ofJson? json with
          | .error message => return .error (.malformed message)
          | .ok (.error apiError) => return .error (.apiError apiError)
          | .ok (.ok response) =>
            if !isPublishSubject response.deliver_subject then
              return .error (.malformed
                s!"the server's restore deliver subject {repr response.deliver_subject} is not a publish subject")
            else
              match ← sendRestoreChunks client response.deliver_subject
                  options.chunks.toList 0 0 with
              | .error error => return .error error
              | .ok (chunks, bytes) =>
                match ← performRequest client response.deliver_subject ByteArray.empty with
                | .error error => return .error error
                | .ok message =>
                  match responseJson "the stream restore completion response" message with
                  | .error message => return .error (.malformed message)
                  | .ok json =>
                    match Api.Stream.CreateResult.ofJson? json with
                    | .error message => return .error (.malformed message)
                    | .ok (.error apiError) => return .error (.apiError apiError)
                    | .ok (.ok response) =>
                      return .ok { response, chunks, bytes }

end Snapshot
end JetStream
end Nats
