/-
  The JetStream administration client: stream and consumer create, info,
  update, delete, pause, resume, list and names, stream purge, account info
  and limits, and stream-message get and delete, over a transport-neutral host
  of bounded request/reply exchanges.

  The module is transport-neutral.  A `Host` supplies one bounded callback that
  performs a request/reply exchange — subject, payload, timeout — and returns
  the transport's own error type or the core's `Nats.RequestResult`.  The
  client owns the request construction, the sequencing and the classification;
  a transport adapter owns the socket and the connection lifecycle.

  Every request is addressed under the client's `apiPrefix`, which defaults to
  `$JS.API` and can be configured to a domain-scoped `$JS.<domain>.API` or any
  imported or remapped prefix.  The prefix changes only the API request
  subjects; request bodies, reply decoding and typed outcomes stay the same.
  It is distinct from LeanIn's application `subjectPrefix`, which never applies
  to JetStream protocol subjects.

  Each request is exactly one exchange against a checked subject: there is no
  retry, no implicit read before an update or delete, and no fallback route.  A
  listing is a bounded sequence of page requests, one exchange each, and no
  other operation issues more than one exchange.  A transport timeout, a
  no-responders answer and a closed client stay the request error the core
  reported rather than being turned into a broker outcome.  A reply this layer
  cannot decode is `malformed`, and a server refusal is `apiError`, both
  distinct from a transport or request failure.

  The listing operations aggregate every page: a page that reports more
  matching entries than it covered is followed from the server-reported
  `offset + limit`, not from the number of entries the page returned, because a
  clustered response can omit a missing or offline entry while still counting
  it in `total`.  A page that does not advance past the requested offset is a
  malformed response rather than a loop that never ends.
-/
import Lean.Data.Json
import Nats.Request
import Nats.JetStream.ApiPrefix
import Nats.JetStream.Api.Stream
import Nats.JetStream.Api.Consumer
import Nats.JetStream.Api.Msg
import Nats.JetStream.Api.Account
import Nats.JetStream.Get

namespace Nats
namespace JetStream
namespace Admin

open Lean

namespace Client

/-! ## The transport host -/

/-- One bounded request/reply exchange an administration operation hands to its
transport host.

`subject` is the request subject, `payload` the request body, and `timeoutMs`
the deadline the host applies to the whole exchange.  Administration requests
carry no header block. -/
structure Exchange where
  /-- The subject the request is published on. -/
  subject : String
  /-- The request body. -/
  payload : ByteArray
  /-- How long the host may wait for the answer, in milliseconds. -/
  timeoutMs : Nat := 5000

/-- The transport an administration client runs over.

The callback performs one bounded request/reply exchange and returns either the
transport's own error or the core's `Nats.RequestResult`.  Keeping the
transport error a type parameter lets the client report it unchanged in every
operation's outcome without importing a transport. -/
structure Host (transportError : Type) where
  /-- Perform one request/reply exchange and return its settled result. -/
  request : Exchange → IO (Except transportError Nats.RequestResult)

end Client

/-- An administration client: the host it runs over, the deadline its requests
carry and the JetStream API prefix its request subjects are addressed under.

`timeoutMs` is the default every operation passes to the host.  A caller that
needs a different bound builds a client with another value, so the deadline is
client configuration rather than a hidden constant; it is never converted into
a broker outcome.

`apiPrefix` is the root every API request subject is built from: `$JS.API` by
default, or a configured domain/imported prefix.  It addresses API requests
only; payloads and reply decoding do not depend on it. -/
structure Client (transportError : Type) where
  /-- The transport that performs the exchanges. -/
  host : Client.Host transportError
  /-- The deadline every request carries, in milliseconds. -/
  timeoutMs : Nat := 5000
  /-- The root subject API requests are addressed under; `$JS.API` by default. -/
  apiPrefix : ApiPrefix := .default

namespace Client

/-! ## Outcomes -/

/-- Why an administration operation produced no typed response.

The cases stay distinct so a caller can tell a refused input from a transport
failure, a request that settled without an answer, a reply this layer cannot
decode, and a server refusal.  `notDeleted` is a delete or purge response that
answered `success: false`, which is not a deletion or a purge. -/
inductive Error (transportError : Type) where
  /-- An input or a name could not be made into a checked request. -/
  | invalidRequest (message : String)
  /-- The core's request settled without an answer. -/
  | request (error : Nats.RequestError)
  /-- The transport failed the exchange. -/
  | transport (error : transportError)
  /-- The reply was not a decodable response. -/
  | malformed (message : String)
  /-- The server refused the request. -/
  | apiError (error : ApiError)
  /-- The server answered a delete or purge with `success: false`. -/
  | notDeleted (message : String)

/-- The settled exchange results before an operation classifies them. -/
private inductive ExchangeError (transportError : Type) where
  /-- The transport failed the exchange. -/
  | transport (error : transportError)
  /-- The core's request settled without an answer. -/
  | request (error : Nats.RequestError)

namespace ExchangeError

/-- The exchange outcome as an administration outcome. -/
private def toError : ExchangeError transportError → Error transportError
  | .transport error => .transport error
  | .request error => .request error

end ExchangeError

/-! ## Request plumbing -/

/-- Perform one request through the client's host.

The host's transport error and the core's request error stay distinct, so a
caller can tell a socket failure from a timeout or a no-responders answer. -/
private def request (client : Client transportError) (subject : String)
    (payload : ByteArray) :
    IO (Except (ExchangeError transportError) Nats.Msg) := do
  match ← client.host.request
      { subject := subject, payload := payload, timeoutMs := client.timeoutMs } with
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

/-- Perform one request and parse its reply as a JSON document.

The request's own body is encoded with `compress.toUTF8`, the same body
encoding the leaf API builders produce.  A transport failure, a request without
an answer, a non-UTF-8 reply and a reply that is not JSON each keep their own
`Error` case. -/
private def requestJson (client : Client transportError) (label subject : String)
    (body : Json) : IO (Except (Error transportError) Json) := do
  match ← request client subject body.compress.toUTF8 with
  | .error error => return .error (ExchangeError.toError error)
  | .ok message =>
    match responseText label message with
    | .error text => return .error (.malformed text)
    | .ok text =>
      match Json.parse text with
      | .error message => return .error (.malformed message)
      | .ok json => return .ok json

/-! ## Stream administration -/

/-- Create a stream and return the broker's stream-create response.

The exchange is one `$JS.API.STREAM.CREATE.{stream}` request by default (or the
same route under `client.apiPrefix`) whose body is the complete configuration,
including the modeled mirror and sources, republish,
direct-access flags, metadata, placement and compression members.  The
configuration's `name` is the stream the request addresses, and a mismatch is
refused before anything is sent. -/
def createStream (client : Client transportError) (config : StreamConfig) :
    IO (Except (Error transportError) Api.Stream.StreamCreateResponse) := do
  match Api.Stream.CreateRequest.make? config.name config client.apiPrefix with
  | .error message => return .error (.invalidRequest message)
  | .ok request =>
    match ← requestJson client "the stream create response" request.subject
        (Api.Stream.CreateRequest.body request) with
    | .error error => return .error error
    | .ok json =>
      match Api.Stream.CreateResult.ofJson? json with
      | .error message => return .error (.malformed message)
      | .ok (.error apiError) => return .error (.apiError apiError)
      | .ok (.ok response) => return .ok response

/-- Read a stream's description, with the optional `STREAM.INFO` request
members. -/
def infoStream (client : Client transportError) (stream : String)
    (options : Option Api.Stream.StreamInfoRequest := none) :
    IO (Except (Error transportError) Api.Stream.StreamInfoResponse) := do
  match Api.Stream.InfoRequest.make? stream options client.apiPrefix with
  | .error message => return .error (.invalidRequest message)
  | .ok request =>
    match ← requestJson client "the stream info response" request.subject
        (Api.Stream.InfoRequest.body request) with
    | .error error => return .error error
    | .ok json =>
      match Api.Stream.InfoResult.ofJson? json with
      | .error message => return .error (.malformed message)
      | .ok (.error apiError) => return .error (.apiError apiError)
      | .ok (.ok response) => return .ok response

/-- Update a stream and return the description the server applied.

The exchange is one `$JS.API.STREAM.UPDATE.{stream}` request by default (or the
same route under `client.apiPrefix`) carrying the complete configuration,
including the modeled mirror and sources, republish,
direct-access flags, metadata, placement and compression members.  An update is
a full configuration submission rather than a patch, so a server member outside
this layer's `StreamConfig` — such as a description or alternates — is neither
sent nor preserved: the configuration the caller passes becomes the stream's
configuration. -/
def updateStream (client : Client transportError) (config : StreamConfig) :
    IO (Except (Error transportError) Api.Stream.StreamUpdateResponse) := do
  match Api.Stream.UpdateRequest.make? config.name config client.apiPrefix with
  | .error message => return .error (.invalidRequest message)
  | .ok request =>
    match ← requestJson client "the stream update response" request.subject
        (Api.Stream.UpdateRequest.body request) with
    | .error error => return .error error
    | .ok json =>
      match Api.Stream.UpdateResult.ofJson? json with
      | .error message => return .error (.malformed message)
      | .ok (.error apiError) => return .error (.apiError apiError)
      | .ok (.ok response) => return .ok response

/-- Delete a stream and return the broker's delete response.

A response carrying `success: false` without an `error` member is
`notDeleted`, never a successful deletion. -/
def deleteStream (client : Client transportError) (stream : String) :
    IO (Except (Error transportError) Api.Stream.StreamDeleteResponse) := do
  match Api.Stream.DeleteRequest.make? stream client.apiPrefix with
  | .error message => return .error (.invalidRequest message)
  | .ok request =>
    match ← requestJson client "the stream delete response" request.subject
        (Api.Stream.DeleteRequest.body request) with
    | .error error => return .error error
    | .ok json =>
      match Api.Stream.DeleteResult.ofJson? json with
      | .error message => return .error (.malformed message)
      | .ok (.error apiError) => return .error (.apiError apiError)
      | .ok (.ok response) =>
        if response.success then
          return .ok response
        else
          return .error (.notDeleted
            s!"the server reported success=false deleting stream {repr stream}")

/-- Purge a stream and return the broker's purge response.

The exchange is one `$JS.API.STREAM.PURGE.{stream}` request by default (or the
same route under `client.apiPrefix`) whose body carries only the `seq`,
`filter` and `keep` members the caller set, so a request with
no options is the empty object the server treats as a full purge.  A `seq`
combined with a `keep` is refused as `invalidRequest` before anything is sent,
because the server refuses a request carrying both bounds.  A response carrying
`success: false` without an `error` member is `notDeleted`, naming the stream,
never a successful purge; a server refusal is `apiError` with the whole
`ApiError`. -/
def purgeStream (client : Client transportError) (stream : String)
    (seq : Option UInt64 := none) (filter : Option String := none)
    (keep : Option UInt64 := none) :
    IO (Except (Error transportError) Api.Stream.StreamPurgeResponse) := do
  match Api.Stream.StreamPurgeRequest.make? stream seq filter keep client.apiPrefix with
  | .error message => return .error (.invalidRequest message)
  | .ok request =>
    match ← requestJson client "the stream purge response" request.subject
        (Api.Stream.StreamPurgeRequest.body request) with
    | .error error => return .error error
    | .ok json =>
      match Api.Stream.PurgeResult.ofJson? json with
      | .error message => return .error (.malformed message)
      | .ok (.error apiError) => return .error (.apiError apiError)
      | .ok (.ok response) =>
        if response.success then
          return .ok response
        else
          return .error (.notDeleted
            s!"the server reported success=false purging stream {repr stream}")

/-- One page of the stream listing. -/
private def streamListPage (client : Client transportError)
    (subjectFilter : Option String) (offset : Int) :
    IO (Except (Error transportError) Api.Stream.StreamListResponse) := do
  match Api.Stream.ListRequest.make? (some offset) subjectFilter client.apiPrefix with
  | .error message => return .error (.invalidRequest message)
  | .ok request =>
    match ← requestJson client "the stream list response" request.subject
        (Api.Stream.ListRequest.body request) with
    | .error error => return .error error
    | .ok json =>
      match Api.Stream.ListResult.ofJson? json with
      | .error message => return .error (.malformed message)
      | .ok (.error apiError) => return .error (.apiError apiError)
      | .ok (.ok response) => return .ok response

/-- Page through the stream listing until the reported total is covered.

The next page starts at the server-reported `offset + limit` rather than at the
number of entries this page returned, because a clustered response can omit a
missing or offline stream while still counting it in `total`.  A page whose
`offset + limit` does not advance past the requested offset is malformed. -/
private partial def collectStreams (client : Client transportError)
    (subjectFilter : Option String) (offset : Int)
    (acc : Array Api.Stream.StreamInfo) :
    IO (Except (Error transportError) (Array Api.Stream.StreamInfo)) := do
  match ← streamListPage client subjectFilter offset with
  | .error error => return .error error
  | .ok page =>
    let collected := acc ++ page.streams
    let next := page.offset + page.limit
    if next >= page.total then
      return .ok collected
    else if next <= offset then
      return .error (.malformed
        s!"the stream list page at offset {page.offset} reports limit \
           {page.limit}, which does not advance past the requested offset {offset}")
    else
      collectStreams client subjectFilter next collected

/-- List every stream, aggregating all pages, with an optional subject filter.

The returned order is the server's page order.  The filter is the protocol's
`subject` member and restricts the listing to streams whose subjects collide
with it. -/
def listStreams (client : Client transportError) (subjectFilter : Option String := none) :
    IO (Except (Error transportError) (Array Api.Stream.StreamInfo)) :=
  collectStreams client subjectFilter 0 #[]

/-- One page of the stream-name listing. -/
private def streamNamesPage (client : Client transportError)
    (subjectFilter : Option String) (offset : Int) :
    IO (Except (Error transportError) Api.Stream.StreamNamesResponse) := do
  match Api.Stream.NamesRequest.make? (some offset) subjectFilter client.apiPrefix with
  | .error message => return .error (.invalidRequest message)
  | .ok request =>
    match ← requestJson client "the stream names response" request.subject
        (Api.Stream.NamesRequest.body request) with
    | .error error => return .error error
    | .ok json =>
      match Api.Stream.NamesResult.ofJson? json with
      | .error message => return .error (.malformed message)
      | .ok (.error apiError) => return .error (.apiError apiError)
      | .ok (.ok response) => return .ok response

/-- Page through the stream names until the reported total is covered, with the
same server-reported advance and non-progress refusal as the stream listing. -/
private partial def collectStreamNames (client : Client transportError)
    (subjectFilter : Option String) (offset : Int) (acc : Array String) :
    IO (Except (Error transportError) (Array String)) := do
  match ← streamNamesPage client subjectFilter offset with
  | .error error => return .error error
  | .ok page =>
    let collected := acc ++ page.streams
    let next := page.offset + page.limit
    if next >= page.total then
      return .ok collected
    else if next <= offset then
      return .error (.malformed
        s!"the stream names page at offset {page.offset} reports limit \
           {page.limit}, which does not advance past the requested offset {offset}")
    else
      collectStreamNames client subjectFilter next collected

/-- List every stream name, aggregating all pages, with an optional subject
filter. -/
def streamNames (client : Client transportError) (subjectFilter : Option String := none) :
    IO (Except (Error transportError) (Array String)) :=
  collectStreamNames client subjectFilter 0 #[]

/-! ## Consumer administration -/

/-- Create a consumer on `stream` and return the consumer description the
server reports.

The exchange is one `$JS.API.CONSUMER.CREATE.{stream}.{consumer}` request by
default (or the same route under `client.apiPrefix`).  The body names the
stream and the server requires that name to equal the subject's;
the request constructor refuses a mismatch, and a configuration naming a
different consumer than the subject is refused too. -/
def createConsumer (client : Client transportError) (stream consumer : String)
    (config : ConsumerConfig) :
    IO (Except (Error transportError) Api.Consumer.ConsumerInfo) := do
  match Api.Consumer.CreateRequest.make? stream consumer stream config client.apiPrefix with
  | .error message => return .error (.invalidRequest message)
  | .ok request =>
    match ← requestJson client "the consumer create response" request.subject
        (Api.Consumer.CreateRequest.body request) with
    | .error error => return .error error
    | .ok json =>
      match Api.Consumer.CreateResult.ofJson? json with
      | .error message => return .error (.malformed message)
      | .ok (.error apiError) => return .error (.apiError apiError)
      | .ok (.ok response) => return .ok response

/-- Read a consumer's description. -/
def infoConsumer (client : Client transportError) (stream consumer : String) :
    IO (Except (Error transportError) Api.Consumer.ConsumerInfo) := do
  match Api.Consumer.InfoRequest.make? stream consumer client.apiPrefix with
  | .error message => return .error (.invalidRequest message)
  | .ok request =>
    match ← requestJson client "the consumer info response" request.subject
        (Api.Consumer.InfoRequest.body request) with
    | .error error => return .error error
    | .ok json =>
      match Api.Consumer.InfoResult.ofJson? json with
      | .error message => return .error (.malformed message)
      | .ok (.error apiError) => return .error (.apiError apiError)
      | .ok (.ok response) => return .ok response

/-- Run one `CONSUMER.PAUSE` exchange and return the broker's pause response.

The exchange is one `$JS.API.CONSUMER.PAUSE.{stream}.{consumer}` request by
default (or the same route under `client.apiPrefix`) built from the given
request, whose body carries `pause_until` only when it is
present and the empty object for a resume.  A server refusal is `apiError`
with the whole `ApiError`; a non-UTF-8, non-JSON or wrongly typed reply is
`malformed`. -/
private def pauseExchange (client : Client transportError)
    (request : Api.Consumer.PauseRequest) :
    IO (Except (Error transportError) Api.Consumer.PauseResponse) := do
  match ← requestJson client "the consumer pause response" request.subject
      (Api.Consumer.PauseRequest.body request) with
  | .error error => return .error error
  | .ok json =>
    match Api.Consumer.PauseResult.ofJson? json with
    | .error message => return .error (.malformed message)
    | .ok (.error apiError) => return .error (.apiError apiError)
    | .ok (.ok response) => return .ok response

/-- Pause a consumer until `pauseUntil`, an RFC 3339 timestamp.

The exchange is one `$JS.API.CONSUMER.PAUSE.{stream}.{consumer}` request by
default (or the same route under `client.apiPrefix`) whose body carries
`{"pause_until": pauseUntil}`.  A stream or consumer name that is
not a single subject token is refused as `invalidRequest` before anything is
sent.  A server refusal is `apiError` with the whole `ApiError`. -/
def pauseConsumer (client : Client transportError) (stream consumer : String)
    (pauseUntil : String) :
    IO (Except (Error transportError) Api.Consumer.PauseResponse) := do
  match Api.Consumer.PauseRequest.make? stream consumer (some pauseUntil) client.apiPrefix with
  | .error message => return .error (.invalidRequest message)
  | .ok request => pauseExchange client request

/-- Resume a paused consumer.

The exchange is one `$JS.API.CONSUMER.PAUSE.{stream}.{consumer}` request by
default (or the same route under `client.apiPrefix`) with the empty object
body, which tells the server to clear the consumer's pause
deadline.  A stream or consumer name that is not a single subject token is
refused as `invalidRequest` before anything is sent.  A server refusal is
`apiError` with the whole `ApiError`. -/
def resumeConsumer (client : Client transportError) (stream consumer : String) :
    IO (Except (Error transportError) Api.Consumer.PauseResponse) := do
  match Api.Consumer.PauseRequest.make? stream consumer none client.apiPrefix with
  | .error message => return .error (.invalidRequest message)
  | .ok request => pauseExchange client request

/-- Delete a consumer and return the broker's delete response.

A response carrying `success: false` without an `error` member is
`notDeleted`, never a successful deletion. -/
def deleteConsumer (client : Client transportError) (stream consumer : String) :
    IO (Except (Error transportError) Api.Consumer.ConsumerDeleteResponse) := do
  match Api.Consumer.DeleteRequest.make? stream consumer client.apiPrefix with
  | .error message => return .error (.invalidRequest message)
  | .ok request =>
    match ← requestJson client "the consumer delete response" request.subject
        (Api.Consumer.DeleteRequest.body request) with
    | .error error => return .error error
    | .ok json =>
      match Api.Consumer.DeleteResult.ofJson? json with
      | .error message => return .error (.malformed message)
      | .ok (.error apiError) => return .error (.apiError apiError)
      | .ok (.ok response) =>
        if response.success then
          return .ok response
        else
          return .error (.notDeleted
            s!"the server reported success=false deleting consumer {repr consumer} \
               on stream {repr stream}")

/-- One page of the consumer listing. -/
private def consumerListPage (client : Client transportError) (stream : String)
    (offset : Int) :
    IO (Except (Error transportError) Api.Consumer.ConsumerListResponse) := do
  match Api.Consumer.ListRequest.make? stream (some offset) client.apiPrefix with
  | .error message => return .error (.invalidRequest message)
  | .ok request =>
    match ← requestJson client "the consumer list response" request.subject
        (Api.Consumer.ListRequest.body request) with
    | .error error => return .error error
    | .ok json =>
      match Api.Consumer.ListResult.ofJson? json with
      | .error message => return .error (.malformed message)
      | .ok (.error apiError) => return .error (.apiError apiError)
      | .ok (.ok response) => return .ok response

/-- Page through a stream's consumer listing until the reported total is
covered, with the same server-reported advance and non-progress refusal as the
stream listing. -/
private partial def collectConsumers (client : Client transportError) (stream : String)
    (offset : Int) (acc : Array Api.Consumer.ConsumerInfo) :
    IO (Except (Error transportError) (Array Api.Consumer.ConsumerInfo)) := do
  match ← consumerListPage client stream offset with
  | .error error => return .error error
  | .ok page =>
    let collected := acc ++ page.consumers
    let next := page.offset + page.limit
    if next >= page.total then
      return .ok collected
    else if next <= offset then
      return .error (.malformed
        s!"the consumer list page at offset {page.offset} reports limit \
           {page.limit}, which does not advance past the requested offset {offset}")
    else
      collectConsumers client stream next collected

/-- List every consumer of `stream`, aggregating all pages. -/
def listConsumers (client : Client transportError) (stream : String) :
    IO (Except (Error transportError) (Array Api.Consumer.ConsumerInfo)) :=
  collectConsumers client stream 0 #[]

/-- One page of the consumer-name listing. -/
private def consumerNamesPage (client : Client transportError) (stream : String)
    (offset : Int) :
    IO (Except (Error transportError) Api.Consumer.ConsumerNamesResponse) := do
  match Api.Consumer.NamesRequest.make? stream (some offset) client.apiPrefix with
  | .error message => return .error (.invalidRequest message)
  | .ok request =>
    match ← requestJson client "the consumer names response" request.subject
        (Api.Consumer.NamesRequest.body request) with
    | .error error => return .error error
    | .ok json =>
      match Api.Consumer.NamesResult.ofJson? json with
      | .error message => return .error (.malformed message)
      | .ok (.error apiError) => return .error (.apiError apiError)
      | .ok (.ok response) => return .ok response

/-- Page through a stream's consumer names until the reported total is covered,
with the same server-reported advance and non-progress refusal as the stream
listing. -/
private partial def collectConsumerNames (client : Client transportError)
    (stream : String) (offset : Int) (acc : Array String) :
    IO (Except (Error transportError) (Array String)) := do
  match ← consumerNamesPage client stream offset with
  | .error error => return .error error
  | .ok page =>
    let collected := acc ++ page.consumers
    let next := page.offset + page.limit
    if next >= page.total then
      return .ok collected
    else if next <= offset then
      return .error (.malformed
        s!"the consumer names page at offset {page.offset} reports limit \
           {page.limit}, which does not advance past the requested offset {offset}")
    else
      collectConsumerNames client stream next collected

/-- List every consumer name of `stream`, aggregating all pages. -/
def consumerNames (client : Client transportError) (stream : String) :
    IO (Except (Error transportError) (Array String)) :=
  collectConsumerNames client stream 0 #[]

/-! ## Account administration -/

/-- Read the account's JetStream statistics and limits.

The exchange is one `$JS.API.INFO` request by default (or the same route under
`client.apiPrefix`) with the empty object body, the subject `nats-server`
v2.15.3 serves account statistics on; the server has no `$JS.API.ACCOUNT.INFO`
subject.  The response's `limits` object is part of the returned
`AccountInfo`, and a server refusal is `apiError` with the whole `ApiError`.  A
non-UTF-8, non-JSON or wrongly typed reply is `malformed`. -/
def accountInfo (client : Client transportError) :
    IO (Except (Error transportError) Api.Account.AccountInfo) := do
  match Api.Account.InfoRequest.make? client.apiPrefix with
  | .error message => return .error (.invalidRequest message)
  | .ok request =>
    match ← requestJson client "the account info response" request.subject
        (Api.Account.InfoRequest.body request) with
    | .error error => return .error error
    | .ok json =>
      match Api.Account.InfoResult.ofJson? json with
      | .error message => return .error (.malformed message)
      | .ok (.error apiError) => return .error (.apiError apiError)
      | .ok (.ok info) => return .ok info

/-- Read the account's JetStream limits.

The exchange is one `$JS.API.INFO` request by default (or the same route under
`client.apiPrefix`) returning the response's `limits` projection; `nats-server`
v2.15.3 has no dedicated account-limits subject, so
this is one exchange with no cached state and no fallback route.  A server
refusal is the same `apiError` with the whole `ApiError` that `accountInfo`
reports. -/
def accountLimits (client : Client transportError) :
    IO (Except (Error transportError) Api.Account.AccountLimits) := do
  match ← accountInfo client with
  | .error error => return .error error
  | .ok info => return .ok info.limits

/-! ## Message access -/

/-- Read one stored message from `stream` by its selector.

The exchange is one `$JS.API.STREAM.MSG.GET.{stream}` request by default (or the
same route under `client.apiPrefix`) built through the `Nats.JetStream.Get`
leaf's checked request and selector encoding.  A refused
stream name or selector is `invalidRequest` before anything is sent.  On
success the stored message is returned with its raw `hdrs` header bytes; every
`GetResponse` failure — a missing message, a missing stream, a malformed
request or any other API failure — is a server refusal carried as `apiError`
with the whole `ApiError`.  A non-UTF-8, non-JSON or wrongly typed reply is
`malformed`. -/
def getMessage (client : Client transportError) (stream : String)
    (selector : Get.GetSelector) :
    IO (Except (Error transportError) Get.StoredMessage) := do
  match Get.GetRequest.make? stream selector client.apiPrefix with
  | .error message => return .error (.invalidRequest message)
  | .ok request =>
    match Get.GetRequest.body? request with
    | .error message => return .error (.invalidRequest message)
    | .ok payload =>
      match ← requestJson client "the stream message get response"
          request.subject payload with
      | .error error => return .error error
      | .ok json =>
        match Get.GetResponse.ofJson? json with
        | .error message => return .error (.malformed message)
        | .ok (.success message) => return .ok message
        | .ok (.noMessageFound apiError) => return .error (.apiError apiError)
        | .ok (.streamNotFound apiError) => return .error (.apiError apiError)
        | .ok (.badRequest apiError) => return .error (.apiError apiError)
        | .ok (.apiError apiError) => return .error (.apiError apiError)

/-- Delete a stored message from `stream` at `seq` and return the broker's
message-delete response.

The exchange is one `$JS.API.STREAM.MSG.DELETE.{stream}` request by default (or
the same route under `client.apiPrefix`) carrying `seq` and `no_erase` only
when it is true.  A response carrying `success: false`
without an `error` member is `notDeleted`, naming the stream and sequence,
never a successful deletion; a server refusal is `apiError` with the whole
`ApiError`. -/
def deleteMessage (client : Client transportError) (stream : String)
    (seq : UInt64) (noErase : Bool := false) :
    IO (Except (Error transportError) Api.Msg.MsgDeleteResponse) := do
  match Api.Msg.MsgDeleteRequest.make? stream seq noErase client.apiPrefix with
  | .error message => return .error (.invalidRequest message)
  | .ok request =>
    match ← requestJson client "the stream message delete response"
        request.subject (Api.Msg.MsgDeleteRequest.body request) with
    | .error error => return .error error
    | .ok json =>
      match Api.Msg.MsgDeleteResult.ofJson? json with
      | .error message => return .error (.malformed message)
      | .ok (.error apiError) => return .error (.apiError apiError)
      | .ok (.ok response) =>
        if response.success then
          return .ok response
        else
          return .error (.notDeleted
            s!"the server reported success=false deleting message {seq} \
               from stream {repr stream}")

end Client
end Admin
end JetStream
end Nats
