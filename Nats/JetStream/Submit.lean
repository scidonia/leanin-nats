/-
  Publish with acknowledgment and submit-and-wait: the pure classification,
  correlation and retry state.

  A JetStream stream acknowledges a publish on the reply inbox the publish
  names: the answer is either a storage confirmation — `stream` and `seq`, with
  `duplicate` set when the stream recognized the message as one it already
  stored — or an `error` object.  `Nats.JetStream.Ack.PubAckResult` decodes
  both, and this module turns that decoding into the three outcomes a caller
  acts on.  An application submit has the same shape on a different answer: the
  published message carries a reply inbox and the caller waits there for the
  caller's own result, bounded by a deadline.

  This module owns the decisions and none of the IO.  A transport supplies the
  answer message, the deadline event and its own close; `outcomeOfResult` maps
  a bounded request's settled result — already correlated by the operation that
  generated the inbox — into the typed outcome, and `step` is the same
  correlation written out for an inbox its caller owns.

  A submit has two answers on two inboxes: the stream acknowledges the publish
  on the request's generated inbox, and the application answers on the inbox
  the caller supplied.  `Route` keeps those settlements apart — an
  acknowledgement never settles the application outcome, and an application
  result never settles the acknowledgement — and `Route.result?` is the joined
  result a caller receives once both have settled.

  The duplicate window belongs to the stream, not to this model.  What the
  acknowledgements show is either a stored message or a duplicate that stored
  no second copy, and `Window` folds those acknowledgements into the store
  count a caller can inspect.  A retry reuses the message id, because that is
  the identity the stream deduplicates on: `Attempt.retry` keeps the
  submission's message id and changes only the inbox, so every attempt derives
  the same `Nats-Msg-Id` field.

  A submission may also carry a per-message `Nats-TTL` duration in
  nanoseconds.  `publishHeaders?` builds the ordered block — `Nats-Msg-Id`
  first and `Nats-TTL` second when present — through the shared
  `Nats.JetStream.Ttl` encoder, which requires at least one second and refuses
  a shorter value with the encoder's error text before any publish happens.
  The server still decides whether the target stream allows per-message TTLs
  (`allow_msg_ttl`) and applies the TTL's expiry against the stream's own
  settings.

  <https://docs.nats.io/nats-concepts/jetstream/streams#deduplication>
-/
import Nats.JetStream.Ack
import Nats.JetStream.Ttl
import Nats.Request

namespace Nats
namespace JetStream
namespace Submit

open Nats.Wire

/-! ## Message identity -/

/-- The header a publish carries so the stream recognizes a retry as the same
message. -/
def messageIdField : String := "Nats-Msg-Id"

/-- The ordered header block a publish carries for `messageId`.

One field, and its bytes depend only on the id, so a retry that reuses the id
publishes exactly the block the stream already saw. -/
def messageIdHeaders (messageId : String) : Headers.HeaderBlock :=
  { fields := [(viewOfString messageIdField, viewOfString messageId)] }

/-- The ordered header block a publish carries for `messageId` and an optional
per-message TTL.

Without a TTL the block is exactly `messageIdHeaders messageId`.  With a TTL,
`Nats-Msg-Id` stays first and the encoded `Nats-TTL` field is appended second,
with its duration produced by `Nats.JetStream.Ttl.field?`.  A refused TTL —
shorter than one second — returns that encoder's error. -/
def publishHeaders? (messageId : String) (ttlNs : Option Nat := none) :
    Except String Headers.HeaderBlock := do
  match ← Ttl.field? ttlNs with
  | none => pure (messageIdHeaders messageId)
  | some ttl =>
    pure { fields := (messageIdHeaders messageId).fields ++ [ttl] }

/-- The message id a header block carries, when it carries the field this model
writes.  The key is compared by its exact bytes and the value is read as text;
a value that is not UTF-8 is not a message id this model produced. -/
def messageIdOf (block : Headers.HeaderBlock) : Option String :=
  block.fields.findSome? fun pair =>
    if viewEqString pair.1 messageIdField then viewText? pair.2 else none

/-! ## Publish acknowledgement classification -/

/-- How the stream received one published message.

The stream name and sequence travel with every successful classification, so a
caller can compare a duplicate's stored position with the original's instead of
assuming the duplicate names the same sequence. -/
inductive Receipt where
  /-- The stream stored the message at `seq`. -/
  | stored (stream : String) (seq : Nat)
  /-- The stream recognized the message as a duplicate: it stored no second
  copy, and `seq` names the stored message. -/
  | duplicate (stream : String) (seq : Nat)
  /-- The stream refused the publish, or could not store it. -/
  | refused (error : ApiError)
  deriving Repr, DecidableEq, BEq

/-- Classify a decoded publish acknowledgement.

A present `error` is the refusal, whatever else the object carries; otherwise
the `duplicate` member decides between a newly stored message and the stream's
recognition that it already holds this message. -/
def classify (result : Ack.PubAckResult) : Receipt :=
  match result with
  | .ok ack =>
    if ack.duplicate then .duplicate ack.stream ack.seq else .stored ack.stream ack.seq
  | .error error => .refused error

/-- What a publish with acknowledgment settled as.  This is distinct from a
submit's `Outcome` because an acknowledgement is the stream's storage answer,
not an application's caller result. -/
inductive PublishOutcome where
  /-- The stream's acknowledgement, classified. -/
  | acknowledged (receipt : Receipt)
  /-- The bounded wait elapsed with no acknowledgement. -/
  | deadline
  /-- Status 503: nothing was subscribed to store the publication. -/
  | noResponders
  /-- The client closed before the acknowledgement arrived. -/
  | closed (cause : Option String)
  deriving Repr, DecidableEq, BEq

/-- Whether a message carries the server's no-responders status. -/
private def carriesNoResponders (message : Msg) : Bool :=
  match message.headers with
  | some block => Headers.isNoResponders block
  | none => false

/-- The classified acknowledgement in one reply's payload. -/
private def receiptOfPayload? (payload : View) : Except String Receipt := do
  let text ←
    match viewText? payload with
    | some text => pure text
    | none => throw "the publish acknowledgement payload is not UTF-8 text"
  match Ack.PubAckResult.ofJsonString? text with
  | .ok decoded => pure (classify decoded)
  | .error message => throw s!"the reply is not a publish acknowledgement: {message}"

/-- Classify one answer on a publish's reply inbox.

A status-503 answer is the server saying nothing was subscribed, so it is not a
publish acknowledgement and is reported as `noResponders`.  Every other
answer's payload is the acknowledgement JSON; a payload that is not one is an
error text rather than a guessed outcome. -/
def publishOutcomeOfMessage? (message : Msg) : Except String PublishOutcome :=
  if carriesNoResponders message then
    pure .noResponders
  else
    match receiptOfPayload? message.payload with
    | .ok receipt => pure (.acknowledged receipt)
    | .error message => .error message

/-- The publish outcome of a bounded request's settled result.

The request operation has already matched the answer to the inbox it generated;
this turns that settlement into the model's typed outcomes.  A reply is
classified, and the three request failures keep their own variants. -/
def publishOutcomeOfResult? (result : RequestResult) : Except String PublishOutcome :=
  match result with
  | .ok message => publishOutcomeOfMessage? message
  | .error .timeout => pure .deadline
  | .error .noResponders => pure .noResponders
  | .error (.closed cause) => pure (.closed cause)

/-! ## Submit correlation -/

/-- What a caller submits: the subject and body to publish, the message id a
retry reuses and an optional per-message TTL.  The reply inbox is not part of
the submission because the transport's bounded request generates it. -/
structure Submission where
  /-- The subject the message is published on. -/
  subject : String
  /-- The message body. -/
  payload : Bytes
  /-- The message id: the identity a retry reuses and the stream deduplicates
  on. -/
  messageId : String
  /-- The per-message TTL in nanoseconds, when the publish carries one; `none`
  omits the `Nats-TTL` field. -/
  ttlNs : Option Nat := none
  deriving Repr, BEq

namespace Submission

/-- The header block a submission publishes: `Nats-Msg-Id` built from its
message id, plus `Nats-TTL` when `ttlNs` is present.  A sub-second TTL is
refused with the shared encoder's error. -/
def headers? (submission : Submission) : Except String Headers.HeaderBlock :=
  publishHeaders? submission.messageId submission.ttlNs

end Submission

/-- One attempt at a submission: the submission, the reply inbox its answer must
arrive on, and whether it has settled.

A transport that generates the inbox (the bounded request does) hands the pure
correlation no inbox to hold; a caller that owns its inbox uses `step`. -/
structure Attempt where
  /-- The submission this attempt published. -/
  submission : Submission
  /-- The reply inbox the caller's result must arrive on. -/
  inbox : String
  /-- Whether one outcome has settled this attempt. -/
  settled : Bool := false
  deriving Repr, BEq

namespace Attempt

/-- A retry of this attempt: the same submission, so the message id and its
header block are unchanged, with a fresh inbox.

The fresh inbox keeps a late answer to the abandoned inbox from settling the
retry; the stable message id is what makes the stream recognize the retry as
the message it already stored. -/
def retry (attempt : Attempt) (inbox : String) : Attempt :=
  { attempt with inbox, settled := false }

end Attempt

/-- What a submit settles as.

`replied` carries the answer's message itself, so the caller reads the payload
and headers the answer carries; `deadline` is the model's own bounded wait
expiring, distinct from every server answer. -/
inductive Outcome where
  /-- The caller's result arrived on the submission's inbox. -/
  | replied (message : Msg)
  /-- The bounded wait elapsed with no settlement. -/
  | deadline
  /-- Status 503: nothing was subscribed to answer the submission. -/
  | noResponders
  /-- The client closed before the attempt settled. -/
  | closed (cause : Option String)
  deriving Repr, BEq

/-- One input to a submit's wait. -/
inductive Event where
  /-- An answer arrived. -/
  | reply (message : Msg)
  /-- The bounded wait elapsed. -/
  | deadline
  /-- The server reported that nothing was subscribed. -/
  | noResponders
  /-- The client closed. -/
  | closed (cause : Option String)
  deriving Repr, BEq

/-- The event a message on the inbox names.

A 503 status is the server saying nothing was subscribed, so it is not a caller
result; every other message is. -/
def eventOfMessage (message : Msg) : Event :=
  if carriesNoResponders message then .noResponders else .reply message

/-- The event a bounded request's settled result names.

The request operation already correlated the answer for its generated inbox, so
this is the result's meaning without a second inbox comparison. -/
def eventOfResult (result : RequestResult) : Event :=
  match result with
  | .ok message => eventOfMessage message
  | .error .timeout => .deadline
  | .error .noResponders => .noResponders
  | .error (.closed cause) => .closed cause

/-- The typed outcome of a bounded request's settled result.

An answer is the caller's result, and each request failure keeps its own
variant.  This is the mapping a transport uses after its request operation has
settled the attempt. -/
def outcomeOfResult (result : RequestResult) : Outcome :=
  match eventOfResult result with
  | .reply message => .replied message
  | .deadline => .deadline
  | .noResponders => .noResponders
  | .closed cause => .closed cause

/-- Settle an attempt from one event.

A reply settles only when its subject is exactly the attempt's inbox; a reply
for another inbox leaves the attempt pending.  A deadline, a no-responders
status and a close settle the attempt without a caller result.  Once settled,
every later event is ignored, so a duplicate answer or a late deadline cannot
settle the same attempt twice. -/
def step (attempt : Attempt) (event : Event) : Attempt × Option Outcome :=
  if attempt.settled then
    (attempt, none)
  else
    match event with
    | .reply message =>
      if viewEqString message.subject attempt.inbox then
        ({ attempt with settled := true }, some (.replied message))
      else
        (attempt, none)
    | .deadline => ({ attempt with settled := true }, some .deadline)
    | .noResponders => ({ attempt with settled := true }, some .noResponders)
    | .closed cause => ({ attempt with settled := true }, some (.closed cause))

/-! ## The two-answer route -/

/-- What one submit settled as: the application's outcome and the stream's
acknowledgement, kept as separate fields because they are answers to different
questions on different inboxes. -/
structure SubmitResult where
  /-- The application result, or the shared deadline that ended the wait for
  it. -/
  outcome : Outcome
  /-- The stream's acknowledgement, or the shared deadline that ended the wait
  for it. -/
  acknowledgement : PublishOutcome
  deriving Repr, BEq

/-- The state of one submit: the inbox the application answers on and the two
settlements, each present once its own answer or deadline arrived. -/
structure Route where
  /-- The inbox the caller supplied and published in the work payload. -/
  applicationInbox : String
  /-- The application result, once one settled. -/
  outcome : Option Outcome := none
  /-- The stream's acknowledgement, once one settled. -/
  acknowledgement : Option PublishOutcome := none
  deriving Repr, BEq

/-- One input to a submit route's wait.

The acknowledgement and the application result are separate events because
they arrive on separate inboxes; a deadline has one variant per field so a
shared budget can expire for either without settling the other by accident. -/
inductive RouteEvent where
  /-- The stream's acknowledgement arrived on the publish's reply inbox. -/
  | acknowledgement (outcome : PublishOutcome)
  /-- The shared deadline expired with no acknowledgement. -/
  | acknowledgementDeadline
  /-- A message arrived on the application inbox's subscription. -/
  | result (message : Msg)
  /-- The shared deadline expired with no application result. -/
  | resultDeadline
  /-- The client closed while either answer was still pending. -/
  | closed (cause : Option String)
  deriving Repr, BEq

namespace Route

/-- Settle one field of a route from one event.

An acknowledgement settles only the acknowledgement field, and an application
result settles only the outcome field, and then only when its subject is
exactly the route's application inbox.  The first settlement of each field is
final: a later acknowledgement, result or field deadline leaves it unchanged.
A deadline settles only the field it names.  A close settles whichever fields
are still pending, so neither wait can outlive the client. -/
def step (route : Route) (event : RouteEvent) : Route :=
  match event with
  | .acknowledgement outcome =>
    match route.acknowledgement with
    | some _ => route
    | none => { route with acknowledgement := some outcome }
  | .acknowledgementDeadline =>
    match route.acknowledgement with
    | some _ => route
    | none => { route with acknowledgement := some .deadline }
  | .result message =>
    match route.outcome with
    | some _ => route
    | none =>
      if viewEqString message.subject route.applicationInbox then
        { route with outcome := some (.replied message) }
      else
        route
  | .resultDeadline =>
    match route.outcome with
    | some _ => route
    | none => { route with outcome := some .deadline }
  | .closed cause =>
    let acknowledgement :=
      match route.acknowledgement with
      | some settled => some settled
      | none => some (.closed cause)
    let outcome :=
      match route.outcome with
      | some settled => some settled
      | none => some (.closed cause)
    { route with acknowledgement, outcome }

/-- The joined result, present only once both fields have settled.

A route with one answer and no other is still pending: the caller reads a
`SubmitResult` only when the application outcome and the acknowledgement are
both known. -/
def result? (route : Route) : Option SubmitResult :=
  match route.outcome, route.acknowledgement with
  | some outcome, some acknowledgement => some { outcome, acknowledgement }
  | _, _ => none

end Route

/-! ## The duplicate window -/

/-- One stored message as an acknowledgement reports it. -/
structure Stored where
  /-- The message id the stored message carried. -/
  messageId : String
  /-- The stream that stored it. -/
  stream : String
  /-- Its stream sequence. -/
  seq : Nat
  deriving Repr, DecidableEq, BEq

/-- What one message's acknowledgements show the stream's duplicate window did.

Only an acknowledgement that the message was stored adds an entry: a duplicate
answer is the stream saying it already holds that message id, so it contributes
no second stored message, and a refusal stores nothing.  This records what the
acknowledgements report, not the server's internal window. -/
structure Window where
  /-- The stored messages the acknowledgements reported, in arrival order. -/
  stored : List Stored := []
  deriving Repr, DecidableEq, BEq

namespace Window

/-- Record one acknowledgement for `messageId`. -/
def absorb (window : Window) (messageId : String) (receipt : Receipt) : Window :=
  match receipt with
  | .stored stream seq => { stored := window.stored ++ [{ messageId, stream, seq }] }
  | .duplicate _ _ => window
  | .refused _ => window

/-- How many stored messages the acknowledgements report. -/
def count (window : Window) : Nat :=
  window.stored.length

end Window

end Submit
end JetStream
end Nats
