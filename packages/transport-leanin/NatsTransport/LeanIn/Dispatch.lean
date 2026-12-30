import Nats.Client
import Nats.Client.Session
import Nats.Client.Recovery
import Nats.Connection
import Nats.Cluster
import Nats.Headers
import Nats.Msg
import Nats.JetStream.ApiPrefix
import Nats.JetStream.Fetch.Json
import Nats.JetStream.Fetch.Receive
import NatsTransport.LeanIn.Tls
import NatsTransport.LeanIn.Channel
import NatsTransport.LeanIn.WebSocket
import LeanIn.Async
import LeanIn.Net.Tcp
import LeanIn.Net.Transport
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Net
import LeanIn.Runtime.Time
import LeanIn.Task.Sync

/-! `LeanIn.Async` declares a high-priority `finally doSeq : doElem` parser.
It absorbs a same-line `try ... finally ...` form ahead of the term parser,
and in an indented `try` block it consumes a `finally` that belongs to the
enclosing `try` as a body item, hiding the core `doTry` finalizer from the
parser and its importers. Restore the core `try` grammar (also the term-level
`try`) for this module and its importers: a `try` body stops at a `finally`
token, so the core `doTry` finalizer is parsed as in base Lean. The same-line
term form is restored as a do-element as well. -/
namespace Nats.Transport.LeanIn.Dispatch
open Lean Parser in
def dispatchTryFinallySameLine : Parser := leading_parser:leadPrec
  withPosition ("try " >> termParser >> " finally " >> checkLineEq >> termParser)
attribute [doElem_parser high] dispatchTryFinallySameLine
macro_rules
  | `(dispatchTryFinallySameLine| try $t:term finally $f:term) =>
    `(doElem| tryFinally $t $f)
open Lean Parser in
private def dispatchTryBodySeqIndent : Parser :=
  withAntiquot (mkAntiquot "doSeqIndent" ``Lean.Parser.Term.doSeqIndent) <|
    leadingNode ``Lean.Parser.Term.doSeqIndent Parser.maxPrec <|
      withPosition <|
        many1 (checkColGe "irrelevant" >>
          (notFollowedBy (symbol "finally") "token at 'do' element" >> Lean.Parser.Term.doSeqItem))
open Lean Parser in
private def dispatchTryBody : Parser :=
  Lean.Parser.Term.doSeqBracketed <|> dispatchTryBodySeqIndent
open Lean Parser in
private def dispatchDoTry : Parser :=
  withAntiquot (mkAntiquot "doTry" ``Lean.Parser.Term.doTry) <|
    leadingNode ``Lean.Parser.Term.doTry Parser.maxPrec <|
      symbol "try " >> dispatchTryBody >>
        many (Lean.Parser.Term.doCatch <|> Lean.Parser.Term.doCatchMatch) >>
        optional Lean.Parser.Term.doFinally
-- Above the core `doTry` parser (default priority), below the same-line shim (`high`).
attribute [doElem_parser 9000] dispatchDoTry
open Lean Parser in
private def dispatchTermTry : Parser :=
  withAntiquot (mkAntiquot "termTry" ``Lean.Parser.Term.termTry) <|
    leadingNode ``Lean.Parser.Term.termTry Parser.maxPrec <|
      symbol "try " >> dispatchTryBody >>
        many (Lean.Parser.Term.doCatch <|> Lean.Parser.Term.doCatchMatch) >>
        optional Lean.Parser.Term.doFinally
attribute [term_parser high] dispatchTermTry
end Nats.Transport.LeanIn.Dispatch

/-!
# The dispatch connection facade and the bounded handoff

This module keeps the reusable bounded `Handoff (α γ)` primitive and exposes the
public dispatch delivery surface — `Episode`, `PullSubscription`, the handler
and return vocabulary, the subscription observation and the owner hooks — as a
facade over the per-worker connection engine in the sibling `WorkerEngine`
namespace below.

**One worker connection behind the facade.** `Episode.start` establishes the
worker's one connection for the supplied executor through the worker connection
engine and returns an opaque handle over it. Every operation on the handle is
forwarded to that engine on the connection's worker: subscription registration,
pull take and acknowledge, unsubscribe, observation, publish, return publication
and completion, flush, close and terminal wait. An operation from the wrong
worker or with no worker-lane identity is refused by the engine; a worker that
already owns a live connection refuses a second start.

**Handler delivery on the connection's worker.** Both subscription affinities
run the handler as a non-blocking task child of the connection's worker, one
in-flight delivery per subscription in subscription order. A parked handler
yields the worker; a synchronously blocking handler occupies its own worker and
that worker's other work while another worker's connection continues. A handler
failure is reported as one typed subscription fault scoped to its subscription
and leaves the subscription registered and serving. The core
`Nats.Client.Session` subscription queue remains the only FIFO and drop store:
the subscribe-time queue options and drop counters are observed through
`Episode.observeSubscription` alongside the subscription's in-flight bit and
fault observation.

**Pull subscriptions are caller-owned.** `Episode.subscribePull` registers a
pull subscription on the worker's session; the caller's `PullSubscription.take`
announces readiness and parks until one head is available, `ack` releases the
home for the next head, and `unsubscribe` or the episode's end seals admission
so an already accepted message stays readable before a later `take` reports
`none`. The session keeps the bounded queue and its drop policy until a take
removes the head.

**Return publication and completion.** `Episode.sendReturn` admits a typed
`ReturnItem` on the connection's ordered publication path: queued publications
are written in order before the completion transition, answer publications after
it, and one handler or publication failure is reported once. The connection's
worker serializes the batch against other transitions while the batch
computation may park on a publication seam.

**Retained H1 primitive.** `Handoff` is a bounded many-producer/one-owner
handoff with an independent control lane and a strict owner wake route; its
typed admission, settlement, seal, finish and destroy outcomes are unchanged.
The module imports no core client engine of its own beyond the worker connection
engine below.
-/

namespace Nats.Transport.LeanIn.Dispatch

open Nats

/-! ## Configuration and typed results -/

/-- What a dispatch connection needs to reach a server.

`address` is the already-resolved socket address `Tcp.PinnedClient.connect`
dials. `tls` carries the host name used to verify a direct-TLS server and the
trust configuration when the endpoint is `tls://`; `none` is the plain TCP
carrier. `credential` and `signer` are the core connection's values for
`CONNECT`, and `carrierTlsEstablished` states the carrier's verified-TLS fact
for the session's greeting check. `recovery` is the pure
`Nats.Client.Recovery.Config` the retry loop consults. `readSize` is the maximum
bytes one byte-transport read asks for; it is a byte count.
-/
structure Config where
  /-- The resolved address the TCP client dials. -/
  address : Std.Net.SocketAddress
  /-- Direct-TLS setup: the host name verified by `Tls.start` and its trust
  configuration. `none` selects plain TCP. -/
  tls : Option (String × Tls.Config) := none
  /-- The dial/preface timeout in milliseconds. -/
  connectTimeoutMs : UInt32 := 10000
  /-- The credential `CONNECT` carries, when there is one. -/
  credential : Option Nats.Connection.Credential := none
  /-- The signer that answers a greeting's nonce. -/
  signer : Nats.Auth.Signer := Nats.Connection.noSigner
  /-- The token the core builds request inboxes from. -/
  inboxId : String := "transport"
  /-- Whether the carrier established verified TLS before the greeting. It is
  true for a `tls://` endpoint and false for plain TCP. -/
  carrierTlsEstablished : Bool := false
  /-- The reconnect policy the outer retry loop derives from the pure core. -/
  recovery : Nats.Client.Recovery.Config := {}
  /-- The maximum bytes one byte-transport read requests. It is a byte count and
  never a character count. -/
  readSize : UInt64 := 65536

/-- Why a dispatch operation or episode failed.

`connect` is a dial refusal from `Tcp.PinnedClient.connect`; `tls` is a direct-TLS
preface or handshake failure from `Tls.readPreface`/`Tls.start`; `command` is the
session's typed refusal of a caller command; `protocol` is the connection-level
protocol failure (greeting refusal, malformed or fatal server input); the two
ends distinguish a lost carrier (`connectionLost`, carrying its typed cause) from
a clean end (`closed`). `cleanupFailed` carries a primary setup failure and the
cleanup failures collected after it, preserving the primary typed error. -/
inductive Error where
  /-- The TCP dial could not be made. -/
  | connect (error : LeanIn.Runtime.Io.ConnectFailure)
  /-- Direct TLS establishment failed in its preface or handshake stage. -/
  | tls (error : Tls.Error)
  /-- The core session refused the caller's command. -/
  | command (error : Nats.Client.Session.CommandError)
  /-- The connection ended on input the session could not accept. -/
  | protocol (reason : String)
  /-- The carrier was lost with this typed cause. -/
  | connectionLost (error : IO.Error)
  /-- The episode has closed. -/
  | closed
  /-- The operation has no worker lane identity; run it on a worker lane of its executor. -/
  | workerUnbound
  /-- The handle belongs to another worker; run the operation on the worker that owns it. -/
  | wrongWorker
  /-- Setup failed with the primary cause and cleanup after it also failed; the
  primary typed error is preserved and the cleanup failures are appended. -/
  | cleanupFailed (primary : Error) (failures : String)

/-- The typed exit causes this slice distinguishes.

`bodyEnded` is the clean close (the episode body returned normally and the
selected byte transport closed cleanly); `connectionLost` is the IO-error
loss the retry loop redials under policy; `protocolFailure` is terminal protocol
input that must not be redialled. Later slices extend this vocabulary. -/
inductive ExitCause where
  /-- The body ended on its own: the connection closed cleanly. -/
  | bodyEnded
  /-- The connection was lost with this typed IO cause. -/
  | connectionLost (error : IO.Error)
  /-- The connection ended on protocol input it could not accept. -/
  | protocolFailure (reason : String)

namespace Error

/-- An `Error` in words, naming the layer that refused or failed. -/
def message : Error → String
  | .connect (.timedOut) => "the born-pinned dial deadline expired"
  | .connect (.failed message) => s!"the born-pinned dial failed: {message}"
  | .connect (.local message) => s!"the born-pinned dial was refused locally: {message}"
  | .tls error =>
    match error with
    | .connect _ | .timeout | .io _ =>
        s!"the TLS connection failed: {reprStr error}"
    | .insecureSkipVerify | .clientIdentityPair | .invalidServerName =>
        s!"the TLS connection failed: {Tls.Error.message error}"
  | .command error => s!"the session refused the command: {repr error}"
  | .protocol reason => s!"the connection ended on protocol input: {reason}"
  | .connectionLost error => s!"the connection was lost: {causeText error}"
  | .closed => "the dispatch episode is closed"
  | .workerUnbound =>
    "the operation has no worker lane identity; run it on a worker lane of its executor"
  | .wrongWorker =>
    "the handle belongs to another worker; run the operation on the worker that owns it"
  | .cleanupFailed primary failures =>
    s!"{message primary}; cleanup also failed: {failures}"
where
  causeText : IO.Error → String
    | .userError message => message
    | other => toString other

end Error

instance : ToString Error where
  toString := Error.message

/-! ## The bounded data/control handoff -/

private structure HandoffSpec (α γ : Type) where
  ty : Type
  ofImpl : LeanIn.Runtime.LaneHandoff.Mpsc → ty
  toImpl : ty → LeanIn.Runtime.LaneHandoff.Mpsc

private def handoffSpecImpl (α γ : Type) : HandoffSpec α γ where
  ty := LeanIn.Runtime.LaneHandoff.Mpsc
  ofImpl := id
  toImpl := id

private opaque handoffSpec (α γ : Type) : HandoffSpec α γ := handoffSpecImpl α γ

/-- A bounded handoff from many producer computations to one owner consumer, with an
independent control lane and a strict owner wake route. Its representation is private:
a caller drives the data and control lanes and observes the typed outcomes and counts,
but cannot reach the underlying queue or its wake route. -/
def Handoff (α γ : Type) : Type := (handoffSpec α γ).ty

namespace Handoff

private def ofImpl {α γ : Type}
    (queue : LeanIn.Runtime.LaneHandoff.Mpsc) : Handoff α γ :=
  (handoffSpec α γ).ofImpl queue

private def toImpl {α γ : Type}
    (handoff : Handoff α γ) : LeanIn.Runtime.LaneHandoff.Mpsc :=
  (handoffSpec α γ).toImpl handoff

/-- Allocate a handoff whose data and control rings have the given capacities. Both
capacities must be positive; a zero or out-of-range capacity is refused with a typed
`IO.Error` naming it. -/
def new {α γ : Type} (dataCapacity controlCapacity : Nat) : IO (Handoff α γ) := do
  pure (ofImpl (← LeanIn.Runtime.LaneHandoff.Mpsc.new dataCapacity controlCapacity))

/-- Attach the strict owner wake route. Only a target carrying an owner push is accepted;
a target with no owner route, or a second attach, is refused with a typed `IO.Error`.
A shared fallback is never stored or invoked. -/
def attachOwner {α γ : Type} (handoff : @& Handoff α γ)
    (target : LeanIn.Runtime.LaneHandoff.WakeTarget) : IO Unit :=
  LeanIn.Runtime.LaneHandoff.Mpsc.attachOwner (toImpl handoff) target

/-- Borrow `item` into the data ring without consuming the caller's reference: `.accepted`
on admission, `.full` when the ring is full, `.closed` when the data cut is sealed or the
handoff is destroyed. An accepted offer that consumes the owner arm bit pushes one wake
item through the attached strict owner route. -/
def tryOffer {α γ : Type} (handoff : @& Handoff α γ) (item : @& α) :
    BaseIO LeanIn.Runtime.LaneHandoff.OfferOutcome :=
  LeanIn.Runtime.LaneHandoff.Mpsc.tryOffer (toImpl handoff) item

/-- Offer `item` to the data ring, parking the producer computation while the ring is
full. A sealed or destroyed data lane settles `.closed` and enqueues nothing. -/
def offer {α γ : Type} (handoff : @& Handoff α γ) (item : α) :
    LeanIn.Task.Async LeanIn.Runtime.LaneHandoff.OfferOutcome :=
  LeanIn.Runtime.LaneHandoff.Mpsc.offer (toImpl handoff) item

/-- Borrow `item` into the independent control ring with the same ownership, refusal and
owner-wake rules as `tryOffer`. -/
def tryOfferControl {α γ : Type} (handoff : @& Handoff α γ) (item : @& γ) :
    BaseIO LeanIn.Runtime.LaneHandoff.OfferOutcome :=
  LeanIn.Runtime.LaneHandoff.Mpsc.tryOfferControl (toImpl handoff) item

/-- Offer `item` to the independent control ring, parking the producer computation while
the control ring is full. A sealed or destroyed control lane settles `.closed` and
enqueues nothing; the data ring is unaffected. -/
def offerControl {α γ : Type} (handoff : @& Handoff α γ) (item : γ) :
    LeanIn.Task.Async LeanIn.Runtime.LaneHandoff.OfferOutcome :=
  LeanIn.Runtime.LaneHandoff.Mpsc.offerControl (toImpl handoff) item

/-- Wait on the attached owner lane for visible work, a sealed admission cut, or close. An
owner await requires an attached owner wake route. -/
def awaitOwner {α γ : Type} (handoff : @& Handoff α γ) :
    LeanIn.Task.Async LeanIn.Runtime.LaneHandoff.OwnerReady :=
  LeanIn.Runtime.LaneHandoff.Mpsc.awaitOwner (toImpl handoff)

/-- Move up to `max` queued data items out in FIFO order as one batch, or report
`.empty`/`.closed`. A taken batch is charged to the in-flight count until
`settleInFlight` accounts for it. -/
def takeDataBatch {α γ : Type} (handoff : @& Handoff α γ) (max : Nat) :
    IO (LeanIn.Runtime.LaneHandoff.BatchOutcome α) :=
  LeanIn.Runtime.LaneHandoff.Mpsc.takeDataBatch (toImpl handoff) max

/-- Move one queued control item out in FIFO order, or report `.empty`/`.closed`. A
taken item is charged to the in-flight count until `settleInFlight` accounts for it. -/
def takeControl {α γ : Type} (handoff : @& Handoff α γ) :
    IO (LeanIn.Runtime.LaneHandoff.TakeOutcome γ) :=
  LeanIn.Runtime.LaneHandoff.Mpsc.takeControl (toImpl handoff)

/-- Account for `count` settled owner-taken items: subtract `min count inFlight` and
return the remaining in-flight count. No payload is dropped. -/
def settleInFlight {α γ : Type} (handoff : @& Handoff α γ) (count : Nat) : BaseIO UInt64 :=
  LeanIn.Runtime.LaneHandoff.Mpsc.settleInFlight (toImpl handoff) count

/-- Seal data admission: later data offers settle `.closed` while accepted data remains
drainable, parked data producers wake with `.closed`, and a parked owner observes the
seal. Idempotent; the control ring stays open. -/
def sealData {α γ : Type} (handoff : @& Handoff α γ) : IO Unit :=
  LeanIn.Runtime.LaneHandoff.Mpsc.sealData (toImpl handoff)

/-- Seal control admission: later control offers settle `.closed` while accepted control
items remain drainable, parked control producers wake with `.closed`, and a parked owner
observes the seal. Idempotent; the data ring is unaffected. -/
def sealControl {α γ : Type} (handoff : @& Handoff α γ) : IO Unit :=
  LeanIn.Runtime.LaneHandoff.Mpsc.sealControl (toImpl handoff)

/-- Finish the handoff: `.settled` and the move to `.closed` only when both admission
cuts are sealed and the data count, control count and in-flight count are all zero;
`.notSealed` while any cut is open and `.blocked` while accepted items or in-flight work
remain. -/
def finish {α γ : Type} (handoff : @& Handoff α γ) :
    BaseIO LeanIn.Runtime.LaneHandoff.FinishOutcome :=
  LeanIn.Runtime.LaneHandoff.Mpsc.finish (toImpl handoff)

/-- Whether both admission cuts are sealed and the data count, control count and
in-flight count are all zero: the same predicate as a settled `finish`, without closing
the handoff. -/
def drainSettled {α γ : Type} (handoff : @& Handoff α γ) : BaseIO Bool :=
  LeanIn.Runtime.LaneHandoff.Mpsc.drainSettled (toImpl handoff)

/-- Close admission and release residual ready payloads exactly once; parked producers
wake with `.closed` and enqueue nothing. Repeated destroy is idempotent. -/
def destroy {α γ : Type} (handoff : @& Handoff α γ) : IO Unit :=
  LeanIn.Runtime.LaneHandoff.Mpsc.destroy (toImpl handoff)

/-- The current close phase: `.open` before either cut is sealed, `.closing` once either
cut is sealed and the handoff is not finished, and `.closed` after a settled `finish` or
`destroy`. -/
def phase {α γ : Type} (handoff : @& Handoff α γ) :
    BaseIO LeanIn.Runtime.LaneHandoff.ClosePhase :=
  LeanIn.Runtime.LaneHandoff.Mpsc.phase (toImpl handoff)

/-- The number of items currently queued in the data ring. -/
def dataCount {α γ : Type} (handoff : @& Handoff α γ) : BaseIO UInt64 :=
  LeanIn.Runtime.LaneHandoff.Mpsc.dataCount (toImpl handoff)

/-- The number of items currently queued in the control ring. -/
def controlCount {α γ : Type} (handoff : @& Handoff α γ) : BaseIO UInt64 :=
  LeanIn.Runtime.LaneHandoff.Mpsc.controlCount (toImpl handoff)

/-- The number of owner-taken items not yet settled with `settleInFlight`. -/
def inFlight {α γ : Type} (handoff : @& Handoff α γ) : BaseIO UInt64 :=
  LeanIn.Runtime.LaneHandoff.Mpsc.inFlight (toImpl handoff)

end Handoff

/-! ## Private control vocabulary and owner state -/

/-- Which subscription delivery form a push subscription requests.

Both values deliver handlers on the connection's worker as non-blocking task
children, one in-flight delivery per subscription in subscription order. A
parked handler yields the worker; a synchronously blocking handler occupies its
own worker and that worker's other work while another worker's connection
continues. -/
inductive SubscriptionAffinity where
  /-- Deliver each message to the subscription's handler on the connection's worker. -/
  | bound
  /-- Deliver each message to the subscription's handler on the connection's worker. -/
  | shared
  deriving Repr, BEq, DecidableEq

/-- The push-form handler a delivery subscription runs for each message.

The handler runs on the connection's worker as a non-blocking task child, one
delivery at a time per subscription in subscription order. Its returned
computation may park; returning acknowledges the delivery and allows the
subscription's next queued head to be delivered. Generic subscription delivery
is fire-and-forget: returning acknowledges the delivery and emits no answer
publication and consumes no service pending entry. Service request/reply uses
`Nats.Service.Session.step` and `completeWith` on top of the accepted entry; the
pull form is `PullSubscription.take`/`ack`. -/
abbrev DeliveryHandler := Nats.Msg → LeanIn.Task.Async Unit

/-- One publication a handler or its completion transition queued for the
owner to encode and write on the episode connection. The payload is a byte
string and its length is the protocol's byte count. -/
structure ReturnPublication where
  subject : String
  headers : Option Nats.Headers.HeaderBlock := none
  payload : Nats.Wire.Bytes

/-- What a return item's correlation names: a subscription home, a shared
worker, or an accepted service pending entry. -/
inductive ReturnCorrelation where
  | home (sid : String)
  | worker (id : Nat)
  | pending (id : Nat)

/-- Why one return publication was refused before or during its write. A
`command` refusal is the core session's typed command refusal (for example the
server's payload limit or a missing header capability); a `write` refusal is
the carrier's IO error. -/
inductive ReturnPublicationFailure where
  | command (error : Nats.Client.Session.CommandError)
  | write (error : IO.Error)

/-- Why a return item failed. `handler` carries the handler's own failure
text; `publication` carries the first queued or answer publication refusal. -/
inductive ReturnFailure where
  | handler (text : String)
  | publication (failure : ReturnPublicationFailure)

/-- What one handler-to-owner result does in the owner's batch path. `ack`
frees a home/shared worker (or, with publications, writes them first);
`completion` runs the typed completion/ack transition only after every queued
publication has been written; `fault` reports the handler's failure without an
answer. -/
inductive ReturnOutcome where
  | ack
  | completion (complete : IO (Option (List ReturnPublication)))
  | fault (text : String)

/-- One typed handler-to-owner result on the connection's bounded return
handoff data lane. `publications` is the handler-issued ordered list. The owner
is the sole receiver: it drains one item at a time and runs the batch in order.
`beforePublication` runs on the owner's batch computation before each
publication attempt (the publication test seam); `commit` runs after every
answer publication succeeds; `fail` runs once for a handler or publication
failure and receives whether completion had already run. -/
structure ReturnItem where
  correlation : ReturnCorrelation
  publications : List ReturnPublication := []
  outcome : ReturnOutcome
  commit : IO Unit := pure ()
  fail : Bool → ReturnFailure → IO Unit := fun _ _ => pure ()
  beforePublication : LeanIn.Task.Async Unit := pure ()

/-- One typed fault scoped to a subscription. A handler computation that fails
is reported as one of these for the delivery it was running; the subscription
stays registered and keeps receiving. -/
structure SubscriptionFault where
 sid : String
 message : String
 deriving Repr, BEq, DecidableEq, Inhabited

/-- A read-only snapshot of one subscription's delivery state, read without
changing any runtime decision. `queued` is the core subscription queue depth
(not counting an accepted delivery), `blocked` reports the `block` policy's
single pending message, `received`/`delivered`/`dropped` are the core queue's
counters, `slowConsumer` records whether a rising-edge slow-consumer report has
been observed for this subscription on this episode, `slowConsumerReports` is
that report count, `inFlight` reports whether the subscription's delivery is
currently outstanding, and `faults`/`lastFault` count and name the typed faults
scoped to this subscription. -/
structure SubscriptionObservation where
 sid : String
 queued : Nat
 blocked : Bool
 received : Nat
 delivered : Nat
 dropped : Nat
 slowConsumer : Bool
 slowConsumerReports : Nat
 inFlight : Bool
 faults : Nat
 lastFault : Option SubscriptionFault
 deriving Repr, BEq, DecidableEq, Inhabited

/-- Hooks one serving route registers with the episode. The transport supplies
empty hooks when it only serves the public episode operations.

`onDeliver` receives each message delivered to a push subscription before its
handler runs; `onEnd` runs once when the connection reaches its terminal result,
in the connection's owner step. -/
structure OwnerHooks where
  /-- One message delivered to a subscription, run on the connection's worker. -/
  onDeliver : String → Nats.Msg → IO Unit := fun _ _ => pure ()
  /-- The connection reached a terminal result, run in the owner step. -/
  onEnd : IO Unit := pure ()

end Nats.Transport.LeanIn.Dispatch

namespace Nats.Transport.LeanIn.WorkerEngine

/-- What a client needs to reach a server.

The endpoint is the channel's own `Endpoint`, so host, port, read size and the
direct-TLS trust configuration are stated once and in the layer that uses them;
this module adds no URL parser and no second copy of those fields. `seeds` adds
further seed routes after `endpoint`, deduplicated by host:port. The
credential and the signer are the core connection's values, and `inboxId` is the
token the core builds request inboxes from. `connectTimeoutMs` bounds the wait
for the server's greeting, so a listener that accepts and never speaks does not
hang `start`. -/
structure Config where
  /-- Where and how to connect. -/
  endpoint : Endpoint := .tcp "127.0.0.1" 4222
  /-- Additional seed routes after `endpoint`, in list order. The effective
  seeds are `endpoint :: seeds`, deduplicated by host:port with the first
  configured `Endpoint` shape kept; seeds remain in the known server pool as the
  fallback after advertised addresses. -/
  seeds : List Endpoint := []
  /-- The credential `CONNECT` carries, when there is one. -/
  credential : Option Nats.Connection.Credential := none
  /-- The signer that answers a greeting's nonce. -/
  signer : Nats.Auth.Signer := Nats.Connection.noSigner
  /-- The token the core builds request inboxes from. -/
  inboxId : String := "transport"
  /-- How long the wait for the server's greeting may take. It also bounds each
  replacement attempt's wait for a greeting. -/
  connectTimeoutMs : Nat := 5000
  /-- Whether an established-session loss is retried. Default true, as for the
  TCP and WebSocket clients; `false` keeps a lost connection terminal. -/
  allowReconnect : Bool := true
  /-- Whether a retry-eligible initial connection failure is retried instead of
  returned. Default false: an ordinary `start` reports the failure after one
  attempt. A greeting that demands a credential none was supplied for is
  terminal either way. -/
  retryOnFailedConnect : Bool := false
  /-- The retry budget for one outage. Negative means unlimited; `0` makes no
  attempt; the default is Go's 60. -/
  maxReconnect : Int := 60
  /-- The fixed wait before each retry, in milliseconds. -/
  reconnectWaitMs : Nat := 2000
  /-- The plaintext jitter bound, in milliseconds; a sample below it is added to
  the fixed wait. -/
  reconnectJitterMs : Nat := 100
  /-- The verified-TLS jitter bound, in milliseconds; a replacement handshake on
  a verified TLS carrier may legitimately take longer than a plaintext one. -/
  reconnectJitterTlsMs : Nat := 1000
  /-- The reconnect publish threshold in serialized wire bytes. It is Go's
  pre-append threshold: a command is refused when the pending count is already
  at or above it, and an admitted command is appended whole. -/
  reconnectBufferBytes : Nat := 8 * 1024 * 1024

/-- Why a client operation produced no result.

Each case names the layer that refused or failed, and carries that layer's own
typed value where it has one, so a caller can branch on the kind without
matching text. `connect` and `tls` are the channel's establishment stages;
`handshake` is the session's refusal of the greeting; `command` is the session's
refusal of a caller command; `transport` is an established channel whose read,
write or close failed; `protocol` is a session that ended on input it could not
accept; `peerClosed` is the peer's end of stream; and the two deadlines are named
by the configuration values that produced them. `cleanupFailed` wraps the primary
failure when cleanup after a setup error also failed, carrying the primary error
and the cleanup failures. -/
inductive ClientError where
  /-- A route this client does not build was asked for; the scheme is named. -/
  | unsupportedScheme (scheme : String)
  /-- The connection could not be established; the pinned transport cause. -/
  | connect (error : LeanIn.Net.Error)
  /-- The greeting did not arrive within the configured deadline. -/
  | connectTimeout (timeoutMs : Nat)
  /-- Secure establishment failed; this package's TLS cause, including `.timeout`
  for an expired preface deadline. -/
  | tls (error : Tls.Error)
  /-- The session refused the server's greeting. -/
  | handshake (error : Nats.Client.Session.ConnectError)
  /-- The session refused a caller command. -/
  | command (error : Nats.Client.Session.CommandError)
  /-- An established channel's read, write or close failed; its typed cause. -/
  | transport (error : OperationError)
  /-- The session ended on input or a report it could not accept, with its cause. -/
  | protocol (reason : String)
  /-- The peer ended the stream. -/
  | peerClosed
  /-- A flush's own deadline expired before its acknowledgement arrived. -/
  | flushTimeout (timeoutMs : Nat)
  /-- A pull request was refused before anything was sent: a stream or consumer
  name that is not a single subject token, or a request the encoder will not
  write. -/
  | fetchRequest (message : String)
  /-- The configured retry budget was exhausted. -/
  | noServers
  /-- A drain was asked for while the client was reconnecting. -/
  | reconnecting
  /-- A flush that was in flight when its connection was lost; it is not
  re-armed on the replacement connection. -/
  | flushConnectionClosed
  /-- The reconnect publish buffer was already at or above its threshold. -/
  | reconnectBufferExceeded
  /-- The calling step carries no worker-lane identity. -/
  | workerUnbound
  /-- The handle belongs to another worker than the calling step. -/
  | wrongWorker
  /-- The worker already has a live connection. -/
  | connectionExists
  /-- Setup failed and cleanup after the failure also failed; the primary
  failure is preserved and the cleanup failures are appended. -/
  | cleanupFailed (primary : ClientError) (failures : String)

/-- A `ClientError` in words, naming the layer and the repair where there is one. -/
def ClientError.message : ClientError → String
  | .unsupportedScheme scheme =>
    s!"this client connects tcp, tls, ws and wss endpoints; {scheme} is not one of them"
  | .connect error =>
    match error with
    | .connect message => s!"the TCP connection was refused: {message}"
    | .dns message => s!"the server name did not resolve: {message}"
    | .deadline => "the TCP connect deadline expired"
    | .cancelled => "the TCP connect was cancelled"
    | .busy => "the TCP client was already busy with another operation"
    | .closed => "the TCP client was already closed"
    | .io message => s!"the TCP client failed: {message}"
  | .connectTimeout timeoutMs =>
    s!"the server's greeting did not arrive within {timeoutMs} ms"
  | .tls error =>
    match error with
    | .connect message => s!"the TLS connection was refused: {message}"
    | .timeout => "the TLS stage did not complete within its deadline"
    | .io message => s!"the TLS stream failed: {message}"
    | .insecureSkipVerify | .clientIdentityPair | .invalidServerName =>
      Tls.Error.message error
  | .handshake .tlsRequired =>
    "the server requires TLS, but the endpoint did not establish it"
  | .handshake .authRequired =>
    "the server requires authentication and no credential was supplied"
  | .handshake (.credential reason) =>
    s!"the credential could not be bound: {reason}"
  | .command error => s!"the session refused the command: {repr error}"
  | .transport error =>
    match error with
    | .transport cause =>
      match cause with
      | .connect message => s!"the channel was refused: {message}"
      | .dns message => s!"the server name did not resolve: {message}"
      | .deadline => "the channel's transport deadline expired"
      | .cancelled => "the channel operation was cancelled"
      | .busy => "the channel was already busy with another operation"
      | .closed => "the channel was already closed"
      | .io message => s!"the channel failed: {message}"
    | .websocket cause => s!"the WebSocket layer failed: {WebSocketError.describe cause}"
  | .protocol reason => s!"the session ended on the server's input: {reason}"
  | .peerClosed => "the peer closed the connection"
  | .flushTimeout timeoutMs =>
    s!"the flush was not acknowledged within {timeoutMs} ms"
  | .fetchRequest message => message
  | .noServers => "nats: no servers available for connection"
  | .reconnecting => "nats: connection reconnecting"
  | .flushConnectionClosed => "nats: connection closed"
  | .reconnectBufferExceeded => "nats: outbound buffer limit exceeded"
  | .workerUnbound =>
    "the operation has no worker lane identity; run it on a worker lane of its executor"
  | .wrongWorker =>
    "the handle belongs to another worker; run the operation on the worker that owns it"
  | .connectionExists =>
    "this worker already has a live connection; close it before starting another"
  | .cleanupFailed primary failures =>
    s!"{ClientError.message primary}; cleanup also failed: {failures}"

instance : ToString ClientError where
  toString := ClientError.message

/-- What happened to a client's connection, as the lifecycle stream reports it.

`.reconnecting` names the one-based attempt that is about to be made and the
failure that triggered it. `.reconnected` says a replacement handshake and
replay completed. `.closed` is terminal: `none` for the caller's clean close,
`some cause` for a terminal failure, with the outage's attempt count. Retry
exhaustion is `.closed` with `ClientError.noServers`. -/
inductive ReconnectStatus where
  /-- Retry attempt `attempt` is about to be made, after `cause`. -/
  | reconnecting (attempt : Nat) (cause : ClientError)
  /-- A replacement connection completed its handshake and replay. -/
  | reconnected
  /-- The client ended, with the terminal cause when there was one. -/
  | closed (cause : Option ClientError) (attempts : Nat)

/-- One lifecycle observation plus what the single latest-event slot folded
away to make room for it.

`coalescedEvents` counts the unread events this one superseded, saturating at
`UInt64.max`; `coalescedOverflow` records that saturation. -/
structure ReconnectEvent where
  /-- The observable status. -/
  status : ReconnectStatus
  /-- How many unread events this one replaced. -/
  coalescedEvents : UInt64 := 0
  /-- Whether the coalescing count saturated. -/
  coalescedOverflow : Bool := false

namespace Client.Testing

/-- **Test-only:** the clock a recovery's retry wait, jitter sample and greeting
deadline read and wait on.

`nowMs` is a monotonic reading in milliseconds, `sleep` waits a duration on the
supplied clock, and `jitterBelow bound` samples the reconnect jitter. Ordinary
clients hold the live clock's value; only a check supplies another, through
`Client.Testing.startWithRecoveryClock`. It is separate from the greeting clock
`start` may be given and from the fetch clock, so a check controls exactly the
recovery waits. It is not part of the supported end-user API. -/
structure RecoveryClock where
  /-- The current monotonic time, in milliseconds. -/
  nowMs : IO Nat
  /-- Wait for the supplied duration on this clock. -/
  sleep : Std.Time.Millisecond.Offset → LeanIn.Task.Async Unit
  /-- A sample below the bound, for reconnect jitter. -/
  jitterBelow : Nat → IO Nat := fun bound => do
    if bound == 0 then
      return 0
    else
      return (← IO.monoMsNow) % bound

/-- The production recovery clock: a LeanIn clock's monotone reading and wait,
with a jitter sample derived from the same monotone source. -/
def RecoveryClock.ofClock (clock : LeanIn.Runtime.Clock) : RecoveryClock :=
  { nowMs := do return (← clock.now) / 1000000
    sleep := fun duration => LeanIn.Runtime.Time.sleep clock duration }

end Client.Testing

/-- The cause text a reader's own end reports to a request still waiting on it.
The text is the cause the core's `closed` settlement carries, not a
classification of the typed failure; the typed failure stays on the client's own
error channel. -/
private def endCauseText (error : ClientError) : String :=
  match error with
  | .peerClosed => "the peer closed the connection"
  | .transport _ => "the connection failed"
  | .protocol reason => reason
  | _ => "the client ended"

/-! ## Mailboxes

One unbounded FIFO queue per subscription and one for the session's events. The
queue is a two-list FIFO under an `IO` mutex — enqueue prepends to `back`, a
take reverses `back` into `front` only when it empties, so both ends stay
amortised constant — and a `Task.Sync.Semaphore` counts the items ready to be
taken. A take acquires one permit and then removes one item; a send enqueues and
releases one permit; closing adds one closing permit, which a take that finds
the queue empty reports as the end and passes on to the next parked reader. No
capacity, no drop and no producer-side wait exists here: a send completes
whether or not a reader is watching, which is the package's chosen mailbox
behaviour.

The permits make the accounting exact: after every enqueue there is one more
permit, after every successful take one fewer, and the close signal is one extra
permit. A parked take is a `Task.Sync` waiter, so a cancellation retires it
without waking anyone, and no clock is read. -/

/-- The two-list FIFO of one mailbox and whether it has been ended. -/
private structure QueueState (α : Type) where
  /-- The read side: ready values, oldest first. -/
  front : List α := []
  /-- The write side: newly enqueued values, newest first; reversed into
  `front` when a take finds it empty. -/
  back : List α := []
  /-- `true` once the owning client has ended: takes drain the remaining values
  in order and then report the end. -/
  closed : Bool := false

/-- Take the oldest value, moving the write side to the read side when the read
side is empty. -/
private def QueueState.nextItem (state : QueueState α) : Option α × QueueState α :=
  match state.front with
  | value :: rest => (some value, { state with front := rest })
  | [] =>
    match state.back.reverse with
    | [] => (none, state)
    | value :: rest => (some value, { state with front := rest, back := [] })

/-- An unbounded FIFO mailbox: its queue and the permit count of the values
ready to be taken. -/
private structure Mailbox (α : Type) where
  queue : Std.Mutex (QueueState α)
  available : LeanIn.Task.Sync.Semaphore

/-- A mailbox with an empty queue and no available value. -/
private def Mailbox.new (α : Type) : IO (Mailbox α) := do
  let queue ← Std.Mutex.new ({} : QueueState α)
  let available ← LeanIn.Task.Sync.Semaphore.new 0
  return { queue, available }

/-- Enqueue one value and announce it. The enqueue is under the queue's lock and
the permit is released after it, so a take that acquires the permit sees the
value. -/
private def Mailbox.push {α : Type} (mailbox : Mailbox α) (value : α) :
    LeanIn.Task.Async Unit :=
  ⟨fun k ctx => do
    mailbox.queue.atomically do
      let state ← get
      set { state with back := value :: state.back }
    LeanIn.Task.Sync.Semaphore.release mailbox.available ctx.resume
    k () ctx⟩

/-- End the mailbox, when the owning subscription is withdrawn or the client
ends: a take that finds no value reports the end, and a parked take wakes to
find it. Values already enqueued stay takeable, in order, before the end is
reported. -/
private def Mailbox.close {α : Type} (mailbox : Mailbox α) :
    LeanIn.Task.Async Unit :=
  ⟨fun k ctx => do
    mailbox.queue.atomically do
      let state ← get
      set { state with closed := true }
    LeanIn.Task.Sync.Semaphore.release mailbox.available ctx.resume
    k () ctx⟩

/-- Take the oldest value, parking while none is available and reporting `none`
once the mailbox has ended.

A permit is the right to take one value, so a take that acquires one always
finds either its value or the close signal. When it finds the close signal it
releases it again on the same route so the next parked reader wakes, and
reports the end. -/
private partial def Mailbox.take {α : Type} (mailbox : Mailbox α) :
    LeanIn.Task.Async (Option α) :=
  ⟨fun k ctx =>
    (LeanIn.Task.Sync.Semaphore.acquire mailbox.available).step (fun () ctx' => do
      let taken ← mailbox.queue.atomically do
        let state ← get
        let (value?, state') := QueueState.nextItem state
        set state'
        pure value?
      match taken with
      | some value => k (some value) ctx'
      | none =>
        let closed ← mailbox.queue.atomically do return (← get).closed
        if closed then
          LeanIn.Task.Sync.Semaphore.release mailbox.available ctx'.resume
          k none ctx'
        else
          (Mailbox.take mailbox).step k ctx') ctx⟩

/-- What a non-blocking take found. -/
private inductive MailboxTake (α : Type) where
  /-- The oldest value. -/
  | value (value : α)
  /-- The mailbox has ended and holds no further value. -/
  | ended
  /-- The mailbox is open but holds no value now. -/
  | empty

/-- Take one value without parking, reporting the end separately from an empty
open mailbox. A permit is the right to take one value, so a successful
acquisition yields either the oldest value or the close signal; an open mailbox
whose queue is empty is therefore reported without parking. This is the
read the deadline drain uses, and one caller consumes a mailbox, so it does not
compete with a parked `take`. A caller that must observe the end again —
`Subscription.tryNext` — re-releases the close signal it consumes. -/
private def Mailbox.tryTake {α : Type} (mailbox : Mailbox α) :
    IO (MailboxTake α) := do
  if !(← LeanIn.Task.Sync.Semaphore.tryAcquire mailbox.available) then
    return .empty
  else
    let (taken, closed) ← mailbox.queue.atomically do
      let state ← get
      let (value?, state') := QueueState.nextItem state
      set state'
      return (value?, state'.closed)
    match taken with
    | some value => return .value value
    | none => return (if closed then .ended else .empty)

/-- One subscription's mailbox, found by the sid a delivery names. -/
private structure MailboxEntry where
  sid : String
  mailbox : Mailbox Nats.Msg

/-- A value one waiter awaits: the first outcome written is the only one kept,
and the permit announced with it wakes the waiter that parked for it.

The core settles a request handle once and the client resolves a flush ID once,
so the cell needs no queue. The write and the permit release happen under the
cell's own lock order — value first, then the permit — so an awaiter that
acquires the permit always reads the value that was announced. -/
private structure ResultCell (α : Type) where
  value : Std.Mutex (Option α)
  ready : LeanIn.Task.Sync.Semaphore

/-- A cell with no outcome yet and no waiter woken. -/
private def ResultCell.new (α : Type) : IO (ResultCell α) := do
  let value ← Std.Mutex.new (none : Option α)
  let ready ← LeanIn.Task.Sync.Semaphore.new 0
  return { value, ready }

/-- Record an outcome unless one is already recorded. A second settlement is
ignored: the handle or flush ID this cell belongs to has already settled. -/
private def ResultCell.offer {α : Type} (cell : ResultCell α) (outcome : α) :
    LeanIn.Task.Async Unit :=
  ⟨fun k ctx => do
    let first ← cell.value.atomically do
      let current ← get
      if current.isNone then
        set (some outcome)
        pure true
      else pure false
    if first then LeanIn.Task.Sync.Semaphore.release cell.ready ctx.resume
    k () ctx⟩

/-- Whether the cell already holds its outcome. -/
private def ResultCell.resolved {α : Type} (cell : ResultCell α) : IO Bool :=
  cell.value.atomically do return (← get).isSome

/-- Wait for the cell's outcome. The permit is released only together with a
value, so an acquisition always finds one. -/
private partial def ResultCell.await {α : Type} (cell : ResultCell α) :
    LeanIn.Task.Async α :=
  ⟨fun k ctx =>
    (LeanIn.Task.Sync.Semaphore.acquire cell.ready).step (fun () ctx' => do
      let outcome ← cell.value.atomically do return (← get)
      match outcome with
      | some value => k value ctx'
      | none =>
        LeanIn.Task.Sync.Semaphore.release cell.ready ctx'.resume
        (ResultCell.await cell).step k ctx') ctx⟩

/-- One latched result that every caller can read again. Unlike `ResultCell`,
which one caller consumes, this cell releases one permit per waiter parked
before the latch, so every concurrent waiter and every later call reads the same
value; a later offer is ignored, so the value is selected once. -/
private structure ReplayState (α : Type) where
  /-- The value once latched; `none` until then. -/
  latched : Option α := none
  /-- How many callers are parked for the latch. -/
  waiters : Nat := 0

/-- A latched result every caller can read again. -/
private structure ReplayCell (α : Type) where
  state : Std.Mutex (ReplayState α)
  ready : LeanIn.Task.Sync.Semaphore

/-- A cell with no value yet and no parked waiter. -/
private def ReplayCell.new (α : Type) : IO (ReplayCell α) := do
  let state ← Std.Mutex.new ({} : ReplayState α)
  let ready ← LeanIn.Task.Sync.Semaphore.new 0
  return { state, ready }

/-- Release one permit per waiter parked before the latch, waking each retry on
the releasing step's own route. -/
private partial def releasePermits (ready : LeanIn.Task.Sync.Semaphore)
    (push : LeanIn.Task.Item → BaseIO Unit) : Nat → IO Unit
  | 0 => pure ()
  | n + 1 => do
    LeanIn.Task.Sync.Semaphore.release ready push
    releasePermits ready push n

/-- Latch the first value and wake every waiter parked before it. A second offer
is ignored: the result is selected once. -/
private def ReplayCell.offer {α : Type} (cell : ReplayCell α) (value : α) :
    LeanIn.Task.Async Unit :=
  ⟨fun k ctx => do
    let parked ← cell.state.atomically do
      let state ← get
      if state.latched.isSome then pure 0
      else do
        set { state with latched := some value }
        pure state.waiters
    releasePermits cell.ready ctx.resume parked
    k () ctx⟩

/-- Read the latched value, parking while none is latched. After a latch every
parked waiter takes the same value; a caller arriving later finds the value
already latched and returns without parking. -/
private partial def ReplayCell.await {α : Type} (cell : ReplayCell α) :
    LeanIn.Task.Async α :=
  ⟨fun k ctx => do
    let immediate ← cell.state.atomically do
      let state ← get
      match state.latched with
      | some value => pure (some value)
      | none => do
        set { state with waiters := state.waiters + 1 }
        pure none
    match immediate with
    | some value => k value ctx
    | none =>
      (LeanIn.Task.Sync.Semaphore.acquire cell.ready).step (fun () ctx' => do
        let latched ← cell.state.atomically do return (← get).latched
        match latched with
        | some value => k value ctx'
        | none =>
          LeanIn.Task.Sync.Semaphore.release cell.ready ctx'.resume
          (ReplayCell.await cell).step k ctx') ctx⟩

/-- The latched value, read without parking. `none` means nothing is latched
yet; the reader uses it to stop once the client has ended. -/
private def ReplayCell.peek {α : Type} (cell : ReplayCell α) : IO (Option α) :=
  cell.state.atomically do return (← get).latched

/-! ## Owner queue, worker lane, and the pinned byte bridge -/

/-- A blocking FIFO command queue for an engine's owner loop. It is a mutex and a
semaphore rather than a synchronous channel: the owner is the only receiver, and
a send after close reports `.closed` without enqueueing. -/
private structure OwnerQueue (α : Type) where
  state : Std.Mutex (QueueState α)
  available : LeanIn.Task.Sync.Semaphore

/-- The owner-loop queue type name used by the engine. -/
private def OwnerChannel (α : Type) : Type := OwnerQueue α

namespace OwnerChannel

private def new (α : Type) (_capacity : Nat) : IO (OwnerQueue α) := do
  let state ← Std.Mutex.new ({} : QueueState α)
  let available ← LeanIn.Task.Sync.Semaphore.new 0
  pure { state, available }

private def send {α : Type} (queue : OwnerQueue α) (value : α) :
    LeanIn.Task.Async LeanIn.Task.Sync.SendResult :=
  ⟨fun k ctx => do
    let accepted ← queue.state.atomically do
      let state ← get
      if state.closed then pure false
      else do
        set { state with back := value :: state.back }
        pure true
    if accepted then
      LeanIn.Task.Sync.Semaphore.release queue.available ctx.resume
      k .sent ctx
    else
      k .closed ctx⟩

private partial def recv {α : Type} (queue : OwnerQueue α) :
    LeanIn.Task.Async (LeanIn.Task.Sync.RecvResult α) :=
  ⟨fun k ctx =>
    (LeanIn.Task.Sync.Semaphore.acquire queue.available).step (fun () ctx' => do
      let (value?, closed) ← queue.state.atomically do
        let state ← get
        let (value?, state') := QueueState.nextItem state
        set state'
        pure (value?, state'.closed)
      match value? with
      | some value => k (.value value) ctx'
      | none =>
        if closed then
          LeanIn.Task.Sync.Semaphore.release queue.available ctx'.resume
          k .closed ctx'
        else
          (recv queue).step k ctx') ctx⟩

private def close {α : Type} (queue : OwnerQueue α) : LeanIn.Task.Async Unit :=
  ⟨fun k ctx => do
    queue.state.atomically do
      set { (← get) with closed := true }
    LeanIn.Task.Sync.Semaphore.release queue.available ctx.resume
    k () ctx⟩

end OwnerChannel

/-- A worker's identity: the opaque executor token and normalized worker index
read from `Ctx.currentOwnerLane?`. The writable `Ctx.worker?` is never used. -/
private structure Lane where
  token : LeanIn.Sched.Executor.OwnerToken
  worker : Nat

private def laneSame (left right : Lane) : Bool :=
  LeanIn.Sched.Executor.OwnerToken.same left.token right.token && left.worker == right.worker

private def laneOf? : Option (LeanIn.Sched.Executor.OwnerToken × Nat) → Option Lane
  | some (token, worker) => some { token, worker }
  | none => none

private def workerUnboundError : ClientError := .workerUnbound
private def wrongWorkerError : ClientError := .wrongWorker
private def connectionExistsError : ClientError := .connectionExists

private def requireLane (expected : Lane) : LeanIn.Task.EAsync ClientError Unit := do
  let raw? ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.currentOwnerLane?
  let current? := laneOf? raw?
  match current? with
  | none => throw workerUnboundError
  | some current =>
    if laneSame current expected then pure ()
    else throw wrongWorkerError

/-! ## Durable handler registrations on the worker connection

A handler registration subscribes on the connection's session and consumes the
subscription's mailbox on the connection's worker: one worker-local dispatcher
task steps one delivered message at a time, runs the handler callback as a
non-blocking child of that worker, and publishes the invocation's ordered
publications and answer completion through the connection's owner loop. Only one
publication/completion batch is active at a time on a connection. A handler
failure is reported through its own `fail` callback and leaves the subscription
registered and the connection serving. -/

/-- One publication a handler asks the connection to write on its own
connection, in order. -/
structure HandlerPublication where
  /-- The subject the publication is written to. -/
  subject : String
  /-- The publication's optional header block. -/
  headers : Option Nats.Headers.HeaderBlock := none
  /-- The publication's payload bytes. -/
  payload : ByteArray

/-- Why one handler invocation's ordered publication path failed. -/
inductive HandlerFailure where
  /-- The handler computation raised this fault text. -/
  | handler (text : String)
  /-- The session refused a publication before writing it. -/
  | publicationCommand (error : Nats.Client.Session.CommandError)
  /-- The connection's carrier failed writing a publication. -/
  | publicationWrite (error : OperationError)
  /-- The publication was refused by the client's own state. -/
  | publicationRefused (error : ClientError)

/-- The ordered publication and completion work for one accepted entry.

`publications` are written in order before `complete` runs; `complete` returns
the answer publications the same batch writes afterwards; `commit` runs once
the answer list (or its absence) is applied; and `fail` reports the invocation's
one failure with `completed` marked when the completion transition ran and the
answer write failed. `beforePublication` awaits before each publication write,
which is the test-only publication gate; `publicationAllowed` is consulted
synchronously immediately before each publication write, and false skips the
remaining publications without fault. -/
structure HandlerBatch where
  /-- The handler's queued publications, written in order before completion. -/
  publications : List HandlerPublication := []
  /-- The completion transition, run after the queued publications succeeded. -/
  complete : IO (Option (List HandlerPublication)) := pure none
  /-- Run once after the answer publications were written or found absent. -/
  commit : IO Unit := pure ()
  /-- Report the invocation's one failure. -/
  fail : Bool → HandlerFailure → LeanIn.Task.Async Unit := fun _ _ => pure ()
  /-- Await before each publication write attempt. -/
  beforePublication : LeanIn.Task.Async Unit := pure ()
  /-- Whether each publication may still be written, checked synchronously
  immediately before each write; false skips the remaining publications
  without fault. -/
  publicationAllowed : IO Bool := pure true

/-- One handler delivery's completion action: an ordered batch or a handler
fault. -/
inductive HandlerCompletion where
  /-- An accepted entry's ordered publications and completion. -/
  | batch (batch : HandlerBatch)
  /-- A handler fault reported through its own failure callback. -/
  | fault (text : String) (fail : Bool → HandlerFailure → LeanIn.Task.Async Unit)

/-- One durable handler invocation: runs on the connection's worker as a
non-blocking task child and returns the completions for the message it
received. An empty list acknowledges a delivery that admitted no accepted
entry. -/
abbrev HandlerCallback := Nats.Msg → LeanIn.Task.Async (List HandlerCompletion)

/-- A durable handler registration on the worker connection: the session
subscription id it was made on and the mailbox its dispatcher consumes. -/
private structure HandlerRegistrationImpl where
  /-- The subscription id the session allocated. -/
  sid : String
  /-- The worker lane that owns this registration. -/
  lane : Lane
  /-- The mailbox the session's deliveries land in. -/
  mailbox : Mailbox Nats.Msg
  /-- Set once the registration has been withdrawn or its route stopped. -/
  stopped : IO.Ref Bool

private structure HandlerRegistrationSpec where
  ty : Type
  ofImpl : HandlerRegistrationImpl → ty
  toImpl : ty → HandlerRegistrationImpl
  sid : ty → String
  lane : ty → Lane
  mailbox : ty → Mailbox Nats.Msg
  stopped : ty → IO.Ref Bool

private def handlerRegistrationSpecImpl : HandlerRegistrationSpec where
  ty := HandlerRegistrationImpl
  ofImpl := id
  toImpl := id
  sid := fun registration => registration.sid
  lane := fun registration => registration.lane
  mailbox := fun registration => registration.mailbox
  stopped := fun registration => registration.stopped

private opaque handlerRegistrationSpec : HandlerRegistrationSpec :=
  handlerRegistrationSpecImpl

/-- A durable handler registration on one worker connection.

Construction is sealed: only `Client.registerHandler` makes a value of this
type, and a caller can read its subscription id and withdraw it through
`Client.unregisterHandler`. -/
def HandlerRegistration : Type := (handlerRegistrationSpec).ty

namespace HandlerRegistration

/-- The subscription id the session allocated for this registration. -/
def sid (registration : HandlerRegistration) : String :=
  (handlerRegistrationSpec).sid registration

end HandlerRegistration

private def registrationImpl (registration : HandlerRegistration) :
    HandlerRegistrationImpl :=
  (handlerRegistrationSpec).toImpl registration

/-- Run one IO action on the engine's error channel. -/
private def bridgeIO {ε : Type} {α : Type} (act : IO α) : LeanIn.Task.EAsync ε α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO act)

/-- Capture a computation's typed failure as a value. -/
private def captureEAs {ε outer : Type} {α : Type}
    (computation : LeanIn.Task.EAsync ε α) :
    LeanIn.Task.EAsync outer (Except ε α) :=
  ⟨fun k ctx => computation.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-- Re-expose a computation's failure as its `Except` value, so a failure can be
handed to a cleanup path without its type being lost. -/
private def captureAs {ε outer : Type} {α : Type}
    (computation : LeanIn.Task.EAsync ε α) :
    LeanIn.Task.EAsync outer (Except ε α) :=
  ⟨fun k ctx => computation.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-- A computation's outcome as its `Except` value on the plain task channel, so a
transition running in the owner's `Async` step branches on it directly. Unlike
`captureAs`, which re-exposes the failure on a wider error channel, this keeps the
computation's own error type as the value. -/
private def captureOutcome {ε : Type} {α : Type} (computation : LeanIn.Task.EAsync ε α) :
    LeanIn.Task.Async (Except ε α) :=
  ⟨fun k ctx => computation.step (fun result ctx' => k result ctx') ctx⟩

/-- Run a compiled machine entry on the plain task channel, re-raising its
failure channel. -/
private def unwrapTask {α : Type} (computation : LeanIn.Task.EAsync IO.Error α) :
    LeanIn.Task.Async α :=
  ⟨fun k ctx => computation.step (fun result ctx' =>
    match result with
    | .ok value => k value ctx'
    | .error error => throw error) ctx⟩

/-- Run a compiled machine entry whose result is a typed outcome, moving its
outer failure channel back to the caller's error channel and its typed outcome
to that caller's own value. -/
private def unwrapTyped {ε : Type} {α : Type}
    (computation : LeanIn.Task.EAsync IO.Error (Except ε α)) :
    LeanIn.Task.EAsync ε α :=
  ⟨fun k ctx => computation.step (fun result ctx' =>
    match result with
    | .ok (.ok value) => k (.ok value) ctx'
    | .ok (.error error) => k (.error error) ctx'
    | .error error => throw error) ctx⟩

/-- The firing context a local-dispatch machine awaits under: a slot holding
the latest context the computation runs with, so each awaited operation sees
the caller's worker identity and routes and the slot advances with its
completion. -/
private structure DispatchRoute where
  cell : IO.Ref LeanIn.Task.Ctx

/-- Capture the current firing context as a machine route. -/
private def DispatchRoute.capture : LeanIn.Task.Async DispatchRoute :=
  ⟨fun k ctx => do
    let cell ← IO.mkRef ctx
    k { cell } ctx⟩

/-- Await a computation under the dispatch route's current context, updating
the route with the context the computation completes under. -/
private instance {α : Type} :
    LeanIn.Async.Machine.Awaitable DispatchRoute (LeanIn.Task.Async α) α where
  await := fun route op resume _fail => do
    let ctx ← route.cell.get
    op.step (fun value ctx' => do
      route.cell.set ctx'
      resume value) ctx

private def stoppedLoopText : String :=
  match LeanIn.Runtime.Io.stoppedLoopError with
  | .userError message => message
  | error => toString error

/-- The synchronous `Io.close` refusal the runtime reports when the calling
carrier loop is gone. A connection whose owning loop was released behaves as a
closed handle, so this refusal is the transport's typed closed cause. -/
private def closeRefusedText : String :=
  "Io.close: the shim refused to close the connection"

/-- The pinned-body refusal reported when the connection owner's executor closed
before an awaited operation could settle. The text is read from the runtime's
exported `LeanIn.Runtime.pinnedClosedMessage` so both sides move together. -/
private def pinnedClosedText : String :=
  LeanIn.Runtime.pinnedClosedMessage

/-- The runtime's raw-registration refusal, which is how a compiled pinned send
reports a connection whose owning carrier loop has been released: the context's
ticketed registry is gone, so the write cannot be registered. The runtime keeps
its wording in the refusal sites rather than an exported sentinel, so the fixed
frame is matched in both emitted forms (with and without the owning context). -/
private def rawRegistrationRefusalHead : String :=
  "Io: raw registration refused for connection "

private def rawRegistrationRefusalTail : String :=
  " (registry uninitialised or index out of range)"

/-- Whether a runtime refusal describes a handle whose owning carrier loop or
executor is gone, so the transport reports its typed closed cause instead of a
raw io detail. A combined pinned-body cause (`body; closing the connection also
failed: close`) is judged by the body cause its message begins with. -/
private def closedHandleMessage (message : String) : Bool :=
  let primary :=
    match message.splitOn "; closing the connection also failed: " with
    | head :: _ => head
    | [] => message
  primary == stoppedLoopText || primary == closeRefusedText ||
    primary == pinnedClosedText ||
    (primary.startsWith rawRegistrationRefusalHead &&
      primary.endsWith rawRegistrationRefusalTail)

private def ioToNetError (error : IO.Error) : LeanIn.Net.Error :=
  match error with
  | .userError message =>
      if closedHandleMessage message then .closed
      else .io message
  | other => .io (toString other)

private def connectFailureToNet : LeanIn.Runtime.Io.ConnectFailure → LeanIn.Net.Error
  | .timedOut => .deadline
  | .failed message => .connect message
  | .local message => .connect message

private def resolveFailureToNet : LeanIn.Runtime.Io.ResolveFailure → LeanIn.Net.Error
  | .failed message => .dns message
  | .local message => .io message

/-- **One compiled machine-awaitable pinned receive.** A pinned-body machine
awaiting a `PinnedConn.recvAsync` through `Machine.awaitOp` keeps the owner-lane
context bound into the connection and resumes on the owner lane; the failure
stays the pinned transport's typed cause. -/
private async def carrierRecv (c : LeanIn.Runtime.PinnedConn)
    (push : LeanIn.Task.Item → BaseIO Unit) (size : UInt64) :
    Except LeanIn.Net.Error (Option ByteArray) := do
  let result : Except LeanIn.Net.Error (Option ByteArray) :=
    await (LeanIn.Async.Machine.awaitOp push (LeanIn.Runtime.PinnedConn.recvAsync c size))
  return result

/-- One pinned receive as the transport's own error channel. -/
private def carrierRecvOp (c : LeanIn.Runtime.PinnedConn)
    (push : LeanIn.Task.Item → BaseIO Unit) (size : UInt64) :
    LeanIn.Task.EAsync LeanIn.Net.Error (Option ByteArray) := do
  match ← captureAs (carrierRecv c push size) with
  | .ok result =>
    match result with
    | .ok bytes => pure bytes
    | .error error => throw error
  | .error error => throw (.io (toString error))

/-- **One compiled machine-awaitable pinned send.** Each chunk is sent whole in
order through `PinnedConn.sendAsync` as a machine await; a failure ends the
sequence with its typed cause. -/
private async def carrierSend (c : LeanIn.Runtime.PinnedConn)
    (push : LeanIn.Task.Item → BaseIO Unit) (chunks : Array ByteArray) :
    Except LeanIn.Net.Error Unit := do
  for chunk in chunks do
    let result : Except LeanIn.Net.Error Unit :=
      await (LeanIn.Async.Machine.awaitOp push (LeanIn.Runtime.PinnedConn.sendAsync c chunk))
    match result with
    | .ok () => pure ()
    | .error error => return .error error
  return .ok ()

/-- One whole-buffer sequence send as the transport's own error channel. -/
private def carrierSendOp (c : LeanIn.Runtime.PinnedConn)
    (push : LeanIn.Task.Item → BaseIO Unit) (chunks : Array ByteArray) :
    LeanIn.Task.EAsync LeanIn.Net.Error Unit := do
  match ← captureAs (carrierSend c push chunks) with
  | .ok result =>
    match result with
    | .ok () => pure ()
    | .error error => throw error
  | .error error => throw (.io (toString error))

/-- The byte bridge over the episode's one `PinnedConn`. Reads go through the
compiled `carrierRecv` machine and `PinnedConn.recvWith?`; writes go through the
compiled `carrierSend` machine over `PinnedConn.sendAsync`, serialized by one
per-connection send lock; closing marks the bridge closed so later writes refuse
and the connect route closes the socket when the episode body returns. -/
private structure Bridge where
  pc : LeanIn.Runtime.PinnedConn
  push : LeanIn.Task.Item → BaseIO Unit
  closed : Std.Mutex Bool
  sendLock : LeanIn.Task.Sync.Mutex

private def Bridge.new (pc : LeanIn.Runtime.PinnedConn)
    (push : LeanIn.Task.Item → BaseIO Unit) : IO Bridge := do
  let closed ← Std.Mutex.new false
  let sendLock ← LeanIn.Task.Sync.Mutex.new
  pure { pc, push, closed, sendLock }

namespace Bridge

private def isClosed (bridge : Bridge) : IO Bool :=
  bridge.closed.atomically do pure (← get)

private def close (bridge : Bridge) :
    LeanIn.Task.EAsync LeanIn.Net.Error Unit := do
  bridgeIO (bridge.closed.atomically do set true)

end Bridge

/-- Send one whole buffer sequence over the bridge: refuse a closed bridge,
serialize concurrent writers, and send every chunk through the compiled pinned
send machine. -/
private def bridgeSendAll (bridge : Bridge) (chunks : Array ByteArray) :
    LeanIn.Task.EAsync LeanIn.Net.Error Unit := do
  if chunks.size == 0 then pure ()
  else
    let closed ← bridgeIO (Bridge.isClosed bridge)
    if closed then throw .closed
    else do
      let _ ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Sync.Mutex.lock bridge.sendLock)
      let outcome ← captureAs (carrierSendOp bridge.pc bridge.push chunks)
      let push ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.push
      LeanIn.Task.EAsync.ofAsync
        (LeanIn.Task.Async.ofIO (LeanIn.Task.Sync.Mutex.unlock bridge.sendLock push))
      match outcome with
      | .ok () => pure ()
      | .error error => throw error

/-- The transport dictionary for the `tcp://` and `tls://` bridge only: the
`Runtime.connectPinned`/`PinnedConn` machines use it for reads, writes and
close, and no WebSocket path uses it. -/
private def bridgeTransport : LeanIn.Net.Transport Bridge where
  recv := fun bridge size => carrierRecvOp bridge.pc bridge.push size
  sendAll := fun bridge chunks => bridgeSendAll bridge chunks
  recv? := fun _hooks clock bridge stop deadline => do
    let controls : LeanIn.Runtime.PinnedRecvControls :=
      { size := 65536, deadline := deadline, stop := some stop }
    match ← captureEAs (LeanIn.Runtime.PinnedConn.recvWith? bridge.pc clock controls) with
    | .ok none => throw .deadline
    | .ok (some none) => pure (some none)
    | .ok (some (some bytes)) => pure (some (some bytes))
    | .error .cancelled => pure none
    | .error error => throw error
  close := fun bridge => bridge.close
  recvSized? := some (fun _hooks clock bridge size stop deadline => do
    let controls : LeanIn.Runtime.PinnedRecvControls :=
      { size := LeanIn.Net.normalizeReadSize size, deadline := deadline, stop := some stop }
    match ← captureEAs (LeanIn.Runtime.PinnedConn.recvWith? bridge.pc clock controls) with
    | .ok none => throw .deadline
    | .ok (some none) => pure (some none)
    | .ok (some (some bytes)) => pure (some (some bytes))
    | .error .cancelled => pure none
    | .error error => throw error)

namespace Channel

/-- Why establishing a worker connection failed.

`cleanupFailed` carries the primary establishment failure together with the
cleanup failures collected after setup failed and cleanup also failed; the
primary typed error stays intact inside the wrapper. -/
inductive Error where
  | connect (error : LeanIn.Net.Error)
  | tls (error : Tls.Error)
  | websocket (error : WebSocketError)
  /-- Setup failed with the primary cause and cleanup after it also failed. -/
  | cleanupFailed (primary : Error) (failures : String)

/-- The plaintext preface a direct-TLS connection received before its upgrade. -/
private structure ChannelPreface where
  bytes : ByteArray
  delivered : Nat := 0

private inductive Connected where
  | tcp (bridge : Bridge)
  | tls (stream : Tls.Stream) (preface : Std.Mutex ChannelPreface)
  | ws (client : WebSocket.Client)
  | wss (client : WebSocket.Client)

private structure ChannelImpl where
  connected : Connected
  readSize : UInt64
  hooks : LeanIn.Runtime.Hooks
  clock : LeanIn.Runtime.Clock
  /-- The episode's stop handle. The channel resolves it on close so a parked
  WebSocket view read wakes with a stop winner and consumes no byte. -/
  stop : LeanIn.Task.Task Unit

private structure ChannelSpec where
  ty : Type
  ofImpl : ChannelImpl → ty
  toImpl : ty → ChannelImpl

private def channelSpecImpl : ChannelSpec where
  ty := ChannelImpl
  ofImpl := id
  toImpl := id

private opaque channelSpec : ChannelSpec := channelSpecImpl

end Channel

/-- A connected worker carrier. -/
def Channel : Type := (Channel.channelSpec).ty

/-- What one connection episode is started with; a fresh value per episode on
either carrier path — `Runtime.connectPinned` for `tcp://`/`tls://` and the
non-`PinnedConn` compiled owner/reader machines for `ws://`/`wss://` —
including the fresh hooks and live clock the carrier setup and transport use. -/
private structure EpisodeSetup where
  /-- The endpoint this episode dials and sets up. -/
  endpoint : Endpoint
  /-- The connection and greeting deadline configuration. -/
  timeoutMs : Nat
  /-- The carrier's read size. -/
  readSize : UInt64
  /-- The direct-TLS preface's absolute deadline, when one applies. -/
  prefaceDeadlineMs : Option Nat := none
  /-- Whether this is the initial establishment episode. -/
  initial : Bool
  /-- The recovery attempt this replacement episode belongs to. -/
  attempt : Nat := 0
  /-- The initial connect deadline in monotonic milliseconds. -/
  deadline : Nat := 0
  /-- The episode's hooks for carrier operations. -/
  hooks : LeanIn.Runtime.Hooks
  /-- The episode's live clock. -/
  clock : LeanIn.Runtime.Clock
  /-- The clock the initial WebSocket greeting budget reads. -/
  greetingClock : LeanIn.Runtime.Clock
  /-- The initial start's result cell, resolved once the handshake completes. -/
  ready : Option (ResultCell (Except ClientError Unit)) := none

/-- How one connection episode ended, recorded by its body before it exits. -/
private inductive EpisodeEnd where
  /-- Carrier setup failed before a channel existed. -/
  | setupFailed (error : Channel.Error)
  /-- The initial greeting or handshake failed after the carrier was open. -/
  | initialHandshakeFailed (error : ClientError)
  /-- The terminal state was latched and the connection is ready to close. -/
  | terminalClosed
  /-- Recovery or a replacement attempt failed; the retry loop redials. -/
  | redial

/-- The record one episode's body writes before returning or failing, read by
the connection loop after `Runtime.connectPinned` returns. -/
private structure EpisodeRecord where
  state : Std.Mutex (Option EpisodeEnd)

private def EpisodeRecord.new : IO EpisodeRecord := do
  let state ← Std.Mutex.new (none : Option EpisodeEnd)
  pure { state }

private def EpisodeRecord.write (record : EpisodeRecord) (outcome : EpisodeEnd) : IO Unit :=
  record.state.atomically do
    if (← get).isNone then set (some outcome) else pure ()

private def EpisodeRecord.read (record : EpisodeRecord) : IO (Option EpisodeEnd) :=
  record.state.atomically do pure (← get)

namespace Channel

private def ofImpl (impl : ChannelImpl) : Channel := (channelSpec).ofImpl impl
private def toImpl (channel : Channel) : ChannelImpl := (channelSpec).toImpl channel

/-- A fresh unresolved channel stop, with both its cancellation flag and its
cell unset. -/
private def newStop : IO (LeanIn.Task.Task Unit) := do
  let cell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let token ← (LeanIn.Task.Cancel.new : IO LeanIn.Task.Cancel)
  pure ⟨cell, token⟩

private def mkTcp (bridge : Bridge) (readSize : UInt64)
    (hooks : LeanIn.Runtime.Hooks) (clock : LeanIn.Runtime.Clock)
    (stop : LeanIn.Task.Task Unit) : Channel :=
  ofImpl { connected := .tcp bridge, readSize, hooks, clock, stop }

private def mkTls (stream : Tls.Stream) (preface : Std.Mutex ChannelPreface)
    (readSize : UInt64) (hooks : LeanIn.Runtime.Hooks) (clock : LeanIn.Runtime.Clock)
    (stop : LeanIn.Task.Task Unit) : Channel :=
  ofImpl { connected := .tls stream preface, readSize, hooks, clock, stop }

private def mkWs (client : WebSocket.Client)
    (readSize : UInt64) (hooks : LeanIn.Runtime.Hooks) (clock : LeanIn.Runtime.Clock)
    (stop : LeanIn.Task.Task Unit) : Channel :=
  ofImpl { connected := .ws client, readSize, hooks, clock, stop }

private def mkWss (client : WebSocket.Client)
    (readSize : UInt64) (hooks : LeanIn.Runtime.Hooks) (clock : LeanIn.Runtime.Clock)
    (stop : LeanIn.Task.Task Unit) : Channel :=
  ofImpl { connected := .wss client, readSize, hooks, clock, stop }

/-- Take the next chunk of a direct-TLS preface, at most `size` bytes. -/
private def takeChannelPreface (preface : Std.Mutex ChannelPreface) (size : UInt64) :
    IO (Option ByteArray) :=
  preface.atomically do
    let state ← get
    let remaining := state.bytes.size - state.delivered
    if remaining == 0 then
      return none
    else
      let count := if size == 0 then remaining else min size.toNat remaining
      set { state with delivered := state.delivered + count }
      return some (state.bytes.extract state.delivered (state.delivered + count))

/-- Read the next chunk of the byte stream.

The result shape is the cancelable carrier read: outer `none` is the channel's
stop, `some none` is the end of stream, and `some (some bytes)` is data. A
`ws`/`wss` read goes through the WebSocket socket-pattern view bounded by the
endpoint's `readSize` and raced against this channel's stop with no deadline, so
a stop winner consumes no byte and leaves the view's retained bytes for the next
read; the view returns stream octets in order with message boundaries invisible.
-/
def read? (channel : Channel) :
    LeanIn.Task.EAsync OperationError (Option (Option ByteArray)) := do
  let impl := toImpl channel
  match impl.connected with
  | .tcp bridge =>
    match ← captureEAs (carrierRecvOp bridge.pc bridge.push impl.readSize) with
    | .ok bytes => pure (some bytes)
    | .error error => throw (.transport error)
  | .tls stream preface =>
    match ← bridgeIO (takeChannelPreface preface impl.readSize) with
    | some bytes => pure (some (some bytes))
    | none =>
      match ← captureEAs ((Tls.Stream.transport stream).recv stream impl.readSize) with
      | .ok bytes => pure (some bytes)
      | .error error => throw (.transport error)
  | .ws client =>
    match ← captureEAs
        (WebSocket.readWith? client impl.stop none impl.readSize) with
    | .ok result => pure result
    | .error error => throw (.websocket error)
  | .wss client =>
    match ← captureEAs
        (WebSocket.readWith? client impl.stop none impl.readSize) with
    | .ok result => pure result
    | .error error => throw (.websocket error)

/-- Write one whole buffer. -/
def write (channel : Channel) (bytes : ByteArray) :
    LeanIn.Task.EAsync OperationError Unit := do
  let impl := toImpl channel
  match impl.connected with
  | .tcp bridge =>
    match ← captureEAs (bridgeTransport.sendAll bridge #[bytes]) with
    | .ok () => pure ()
    | .error error => throw (.transport error)
  | .tls stream _ =>
    match ← captureEAs ((Tls.Stream.transport stream).sendAll stream #[bytes]) with
    | .ok () => pure ()
    | .error error => throw (.transport error)
  | .ws client =>
    match ← captureEAs (WebSocket.write client bytes) with
    | .ok _ => pure ()
    | .error error => throw (.websocket error)
  | .wss client =>
    match ← captureEAs (WebSocket.write client bytes) with
    | .ok _ => pure ()
    | .error error => throw (.websocket error)

/-- Release the connection. The channel's stop is resolved first so a parked
`ws`/`wss` view read wakes with a stop winner and consumes no byte, then the
transport is released as before. -/
def close (channel : Channel) : LeanIn.Task.EAsync OperationError Unit := do
  let impl := toImpl channel
  let push ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.push
  bridgeIO (LeanIn.Task.Task.cancel impl.stop push ())
  match impl.connected with
  | .tcp bridge =>
    match ← captureEAs (bridgeTransport.close bridge) with
    | .ok () => pure ()
    | .error error => throw (.transport error)
  | .tls stream _ =>
    match ← captureEAs ((Tls.Stream.transport stream).close stream) with
    | .ok () => pure ()
    | .error error => throw (.transport error)
  | .ws client =>
    match ← captureEAs (WebSocket.close client) with
    | .ok () => pure ()
    | .error error => throw (.websocket error)
  | .wss client =>
    match ← captureEAs (WebSocket.close client) with
    | .ok () => pure ()
    | .error error => throw (.websocket error)

/-- Abort a connection whose establishment did not complete. Like `close`, the
channel stop releases a parked view read first, but the transport is released
without a WebSocket Close handshake: an establishment failure tears the carrier
down directly, leaving the peer to observe the socket end rather than a normal
close exchange. -/
private def abort (channel : Channel) : LeanIn.Task.EAsync OperationError Unit := do
  let impl := toImpl channel
  let push ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.push
  bridgeIO (LeanIn.Task.Task.cancel impl.stop push ())
  match impl.connected with
  | .tcp bridge =>
    match ← captureEAs (bridgeTransport.close bridge) with
    | .ok () => pure ()
    | .error error => throw (.transport error)
  | .tls stream _ =>
    match ← captureEAs ((Tls.Stream.transport stream).close stream) with
    | .ok () => pure ()
    | .error error => throw (.transport error)
  | .ws client =>
    match ← captureEAs (WebSocket.abort client) with
    | .ok () => pure ()
    | .error error => throw (.websocket error)
  | .wss client =>
    match ← captureEAs (WebSocket.abort client) with
    | .ok () => pure ()
    | .error error => throw (.websocket error)

/-- Read a direct-TLS preface over the bridge, bounded by an absolute
monotonic-millisecond deadline when one is supplied. -/
private def readTlsPreface (bridge : Bridge) (clock : LeanIn.Runtime.Clock)
    (deadlineMs : Option Nat) : LeanIn.Task.EAsync Tls.Error ByteArray := do
  match deadlineMs with
  | none => Tls.readPrefaceOn bridgeTransport bridge 65536
  | some deadline => do
    let now ← (bridgeIO IO.monoMsNow : LeanIn.Task.EAsync Tls.Error Nat)
    if deadline ≤ now then
      throw .timeout
    else
      let remaining := deadline - now
      let raced := LeanIn.Runtime.Time.withTimeout clock
        (Std.Time.Millisecond.Offset.ofNat remaining)
        (Tls.readPrefaceOn bridgeTransport bridge 65536)
      match ← (LeanIn.Task.EAsync.ofAsync raced :
          LeanIn.Task.EAsync Tls.Error (Option (Except Tls.Error ByteArray))) with
      | none => throw .timeout
      | some (.ok bytes) => pure bytes
      | some (.error error) => throw error

/-- The `PinnedConn` carrier setup for `tcp`/`tls` worker episodes: `tcp` builds
the `PinnedConn`-backed channel and `tls` reads the plaintext preface with
`Tls.readPrefaceOn` and establishes with `Tls.startOn` over the bridge. The
WebSocket routes are set up by `setupWebSocketChannel` on the non-PinnedConn
owner machine, never over a `PinnedConn`. -/
private def setupEpisodeChannel (setup : EpisodeSetup) (bridge : Bridge) :
    LeanIn.Task.EAsync Channel.Error Channel := do
  let stop ← bridgeIO (newStop : IO (LeanIn.Task.Task Unit))
  match setup.endpoint with
  | .tcp _ _ readSize =>
    pure (mkTcp bridge readSize setup.hooks setup.clock stop)
  | .tls host _port tlsConfig readSize =>
    match ← captureAs (readTlsPreface bridge setup.clock setup.prefaceDeadlineMs) with
    | .error error => throw (.tls error)
    | .ok preface =>
      match ← captureAs (Tls.startOn bridgeTransport bridge host tlsConfig) with
      | .error error => throw (.tls error)
      | .ok stream =>
        let prefaceCell ← bridgeIO
          (Std.Mutex.new ({ bytes := preface, delivered := 0 } : ChannelPreface))
        pure (mkTls stream prefaceCell readSize setup.hooks setup.clock stop)
  | .ws _ _ _ _ | .wss _ _ _ _ _ =>
    throw (.connect (.io
      "internal: the PinnedConn setup reached a WebSocket endpoint"))

/-- Map the WebSocket adapter's establishment stages onto the channel's
establishment categories. -/
private def connectErrorToChannel : WebSocket.ConnectError → Channel.Error
  | .connect error => .connect error
  | .tls error => .tls error
  | .websocket error => .websocket error

/-- The WebSocket carrier setup on the connection owner lane: one pinned
`WebSocketLeanin` dial (verified TLS before the Upgrade for `wss://`) over the
worker's hooks/clock/stop controls. For `wss://` the endpoint's `Tls.Config`
travels in `WebSocket.Config`; the WebSocket adapter validates it, maps the
client certificate/key pair and maps `Tls.Config.serverName` to
`TransportLeanin.Config.tlsServerName`, keeping the URL authority, resolver
input and Upgrade `Host` authority the endpoint host with no resolver mapping.
The channel's read stop is
separate from the wire stop the session's close handshake waits on: close
cancels the read stop to release a parked view read, while the session's own
close frame still waits on its captured controls. -/
private def setupWebSocketChannel (setup : EpisodeSetup) :
    LeanIn.Task.EAsync Channel.Error Channel := do
  let readStop ← bridgeIO (newStop : IO (LeanIn.Task.Task Unit))
  let wireStop ← bridgeIO (newStop : IO (LeanIn.Task.Task Unit))
  let connectTimeout := Std.Time.Millisecond.Offset.ofNat setup.timeoutMs
  match setup.endpoint with
  | .ws host port target readSize =>
    let wsConfig : WebSocket.Config :=
      { host := host, port := port, target := target, tls := none,
        connectTimeout := connectTimeout }
    match (← captureAs (WebSocket.connect wsConfig setup.hooks setup.clock wireStop) :
        Except WebSocket.ConnectError WebSocket.Client) with
    | .error error => throw (connectErrorToChannel error)
    | .ok client => pure (mkWs client readSize setup.hooks setup.clock readStop)
  | .wss host port tlsConfig target readSize =>
    let wsConfig : WebSocket.Config :=
      { host := host, port := port, target := target, tls := some tlsConfig,
        connectTimeout := connectTimeout }
    match (← captureAs (WebSocket.connect wsConfig setup.hooks setup.clock wireStop) :
        Except WebSocket.ConnectError WebSocket.Client) with
    | .error error => throw (connectErrorToChannel error)
    | .ok client => pure (mkWss client readSize setup.hooks setup.clock readStop)
  | .tcp _ _ _ | .tls _ _ _ _ =>
    throw (.connect (.io
      "internal: the WebSocket setup reached a TCP/TLS endpoint"))

/-- The endpoint's host and port for resolution and dialing. -/
private def endpointHostPort : Endpoint → String × UInt16
  | .tcp host port _ => (host, port)
  | .ws host port _ _ => (host, port)
  | .tls host port _ _ => (host, port)
  | .wss host port _ _ _ => (host, port)

/-- The endpoint's carrier read size. -/
private def endpointReadSize : Endpoint → UInt64
  | .tcp _ _ readSize => readSize
  | .ws _ _ _ readSize => readSize
  | .tls _ _ _ readSize => readSize
  | .wss _ _ _ _ readSize => readSize

end Channel

/-- The cluster address of an endpoint: its host and port. -/
private def endpointAddress (endpoint : Endpoint) : Nats.Cluster.Address :=
  let (host, port) := Channel.endpointHostPort endpoint
  { host, port }

/-- A copy of `template` with its host and port replaced by `address`; the
template's scheme, TLS configuration, WebSocket target and read size are kept. -/
private def endpointWithAddress (template : Endpoint) (address : Nats.Cluster.Address) :
    Endpoint :=
  match template with
  | .tcp _ _ readSize => .tcp address.host address.port readSize
  | .tls _ _ tlsConfig readSize => .tls address.host address.port tlsConfig readSize
  | .ws _ _ target readSize => .ws address.host address.port target readSize
  | .wss _ _ tlsConfig target readSize =>
    .wss address.host address.port tlsConfig target readSize

/-- Keep the first endpoint for each host:port address, preserving list order. -/
private def dedupeEndpoints (endpoints : List Endpoint) : List Endpoint :=
  let rec go (seen : List Nats.Cluster.Address) : List Endpoint → List Endpoint
    | [] => []
    | endpoint :: rest =>
      let address := endpointAddress endpoint
      if seen.contains address then go seen rest
      else endpoint :: go (address :: seen) rest
  go [] endpoints

/-- The effective configured seeds: `config.endpoint` first, then `config.seeds`
in list order, deduplicated by host:port with the first configured `Endpoint`
shape kept. -/
private def effectiveSeedEndpoints (config : Config) : List Endpoint :=
  dedupeEndpoints (config.endpoint :: config.seeds)

/-- Resolve a pool's known addresses to endpoints in selection order: the latest
advertised addresses first, configured seeds appended as fallback. An address
matching a configured seed keeps that seed's `Endpoint` shape; any other address
is derived from `template`, the route that advertised it. -/
private def resolvedKnownEndpoints (config : Config) (pool : Nats.Cluster.Pool)
    (template : Endpoint) : List Endpoint :=
  let seeds := effectiveSeedEndpoints config
  pool.known.map fun address =>
    match seeds.find? (fun seed => endpointAddress seed == address) with
    | some seed => seed
    | none => endpointWithAddress template address

/-- One public request call waiting for its own handle's settlement. -/
private structure RequestWaiter where
  /-- The handle the session allocated for this request. -/
  handle : Nat
  /-- Where this call's one `RequestResult` is written. -/
  cell : ResultCell Nats.RequestResult

/-- One public flush call waiting for its own numbered acknowledgement. -/
private structure FlushWaiter where
  /-- The flush number the session allocated for this call. -/
  id : Nat
  /-- `ok` for the matching `PONG`, or the typed end that stopped it. -/
  cell : ResultCell (Except ClientError Unit)

/-- One pull subscription's delivery state: whether the caller has announced
readiness, whether one delivery is currently in flight, and whether admission
is sealed. -/
private structure PullState where
  /-- The caller has called `take` at least once. -/
  announced : Bool := false
  /-- One accepted or unacknowledged delivery is outstanding. -/
  inFlight : Bool := false
  /-- Admission is sealed by withdrawal, episode end, or a fatal close. -/
  closed : Bool := false

/-- One pull subscription registered on a worker connection: its session sid,
its subject, the owning lane, the accepted-message mailbox and the shared
delivery state. -/
private structure PullEntry where
  /-- The session subscription id. -/
  sid : String
  /-- The subject the subscription was made on. -/
  subject : String
  /-- The worker lane that owns this subscription. -/
  lane : Lane
  /-- The mailbox carrying the single accepted delivery and the close signal. -/
  mailbox : Mailbox Nats.Msg
  /-- Shared announced/in-flight/closed state. -/
  state : Std.Mutex PullState

/-- The observable route state: the known server endpoints in selection order and
the endpoint of the currently attached carrier, when one is attached. -/
private structure RouteState where
  /-- The known server endpoints in selection order (latest advertised addresses
  first, configured seeds appended as fallback), deduplicated by host:port. -/
  servers : List Endpoint := []
  /-- The attached carrier's endpoint, or `none` while no carrier is attached. -/
  current : Option Endpoint := none

/-- Everything the live client keeps between transitions: the core session, the
subscriptions' mailboxes, the pull subscriptions, the public calls waiting on
the session's settlements, and the terminal state. -/
private structure Engine where
  /-- The core session, which owns every NATS state and effect decision. -/
  session : Nats.Client.Session.State
  /-- The subscriptions' mailboxes, by sid. A withdrawal removes its sid here
  and ends that mailbox; the client's end closes whichever remain. -/
  mailboxes : List MailboxEntry := []
  /-- The public request calls still waiting for their handle's settlement. -/
  requests : List RequestWaiter := []
  /-- The public flush calls still waiting for their numbered `PONG`. -/
  flushes : List FlushWaiter := []
  /-- The counter a fetch takes its `FETCH.<inboxId>.<counter>` reply inbox
  from. It is separate from the request tracker's own counter, so a fetch's
  inbox never collides with a request's. -/
  fetchCounter : Nat := 0
  /-- The counter a collect takes its `COLLECT.<inboxId>.<counter>` reply inbox
  from. It is separate from the request tracker's and fetch's counters, so a
  collect's inbox never collides with either. -/
  collectCounter : Nat := 0
  /-- The public drain call waiting for a clean session end, when one is live. -/
  drain : Option (ResultCell (Except ClientError Unit)) := none
  /-- Whether the client has ended; no transition runs once it has. -/
  closed : Bool := false
  /-- The typed cause the client ended with, or `none` for a clean end. The
  first terminal path records it; later cleanup never replaces it. -/
  terminal : Option ClientError := none
  /-- The configuration this client was built from. A replacement dials the
  selected endpoint and reads the retry, jitter and buffer policy from it. -/
  config : Config
  /-- The known server addresses: the latest advertised `connect_urls` and the
  configured seeds. -/
  pool : Nats.Cluster.Pool := {}
  /-- The known server endpoints in selection order, resolved from `pool`. -/
  servers : List Endpoint := []
  /-- The endpoint a replacement episode targets, initially the first effective
  seed and later the selected pool entry. -/
  selected : Endpoint := .tcp "127.0.0.1" 4222
  /-- The endpoint of the currently attached carrier, when one is attached. -/
  attached : Option Endpoint := none
  /-- The current carrier, when a connection is attached. It is absent while a
  replacement is awaited and after a failed attempt. -/
  channel : Option Channel := none
  /-- Whether a replacement connection is being attempted. -/
  reconnecting : Bool := false
  /-- The one-based attempt announced for the current outage; the count of
  attempts made so far. -/
  attempt : Nat := 0
  /-- Identifies the current connection. A read or a loss reported by a reader
  whose connection has been replaced is ignored. -/
  epoch : Nat := 1
  /-- The publications accepted while offline, as serialized wire bytes in
  submission order. -/
  pending : ByteArray := ByteArray.empty
  /-- The pull subscriptions registered on this connection. -/
  pulls : List PullEntry := []

/-- The engine state retained across connection episodes: the episode body and
the connection loop hand it over through this one guarded cell on the owning
worker lane. -/
private structure EngineCell where
  state : Std.Mutex Engine

private def EngineCell.new (engine : Engine) : IO EngineCell := do
  let state ← Std.Mutex.new engine
  pure { state }

private def EngineCell.read (cell : EngineCell) : IO Engine :=
  cell.state.atomically do pure (← get)

private def EngineCell.write (cell : EngineCell) (engine : Engine) : IO Unit :=
  cell.state.atomically do set engine

/-- Build the initial engine state for a connection: the pool holds the
effective seed addresses, the known servers are the deduplicated effective seed
endpoints, the selected endpoint is the first seed (`config.endpoint`), and no
carrier is attached. -/
private def initialEngine (config : Config) (session : Nats.Client.Session.State) :
    Engine :=
  let seeds := effectiveSeedEndpoints config
  { session := session
    config := config
    pool := Nats.Cluster.Pool.fromSeeds (seeds.map endpointAddress)
    servers := seeds
    selected := config.endpoint
    attached := none }

/-- Resolve one pool address to an endpoint: a configured seed keeps its
configured shape, an entry in the resolved known servers keeps the shape it was
resolved with, and any other address is derived from `template`, the route that
advertised it. -/
private def endpointForAddress (engine : Engine) (address : Nats.Cluster.Address)
    (template : Endpoint) : Endpoint :=
  match (effectiveSeedEndpoints engine.config).find?
      (fun seed => endpointAddress seed == address) with
  | some seed => seed
  | none =>
    match engine.servers.find?
        (fun server => endpointAddress server == address) with
    | some server => server
    | none => endpointWithAddress template address

/-- Select the cyclic next known server after `current` in the engine's pool:
prefer a different known server when one exists, and keep the current
selection when the pool knows no address. -/
private def selectNextEndpoint (engine : Engine) (current : Endpoint) : Engine :=
  match engine.pool.nextAfter (some (endpointAddress current)) with
  | some address => { engine with selected := endpointForAddress engine address current }
  | none => engine

/-- How one owner event left the active owner: keep going, the terminal state
was latched for phase-two cleanup, or recovery requested a redial. -/
private inductive EpisodeStep where
  | proceed
  | finished
  | redial

namespace Subscription

/-- One subscription's implementation: the subject it was made on, the sid the
session allocated, and the unbounded FIFO mailbox its deliveries land in. -/
private structure SubscriptionImpl where
  /-- The subject this subscription was made on. -/
  subject : String
  /-- The subscription id the session allocated. -/
  sid : String
  /-- The messages the reader has handed to this subscription. -/
  mailbox : Mailbox Nats.Msg
  /-- The worker lane that owns this subscription. -/
  lane : Lane

/-- A subscription's representation and the read-only operations over it.

The type is the spec's `ty`, so the public declaration below is an abstract
type: its implementation and the mailbox behind it are not exposed, and the
observations a caller can make are the accessors here. -/
private structure Spec where
  /-- The subscription value's own type. -/
  ty : Type
  /-- Wrap an implementation as the public value. -/
  ofImpl : SubscriptionImpl → ty
  /-- The subject this subscription was made on. -/
  subject : ty → String
  /-- The subscription id the session allocated. -/
  sid : ty → String
  /-- The mailbox its deliveries land in. -/
  mailbox : ty → Mailbox Nats.Msg
  /-- The worker lane that owns this subscription. -/
  lane : ty → Lane

private def specImpl : Spec where
  ty := SubscriptionImpl
  ofImpl := id
  subject := fun subscription => subscription.subject
  sid := fun subscription => subscription.sid
  mailbox := fun subscription => subscription.mailbox
  lane := fun subscription => subscription.lane

private opaque spec : Spec := specImpl

end Subscription

/-- One client subscription: the subject it was made on, the sid the session
allocated, and the unbounded FIFO mailbox its deliveries land in.

One caller consumes a subscription's mailbox; two concurrent callers would split
its messages. `next` reports the oldest message, or `none` once the subscription
has been withdrawn by `unsubscribe` or the client has ended, after the messages
already handed over have been taken in order.

Construction is sealed: only `Client.subscribe` makes a value of this type, and
its representation is the private spec above, so a caller can read the subject
and the sid and take the next delivery, and nothing else. -/
def Subscription : Type := (Subscription.spec).ty

namespace Subscription

/-- The subject this subscription was made on. -/
def subject (subscription : Subscription) : String :=
  (spec).subject subscription

/-- The subscription id the session allocated. -/
def sid (subscription : Subscription) : String :=
  (spec).sid subscription

/-- The mailbox the session's deliveries for this subscription land in. -/
private def mailbox (subscription : Subscription) : Mailbox Nats.Msg :=
  (spec).mailbox subscription

/-- The worker lane that owns this subscription. -/
private def lane (subscription : Subscription) : Lane :=
  (spec).lane subscription

end Subscription

/-- The next message for this subscription, or `none` once the subscription has
been withdrawn by `unsubscribe` or the client has ended. The messages already
handed over stay takeable, in order, before the end; a caller parked here when
the subscription is withdrawn wakes and observes the end. -/
def Subscription.next (subscription : Subscription) :
    LeanIn.Task.EAsync ClientError (Option Nats.Msg) := do
  requireLane subscription.lane
  LeanIn.Task.EAsync.ofAsync (Mailbox.take subscription.mailbox)

/-- What a nonblocking subscription read found.

`message` is the oldest queued delivery and preserves the mailbox's FIFO order;
`empty` is an open subscription with no delivery queued now; `ended` is a
subscription that has been withdrawn by `unsubscribe` or ended with its client,
with no further delivery queued. -/
inductive Subscription.TryNextResult where
  /-- The oldest queued delivery. -/
  | message (message : Nats.Msg)
  /-- The subscription has ended and holds no further delivery. -/
  | ended
  /-- The subscription is open but holds no delivery now. -/
  | empty

/-- The next delivery this subscription has already been handed, if any,
without waiting.

The read never parks: `message` takes the oldest queued delivery, `empty`
reports an open subscription whose queue is empty now, and `ended` reports a
withdrawn or client-ended subscription. `ended` is stable: once the mailbox's
queued prefix is drained, every later read reports `ended` again rather than
`empty`, so a polling caller does not retry a dead subscription. As with
`Subscription.next`, one caller consumes a subscription. -/
def Subscription.tryNext (subscription : Subscription) :
    LeanIn.Task.EAsync ClientError Subscription.TryNextResult := do
  requireLane subscription.lane
  ⟨fun k ctx => do
    match ← Mailbox.tryTake subscription.mailbox with
    | .value message => k (.ok (.message message)) ctx
    | .empty => k (.ok .empty) ctx
    | .ended =>
      -- Mirror `Mailbox.take`: the close signal the read consumed is released
      -- on this step's own route, so the ended state stays observable and every
      -- later read reports it again.
      LeanIn.Task.Sync.Semaphore.release subscription.mailbox.available ctx.resume
      k (.ok .ended) ctx⟩

private structure PullRegistrationImpl where
  entry : PullEntry

private structure PullRegistrationSpec where
  ty : Type
  ofImpl : PullRegistrationImpl → ty
  toImpl : ty → PullRegistrationImpl
  subject : ty → String
  sid : ty → String
  entry : ty → PullEntry

private def pullRegistrationSpecImpl : PullRegistrationSpec where
  ty := PullRegistrationImpl
  ofImpl := id
  toImpl := id
  subject := fun registration => registration.entry.subject
  sid := fun registration => registration.entry.sid
  entry := fun registration => registration.entry

private opaque pullRegistrationSpec : PullRegistrationSpec :=
  pullRegistrationSpecImpl

/-- A pull subscription registered on one worker connection. Its
representation is private; a caller reads its subject and sid and drives it
through the connection's take, acknowledge and unsubscribe operations. -/
def PullRegistration : Type := (pullRegistrationSpec).ty

namespace PullRegistration

/-- The subject this pull subscription was made on. -/
def subject (registration : PullRegistration) : String :=
  (pullRegistrationSpec).subject registration

/-- The subscription id the session allocated. -/
def sid (registration : PullRegistration) : String :=
  (pullRegistrationSpec).sid registration

end PullRegistration

private def pullEntryOf (registration : PullRegistration) : PullEntry :=
  (pullRegistrationSpec).entry registration

/-- One command a public operation hands to the owning carrier.

`run` is the transition, and the engine it hands back is the state the owner
keeps; it runs inside the owner's own step, so a result it delivers through a
`Task.Join` is delivered on the owner's route. -/
private structure OwnerCommand where
  /-- Run the transition against the owned engine and return the engine to keep. -/
  run : Engine → LeanIn.Task.Async Engine

/-- A lost connection and what its cause is.

`carrier` is a read, write or close failure of the byte carrier or the
WebSocket layer; `session` is a `reconnect` the session asked for after a
malformed frame remainder. The distinction matters: a WebSocket protocol,
text or bounds refusal is terminal, while a session loss is the session's own
retry request. -/
private inductive Loss where
  /-- The carrier operation failed. -/
  | carrier (error : ClientError)
  /-- The session asked for a replacement after a frame it could not parse. -/
  | session (reason : String)

/-- The typed cause a loss reports to the caller. -/
private def lossCause : Loss → ClientError
  | .carrier error => error
  | .session reason => .protocol reason

/-- What the owning carrier processes, in the order it arrived: a public
operation's transition, what the reader returned, or a recovery step. -/
private inductive OwnerEvent where
  /-- A public operation's transition. -/
  | command (command : OwnerCommand)
  /-- Bytes a read returned, tagged with the connection that produced them. -/
  | bytes (epoch : Nat) (bytes : ByteArray)
  /-- A connection was lost, tagged with the connection that lost it. -/
  | lost (epoch : Nat) (loss : Loss)
  /-- A recovery retry wait elapsed for this attempt. -/
  | retryDue (attempt : Nat)
  /-- A replacement's greeting deadline expired. -/
  | greetingDeadline (epoch : Nat)

/-- The drain waiter and phase-one close-seam result carried from the terminal
phase to the cleanup phase that records the release outcome. -/
private structure TerminalFinish where
  drain : Option (ResultCell (Except ClientError Unit)) := none
  seamError : Option ClientError := none

/-- Cross-episode control flags of one client. -/
private structure ClientControl where
  /-- Set when the active episode must end so the connection loop redials. -/
  redialRequested : Bool := false

namespace Client

/-- Everything one connected client holds: the queue its owning carrier takes
work from, the session's event mailbox, the clocks, the request-inbox token, the
recovery configuration and lifecycle slot, and the two latched terminal
results. The current carrier lives in the owned `Engine`, because a replacement
connection changes it. -/
private structure ClientImpl where
  /-- The queue the owning carrier takes its work from: public commands and read
  results, in arrival order. The owner is the only writer of the session state;
  a command's result returns through the `Task.Join` it carries. -/
  owner : OwnerChannel OwnerEvent
  /-- The session's recoverable events, in report order. -/
  events : Mailbox Nats.Event
  /-- The clock the configured deadlines run on. -/
  clock : LeanIn.Runtime.Clock
  /-- The clock a fetch's local deadline is measured on and its idle polls
  sleep on. `start` installs the same live clock as `clock`, so a production
  fetch reads the ordinary monotone source; only the test seam in
  `Client.Testing` replaces it, which is why no request, flush or drain
  deadline observes a test clock. -/
  fetchClock : LeanIn.Runtime.Clock
  /-- The clock recovery retry waits, jitter samples and replacement greeting
  deadlines read. `start` derives it from the live clock; only
  `Client.Testing.startWithRecoveryClock` replaces it. -/
  recoveryClock : Testing.RecoveryClock
  /-- The configuration this client was built from, retained so a replacement
  dials the same endpoint under the same policy. -/
  config : Config
  /-- The single latest unread lifecycle event, with its coalescing count. The
  owner is its only writer; a caller reads it without the owner, so a terminal
  event stays observable after the owner has stopped. -/
  eventSlot : Std.Mutex (Option ReconnectEvent)
  /-- The latest attached carrier's negotiated TLS facts, when there is one.
  The owner is its only writer at attach, loss and terminal; a caller reads it
  without the owner, so the facts of the attached `tls`/`wss` carrier stay
  observable lane-free and are cleared while no TLS carrier is attached. -/
  factsSlot : Std.Mutex (Option Tls.Facts)
  /-- The observable route state: the known server endpoints in selection order
  and the endpoint of the currently attached carrier. The owner is its only
  writer at attach, observation, loss and terminal; a caller reads it without
  the owner, so the pool and current endpoint stay observable lane-free. -/
  routeSlot : Std.Mutex RouteState
  /-- The token the core builds request inboxes from. -/
  inboxId : String
  /-- The client's latched detailed terminal result: the first typed terminal
  cause, or `none` when it ended cleanly. The terminal finalizer latches it once;
  every concurrent or later `waitClosedDetailed` call reads the same value. -/
  terminal : ReplayCell (Option ClientError)
  /-- The one channel release's typed outcome: `none` once it succeeded, and
  `some error` when the carrier's close failed. The terminal finalizer writes it
  once, after the detailed terminal result is latched, so a caller can report
  the release failure without it replacing the recorded cause. -/
  cleanupOutcome : ReplayCell (Option ClientError)
  /-- Callbacks registered to run once the terminal result is latched. The
  terminal finalizer drains them; a registration after the latch runs at once.
  Observation only: it changes no delivery behaviour. -/
  terminalHooks : Std.Mutex (List (IO Unit))
  /-- The worker lane that owns this connection. -/
  lane : Lane
  /-- The worker-table entry id, released on terminal end. -/
  tableId : Nat
  /-- One permit serializing handler publication/completion batches on this
  connection, so queued publications and answers are written in one ordered
  batch at a time. -/
  batchSlot : LeanIn.Task.Sync.Semaphore
  /-- Rising-edge slow-consumer report counts per subscription sid, for the
  read-only subscription observation. -/
  slowConsumerReports : Std.Mutex (List (String × Nat))
  /-- Latched once the terminal finalizer has released the connection's lane. -/
  finished : ReplayCell Unit
  /-- The drain waiter and seam outcome handed from terminal phase one to cleanup. -/
  finishState : Std.Mutex TerminalFinish
  /-- Cross-episode redial control. -/
  control : Std.Mutex ClientControl

/-- A client's representation and the operations over it.

The type is the spec's `ty`, so the public declaration below is an abstract
type: no eliminator hands out the owner channel, the mailboxes or the latched
terminal cells, and every operation a caller can perform is one of the named
declarations below. -/
private structure Spec where
  /-- The client value's own type. -/
  ty : Type
  /-- Wrap an implementation as the public value. -/
  ofImpl : ClientImpl → ty
  /-- The queue the owning carrier takes its work from. -/
  owner : ty → OwnerChannel OwnerEvent
  /-- The session's recoverable event mailbox. -/
  events : ty → Mailbox Nats.Event
  /-- The clock the configured deadlines run on. -/
  clock : ty → LeanIn.Runtime.Clock
  /-- The clock a fetch's local deadline is measured on. -/
  fetchClock : ty → LeanIn.Runtime.Clock
  /-- The clock recovery waits run on. -/
  recoveryClock : ty → Testing.RecoveryClock
  /-- The configuration the client was built from. -/
  config : ty → Config
  /-- The single latest unread lifecycle event slot. -/
  eventSlot : ty → Std.Mutex (Option ReconnectEvent)
  /-- The lane-free slot of the attached carrier's negotiated TLS facts. -/
  factsSlot : ty → Std.Mutex (Option Tls.Facts)
  /-- The lane-free slot of the known servers and attached endpoint. -/
  routeSlot : ty → Std.Mutex RouteState
  /-- The token the core builds request inboxes from. -/
  inboxId : ty → String
  /-- The latched detailed terminal result. -/
  terminal : ty → ReplayCell (Option ClientError)
  /-- The one channel release's typed outcome. -/
  cleanupOutcome : ty → ReplayCell (Option ClientError)
  /-- The terminal-observation callback list. -/
  terminalHooks : ty → Std.Mutex (List (IO Unit))
  /-- The worker lane that owns this connection. -/
  lane : ty → Lane
  /-- The worker-table entry id, released on terminal end. -/
  tableId : ty → Nat
  /-- The handler batch serialization permit. -/
  batchSlot : ty → LeanIn.Task.Sync.Semaphore
  /-- The slow-consumer report counts by sid. -/
  slowConsumerReports : ty → Std.Mutex (List (String × Nat))
  /-- The lane-release latch. -/
  finished : ty → ReplayCell Unit
  /-- The terminal phase-one state carried to cleanup. -/
  finishState : ty → Std.Mutex TerminalFinish
  /-- The cross-episode redial control. -/
  control : ty → Std.Mutex ClientControl
  /-- The same client with a different fetch clock. -/
  withFetchClock : ty → LeanIn.Runtime.Clock → ty

private def specImpl : Spec where
  ty := ClientImpl
  ofImpl := id
  owner := fun client => client.owner
  events := fun client => client.events
  clock := fun client => client.clock
  fetchClock := fun client => client.fetchClock
  recoveryClock := fun client => client.recoveryClock
  config := fun client => client.config
  eventSlot := fun client => client.eventSlot
  factsSlot := fun client => client.factsSlot
  routeSlot := fun client => client.routeSlot
  inboxId := fun client => client.inboxId
  terminal := fun client => client.terminal
  cleanupOutcome := fun client => client.cleanupOutcome
  terminalHooks := fun client => client.terminalHooks
  lane := fun client => client.lane
  tableId := fun client => client.tableId
  batchSlot := fun client => client.batchSlot
  slowConsumerReports := fun client => client.slowConsumerReports
  finished := fun client => client.finished
  finishState := fun client => client.finishState
  control := fun client => client.control
  withFetchClock := fun client clock => { client with fetchClock := clock }

private opaque spec : Spec := specImpl

end Client

/-- A connected client: the one carrier that owns the session and its
mailboxes, the event mailbox its reports land in, the retained configuration and
recovery clock, and the latched terminal result.

Construction is sealed: only `Client.startOn` makes a value of this type, and its
representation and operations are the private spec above, so a caller holds a
client only after `start` succeeded and can do nothing with it but call the
named operations. -/
def Client : Type := (Client.spec).ty

namespace Client

/-- The queue the owning carrier takes its work from. -/
private def owner (client : Client) : OwnerChannel OwnerEvent :=
  (spec).owner client

/-- The session's recoverable event mailbox. -/
private def events (client : Client) : Mailbox Nats.Event := (spec).events client

/-- The clock the configured deadlines run on. -/
private def clock (client : Client) : LeanIn.Runtime.Clock := (spec).clock client

/-- The clock a fetch's local deadline is measured on. -/
private def fetchClock (client : Client) : LeanIn.Runtime.Clock :=
  (spec).fetchClock client

/-- The clock recovery waits run on. -/
private def recoveryClock (client : Client) : Testing.RecoveryClock :=
  (spec).recoveryClock client

  /-- The configuration the client was built from, read-only: the endpoint,
  credential, signer, inbox id and recovery policy a caller-side handle retains. -/
def config (client : Client) : Config := (spec).config client

/-- The single latest unread lifecycle event slot. -/
private def eventSlot (client : Client) : Std.Mutex (Option ReconnectEvent) :=
  (spec).eventSlot client

/-- The lane-free slot of the attached carrier's negotiated TLS facts. -/
private def factsSlot (client : Client) : Std.Mutex (Option Tls.Facts) :=
  (spec).factsSlot client

/-- The lane-free slot of the known server endpoints and attached endpoint. -/
private def routeSlot (client : Client) : Std.Mutex RouteState :=
  (spec).routeSlot client

/-- Record the attached carrier's negotiated facts, or clear them when no TLS
carrier is attached. -/
private def setTlsFacts (client : Client) (facts? : Option Tls.Facts) : IO Unit :=
  client.factsSlot.atomically do set facts?

/-- Publish the engine's route state into its observable slot: the known server
endpoints in selection order and the attached carrier's endpoint, when any. -/
private def syncRouteState (client : Client) (engine : Engine) : IO Unit :=
  client.routeSlot.atomically do
    set ({ servers := engine.servers, current := engine.attached } : RouteState)

/-- The token the core builds request inboxes from. -/
private def inboxId (client : Client) : String := (spec).inboxId client

/-- The latched detailed terminal result. -/
private def terminal (client : Client) : ReplayCell (Option ClientError) :=
  (spec).terminal client

/-- The one channel release's typed outcome. -/
private def cleanupOutcome (client : Client) : ReplayCell (Option ClientError) :=
  (spec).cleanupOutcome client

/-- The terminal-observation callback list. -/
private def terminalHooks (client : Client) : Std.Mutex (List (IO Unit)) :=
  (spec).terminalHooks client

private def finishState (client : Client) : Std.Mutex TerminalFinish :=
  (spec).finishState client
private def control (client : Client) : Std.Mutex ClientControl :=
  (spec).control client
private def clientLane (client : Client) : Lane := (spec).lane client
private def clientTableId (client : Client) : Nat := (spec).tableId client
private def batchSlot (client : Client) : LeanIn.Task.Sync.Semaphore :=
  (spec).batchSlot client

private def slowConsumerReports (client : Client) : Std.Mutex (List (String × Nat)) :=
  (spec).slowConsumerReports client

private def finished (client : Client) : ReplayCell Unit :=
  (spec).finished client

end Client

/-- Observe an advertisement: parse the valid `host:port` entries (invalid ones
are skipped), replace the pool's advertised addresses, resolve the known servers
against the configured seeds with `template` as the advertising route, and
publish the result in the route slot. The engine's attached endpoint is left as
it was. -/
private def observeConnectUrls (client : Client) (engine : Engine)
    (urls : List String) (template : Endpoint) : IO Engine := do
  let advertised := urls.filterMap Nats.Cluster.parseAddress?
  let pool := engine.pool.observeAdvertised advertised
  let servers := resolvedKnownEndpoints engine.config pool template
  let engine := { engine with pool := pool, servers := servers }
  Client.syncRouteState client engine
  pure engine

/-- One worker's entry in the program-owned lane table: the key read from
`Ctx.currentOwnerLane?`, the claim id that identifies this connection, and the
live connection handle the table selects at use. The entry is inserted when the
connection starts, holds its handle once the client is constructed, and is
removed by `releaseLane` when the connection ends. -/
private structure LaneEntry where
  lane : Lane
  id : Nat
  connection : Option Client := none

private initialize laneTable : Std.Mutex (List LaneEntry) ← Std.Mutex.new []
private initialize laneNextId : Std.Mutex Nat ← Std.Mutex.new 1

private def claimLane (lane : Lane) : IO (Option Nat) := do
  let id ← laneNextId.atomically do
    let next ← get
    set (next + 1)
    pure next
  laneTable.atomically do
    let entries ← get
    if entries.any (fun entry => laneSame entry.lane lane) then pure none
    else do
      set (entries ++ [({ lane := lane, id := id } : LaneEntry)])
      pure (some id)

private def releaseLane (id : Nat) : IO Unit := do
  laneTable.atomically do
    let entries ← get
    set (entries.filter (fun entry => entry.id != id))

/-- Store the constructed connection handle on the lane-table entry whose claim
id is `tableId`, so the table selects this worker's connection for its lane. -/
private def registerLaneConnection (tableId : Nat) (connection : Client) : IO Unit := do
  laneTable.atomically do
    let entries ← get
    set (entries.map (fun entry =>
      if entry.id == tableId then { entry with connection := some connection }
      else entry))

/-- Select the live connection handle stored for the current worker lane in the
program-owned lane table, or `none` when no live connection is registered for it. -/
private def selectLaneConnection (lane : Lane) : IO (Option Client) := do
  laneTable.atomically do
    let entries ← get
    pure (match entries.find? (fun entry => laneSame entry.lane lane) with
      | some entry => entry.connection
      | none => none)

/-- Resolve the calling step's worker lane through the program-owned lane table:
an unbound step is refused with `workerUnbound`; when a live connection is
selected for the current lane, the supplied handle must be that selected
connection, and a different or stale handle is refused with `wrongWorker`. When
no live connection is registered for the current lane, a handle owned by the
current lane proceeds to its existing terminal/closed handling and a handle from
another worker is refused. -/
private def ensureLane (client : Client) : LeanIn.Task.EAsync ClientError Unit := do
  let raw? ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.currentOwnerLane?
  let current? := laneOf? raw?
  match current? with
  | none => throw workerUnboundError
  | some current =>
    let selected? ← bridgeIO (selectLaneConnection current)
    match selected? with
    | some selected =>
      if Client.clientTableId selected == Client.clientTableId client then pure ()
      else throw wrongWorkerError
    | none =>
      if laneSame current (Client.clientLane client) then pure ()
      else throw wrongWorkerError

/-- Publish one lifecycle observation into the single latest-event slot,
folding the observation it replaces into the coalescing count. The owner is the
only writer, and publishing never waits for a reader. -/
private def pushEvent (client : Client) (status : ReconnectStatus) :
    LeanIn.Task.Async Unit :=
  LeanIn.Task.Async.ofIO do
    client.eventSlot.atomically do
      let current ← get
      match current with
      | none => set (some ({ status } : ReconnectEvent))
      | some previous => do
        let count := previous.coalescedEvents
        let (count, overflow) :=
          if count == 0xFFFFFFFFFFFFFFFF then
            (count, true)
          else
            (count + 1, previous.coalescedOverflow)
        set (some ({ status, coalescedEvents := count, coalescedOverflow := overflow } :
          ReconnectEvent))

/-! ## Small seams over the two error channels -/

/-- Run a plain `IO` action on this module's error channel. -/
private def liftIO {ε : Type} {α : Type} (act : IO α) : LeanIn.Task.EAsync ε α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO act)

/-- Race a computation against the installed clock, reporting `none` when the
deadline won. -/
private def within {α : Type} (clock : LeanIn.Runtime.Clock) (milliseconds : Nat)
    (computation : LeanIn.Task.EAsync ClientError α) :
    LeanIn.Task.EAsync ClientError (Option α) := do
  let raced := LeanIn.Task.EAsync.ofAsync
    (LeanIn.Runtime.Time.withTimeout clock (Std.Time.Millisecond.Offset.ofNat milliseconds)
      computation)
  match ← raced with
  | none => pure none
  | some (.ok value) => pure (some value)
  | some (.error error) => throw error

/-- A WebSocket establishment wait under a timeout that cancels only the wait,
not the computation's own task token. The computation runs as a spawned task,
so a deadline fires on the awaiting wrapper and leaves the greeting/PONG read's
task able to observe the channel stop and release its receive admission; the
establishment-failure path can then abort the carrier promptly rather than
awaiting a read whose continuation the timeout cancelled. -/
private def withinIsolated {α : Type} (clock : LeanIn.Runtime.Clock) (milliseconds : Nat)
    (computation : LeanIn.Task.EAsync ClientError α) :
    LeanIn.Task.EAsync ClientError (Option α) := do
  let handle ← (LeanIn.Task.EAsync.ofAsync
    (LeanIn.Task.Async.spawn computation) :
    LeanIn.Task.EAsync ClientError (LeanIn.Task.Task (Except ClientError α)))
  within clock milliseconds (LeanIn.Task.Async.await handle)

/-- The monotonic-millisecond budget left until an absolute deadline. -/
private def remainingMs (deadline : Nat) : LeanIn.Task.EAsync ClientError Nat := do
  let now ← (liftIO IO.monoMsNow : LeanIn.Task.EAsync ClientError Nat)
  return if now ≥ deadline then 0 else deadline - now

/-- Wait for a join cell to hold its value. Registration on a cell that already
holds one runs this step's continuation at once; otherwise the value's
resolution carries it. -/
private def awaitJoin {α : Type} (cell : LeanIn.Task.Join α) : LeanIn.Task.Async α :=
  ⟨fun k ctx => LeanIn.Task.Join.onReady cell ctx k⟩

/-- Hand one event to the owning carrier, reporting whether it was accepted.

The queue holds a burst of commands without parking its senders; a sender that
does park is woken by the owner's next receive. A closed queue means the client
has ended and its owner has stopped: a command sent then is answered from the
latched terminal result, and a read result or timer transition sent then has
nothing left to do, so each caller decides what `.closed` means for it. A
blocking send never reports `.full`; reaching that arm means the primitive
changed under this client, so it is reported loudly. -/
private def sendOwnerEvent (client : Client) (event : OwnerEvent) :
    LeanIn.Task.Async LeanIn.Task.Sync.SendResult := do
  match ← OwnerChannel.send client.owner event with
  | .sent => pure .sent
  | .closed => pure .closed
  | .full =>
    LeanIn.Task.Async.ofIO
      (throw (IO.userError
        "Client.sendOwnerEvent: a blocking send reported a full queue"))

/-- Hand one transition to the owning carrier whose result nothing reads back:
a deadline timer's expiry is a transition on the session, not a caller's answer.
The transition still runs in the owner's step, so it is serialized with every
command and read; a transition handed over after the client ended has nothing
left to change, since the terminal finalizer already settled its waiter. -/
private def submitTransition (client : Client)
    (run : Engine → LeanIn.Task.Async Engine) :
    LeanIn.Task.EAsync ClientError Unit := do
  let _ ← LeanIn.Task.EAsync.ofAsync (sendOwnerEvent client (.command ⟨run⟩))
  pure ()

/-- The typed refusal a command sent after the owner stopped receives: the same
`Phase.closed` refusal every other post-end command reads, built from the
latched terminal result. The owner latches that result before it closes its
queue, so a command the queue refused always finds one; a missing latch means the
owner stopped without recording an end, which is a defect and is reported.
-/
private def refusalFromClient {α : Type} (client : Client) :
    LeanIn.Task.EAsync ClientError α := do
  match ← liftIO (ReplayCell.peek client.terminal) with
  | some cause => throw (.command (.phase (.closed (cause.map endCauseText))))
  | none =>
    throw (.protocol
      "the client's owning carrier stopped before it recorded an end")

/-- Answer `close` for a client whose owner has stopped: the recorded release
failure when the release failed, otherwise the post-end phase refusal. This is
the same answer the close command gives when it runs on the owner after the end,
built from the client's own latches. -/
private def closeFromClient {α : Type} (client : Client) :
    LeanIn.Task.EAsync ClientError α := do
  match ← liftIO (ReplayCell.peek client.cleanupOutcome) with
  | some (some error) => throw error
  | some none => refusalFromClient client
  | none =>
    throw (.protocol
      "the client's owning carrier stopped before it recorded its release")

/-- Run one public command on the owning carrier and wait for its result.

The caller allocates the `Task.Join` its result arrives on, queues the transition,
and parks; the owner runs the transition and resolves the cell with the result on
its own route. The `run` function returns the engine to keep in every case — an
end the command caused has already been recorded in it — so the owner's view of
the session is never left behind. A command the queue refused because the client
had already ended is answered by `closedWith`, which reads the client's latched
result instead of a transition. -/
private def submitCommand {α : Type} (client : Client)
    (run : Engine → LeanIn.Task.Async (Engine × Except ClientError α))
    (closedWith : LeanIn.Task.EAsync ClientError α := refusalFromClient client)
    (callerResultRoute : Bool := false) :
    LeanIn.Task.EAsync ClientError α := do
  ensureLane client
  let replyRoute? : Option (LeanIn.Task.Item → BaseIO Unit) ←
    if callerResultRoute then do
      let push ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.push
      pure (some push)
    else pure none
  let cell ← (liftIO (LeanIn.Task.Join.new (α := Except ClientError α)) :
    LeanIn.Task.EAsync ClientError (LeanIn.Task.Join (Except ClientError α)))
  let command : OwnerCommand :=
    ⟨fun engine => do
      let (keeper, result) ← run engine
      match replyRoute? with
      | some replyPush =>
        LeanIn.Task.Async.ofIO (LeanIn.Task.Join.resolve cell replyPush result)
      | none =>
        let push ← LeanIn.Task.Async.push
        LeanIn.Task.Async.ofIO (LeanIn.Task.Join.resolve cell push result)
      pure keeper⟩
  match ← LeanIn.Task.EAsync.ofAsync (sendOwnerEvent client (.command command)) with
  | .sent => awaitJoin cell
  | .closed => closedWith
  | .full =>
    -- A blocking send never reports `.full`; reaching it means the primitive
    -- changed under this client.
    throw (.protocol "the client's command queue was reported full")

/-- End each subscription mailbox in turn. -/
private def closeEntries : List MailboxEntry → LeanIn.Task.Async Unit
  | [] => pure ()
  | entry :: rest => do
    Mailbox.close entry.mailbox
    closeEntries rest

/-- End every mailbox the client holds: the subscriptions' and the event one. A
reader already parked wakes, drains the values already handed over, and then
sees the end. -/
private def closeMailboxes (client : Client) (mailboxes : List MailboxEntry) :
    LeanIn.Task.Async Unit := do
  closeEntries mailboxes
  Mailbox.close client.events

/-! ## Reading the session's input -/

/-- Read one chunk, reporting the channel's typed operation cause. A channel
stop and end of stream both read as `none` here; the worker reader uses
`readChannelChunk` to tell a stop from the peer's end. -/
private def readChannel (channel : Channel) :
    LeanIn.Task.EAsync ClientError (Option ByteArray) := do
  match ← captureAs (Channel.read? channel) with
  | .ok none => pure none
  | .ok (some none) => pure none
  | .ok (some (some bytes)) => pure (some bytes)
  | .error error => throw (.transport error)

/-- The failure a terminal session cause reports. The cause is classified where
the session produced it, never by parsing the text; `none` is a clean end, so a
command still waiting on the session reports that the end arrived before its own
outcome. -/
private def terminalFailure : Option String → ClientError
  | some reason => .protocol reason
  | none => .protocol "the session closed before the operation completed"

/-- The client layer's own typed phase refusal, carrying the first terminal
cause's text (or `none` for a clean end) through the session's existing
`Phase.closed` shape. Every public command a client that has ended receives is
answered with it, so a refused command writes nothing. -/
private def terminalRefusal (engine : Engine) : ClientError :=
  .command (.phase (.closed (engine.terminal.map endCauseText)))

/-- Settle every request still waiting for its handle with this close cause. A
request the session already settled through its own effect keeps that result:
the cell keeps the first outcome. -/
private async def failRequestWaiters (c : Unit)
    (route : DispatchRoute) (cause : Option String)
    (waiters : List RequestWaiter) : Unit := do
  let push : DispatchRoute := route
  let pending : List RequestWaiter := waiters
  let running : Bool := true
  while running do
    match pending with
    | [] =>
      let running := false
    | rawWaiter :: rest =>
      let pending := rest
      let waiter : RequestWaiter := rawWaiter
      let offered : Unit :=
        await (LeanIn.Async.Machine.awaitOp push
          (ResultCell.offer waiter.cell (.error (.closed cause))))
  return ()

/-- Fail every flush waiter whose acknowledgement can no longer arrive. -/
private async def failFlushWaiters (c : Unit)
    (route : DispatchRoute) (error : ClientError)
    (waiters : List FlushWaiter) : Unit := do
  let push : DispatchRoute := route
  let pending : List FlushWaiter := waiters
  let running : Bool := true
  while running do
    match pending with
    | [] =>
      let running := false
    | rawWaiter :: rest =>
      let pending := rest
      let waiter : FlushWaiter := rawWaiter
      let offered : Unit :=
        await (LeanIn.Async.Machine.awaitOp push
          (ResultCell.offer waiter.cell (.error error)))
  return ()

/-- Resolve the drain waiter once the channel release's outcome is known: the
release's typed failure takes precedence, because it is the later failure the
initiating drain must report; otherwise an end that carried a cause reports that
first cause, and a clean end reports success. The drain never resolves before
the release completes, so a clean drain cannot claim success while the carrier
still has to be closed. -/
private def finishDrainWaiter (drain : Option (ResultCell (Except ClientError Unit)))
    (cause : Option ClientError) (cleanup : Option ClientError) :
    LeanIn.Task.Async Unit :=
  match drain with
  | none => pure ()
  | some cell =>
    match cleanup with
    | some error => ResultCell.offer cell (.error error)
    | none =>
      match cause with
      | some error => ResultCell.offer cell (.error error)
      | none => ResultCell.offer cell (.ok ())

/-- Answer every flush whose numbered `PONG` has left the session's pending set
and keep the ones still waiting. A flush ID leaves that set only by its own
acknowledgement while the session is live, so `ok` here means that exact
`PONG`. -/
private async def resolveFlushWaiters (c : Unit)
    (route : DispatchRoute) (pending : List Nat)
    (waiters : List FlushWaiter) : Unit := do
  let push : DispatchRoute := route
  let remaining : List FlushWaiter := waiters
  let running : Bool := true
  while running do
    match remaining with
    | [] =>
      let running := false
    | rawWaiter :: rest =>
      let remaining := rest
      let waiter : FlushWaiter := rawWaiter
      if !pending.contains waiter.id then
        let offered : Unit :=
          await (LeanIn.Async.Machine.awaitOp push
            (ResultCell.offer waiter.cell (.ok ())))
  return ()

/-- Keep the request waiters whose cell has no outcome yet. -/
private partial def unresolvedRequests : List RequestWaiter → IO (List RequestWaiter)
  | [] => pure []
  | waiter :: rest => do
    let rest ← unresolvedRequests rest
    if ← ResultCell.resolved waiter.cell then pure rest else pure (waiter :: rest)

/-- Drop the waiters a transition has answered, so the engine keeps only calls
still in flight: a settled request's cell already holds its outcome, and an
answered flush's id has left the session's pending set. A flush call whose own
deadline expired is answered and removed by `applyFlushTimeout`, so it is not
kept here; the core's number stays pending until its `PONG` or the end, and
that pending number is protocol state rather than a caller to settle. -/
private def pruneWaiters (engine : Engine) (pending : List Nat) : IO Engine := do
  let requests ← unresolvedRequests engine.requests
  pure { engine with
           requests := requests,
           flushes := engine.flushes.filter (fun waiter => pending.contains waiter.id) }

/-! ## The close-result seam (test-only)

`NATS_LEANIN_CLIENT_CLOSE_TEST_MODE` is unset in every ordinary run, so none of
this acts and the channel's real close is the only behavior. It exists only so a
contract can observe that a typed release failure reaches the caller while the
first terminal cause stays the one `waitClosedDetailed` reports.

- `inject-after-release` performs the real `Channel.close` and, when it
  succeeded, reports the fixed typed `OperationError.transport` failure; a real
  close failure is preserved instead of replaced.
- `hold-before-release-then-inject` first publishes the terminal result, then
  signals `entered` through the auxiliary `NATS_LEANIN_CLIENT_CLOSE_TEST_GATE`
  variable and waits for the driver's `released` before performing the same real
  close and injection. That variable has an effect only under this mode.
- anything else, including the mode being unset, closes the channel unchanged.

The seam never leaves the socket open: every arm performs the real release, and
the injected failure is a reported result, not a simulated transport state. -/
namespace CloseSeam

/-- The seam's current mode, read afresh for each terminal release so a driver
can arm and clear it while the client is live. -/
private def mode : LeanIn.Task.EAsync ClientError (Option String) :=
  (liftIO (IO.getEnv "NATS_LEANIN_CLIENT_CLOSE_TEST_MODE") :
    LeanIn.Task.EAsync ClientError (Option String))

/-- The typed failure the seam reports in place of a successful release. -/
private def injected : OperationError :=
  .transport (.io "test-injected Channel.close failure")

/-- The auxiliary gate the held mode signals and awaits. -/
private def gate : LeanIn.Task.EAsync ClientError (Option String) :=
  (liftIO (IO.getEnv "NATS_LEANIN_CLIENT_CLOSE_TEST_GATE") :
    LeanIn.Task.EAsync ClientError (Option String))

/-- Publish the held mode's `entered` signal. -/
private def announceEntered : LeanIn.Task.EAsync ClientError Unit :=
  liftIO (Std.Async.System.setEnvVar "NATS_LEANIN_CLIENT_CLOSE_TEST_GATE" "entered")

/-- Poll for the driver's `released`, sleeping on the live clock so the driver
can run, with a bound so a missing release cannot hang the process. -/
private partial def awaitReleased (clock : LeanIn.Runtime.Clock) (remaining : Nat) :
    LeanIn.Task.EAsync ClientError Unit := do
  if remaining == 0 then pure ()
  else
    match ← gate with
    | some "released" => pure ()
    | _ => do
      LeanIn.Task.EAsync.ofAsync
        (LeanIn.Runtime.Time.sleep clock (Std.Time.Millisecond.Offset.ofNat 1))
      awaitReleased clock (remaining - 1)

/-- Perform the one real channel release, reporting its typed failure. A client
that ended while reconnecting has no current carrier, so there is nothing to
release. -/
private def release (channel : Option Channel) : LeanIn.Task.EAsync ClientError Unit := do
  match channel with
  | none => pure ()
  | some channel =>
    match ← captureAs (Channel.close channel) with
    | .ok () => pure ()
    | .error error => throw (.transport error)

/-- Release the channel through the seam when it is armed and straight through
otherwise. Every arm performs the real `Channel.close` first. -/
private def close (client : Client) (channel : Option Channel) :
    LeanIn.Task.EAsync ClientError Unit := do
  match ← mode with
  | some "inject-after-release" => do
    release channel
    throw (.transport injected)
  | some "hold-before-release-then-inject" => do
    announceEntered
    awaitReleased client.clock 20000
    release channel
    throw (.transport injected)
  | _ => release channel

end CloseSeam

/-- Read the client's one channel-release outcome. The terminal finalizer writes
it after the release completes, so awaiting it here returns only once the
client's single `Channel.close` has finished. It never fails, and a client that
has ended has already had it written, so a read inside the owner never parks. -/
private def cleanupOutcomeOf (client : Client) :
    LeanIn.Task.Async (Option ClientError) :=
  ReplayCell.await client.cleanupOutcome

/-- End the client exactly once: record the first typed terminal cause, settle
every outstanding public waiter with it, end the mailboxes, latch the detailed
terminal result, release the channel, and then record the release's own typed
outcome. `state` is the engine state to keep after the end (the caller supplies
the advanced session when one exists); `settle` supplies the waiter lists the
terminal path must answer, which differs from `state` only when a transition's
effects failed before its state was committed. `mailboxes` names every
subscription mailbox to end, including one a failing transition had already
removed from the routing registry.

A second terminal path sees `closed` set and returns `(state, false)` without
latching another cause, releasing the channel again, or recording another
terminal result. Thus every waiter and the detailed wait observe the first cause,
and the channel is released at most once. The channel is
released only after the terminal result is latched — the release is the peer's
EOF, and a detailed waiter must not lose that race. The release's typed failure
is kept apart from the first cause: it resolves the cleanup cell and the drain
waiter, which is how an initiating close or drain reports it, while
`waitClosedDetailed` keeps the cause recorded first. -/
private async def closePullMailboxes (c : Unit)
    (route : DispatchRoute) (pulls : List PullEntry) : Unit := do
  let push : DispatchRoute := route
  let pending : List PullEntry := pulls
  let running : Bool := true
  while running do
    match pending with
    | [] =>
      let running := false
    | rawPull :: rest =>
      let pending := rest
      let pull : PullEntry := rawPull
      await (LeanIn.Async.Machine.awaitOp push
        (LeanIn.Task.Async.ofIO
          (pull.state.atomically do
            let current ← get
            set { current with closed := true })))
      await (LeanIn.Async.Machine.awaitOp push (Mailbox.close pull.mailbox))
  return ()

private def finishTerminal (client : Client) (state : Engine) (settle : Engine)
    (cause : Option ClientError) (mailboxes : List MailboxEntry) :
    LeanIn.Task.Async (Engine × Bool) := do
  if state.closed then pure (state, false)
  else do
    let keeper := { state with closed := true, terminal := cause, attached := none }
    LeanIn.Task.Async.ofIO (Client.setTlsFacts client none)
    LeanIn.Task.Async.ofIO (Client.syncRouteState client keeper)
    let push ← DispatchRoute.capture
    let causeText := cause.map endCauseText
    let failure := match cause with
      | some error => error
      | none => terminalFailure none
    unwrapTask (failRequestWaiters () push causeText settle.requests)
    unwrapTask (failFlushWaiters () push failure settle.flushes)
    closeMailboxes client mailboxes
    unwrapTask (closePullMailboxes () push state.pulls)
    pushEvent client (.closed cause state.attempt)
    ReplayCell.offer client.terminal cause
    let hooks ← LeanIn.Task.Async.ofIO
      (client.terminalHooks.atomically do
        let pending ← get
        set ([] : List (IO Unit))
        return pending)
    LeanIn.Task.Async.ofIO (for hook in hooks do hook)
    let seam ← captureOutcome (CloseSeam.close client state.channel)
    let seamError : Option ClientError :=
      match seam with
      | .ok () => none
      | .error error => some error
    LeanIn.Task.Async.ofIO
      (client.finishState.atomically do
        set ({ drain := settle.drain, seamError } : TerminalFinish))
    pure (keeper, true)

/-- Record the terminal release outcome after the episode's socket closed, then
release the worker lane and latch the settled result. `closeError?` is the
connection's own close failure from the connect route, `none` when it closed
cleanly. -/
private def completeTerminal (client : Client) (engine : Engine)
    (closeError? : Option IO.Error) : LeanIn.Task.Async Unit := do
  let finish ← LeanIn.Task.Async.ofIO
    (client.finishState.atomically do
      let finish ← get
      set ({} : TerminalFinish)
      pure finish)
  let closeFailure : Option ClientError :=
    match closeError? with
    | some cause => some (.transport (.transport (ioToNetError cause)))
    | none => none
  let outcome : Option ClientError :=
    match closeFailure with
    | some error => some error
    | none => finish.seamError
  ReplayCell.offer client.cleanupOutcome outcome
  finishDrainWaiter finish.drain engine.terminal outcome
  LeanIn.Task.Async.ofIO (releaseLane (Client.clientTableId client))
  ReplayCell.offer client.finished ()

/-- Latch the terminal cause for an episode body that ended without recording
its own outcome, which is how a stopped owner executor ends the connection: the
pinned body aborts with the runtime's closed refusal and the connect route
returns it as the episode's close failure. The engine is returned as the closed
keeper to store, unchanged when a terminal path already latched it. -/
private def latchUnrecordedBodyEnd (client : Client) (engine : Engine)
    (closeError? : Option IO.Error) : LeanIn.Task.Async Engine := do
  if engine.closed then pure engine
  else do
    let cause : ClientError :=
      match closeError? with
      | some error => .transport (.transport (ioToNetError error))
      | none => .transport (.transport .closed)
    let (keeper, _) ← finishTerminal client engine engine (some cause) engine.mailboxes
    pure keeper

/-- Resolve every waiter a state change answers. A live session answers a flush
only from its exact numbered `PONG`. A session that reached its terminal phase
without a terminal effect is handed to the shared finalizer, so its close cause
still reaches every waiter and the detailed wait, and its channel is released. -/
private def settleWaiters (client : Client) (engine : Engine) :
    LeanIn.Task.Async Engine := do
  match engine.session.phase with
  | .closed cause => do
    let (keeper, _) ← finishTerminal client engine engine
      (cause.map ClientError.protocol) engine.mailboxes
    pure keeper
  | _ => do
    let push ← DispatchRoute.capture
    unwrapTask (resolveFlushWaiters () push
      engine.session.connection.pendingFlushes engine.flushes)
    LeanIn.Task.Async.ofIO
      (pruneWaiters engine engine.session.connection.pendingFlushes)

/-! ## The C4 determinism seam (test-only)

`NATS_LEANIN_C4_TEST_MODE` is unset in every ordinary run, so none of this acts
and no behavior changes. It exists only so a determinism check can hold one
transition open at a chosen point and give a concurrent caller its chance to
interleave if the serialization is broken. The value is read afresh on every
read and every send, so a driver can arm and release it while the client is
live.

- `batch-and-hold` makes the reader accumulate the peer's bytes until two
  complete `PING\r\n` frames are present and give exactly that buffer to one
  `pumpStep`; the effect walk then pauses after the first `send` of a
  transition that still has a later `send`, until the variable becomes
  `release`. The batch prints one `NATS_LEANIN_C4_SEAM|feed|pings=…|bytes=…`
  line on standard error, so the run can be told the two PINGs entered one feed
  rather than having that inferred from the peer's own trace.
- `release` ends such a pause and the effect walk continues.
- anything else, including the variable being unset, leaves both seams inert. -/
namespace C4Seam

/-- The seam's current value, read afresh so a live driver can change it. -/
private def mode : LeanIn.Task.Async (Option String) :=
  LeanIn.Task.Async.ofIO (IO.getEnv "NATS_LEANIN_C4_TEST_MODE")

/-- Whether the reader must batch complete frames before feeding. -/
private def batching : LeanIn.Task.Async Bool := do
  match ← mode with
  | some "batch-and-hold" => pure true
  | _ => pure false

/-- Whether the driver has released a paused effect walk. -/
private def released : LeanIn.Task.Async Bool := do
  match ← mode with
  | some "release" => pure true
  | _ => pure false

/-- Count the complete `PING\r\n` frames at any offset of these bytes. -/
private partial def countPingsFrom (bytes : ByteArray) (index count : Nat) : Nat :=
  if index + 6 > bytes.size then count
  else if bytes.get! index == (80 : UInt8) && bytes.get! (index + 1) == (73 : UInt8)
      && bytes.get! (index + 2) == (78 : UInt8) && bytes.get! (index + 3) == (71 : UInt8)
      && bytes.get! (index + 4) == (13 : UInt8) && bytes.get! (index + 5) == (10 : UInt8) then
    countPingsFrom bytes (index + 6) (count + 1)
  else countPingsFrom bytes (index + 1) count

/-- The number of complete `PING\r\n` frames in these bytes. -/
private def completePings (bytes : ByteArray) : Nat := countPingsFrom bytes 0 0

/-- State the batch that entered one `pumpStep`, on standard error. -/
private def announceBatch (bytes : ByteArray) (pings : Nat) :
    LeanIn.Task.Async Unit :=
  LeanIn.Task.Async.ofIO
    (IO.eprintln s!"NATS_LEANIN_C4_SEAM|feed|pings={pings}|bytes={bytes.size}")

/-- Whether a transition's remaining effect list still holds a `send`; only such
a transition can be paused after its first send and before its second. -/
private def hasSend : List Nats.Client.Session.Effect → Bool
  | [] => false
  | .send _ :: _ => true
  | _ :: rest => hasSend rest

/-- Whether the current transition must pause after its first send. -/
private def holdAfterSend (rest : List Nats.Client.Session.Effect) :
    LeanIn.Task.Async Bool := do
  if hasSend rest then batching else pure false

/-- Poll the seam's value until the driver's `release`, one live-clock millisecond
at a time, with a bound so a missing release cannot hang the process. -/
private partial def holdLoop (clock : LeanIn.Runtime.Clock) (remaining : Nat) :
    LeanIn.Task.Async Unit := do
  if remaining == 0 then pure ()
  else if ← released then pure ()
  else do
    LeanIn.Runtime.Time.sleep clock (Std.Time.Millisecond.Offset.ofNat 1)
    holdLoop clock (remaining - 1)

/-- Pause until the driver's `release`. The wait sleeps on the live LeanIn clock
rather than blocking a worker, so the concurrent caller this seam exists to
observe can run. -/
private def holdUntilReleased : LeanIn.Task.Async Unit := do
  let hooks ← LeanIn.Task.Async.ofIO LeanIn.Runtime.Hooks.new
  holdLoop (LeanIn.Runtime.Clock.live hooks) 10000

end C4Seam

/-! ## The C11 same-feed seam (test-only)

`NATS_LEANIN_C11_TEST_MODE` is unset in every ordinary run, so none of this acts
and the reader feeds every chunk immediately. It exists only so a contract can
give one `Session.feed` the exact thirteen bytes `PONG\r\nBOGUS\r\n` — the
acknowledgement of the first pending flush followed by a malformed frame — even
when the channel delivers them across more than one read. The value is read
afresh on every read, so a driver can arm it after `start` returned.

- `batch-pong-terminal` accumulates reads until those exact thirteen bytes are
  present, prints one
  `NATS_LEANIN_C11_SEAM|feed|pongs=1|malformed=1|bytes=13` line on standard
  error, and then feeds exactly that batch once.
- A read that is a proper prefix of the batch is kept and read onto; anything
  else is fed unchanged, so no buffered byte is dropped.
- anything else, including the variable being unset, leaves the seam inert. -/
namespace C11Seam

/-- The seam's current value, read afresh so a live driver can change it. -/
private def mode : LeanIn.Task.Async (Option String) :=
  LeanIn.Task.Async.ofIO (IO.getEnv "NATS_LEANIN_C11_TEST_MODE")

/-- Whether the reader must wait for the exact acknowledgement-plus-terminal
batch before feeding. -/
private def batching : LeanIn.Task.Async Bool := do
  match ← mode with
  | some "batch-pong-terminal" => pure true
  | _ => pure false

/-- The thirteen bytes that acknowledge the first pending flush and then carry
a malformed frame. -/
private def frame : ByteArray := "PONG\r\nBOGUS\r\n".toUTF8

/-- Whether these bytes are exactly the batch. -/
private def isComplete (bytes : ByteArray) : Bool :=
  bytes.size == frame.size && bytes == frame

/-- Whether these bytes are a non-empty proper prefix of the batch, so more
reads must complete it before the feed. -/
private def isPartial (bytes : ByteArray) : Bool :=
  0 < bytes.size && bytes.size < frame.size
    && (List.range bytes.size).all (fun index => bytes.get! index == frame.get! index)

/-- State the exact batch that is about to enter one `Session.feed`. -/
private def announceBatch : LeanIn.Task.Async Unit :=
  LeanIn.Task.Async.ofIO
    (IO.eprintln
      s!"NATS_LEANIN_C11_SEAM|feed|pongs=1|malformed=1|bytes={frame.size}")

end C11Seam

/-! ## The channel-open post-start seam (test-only)

`NATS_LEANIN_CLIENT_START_TEST_MODE` is unset in every ordinary run, so no
injection happens. It exists only so a check can observe that a start which
already opened its channel releases that channel when a later step fails, and
that the typed failure survives the release.

- `fail-after-channel-open` reports the fixed typed protocol failure after
  `Channel.openOn` returned and before the runtime setup runs; the start's one
  release boundary then closes the channel and reports that same failure.
- anything else, including the variable being unset, changes nothing. -/
namespace StartSeam

/-- The seam's current mode, read once for each start. -/
private def mode : LeanIn.Task.EAsync ClientError (Option String) :=
  (liftIO (IO.getEnv "NATS_LEANIN_CLIENT_START_TEST_MODE") :
    LeanIn.Task.EAsync ClientError (Option String))

/-- Fail a start that has already acquired its channel, when the seam is armed. -/
private def afterChannelOpen : LeanIn.Task.EAsync ClientError Unit := do
  match ← mode with
  | some "fail-after-channel-open" =>
    throw (.protocol "test-injected post-open start failure")
  | _ => pure ()

end StartSeam

/-- How one effect list stopped: it ran to the end, the session ended, or the
connection was lost. A loss names whether the carrier failed or the session
asked for a replacement after a malformed frame remainder. -/
private inductive EffectStop where
  /-- Every effect was carried out. -/
  | done
  /-- The session ended, with its cause when there was one. -/
  | ended (cause : Option String)
  /-- The connection was lost. -/
  | lost (loss : Loss)

/-- The cause a session's write effect reports, with a released or gone owning
loop read as the transport's typed closed cause.

The pinned data path refuses a write on a connection whose owned loop is gone
with the runtime's stopped-loop refusal, while the compiled pinned send path
reports the runtime's raw-registration refusal once the loop's context has been
released. Both name the same closed handle, so exactly those refusals (and the
pinned closed refusal) become `.transport .closed`; every ordinary `.io`
description and every WebSocket cause is returned unchanged. -/
private def writeFailureCause (error : OperationError) : OperationError :=
  match error with
  | .transport (.io message) =>
    if closedHandleMessage message then .transport .closed else error
  | _ => error

/-- Carry out one transition's effects in order, settling a `flushClosed` with
`flushClose`.

Each `send` is written whole before the next effect runs, so the wire order is
the session's effect order. A failed write stops the walk and reports the loss;
the owner turns it into recovery or a typed end, because a transport that cannot
write cannot honestly continue the transition it was carrying out. A `deliver`
is handed to the mailbox of the sid it names, and an `event` to the client's
event mailbox, so both go where the session said they belong. Nothing follows a
`closed` in a session effect list, so it ends the walk and reports its cause.

A `settle` is handed to the cell of the request handle it names, so the answer,
timeout or close reaches exactly the call that began that request. A delivery
naming a sid with no mailbox, or a settlement for a handle nobody waits on, is
an internal invariant failure and ends the client loudly instead of dropping a
caller's outcome. A `buffer` effect belongs to the offline command paths and
reaches this walk only if that boundary is broken, so it is reported loudly.

The flush cause belongs to the caller because the same session effect reaches
two decisions: a connection loss this client recovers from fails the flush with
the connection's own close, while a session-level request for a replacement —
which this client answers terminally — fails it with the end's cause. -/
private async def executeEffectsWith (c : Unit)
    (route : DispatchRoute)
    (flushClose : ClientError) (client? : Option Client) (pulls : List PullEntry)
    (connection : Option Channel)
    (mailboxes : List MailboxEntry) (events : Mailbox Nats.Event)
    (requests : List RequestWaiter) (flushes : List FlushWaiter)
    (effects : List Nats.Client.Session.Effect) :
    Except ClientError EffectStop := do
  let push : DispatchRoute := route
  let pending : List Nats.Client.Session.Effect := effects
  let outcome : Except ClientError EffectStop := .ok .done
  let running : Bool := true
  while running do
    match pending with
    | [] =>
      let running := false
    | rawEffect :: rest =>
      let pending : List Nats.Client.Session.Effect := rest
      let remainingEffects : List Nats.Client.Session.Effect := rest
      let effect : Nats.Client.Session.Effect := rawEffect
      match effect with
      | .send rawBytes =>
        let bytes : ByteArray := rawBytes
        match connection with
        | none =>
          let outcome : Except ClientError EffectStop :=
            .error (.protocol
              "the session asked to write to a server, but the client has no connection")
          let running := false
        | some rawChannel =>
          let channel : Channel := rawChannel
          let written : Except OperationError Unit :=
            await (LeanIn.Async.Machine.awaitOp push (Channel.write channel bytes))
          match written with
          | .error error =>
            let outcome : Except ClientError EffectStop :=
              .ok (.lost (.carrier (.transport (writeFailureCause error))))
            let running := false
          | .ok () =>
            let hold : Bool :=
              await (LeanIn.Async.Machine.awaitOp push
                (C4Seam.holdAfterSend remainingEffects))
            if hold then
              await (LeanIn.Async.Machine.awaitOp push C4Seam.holdUntilReleased)
      | .deliver rawSid rawMsg =>
        let sid : String := rawSid
        let msg : Nats.Msg := rawMsg
        match mailboxes.find? (fun entry => entry.sid == sid) with
        | some rawEntry =>
          let entry : MailboxEntry := rawEntry
          await (LeanIn.Async.Machine.awaitOp push (Mailbox.push entry.mailbox msg))
        | none =>
          if !(pulls.any (fun pull => pull.sid == sid)) then
            let outcome : Except ClientError EffectStop :=
              .error (.protocol
                s!"the session delivered to subscription {sid}, which has no mailbox")
            let running := false
      | .event rawEvent =>
        let event : Nats.Event := rawEvent
        await (LeanIn.Async.Machine.awaitOp push (Mailbox.push events event))
        match client? with
        | some rawClient =>
          let client : Client := rawClient
          match event with
          | .slowConsumer rawSid =>
            let sid : String := rawSid
            await (LeanIn.Async.Machine.awaitOp push (LeanIn.Task.Async.ofIO
              (Client.slowConsumerReports client |>.atomically do
                let current ← get
                let next :=
                  if current.any (fun entry => entry.1 == sid) then
                    current.map fun entry =>
                      if entry.1 == sid then (entry.1, entry.2 + 1) else entry
                  else current ++ [(sid, 1)]
                set next)))
          | _ => pure ()
        | none => pure ()
      | .settle rawSettlement =>
        let settlement : Nats.Client.Request.Settlement := rawSettlement
        match requests.find? (fun waiter => waiter.handle == settlement.handle) with
        | some rawWaiter =>
          let waiter : RequestWaiter := rawWaiter
          await (LeanIn.Async.Machine.awaitOp push
            (ResultCell.offer waiter.cell settlement.result))
        | none =>
          let outcome : Except ClientError EffectStop :=
            .error (.protocol
              s!"the session settled request handle {settlement.handle}, which nobody waits on")
          let running := false
      | .buffer _ =>
        let pending := []
        let outcome : Except ClientError EffectStop :=
          .error (.protocol
            "the session asked to buffer a publication while a connection was attached")
        let running := false
      | .flushClosed rawId =>
        let id : Nat := rawId
        match flushes.find? (fun waiter => waiter.id == id) with
        | none => pure ()
        | some rawWaiter =>
          let waiter : FlushWaiter := rawWaiter
          await (LeanIn.Async.Machine.awaitOp push
            (ResultCell.offer waiter.cell (.error flushClose)))
          let flushes : List FlushWaiter :=
            flushes.filter (fun other => other.id != id)
      | .reconnect cause =>
        let pending := []
        let outcome : Except ClientError EffectStop := .ok (.lost (.session cause))
        let running := false
      | .closed cause =>
        let pending := []
        let outcome : Except ClientError EffectStop := .ok (.ended cause)
        let running := false
  return outcome

/-- Carry out one transition's effects on the client's error channel. -/
private def executeEffectWalk (flushClose : ClientError)
    (client? : Option Client) (pulls : List PullEntry)
    (connection : Option Channel)
    (mailboxes : List MailboxEntry) (events : Mailbox Nats.Event)
    (requests : List RequestWaiter) (flushes : List FlushWaiter)
    (effects : List Nats.Client.Session.Effect) :
    LeanIn.Task.EAsync ClientError EffectStop := do
  let push ← LeanIn.Task.EAsync.ofAsync DispatchRoute.capture
  unwrapTyped (executeEffectsWith () push flushClose client? pulls connection mailboxes
    events requests flushes effects)

/-- Carry out one transition's effects, failing a flush the connection closed
with that connection's own typed failure. -/
private def executeEffects (client? : Option Client) (pulls : List PullEntry)
    (connection : Option Channel)
    (mailboxes : List MailboxEntry) (events : Mailbox Nats.Event)
    (requests : List RequestWaiter) (flushes : List FlushWaiter) :
    List Nats.Client.Session.Effect → LeanIn.Task.EAsync ClientError EffectStop :=
  executeEffectWalk .flushConnectionClosed client? pulls connection mailboxes events
    requests flushes

/-- Apply an offline command's buffered effects in order.

Only `.buffer` effects belong to a command issued while a replacement was
awaited; each is appended whole to the pending writer in submission order.
Anything else means that boundary was broken, and is reported instead of being
dropped. -/
private def applyOfflineEffects (engine : Engine) :
    List Nats.Client.Session.Effect → Except ClientError Engine
  | [] => .ok engine
  | .buffer bytes :: rest =>
    applyOfflineEffects { engine with pending := engine.pending ++ bytes } rest
  | _ :: _ =>
    .error (.protocol
      "the session produced a connected effect while a replacement was awaited")

/-- Map a session command refusal to the client's typed error, keeping the
bounded offline writer's own case apart. -/
private def commandError (error : Nats.Client.Session.CommandError) : ClientError :=
  match error with
  | .reconnectBufferExceeded => .reconnectBufferExceeded
  | _ => .command error

/-- Feed one read to the session's establishment phase and carry out what it
produced. -/
private def applyBytes (channel : Channel) (events : Mailbox Nats.Event)
    (state : Nats.Client.Session.State) (bytes : ByteArray) :
    LeanIn.Task.EAsync ClientError (Except ClientError Nats.Client.Session.State) := do
  match Nats.Client.Session.feed state bytes with
  | .error error => pure (.error (.handshake error))
  | .ok outcome =>
    match ← captureAs (executeEffects none [] (some channel) [] events [] [] outcome.effects) with
    | .error error => pure (.error error)
    | .ok (.ended cause) => pure (.error (terminalFailure cause))
    | .ok (.lost (.carrier error)) => pure (.error error)
    | .ok (.lost (.session reason)) => pure (.error (.protocol reason))
    | .ok .done => pure (.ok outcome.state)

/-- Read until the session has accepted the server's greeting.

The session buffers a frame split across reads, so a read boundary never becomes
a frame boundary; the loop ends as soon as the connection leaves `awaitingInfo`.
The greeting's own effect is `CONNECT`, which the effect walk writes before this
returns. -/
private async def awaitGreeting (channel : Channel)
    (route : DispatchRoute) (events : Mailbox Nats.Event)
    (state0 : Nats.Client.Session.State) :
    Except ClientError Nats.Client.Session.State := do
  let push : DispatchRoute := route
  let state : Nats.Client.Session.State := state0
  let running : Bool := true
  while running do
    let read : Except ClientError (Option ByteArray) :=
      await (LeanIn.Async.Machine.awaitOp push (readChannel channel))
    match read with
    | .error error => return .error error
    | .ok none => return .error .peerClosed
    | .ok (some rawBytes) =>
      let bytes : ByteArray := rawBytes
      let appliedOuter : Except ClientError (Except ClientError Nats.Client.Session.State) :=
        await (LeanIn.Async.Machine.awaitOp push (applyBytes channel events state bytes))
      match appliedOuter with
      | .error error => return .error error
      | .ok applied =>
        match applied with
        | .error error => return .error error
        | .ok next =>
          let state := next
          match next.connection.phase with
          | .awaitingInfo => pure ()
          | _ => let running := false
  return .ok state

/-- Read until the flush issued for the handshake is acknowledged.

The `PING` went out after `CONNECT`, and the server answers `PONG` only after it
has parsed `CONNECT`, so the acknowledgement is the event that says the peer has
the handshake. A `PONG` settles the oldest outstanding flush, and the handshake
issues exactly one, so the pending list becoming empty is that acknowledgement.
-/
private async def awaitPong (channel : Channel)
    (route : DispatchRoute) (events : Mailbox Nats.Event)
    (state0 : Nats.Client.Session.State) :
    Except ClientError Nats.Client.Session.State := do
  let push : DispatchRoute := route
  let state : Nats.Client.Session.State := state0
  let running : Bool := !state.connection.pendingFlushes.isEmpty
  while running do
    let read : Except ClientError (Option ByteArray) :=
      await (LeanIn.Async.Machine.awaitOp push (readChannel channel))
    match read with
    | .error error => return .error error
    | .ok none => return .error .peerClosed
    | .ok (some rawBytes) =>
      let bytes : ByteArray := rawBytes
      let appliedOuter : Except ClientError (Except ClientError Nats.Client.Session.State) :=
        await (LeanIn.Async.Machine.awaitOp push (applyBytes channel events state bytes))
      match appliedOuter with
      | .error error => return .error error
      | .ok applied =>
        match applied with
        | .error error => return .error error
        | .ok next =>
          let state := next
          let running := !next.connection.pendingFlushes.isEmpty
  return .ok state

/-- Run the compiled greeting loop on the client's error channel. -/
private def awaitGreetingOp (channel : Channel) (events : Mailbox Nats.Event)
    (state : Nats.Client.Session.State) :
    LeanIn.Task.EAsync ClientError Nats.Client.Session.State := do
  let push ← LeanIn.Task.EAsync.ofAsync DispatchRoute.capture
  unwrapTyped (awaitGreeting channel push events state)

/-- Run the compiled handshake acknowledgement loop on the client's error channel. -/
private def awaitPongOp (channel : Channel) (events : Mailbox Nats.Event)
    (state : Nats.Client.Session.State) :
    LeanIn.Task.EAsync ClientError Nats.Client.Session.State := do
  let push ← LeanIn.Task.EAsync.ofAsync DispatchRoute.capture
  unwrapTyped (awaitPong channel push events state)

/-! ## Connection and cleanup -/

/-- The session state a connection starts from, with the carrier's TLS fact set
by the route that established it. A direct-TLS endpoint completed a verified
handshake before its greeting is fed, so the session can answer a
`tls_required` greeting there and refuses it on the plaintext route. -/
private def initialState (config : Config) (carrierTlsEstablished : Bool) :
    Nats.Client.Session.State :=
  { connection :=
      { (Nats.Connection.start config.credential config.signer) with
          carrierTlsEstablished := carrierTlsEstablished } }

/-- Map a channel-establishment failure to the client's typed error, keeping the
endpoint-specific WebSocket establishment category for both primary and wrapped
errors. -/
private def channelErrorToClient (endpoint : Endpoint) : Channel.Error → ClientError
  | .connect error => .connect error
  | .tls error => .tls error
  | .websocket error =>
    match endpoint with
    | .ws _ _ _ _ => .connect (.connect (WebSocketError.describe error))
    | .wss _ _ _ _ _ => .tls (.connect (WebSocketError.describe error))
    | .tcp _ _ _ =>
      .protocol
        s!"the channel reported a WebSocket establishment failure for a tcp endpoint: \
{WebSocketError.describe error}"
    | .tls _ _ _ _ =>
      .protocol
        s!"the channel reported a WebSocket establishment failure for a direct-TLS \
endpoint: {WebSocketError.describe error}"
  | .cleanupFailed primary failures =>
    .cleanupFailed (channelErrorToClient endpoint primary) failures

/-! ## Recovery

One carrier task still owns the session. Recovery is the shared
`Nats.Client.Recovery` policy over this carrier's own dialing, clock, writes and
settlement: `Session.onLoss` retains the interests, the live requests and the
queued flushes and resets only the connection-local state, a replacement is a
fresh channel dial to the retained endpoint, and its greeting is fed
through the ordinary effect walk before the retained state is replayed. The
reader hands its bytes and its loss to the owner tagged with the connection
they belong to, so a read from a replaced carrier cannot affect the current
one. -/

/-- The shared policy configuration this client's reconnect fields select. -/
private def recoveryConfig (config : Config) : Nats.Client.Recovery.Config :=
  { allowReconnect := config.allowReconnect
    retryOnFailedConnect := config.retryOnFailedConnect
    maxReconnect := config.maxReconnect
    reconnectWaitMs := config.reconnectWaitMs
    reconnectJitterMs := config.reconnectJitterMs
    reconnectJitterTlsMs := config.reconnectJitterTlsMs
    reconnectBufferBytes := config.reconnectBufferBytes }

/-- The negotiated TLS facts an established carrier on this endpoint reports:
`some { serverName := effective server name, verified := true }` for a verified
`tls://` or `wss://` route, `none` for `tcp://`/`ws://`. `verified = true` is
derived from the endpoint's effective server name and mandatory-verification
`sc_tls` handshake completion, not an independently observed flag: pinned
`sc_tls` v0.9.0 exposes no verified query (sc-tls-lean #27). It is recorded
only once the episode's channel is attached. -/
private def endpointTlsFacts? : Endpoint → Option Tls.Facts
  | .tls host _ tlsConfig _ =>
    some { serverName := tlsConfig.effectiveServerName host, verified := true }
  | .wss host _ tlsConfig _ _ =>
    some { serverName := tlsConfig.effectiveServerName host, verified := true }
  | .tcp _ _ _ | .ws _ _ _ _ => none

/-- Whether this endpoint's carrier completed verified TLS before the greeting,
so the session can answer a `tls_required` greeting and declare TLS in
`CONNECT`. -/
private def endpointTlsEstablished : Endpoint → Bool
  | .tls _ _ _ _ => true
  | .wss _ _ _ _ _ => true
  | .tcp _ _ _ => false
  | .ws _ _ _ _ => false

/-- Refuse an invalid TLS endpoint configuration — direct TLS or secure WebSocket —
before any connection dials, resolves a host, claims a lane or produces any TLS
byte. A `tcp` or `ws` endpoint needs no TLS configuration and passes. -/
private def validateEndpointConfig : Endpoint → Except Tls.Error Unit
  | .tls _ _ tlsConfig _ => tlsConfig.validate
  | .wss _ _ tlsConfig _ _ => tlsConfig.validate
  | .tcp _ _ _ | .ws _ _ _ _ => .ok ()

/-- Whether an established carrier failure is terminal rather than a loss the
policy may retry.

A WebSocket protocol refusal — a text frame, a message past the layer's bounds,
a busy read admission or a close release failure — cannot become a usable NATS
stream, so it ends the client with the carrier's typed cause. A byte-carrier
transport failure, a direct-TLS stream failure, a peer end and a WebSocket
transport failure are losses. -/
private def carrierTerminal : ClientError → Bool
  | .transport (.transport .closed) => true
  | .transport (.websocket (.transport _)) => false
  | .transport (.websocket _) => true
  | .transport (.transport _) => false
  | _ => false

/-- Reset only the connection-local session state for another attempt. The
retained subscriptions, live requests and queued offline flushes stay; the
parser buffer, the INFO-derived policy and the carried advertised address list
are cleared so the next attempt parses its own greeting. -/
private def detachSession (session : Nats.Client.Session.State) :
    Nats.Client.Session.State :=
  { session with
      connection :=
        { session.connection with
            phase := .awaitingInfo
            policy := {}
            buffer := Nats.Wire.Buffer.empty
            missedPings := 0
            carrierTlsEstablished := false
            connectUrls := [] } }

/-- Stop carrying a current connection: forget the carrier and its attached
endpoint, advance the connection identity, and reset the connection-local
session state. Retained interests, live requests and queued offline flushes
stay. -/
private def detachEngine (engine : Engine) : Engine :=
  { engine with
      channel := none
      epoch := engine.epoch + 1
      session := detachSession engine.session
      attached := none }

/-- Whether the client's terminal result is latched; the reader stops once it
is. -/
private def terminalLatched (client : Client) : LeanIn.Task.Async Bool :=
  LeanIn.Task.Async.ofIO do
    match ← ReplayCell.peek client.terminal with
    | some _ => pure true
    | none => pure false

/-- One carrier read on the session's channel, as its typed outcome: outer
`none` is the channel's stop, `some none` end of stream, and `some (some bytes)`
data. -/
private def readChannelChunk (channel : Channel) :
    LeanIn.Task.Async (Except OperationError (Option (Option ByteArray))) :=
  captureOutcome (Channel.read? channel)

/-- Hand one read chunk to the owning carrier, applying the C11/C4 seams and
returning the bytes a seam is still accumulating. -/
private def readerProcessChunk (client : Client) (epoch : Nat)
    (carried : ByteArray) (bytes : ByteArray) : LeanIn.Task.Async ByteArray := do
  let pending := if carried.size == 0 then bytes else carried ++ bytes
  if ← C11Seam.batching then
    if C11Seam.isComplete pending then do
      C11Seam.announceBatch
      let _ ← sendOwnerEvent client (.bytes epoch pending)
      pure ByteArray.empty
    else if C11Seam.isPartial pending then pure pending
    else do
      let _ ← sendOwnerEvent client (.bytes epoch pending)
      pure ByteArray.empty
  else if ← C4Seam.batching then
    let pings := C4Seam.completePings pending
    if pings < 2 then pure pending
    else do
      C4Seam.announceBatch pending pings
      let _ ← sendOwnerEvent client (.bytes epoch pending)
      pure ByteArray.empty
  else do
    let _ ← sendOwnerEvent client (.bytes epoch pending)
    pure ByteArray.empty

/-- A replacement greeting's deadline: wait the configured attempt budget on the
recovery clock and report the deadline for this connection. -/
private def greetingDeadline (client : Client) (epoch : Nat) :
    LeanIn.Task.Async Unit := do
  client.recoveryClock.sleep
    (Std.Time.Millisecond.Offset.ofNat client.config.connectTimeoutMs)
  let _ ← sendOwnerEvent client (.greetingDeadline epoch)
  pure ()

/-- Attach a replacement episode's carrier to the retained engine state: record
the new connection identity, the episode's endpoint as attached, its carrier TLS
fact and the route slot, and return the epoch the reader and greeting deadline
tag their events with. The observed server pool is retained. -/
private def attachReplacementEngine (client : Client) (engineCell : EngineCell)
    (attempt : Nat) (endpoint : Endpoint) (channel : Channel) :
    LeanIn.Task.Async (Option Nat) := do
  let engine ← LeanIn.Task.Async.ofIO (engineCell.read)
  if engine.closed || !engine.reconnecting || engine.attempt != attempt then
    pure none
  else do
    let epoch := engine.epoch + 1
    let engine :=
      { engine with
          channel := some channel
          epoch
          attached := some endpoint
          session :=
            { engine.session with
                connection :=
                  { engine.session.connection with
                      carrierTlsEstablished := endpointTlsEstablished endpoint } } }
    LeanIn.Task.Async.ofIO (engineCell.write engine)
    LeanIn.Task.Async.ofIO (Client.setTlsFacts client (endpointTlsFacts? endpoint))
    LeanIn.Task.Async.ofIO (Client.syncRouteState client engine)
    pure (some epoch)

/-- One replacement attempt: wait the shared policy's delay on the recovery
clock, dial the retained endpoint, and hand the carrier to the owner.

The dial's failure is handed back as the attempt's own failure; the greeting is
bounded by the owner's greeting deadline. A client that ended while the wait or
dial was in flight stops without attaching anything. -/
private def requestRedial (client : Client) : LeanIn.Task.Async Unit :=
  LeanIn.Task.Async.ofIO
    (client.control.atomically do
      let current ← get
      set { current with redialRequested := true })

private def clearRedialRequest (client : Client) : IO Unit :=
  client.control.atomically do
    let current ← get
    set { current with redialRequested := false }

private def takeRedialRequest (client : Client) : IO Bool :=
  client.control.atomically do
    let current ← get
    if current.redialRequested then
      set { current with redialRequested := false }
      pure true
    else pure false

/-- Wait one recovery retry delay on the configured recovery clock, then tell
the connection loop this attempt may dial. A terminal client stops the wait
without sending. The retry loop itself dials each episode. -/
private def recoveryDriver (client : Client) (endpoint : Endpoint) (attempt : Nat) :
    LeanIn.Task.Async Unit := do
  if (← LeanIn.Task.Async.ofIO (ReplayCell.peek client.terminal)).isSome then pure ()
  else
    let config := client.config
    let policy := recoveryConfig config
    let clock := client.recoveryClock
    let tls := endpointTlsEstablished endpoint
    let jitter ← LeanIn.Task.Async.ofIO
      (clock.jitterBelow (Nats.Client.Recovery.jitterBound policy tls))
    let now ← LeanIn.Task.Async.ofIO clock.nowMs
    let target := Nats.Client.Recovery.retryDeadline policy now jitter
    clock.sleep
      (Std.Time.Millisecond.Offset.ofNat (if target ≤ now then 0 else target - now))
    if (← LeanIn.Task.Async.ofIO (ReplayCell.peek client.terminal)).isSome then pure ()
    else
      let _ ← sendOwnerEvent client (.retryDue attempt)
      pure ()

/-- Record a failed replacement attempt and decide what follows it.

The failed attempt is detached, and when the shared policy allows another
attempt the next known server after the failed endpoint is selected before the
next retry delay. The policy either announces and starts the next attempt or
ends the client as `noServers` with the number of attempts made. -/
private def attemptFailedNow (client : Client) (engine : Engine)
    (cause : ClientError) : LeanIn.Task.Async Engine := do
  if engine.closed then pure engine
  else
    let engine := detachEngine engine
    LeanIn.Task.Async.ofIO (Client.setTlsFacts client none)
    LeanIn.Task.Async.ofIO (Client.syncRouteState client engine)
    match Nats.Client.Recovery.attemptFailed (recoveryConfig engine.config) engine.attempt with
    | .retry attempt => do
      let engine := selectNextEndpoint { engine with attempt } engine.selected
      pushEvent client (.reconnecting attempt cause)
      requestRedial client
      pure engine
    | .exhausted => do
      let (keeper, _) ← finishTerminal client engine engine (some .noServers)
        engine.mailboxes
      pure keeper

/-- Enter recovery for an established carrier loss: reset the session, keep the
retained state, select the next known server after the lost endpoint, announce
attempt 1 and start its driver.

`Session.onLoss` retains the interests, live requests and queued flushes and
reports each in-flight flush as `flushClosed`; those effects settle the callers'
flushes before the replacement starts. The `.reconnect` request the session adds
is this module's own decision, so it is filtered out. -/
private def enterRecovery (client : Client) (engine : Engine)
    (cause : ClientError) : LeanIn.Task.Async Engine := do
  let applied := Nats.Client.Session.onLoss engine.session cause.message
  let effects :=
    applied.effects.filter (fun effect =>
      match effect with
      | .reconnect _ => false
      | _ => true)
  let old := engine.channel
  let lost := engine.attached.getD engine.selected
  let next := selectNextEndpoint engine lost
  let engine :=
    { engine with
        session := applied.state
        selected := next.selected
        channel := none
        epoch := engine.epoch + 1
        reconnecting := true
        attempt := 1
        pending := ByteArray.empty
        attached := none }
  LeanIn.Task.Async.ofIO (Client.setTlsFacts client none)
  LeanIn.Task.Async.ofIO (Client.syncRouteState client engine)
  let engine ←
    match old with
    | none => pure engine
    | some channel =>
      match ← captureOutcome (executeEffects (some client) engine.pulls (some channel)
          engine.mailboxes client.events engine.requests engine.flushes effects) with
      | .error error => do
        let (keeper, _) ← finishTerminal client engine engine (some error) engine.mailboxes
        pure keeper
      | .ok _ => pure engine
  let engine ← LeanIn.Task.Async.ofIO
    (pruneWaiters engine engine.session.connection.pendingFlushes)
  if engine.closed then pure engine
  else do
    pushEvent client (.reconnecting 1 cause)
    requestRedial client
    pure engine

/-- Turn a lost connection into recovery or the typed end the shared policy
selects.

A session-level `reconnect` is the parser refusing a malformed frame remainder:
it is not a carrier loss, so it ends the client with the typed `.protocol`
cause and releases the channel instead of being retried. A terminal carrier
refusal — a WebSocket protocol, text or bounds refusal — ends the client with
the carrier's cause. A loss during a replacement attempt fails that attempt. An
established carrier loss is decided by the policy: a drain in progress ends as
the typed reconnecting close, `allowReconnect := false` reports the loss, an
empty budget reports exhaustion, and the remaining case resets the session and
starts attempt 1. -/
private def handleLost (client : Client) (engine : Engine) (loss : Loss) :
    LeanIn.Task.Async Engine := do
  if engine.closed then pure engine
  else
    match loss with
    | .session reason => do
      let (keeper, _) ← finishTerminal client engine engine
        (some (.protocol reason)) engine.mailboxes
      pure keeper
    | .carrier cause =>
      if carrierTerminal cause then do
        let (keeper, _) ← finishTerminal client engine engine (some cause) engine.mailboxes
        pure keeper
      else if engine.reconnecting then
        attemptFailedNow client engine cause
      else
        match Nats.Client.Recovery.lossDecision (recoveryConfig engine.config)
            (engine.session.phase == .draining) with
        | .closeDraining => do
          let (keeper, _) ← finishTerminal client engine engine (some .reconnecting)
            engine.mailboxes
          pure keeper
        | .closeTerminal => do
          let (keeper, _) ← finishTerminal client engine engine (some cause)
            engine.mailboxes
          pure keeper
        | .closeNoServers => do
          let (keeper, _) ← finishTerminal client engine engine (some .noServers)
            engine.mailboxes
          pure keeper
        | .reconnect => enterRecovery client engine cause

/-- Why a replacement's replay stopped. `loss` is a connection failure the retry
policy may count; `terminal` is a cause the client must end with. -/
private inductive ReplayFailure where
  /-- The replacement connection failed. -/
  | loss (loss : Loss)
  /-- The client must end with this cause. -/
  | terminal (error : ClientError)

/-- Replay the retained state walk on a replacement connection: process the
shared policy's steps in order over the compiled effect walk, stopping at the
first terminal or loss outcome. -/
private async def replayReplacement (client : Client)
    (route : DispatchRoute) (channel : Channel)
    (engine0 : Engine) (plan0 : List Nats.Client.Recovery.ReplayStep) :
    Except ReplayFailure Engine := do
  let push : DispatchRoute := route
  let engine : Engine := engine0
  let plan : List Nats.Client.Recovery.ReplayStep := plan0
  let outcome : Except ReplayFailure Engine := .ok engine
  let running : Bool := true
  while running do
    match plan with
    | [] =>
      let outcome := .ok engine
      let running := false
    | step :: rest =>
      let plan := rest
      match step with
      | .replaySubscriptions =>
        match Nats.Client.Session.replayOnRecovery engine.session with
        | .error reason =>
          let outcome : Except ReplayFailure Engine :=
            .error (.terminal (.protocol reason))
          let running := false
        | .ok rawReplayOutcome =>
          let replayOutcome : Nats.Client.Session.Outcome := rawReplayOutcome
          let stop : Except ClientError EffectStop :=
            await (executeEffectsWith.run () push .flushConnectionClosed (some client)
              engine.pulls (some channel) engine.mailboxes client.events
              engine.requests engine.flushes replayOutcome.effects)
          match stop with
          | .error error =>
            let outcome : Except ReplayFailure Engine := .error (.terminal error)
            let running := false
          | .ok .done =>
            let engine := { engine with session := replayOutcome.state }
          | .ok (.ended cause) =>
            let outcome : Except ReplayFailure Engine :=
              .error (.terminal (terminalFailure cause))
            let running := false
          | .ok (.lost loss) =>
            let outcome : Except ReplayFailure Engine := .error (.loss loss)
            let running := false
      | .writePendingPublishes =>
        if engine.pending.isEmpty then pure ()
        else
          let written : Except OperationError Unit :=
            await (LeanIn.Async.Machine.awaitOp push (Channel.write channel engine.pending))
          match written with
          | .error error =>
            let outcome : Except ReplayFailure Engine :=
              .error (.loss (.carrier (.transport error)))
            let running := false
          | .ok () =>
            let engine := { engine with pending := ByteArray.empty }
      | .resendQueuedFlushes =>
        let resent : Nats.Client.Session.Outcome :=
          Nats.Client.Session.resendFlushesOnRecovery engine.session
        let stop : Except ClientError EffectStop :=
          await (executeEffectsWith.run () push .flushConnectionClosed (some client)
            engine.pulls (some channel) engine.mailboxes client.events
            engine.requests engine.flushes resent.effects)
        match stop with
        | .error error =>
          let outcome : Except ReplayFailure Engine := .error (.terminal error)
          let running := false
        | .ok .done =>
          let engine := { engine with session := resent.state }
        | .ok (.ended cause) =>
          let outcome : Except ReplayFailure Engine :=
            .error (.terminal (terminalFailure cause))
          let running := false
        | .ok (.lost loss) =>
          let outcome : Except ReplayFailure Engine := .error (.loss loss)
          let running := false
  return outcome

/-- Replay the retained state on a replacement connection, in the shared
policy's order: retained subscriptions, then buffered publications, then the
flushes queued while offline.

A step that loses the connection re-enters the attempt lifecycle with that
cause, so the retry budget counts it, or ends the client with a terminal cause.
Success records the replacement and publishes `.reconnected`. -/
private def completeReplacement (client : Client) (engine : Engine) :
    LeanIn.Task.Async Engine := do
  match engine.channel with
  | none =>
    let (keeper, _) ← finishTerminal client engine engine
      (some (.protocol "the replacement connection disappeared before its replay"))
      engine.mailboxes
    pure keeper
  | some channel =>
    let push ← DispatchRoute.capture
    let plan := Nats.Client.Recovery.replayPlan
      (!engine.pending.isEmpty)
      (!engine.session.connection.pendingPings.isEmpty)
    match ← unwrapTask (replayReplacement client push channel engine plan) with
    | .ok engine => do
      let engine := { engine with reconnecting := false, attempt := 0 }
      pushEvent client .reconnected
      pure engine
    | .error (.terminal error) => do
      let (keeper, _) ← finishTerminal client engine engine (some error) engine.mailboxes
      pure keeper
    | .error (.loss (.session reason)) => do
      let (keeper, _) ← finishTerminal client engine engine
        (some (.protocol reason)) engine.mailboxes
      pure keeper
    | .error (.loss (.carrier cause)) =>
      if carrierTerminal cause then do
        let (keeper, _) ← finishTerminal client engine engine (some cause) engine.mailboxes
        pure keeper
      else attemptFailedNow client engine cause

/-! ## The live engine

One carrier task owns the session. The reader returns bytes and the caller's
commands arrive as events on one FIFO queue; the owner takes one at a time, so a
caller's command and a server read serialize instead of interleaving, and no
second writer of the session exists. The reader holds no session state: it reads
one chunk and hands it over, then starts the next read, so it is parked in the
carrier's read while the owner works and a slow transition delays the reader's
next read rather than a caller's write. -/

/-- Drain one subscription's session queue into its mailbox, repeatedly.

The session hands a queued message to the caller only on a dequeue, so this is
the caller's dequeue performed as soon as a transition has queued a delivery:
the subscription's queue bounds apply to what one read enqueued, while the
mailbox holds what has left the queue. The drain stops at the first terminal
effect, since nothing more may be delivered after one. The result is the engine
to keep and, on the left, the failure that ended the client. -/
private async def drainSid (client : Client)
    (route : DispatchRoute) (engine0 : Engine) (sid : String) :
    Engine × Except ClientError Bool := do
  let push : DispatchRoute := route
  let engine : Engine := engine0
  let outcome : Except ClientError Bool := .ok false
  let running : Bool := true
  while running do
    if engine.closed || engine.session.phase != .open then
      let outcome := .ok false
      let running := false
    else
      let dequeued := Nats.Client.Session.dequeueInto engine.session sid
      let session : Nats.Client.Session.State := dequeued.1
      let effects : List Nats.Client.Session.Effect := dequeued.2
      if effects.isEmpty then
        let outcome := .ok false
        let running := false
      else
        let advanced : Engine := { engine with session := session }
        let stop : Except ClientError EffectStop :=
          await (executeEffectsWith.run () push .flushConnectionClosed (some client)
            advanced.pulls advanced.channel advanced.mailboxes client.events
            advanced.requests advanced.flushes effects)
        match stop with
        | .error rawError =>
          let error : ClientError := rawError
          let finished : Engine × Bool :=
            await (LeanIn.Async.Machine.awaitOp push
              (finishTerminal client advanced advanced (some error) advanced.mailboxes))
          let keeper := finished.1
          return (keeper, .error error)
        | .ok .done =>
          let engine := advanced
        | .ok (.lost loss) =>
          let cause : ClientError :=
            match loss with
            | .carrier error => error
            | .session reason => .protocol reason
          let finished : Engine × Bool :=
            await (LeanIn.Async.Machine.awaitOp push
              (finishTerminal client advanced advanced (some cause) advanced.mailboxes))
          let keeper := finished.1
          return (keeper, .error cause)
        | .ok (.ended rawCause) =>
          let cause : Option String := rawCause
          let finished : Engine × Bool :=
            await (LeanIn.Async.Machine.awaitOp push
              (finishTerminal client advanced advanced
                (cause.map ClientError.protocol) advanced.mailboxes))
          let keeper := finished.1
          return (keeper, .ok true)
  return (engine, outcome)

/-- Drain every client subscription's queue, in subscription order. The walk is
over the interests themselves, so no sid list is built for it. -/
private async def drainInterestsFrom (client : Client)
    (route : DispatchRoute) (engine0 : Engine)
    (interests0 : List Nats.Client.Session.Interest) :
    Engine × Except ClientError Bool := do
  let push : DispatchRoute := route
  let engine : Engine := engine0
  let pending : List Nats.Client.Session.Interest := interests0
  let outcome : Except ClientError Bool := .ok false
  let running : Bool := true
  while running do
    match pending with
    | [] =>
      let outcome := .ok false
      let running := false
    | rawInterest :: rest =>
      let pending : List Nats.Client.Session.Interest := rest
      let interest : Nats.Client.Session.Interest := rawInterest
      if engine.pulls.any (fun pull => pull.sid == interest.subscription.sid) then
        pure ()
      else
        let drained : Engine × Except ClientError Bool :=
          await (drainSid.run client push engine interest.subscription.sid)
        let nextEngine : Engine := drained.1
        let nextOutcome : Except ClientError Bool := drained.2
        let engine := nextEngine
        match nextOutcome with
        | .ok false => pure ()
        | .ok true =>
          let outcome := nextOutcome
          let running := false
        | .error error =>
          let outcome := nextOutcome
          let running := false
  return (engine, outcome)

/-- Drain every non-pull subscription's queue the engine's session currently
holds. -/
private def drainInterests (client : Client) (engine : Engine) :
    LeanIn.Task.Async (Engine × Except ClientError Bool) := do
  let push ← DispatchRoute.capture
  unwrapTask (drainInterestsFrom client push engine engine.session.interests)

/-- Offer one queued head to each ready pull subscription that has no delivery
in flight, at most one message per subscription per pump. The core session's
dequeue transition removes the head and advances the queue counters; the
accepted message stays in the pull mailbox until the caller takes it. -/
private async def pumpPullsFrom (client : Client)
    (route : DispatchRoute) (engine0 : Engine)
    (pulls0 : List PullEntry) : Engine := do
  let push : DispatchRoute := route
  let engine : Engine := engine0
  let pending : List PullEntry := pulls0
  let running : Bool := true
  while running do
    match pending with
    | [] =>
      let running := false
    | rawPull :: rest =>
      let pull : PullEntry := rawPull
      if engine.closed || engine.session.phase != .open then
        let running := false
      else
        let pending : List PullEntry := rest
        let ready : Bool :=
          await (LeanIn.Async.Machine.awaitOp push
            (LeanIn.Task.Async.ofIO
              (pull.state.atomically do
                let current ← get
                pure (!current.closed && current.announced && !current.inFlight))))
        if !ready then
          pure ()
        else
          let dequeued := Nats.Client.Session.dequeueInto engine.session pull.sid
          let session : Nats.Client.Session.State := dequeued.1
          let effects : List Nats.Client.Session.Effect := dequeued.2
          let delivered := effects.findSome? fun effect =>
            match effect with
            | .deliver sid msg => if sid == pull.sid then some msg else none
            | _ => none
          match delivered with
          | some rawMsg =>
            let msg : Nats.Msg := rawMsg
            let _marked : Unit :=
              await (LeanIn.Async.Machine.awaitOp push
                (LeanIn.Task.Async.ofIO
                  (pull.state.atomically do
                    let current ← get
                    set { current with inFlight := true })))
            let advanced : Engine := { engine with session := session }
            await (LeanIn.Async.Machine.awaitOp push (Mailbox.push pull.mailbox msg))
            let engine := advanced
          | none => pure ()
  return engine

/-- Drive every ready pull subscription once. -/
private def pumpPulls (client : Client) (engine : Engine) :
    LeanIn.Task.Async Engine := do
  let push ← DispatchRoute.capture
  unwrapTask (pumpPullsFrom client push engine engine.pulls)

/-- Feed one read to the owned session and carry out what it produced. The
result is the engine to keep and whether the client has ended.

The owner is the only caller, so nothing can run between the session being
consulted and its effects completing, and a read that arrives after the client
ended changes nothing. A terminal effect or a failed effect ends the client
through the shared finalizer; a loss enters recovery. A read that completes a
replacement's greeting replays the retained state before ordinary reads resume. -/
private def pumpStep (client : Client) (engine : Engine) (bytes : ByteArray) :
    LeanIn.Task.Async (Engine × Bool) := do
  if engine.closed then pure (engine, true)
  else
    match Nats.Client.Session.feed engine.session bytes with
    | .error error => do
      let (keeper, _) ← finishTerminal client engine engine
        (some (.handshake error)) engine.mailboxes
      pure (keeper, true)
    | .ok outcome =>
      -- Observe the advertised pool this read carried before the effect walk can
      -- settle a caller's flush waiter, so a flush whose PONG answers it is a
      -- valid pool-observation barrier. The guard avoids re-parsing/rebuilding on
      -- every ordinary read; greeting-phase observation still updates or clears
      -- advertised membership even when the carried list is unchanged.
      let engine ←
        if outcome.state.connection.connectUrls != engine.session.connection.connectUrls
            || engine.session.connection.phase == .awaitingInfo then
          let template := engine.attached.getD engine.selected
          LeanIn.Task.Async.ofIO
            (observeConnectUrls client engine
              outcome.state.connection.connectUrls template)
        else pure engine
      -- A read whose effects end in `reconnect` is a session-level request for
      -- a replacement — the parser's malformed remainder, a stale connection,
      -- or a retried authorization failure — and this client answers it
      -- terminally. The connection's own `flushClosed` effects report the
      -- flushes still pending at that loss, so those callers end with the
      -- client's cause; a flush the same read acknowledged left the pending set
      -- before the loss and is resolved from the difference instead.
      let refusal? :=
        outcome.effects.findSome? fun effect =>
          match effect with
          | .reconnect reason => some reason
          | _ => none
      let refusedFlushes :=
        outcome.effects.filterMap fun effect =>
          match effect with
          | .flushClosed id => some id
          | _ => none
      -- A refused connection reports every flush it still held; a refusal that
      -- keeps its connection (an authorization failure) reports none and leaves
      -- them in the advanced session, so the still-pending set is read from
      -- whichever of the two holds it. Any other flush this read carried was
      -- answered by its own `PONG`.
      let unacknowledged :=
        match outcome.state.connection.phase with
        | .awaitingInfo => refusedFlushes
        | _ => outcome.state.connection.pendingFlushes
      let flushClose :=
        match refusal? with
        | some reason => .protocol reason
        | none => .flushConnectionClosed
      match ← captureOutcome (executeEffectWalk flushClose (some client) engine.pulls
          engine.channel engine.mailboxes client.events engine.requests engine.flushes
          outcome.effects) with
      | .error error => do
        let (keeper, _) ← finishTerminal client engine engine (some error) engine.mailboxes
        pure (keeper, true)
      | .ok (.lost loss) => do
        let advanced := { engine with session := outcome.state }
        if refusal?.isSome then
          let push ← DispatchRoute.capture
          unwrapTask (resolveFlushWaiters () push unacknowledged advanced.flushes)
        else pure ()
        let keeper ← handleLost client advanced loss
        pure (keeper, keeper.closed)
      | .ok (.ended cause) => do
        let advanced := { engine with session := outcome.state }
        -- The terminal close clears the session's pending set, so the
        -- acknowledgement carried by the same read is recovered from the
        -- connection layer: its malformed-frame path keeps the connection's
        -- own pending flushes and drops the acknowledged number before the
        -- session reconciles the end.
        let pending? :=
          match Nats.Client.Inbound.feed engine.session.connection bytes with
          | .ok connectionOutcome => some connectionOutcome.state.pendingFlushes
          | .error _ => none
        match pending? with
        | some pending => do
          let push ← DispatchRoute.capture
          unwrapTask (resolveFlushWaiters () push pending advanced.flushes)
          let pruned ← LeanIn.Task.Async.ofIO (pruneWaiters advanced pending)
          let (keeper, _) ← finishTerminal client pruned pruned
            (cause.map ClientError.protocol) pruned.mailboxes
          pure (keeper, true)
        | none => do
          let (keeper, _) ← finishTerminal client advanced advanced
            (cause.map ClientError.protocol) advanced.mailboxes
          pure (keeper, true)
      | .ok .done => do
        let advanced := { engine with session := outcome.state }
        match ← drainInterests client advanced with
        | (keeper, .error _) => pure (keeper, true)
        | (drained, .ok ended) =>
          if ended then pure (drained, true)
          else do
            let keeper ← settleWaiters client drained
            if keeper.closed then pure (keeper, true)
            else if keeper.reconnecting
                && keeper.session.connection.phase == .connected then do
              let keeper ← completeReplacement client keeper
              pure (keeper, keeper.closed)
            else do
              let keeper ← pumpPulls client keeper
              pure (keeper, keeper.closed)

/-- End the owner after the client has ended: close the queue, answer the
commands that were already accepted against the closed engine, and return.

Closing before the drain is what makes the handover exact: a command the queue
accepted before the close is buffered and is answered here, while one sent after
it is refused to its sender, which answers from the client's latched result. The
closed engine turns every transition into the terminal refusal (or, for `close`,
into the recorded release outcome), so nothing writes to the wire and nothing
outlives the end. The owner then stops, so an ended client keeps no carrier task
and no session state alive behind its queue. -/
private async def finishOwner (client : Client)
    (route : DispatchRoute) (engine0 : Engine) : Unit := do
  let push : DispatchRoute := route
  let engine : Engine := engine0
  let running : Bool := true
  while running do
    await (LeanIn.Async.Machine.awaitOp push (OwnerChannel.close client.owner))
    let received : LeanIn.Task.Sync.RecvResult OwnerEvent :=
      await (LeanIn.Async.Machine.awaitOp push (OwnerChannel.recv client.owner))
    match received with
    | .closed =>
      let running := false
    | .empty =>
      throw (IO.userError
        "Client.finishOwner: a blocking receive reported an empty closed queue")
    | .value rawEvent =>
      let event : OwnerEvent := rawEvent
      match event with
      | .command rawCommand =>
        let command : OwnerCommand := rawCommand
        let keeper : Engine :=
          await (LeanIn.Async.Machine.awaitOp push (command.run engine))
        let engine := keeper
      | .bytes _ _ => pure ()
      | .lost _ _ => pure ()
      | .retryDue _ => pure ()
      | .greetingDeadline _ => pure ()
  return ()

/-- Run the compiled owner-queue drain on the plain task channel. -/
private def finishOwnerTask (client : Client) (engine : Engine) :
    LeanIn.Task.Async Unit := do
  let push ← DispatchRoute.capture
  unwrapTask (finishOwner client push engine)

/-- Run one caller transition against the owned engine.

The session decides on the engine the owner holds; the transition's effects then
run in order, and the advanced session state, any waiter the transition
registered and any new mailbox are the engine the owner keeps. Because this runs
in the owner's step, no read can be applied between a transition's effects and no
later command can overtake them; a refused command carries no effect and changes
nothing. A failed effect or a terminal effect ends the client after the queue it
already handed over, and the result is the engine to keep together with, on the
right, the caller's result or the failure that ended the client.

`after` runs once the advanced state is recorded and the queues are drained. It
also runs when a later queued delivery ended the client: a command that owns a
resource — a withdrawn subscription's mailbox — must still release it even
though the terminal finalizer already ended the client. It only ends that
resource; it never writes to the wire. -/
private def applyTransition {α : Type} (client : Client) (engine : Engine)
    (act : Engine →
      Except Nats.Client.Session.CommandError
        (α × Engine × List Nats.Client.Session.Effect))
    (after : Engine → LeanIn.Task.Async Unit := fun _ => pure ()) :
    LeanIn.Task.Async (Engine × Except ClientError α) := do
  if engine.closed then pure (engine, .error (terminalRefusal engine))
  else
    match act engine with
    | .error error => pure (engine, .error (.command error))
    | .ok (value, next, effects) =>
      match ← captureOutcome (executeEffects (some client) next.pulls next.channel
          next.mailboxes client.events next.requests next.flushes effects) with
      | .error error => do
        -- The transition may have removed a mailbox from the routing registry
        -- already (a withdrawal), so the failure path ends every mailbox that
        -- existed before it as well; a repeated end is harmless. The session
        -- advance is not kept because its effects did not complete.
        let (keeper, _) ← finishTerminal client engine next (some error)
          (engine.mailboxes ++ next.mailboxes)
        pure (keeper, .error error)
      | .ok (.lost loss) => do
        -- The client stays live when the loss is retryable: the transition's
        -- state is kept, the caller learns the loss, and recovery starts.
        let keeper ← handleLost client next loss
        after keeper
        pure (keeper, .error (lossCause loss))
      | .ok (.ended cause) => do
        let (keeper, _) ← finishTerminal client next next
          (cause.map ClientError.protocol) next.mailboxes
        pure (keeper, .ok value)
      | .ok .done => do
        match ← drainInterests client next with
        | (keeper, .error error) => do
          after keeper
          pure (keeper, .error error)
        | (drained, .ok ended) =>
          if ended then do
            after drained
            pure (drained, .ok value)
          else do
            let keeper ← settleWaiters client drained
            let keeper ← pumpPulls client keeper
            after keeper
            pure (keeper, .ok value)

/-- Apply one request's elapsed deadline inside the owner's serialized
transition. The session settles only the handle it is given, and a handle that
already settled is a no-op, so the timer can never take another request's
outcome. -/
private def applyRequestTimeout (client : Client) (engine : Engine) (handle : Nat) :
    LeanIn.Task.Async Engine := do
  if engine.closed then pure engine
  else
    let timed := Nats.Client.Session.onTimeout engine.session handle
    let next := { engine with session := timed.state }
    match ← captureOutcome (executeEffects (some client) next.pulls next.channel
        next.mailboxes client.events next.requests next.flushes timed.effects) with
    | .error error => do
      let (keeper, _) ← finishTerminal client engine next (some error) engine.mailboxes
      pure keeper
    | .ok (.lost loss) => handleLost client next loss
    | .ok (.ended cause) => do
      let (keeper, _) ← finishTerminal client next next
        (cause.map ClientError.protocol) next.mailboxes
      pure keeper
    | .ok .done => settleWaiters client next

/-- Apply the drain deadline inside the same serialized transition: the session
closes cleanly once while draining, so a server that stopped answering cannot
hold the close forever. -/
private def applyDrainDeadline (client : Client) (engine : Engine) :
    LeanIn.Task.Async Engine := do
  if engine.closed then pure engine
  else
    let ended := Nats.Client.Session.onDrainDeadline engine.session
    let next := { engine with session := ended.state }
    match ← captureOutcome (executeEffects (some client) next.pulls next.channel
        next.mailboxes client.events next.requests next.flushes ended.effects) with
    | .error error => do
      let (keeper, _) ← finishTerminal client engine next (some error) engine.mailboxes
      pure keeper
    | .ok (.lost loss) => handleLost client next loss
    | .ok (.ended cause) => do
      let (keeper, _) ← finishTerminal client next next
        (cause.map ClientError.protocol) next.mailboxes
      pure keeper
    | .ok .done => pure next

/-- Apply one public flush call's elapsed deadline inside the owner's serialized
transition. Only that call's waiter is answered with `flushTimeout` and removed
from the callers' list; the protocol's flush number stays in the session's
pending set until its own `PONG` or the client's end. Running in the owner
serialises this against the acknowledgement, close and end transitions, so
whichever runs first answers the call and the other finds no waiter. A waiter
already answered or removed is left alone. -/
private def applyFlushTimeout (engine : Engine) (id timeoutMs : Nat) :
    LeanIn.Task.Async Engine := do
  let expired? ← LeanIn.Task.Async.ofIO do
    match engine.flushes.find? (fun waiter => waiter.id == id) with
    | none => pure none
    | some waiter =>
      if ← ResultCell.resolved waiter.cell then pure none
      else
        pure (some (waiter,
          { engine with
              flushes := engine.flushes.filter (fun candidate => candidate.id != id) }))
  match expired? with
  | none => pure engine
  | some (waiter, keeper) => do
    ResultCell.offer waiter.cell (.error (.flushTimeout timeoutMs))
    pure keeper

/-! ## The public operations -/

namespace Client

/-- Read the greeting when its budget starts only after establishment.

The budget starts when this runs, which is after the channel dial has returned,
so it does not cover the channel's establishment work. `clock` is the caller's
optional override or the production live clock, and it is the only deadline in
`start` that reads it. -/
private def awaitWebSocketGreeting (config : Config) (clock : LeanIn.Runtime.Clock)
    (channel : Channel) (events : Mailbox Nats.Event)
    (initial : Nats.Client.Session.State) :
    LeanIn.Task.EAsync ClientError Nats.Client.Session.State := do
  match ← withinIsolated clock config.connectTimeoutMs
      (awaitGreetingOp channel events initial) with
  | none => throw (.connectTimeout config.connectTimeoutMs)
  | some state => pure state

/-- The initial establishment handshake over an already-set-up channel: the
greeting read under the route's budget, the post-`CONNECT` flush `PING` and
its `PONG`. A clean result is the established session state; every failure is
the client's typed establishment cause. -/
private def establishInitialSession (client : Client) (setup : EpisodeSetup)
    (channel : Channel) :
    LeanIn.Task.EAsync ClientError Nats.Client.Session.State := do
  StartSeam.afterChannelOpen
  let config := client.config
  let events := client.events
  let initial := initialState config (endpointTlsEstablished setup.endpoint)
  let state ←
    match setup.endpoint with
    | .tcp _ _ _ =>
      match ← within setup.clock (← remainingMs setup.deadline)
          (awaitGreetingOp channel events initial) with
      | none => throw (.connectTimeout config.connectTimeoutMs)
      | some state => pure state
    | .ws _ _ _ _ =>
      awaitWebSocketGreeting config setup.greetingClock channel events initial
    | .wss _ _ _ _ _ =>
      awaitWebSocketGreeting config setup.greetingClock channel events initial
    | .tls _ _ _ _ => awaitGreetingOp channel events initial
  match Nats.Connection.flush state.connection with
  | .error reason => throw (.command (.connection reason))
  | .ok flushed =>
    let absorbed := Nats.Client.Session.absorb state flushed none
    match ← captureAs (executeEffects none [] (some channel) [] events [] []
        absorbed.effects) with
    | .error error => throw error
    | .ok (.ended cause) => throw (terminalFailure cause)
    | .ok (.lost (.carrier error)) => throw error
    | .ok (.lost (.session reason)) => throw (.protocol reason)
    | .ok .done =>
      let pongWait ←
        match setup.endpoint with
        | .ws _ _ _ _ | .wss _ _ _ _ _ =>
          withinIsolated setup.clock config.connectTimeoutMs
            (awaitPongOp channel events absorbed.state)
        | _ =>
          within setup.clock config.connectTimeoutMs
            (awaitPongOp channel events absorbed.state)
      match pongWait with
      | none => throw (.connectTimeout config.connectTimeoutMs)
      | some state => pure state

/-- Attach a freshly set-up episode's channel to the retained engine and return
the epoch its reader and greeting deadline use: the initial episode keeps the
starting epoch, a replacement advances it. -/
private def prepareEpisode (client : Client) (engineCell : EngineCell)
    (setup : EpisodeSetup) (channel : Channel) :
    LeanIn.Task.Async (Except ClientError (Option Nat)) := do
  if setup.initial then
    match ← captureOutcome (establishInitialSession client setup channel) with
    | .error error => pure (.error error)
    | .ok state =>
      let engine ← LeanIn.Task.Async.ofIO (engineCell.read)
      let attachedEngine := { engine with attached := some setup.endpoint }
      let observed ← LeanIn.Task.Async.ofIO
        (observeConnectUrls client attachedEngine state.connection.connectUrls
          setup.endpoint)
      let next := { observed with session := state, channel := some channel }
      LeanIn.Task.Async.ofIO (engineCell.write next)
      LeanIn.Task.Async.ofIO (Client.setTlsFacts client
        (endpointTlsFacts? setup.endpoint))
      match setup.ready with
      | some ready => ResultCell.offer ready (.ok ())
      | none => pure ()
      pure (.ok (some next.epoch))
  else do
    let epoch? ← attachReplacementEngine client engineCell setup.attempt setup.endpoint
      channel
    pure (.ok epoch?)

/-- The next owner step for an engine already persisted to its cell. -/
private def episodeStepAfter (client : Client) (engine : Engine) :
    LeanIn.Task.Async EpisodeStep := do
  if engine.closed then pure .finished
  else
    let redial ← LeanIn.Task.Async.ofIO
      (client.control.atomically do pure (← get).redialRequested)
    if redial then pure .redial else pure .proceed

/-- Process one owner event inside an active connection episode: a public
command's transition, bytes the reader returned, a connection loss, or a
greeting deadline. The advanced engine is persisted in the cell; the returned
step tells the episode body whether to keep owning the connection, exit for
terminal cleanup, or exit to redial. -/
private def processEpisodeEvent (client : Client) (engineCell : EngineCell)
    (event : OwnerEvent) : LeanIn.Task.Async EpisodeStep := do
  let engine ← LeanIn.Task.Async.ofIO (engineCell.read)
  match event with
  | .command command =>
    let keeper ← command.run engine
    LeanIn.Task.Async.ofIO (engineCell.write keeper)
    episodeStepAfter client keeper
  | .bytes epoch bytes =>
    if engine.closed || epoch != engine.epoch then pure .proceed
    else do
      let (keeper, _) ← pumpStep client engine bytes
      LeanIn.Task.Async.ofIO (engineCell.write keeper)
      episodeStepAfter client keeper
  | .lost epoch loss =>
    if engine.closed || epoch != engine.epoch then pure .proceed
    else do
      let keeper ← handleLost client engine loss
      LeanIn.Task.Async.ofIO (engineCell.write keeper)
      episodeStepAfter client keeper
  | .greetingDeadline epoch =>
    if engine.closed || !engine.reconnecting || epoch != engine.epoch then pure .proceed
    else if engine.session.connection.phase == .connected then pure .proceed
    else do
      let keeper ← attemptFailedNow client engine
        (.connectTimeout client.config.connectTimeoutMs)
      LeanIn.Task.Async.ofIO (engineCell.write keeper)
      episodeStepAfter client keeper
  | .retryDue _ => pure .proceed

/-- Start the replacement's greeting deadline task when the episode is a
replacement; the initial episode's greeting budget is enforced in its handshake. -/
private def startGreetingDeadlineOp (setup : EpisodeSetup) (client : Client)
    (epoch : Nat) : LeanIn.Task.Async Unit :=
  if setup.initial then pure ()
  else LeanIn.Task.background (greetingDeadline client epoch)

/-- The marker error a connection episode reports when it ends through the
pinned body's `.lost` arm to request a redial. -/
private def connectionRedialMarker : String :=
  "Nats transport: connection episode ended for redial"

/-- One reader turn: the outcome of checking the terminal latch, reading one
carrier chunk and handling it through the seams. -/
private inductive ReaderTurn where
  | stop
  | more (carried : ByteArray)

private def readerTurn (client : Client) (epoch : Nat) (channel : Channel)
    (carried : ByteArray) : LeanIn.Task.Async ReaderTurn := do
  if ← terminalLatched client then pure .stop
  else
    match ← readChannelChunk channel with
    | .error error =>
      let _sent ← sendOwnerEvent client (.lost epoch (.carrier (.transport error)))
      pure .stop
    | .ok none =>
      pure .stop
    | .ok (some none) =>
      let _sent ← sendOwnerEvent client (.lost epoch (.carrier .peerClosed))
      pure .stop
    | .ok (some (some bytes)) =>
      let next ← readerProcessChunk client epoch carried bytes
      pure (.more next)

/-- One reader turn driven through the captured dispatch route. -/
private async def readerTurnMachine (route : DispatchRoute) (client : Client)
    (epoch : Nat) (channel : Channel) (carried : ByteArray) : ReaderTurn := do
  let push : DispatchRoute := route
  let turn : ReaderTurn :=
    await (LeanIn.Async.Machine.awaitOp push (readerTurn client epoch channel carried))
  return turn

/-- The compiled pinned-body reader machine of one connection episode: it reads
one carrier chunk at a time through the owner-lane machine awaits, hands it to
the owning carrier through the C4/C11 seams, and reports end of stream or a
carrier failure as a loss tagged with its epoch. -/
private async def connectionReader (c : LeanIn.Runtime.PinnedConn)
    (push : LeanIn.Task.Item → BaseIO Unit) (client : Client) (epoch : Nat)
    (channel : Channel) : Unit := do
  let route : DispatchRoute :=
    await (LeanIn.Async.Machine.awaitOp push (DispatchRoute.capture))
  let carried : ByteArray := ByteArray.empty
  let running : Bool := true
  while running do
    let turn : ReaderTurn :=
      await (readerTurnMachine.run route client epoch channel carried)
    match turn with
    | .stop => let running := false
    | .more next => let carried := next
  return ()

/-- The compiled non-PinnedConn reader machine for a WebSocket episode. It runs
on the same worker lane as the owner machine, uses its captured dispatch route
for every await, and stays parked in the carrier read between chunks, handing
one chunk at a time to the owner. Its carrier read is the channel's view read
over `WebSocketLeanin` with the channel stop and no deadline, so a stop cancels
the receive without consuming a byte and the next connected read resumes from
the retained suffix. -/
private async def wsConnectionReader (route : DispatchRoute) (client : Client)
    (epoch : Nat) (channel : Channel) : Unit := do
  let carried : ByteArray := ByteArray.empty
  let running : Bool := true
  while running do
    let turn : ReaderTurn :=
      await (LeanIn.Async.Machine.awaitOp route (readerTurn client epoch channel carried))
    match turn with
    | .stop => let running := false
    | .more next => let carried := next
  return ()

/-- One owner turn: the wait on the owner queue together with the event's
transition, or the queue's end or impossible empty report. -/
private inductive OwnerTurn where
  | closed
  | empty
  | step (step : EpisodeStep)

private def ownerTurn (client : Client) (engineCell : EngineCell) :
    LeanIn.Task.Async OwnerTurn := do
  match ← OwnerChannel.recv client.owner with
  | .closed => pure .closed
  | .empty => pure .empty
  | .value event => do
    let step ← processEpisodeEvent client engineCell event
    pure (.step step)

/-- One owner turn driven through the captured dispatch route. -/
private async def ownerTurnMachine (route : DispatchRoute) (client : Client)
    (engineCell : EngineCell) : OwnerTurn := do
  let push : DispatchRoute := route
  let turn : OwnerTurn :=
    await (LeanIn.Async.Machine.awaitOp push (ownerTurn client engineCell))
  return turn

/-- The compiled pinned-body connection machine run as the long-lived
`Runtime.connectPinned` body for one connection episode. It sets up the carrier
over its `PinnedConn`, performs the initial handshake or attaches a replacement,
spawns the compiled reader, and owns the connection for its lifetime by
consuming owner events — public commands, session reads and their effect walk,
subscriptions, pending request/reply and flush state, and local handler
dispatch — until the client ends or recovery requests a redial. -/
private async def connectionBody (c : LeanIn.Runtime.PinnedConn)
    (push : LeanIn.Task.Item → BaseIO Unit) (client : Client)
    (engineCell : EngineCell) (setup : EpisodeSetup) (record : EpisodeRecord) :
    Unit := do
  let route : DispatchRoute :=
    await (LeanIn.Async.Machine.awaitOp push (DispatchRoute.capture))
  let bridge : Bridge :=
    await (LeanIn.Async.Machine.awaitOp push
      (LeanIn.Task.Async.ofIO (Bridge.new c push)))
  let setupResult : Except Channel.Error Channel :=
    await (LeanIn.Async.Machine.awaitOp push (Channel.setupEpisodeChannel setup bridge))
  match setupResult with
  | .error error0 =>
    let error : Channel.Error := error0
    let _set : Unit :=
      await (LeanIn.Async.Machine.awaitOp push
        (LeanIn.Task.Async.ofIO (record.write (.setupFailed error))))
    return ()
  | .ok channel0 =>
    let channel : Channel := channel0
    let prepared : Except ClientError (Option Nat) :=
      await (LeanIn.Async.Machine.awaitOp push
        (prepareEpisode client engineCell setup channel))
    match prepared with
    | .error error0 =>
      let error : ClientError := error0
      let _set : Unit :=
        await (LeanIn.Async.Machine.awaitOp push
          (LeanIn.Task.Async.ofIO (record.write (.initialHandshakeFailed error))))
      return ()
    | .ok none =>
      let _set : Unit :=
        await (LeanIn.Async.Machine.awaitOp push
          (LeanIn.Task.Async.ofIO (record.write .terminalClosed)))
      return ()
    | .ok (some epoch0) =>
      let epoch : Nat := epoch0
      let _readerCell : LeanIn.Runtime.RawCell (Except IO.Error Unit) :=
        await (connectionReader.spawn push c push client epoch channel)
      let _greeting : Unit :=
        await (LeanIn.Async.Machine.awaitOp push
          (startGreetingDeadlineOp setup client epoch))
      let running : Bool := true
      while running do
        let turn : OwnerTurn :=
          await (ownerTurnMachine.run route client engineCell)
        match turn with
        | .closed =>
          let _set : Unit :=
            await (LeanIn.Async.Machine.awaitOp push
              (LeanIn.Task.Async.ofIO (record.write .terminalClosed)))
          let running := false
        | .empty =>
          throw (IO.userError
            "Client.connectionBody: a blocking receive reported an empty open queue")
        | .step step0 =>
          let step : EpisodeStep := step0
          match step with
          | .proceed => pure ()
          | .finished =>
            let _set : Unit :=
              await (LeanIn.Async.Machine.awaitOp push
                (LeanIn.Task.Async.ofIO (record.write .terminalClosed)))
            let running := false
          | .redial =>
            let _set : Unit :=
              await (LeanIn.Async.Machine.awaitOp push
                (LeanIn.Task.Async.ofIO (record.write .redial)))
            throw (IO.userError connectionRedialMarker)
      return ()

/-- The close-failure text an episode reports when its WebSocket owner machine
cannot release its channel. -/
private def channelOperationErrorText : OperationError → String
  | .transport error =>
      match error with
      | .connect message => message
      | .dns message => message
      | .deadline => "the deadline expired"
      | .cancelled => "the operation was cancelled"
      | .busy => "the client was already busy"
      | .closed => "the connection was already closed"
      | .io message => message
  | .websocket error => WebSocketError.describe error

/-- The compiled non-PinnedConn connection machine for a `ws://`/`wss://`
episode. It runs on the connection owner lane with its captured dispatch route,
dialing the worker's pinned `WebSocketLeanin` connection through
`setupWebSocketChannel` (no `Runtime.connectPinned` and no second connection),
performs the initial handshake or attaches a replacement, spawns the compiled
`wsConnectionReader` on the same worker lane, and owns the connection for its
lifetime by consuming owner events. On exit it releases the channel through the
adapter's ordered close. -/
private async def wsConnectionBody (push : LeanIn.Task.Item → BaseIO Unit)
    (route : DispatchRoute) (client : Client) (engineCell : EngineCell)
    (setup : EpisodeSetup) (record : EpisodeRecord) : Unit := do
  let setupResult : Except Channel.Error Channel :=
    await (LeanIn.Async.Machine.awaitOp route (Channel.setupWebSocketChannel setup))
  match setupResult with
  | .error error0 =>
      let error : Channel.Error := error0
      let _set : Unit :=
        await (LeanIn.Async.Machine.awaitOp route
          (LeanIn.Task.Async.ofIO (record.write (.setupFailed error))))
      return ()
  | .ok channel0 =>
      let channel : Channel := channel0
      let prepared : Except ClientError (Option Nat) :=
        await (LeanIn.Async.Machine.awaitOp route
          (prepareEpisode client engineCell setup channel))
      match prepared with
      | .error error0 =>
          let error : ClientError := error0
          let _set : Unit :=
            await (LeanIn.Async.Machine.awaitOp route
              (LeanIn.Task.Async.ofIO (record.write (.initialHandshakeFailed error))))
          let closed : Except OperationError Unit :=
            await (LeanIn.Async.Machine.awaitOp route (Channel.abort channel))
          match closed with
          | .ok () => return ()
          | .error error =>
              throw (IO.userError s!"Channel.abort failed: {channelOperationErrorText error}")
      | .ok none =>
          let _set : Unit :=
            await (LeanIn.Async.Machine.awaitOp route
              (LeanIn.Task.Async.ofIO (record.write .terminalClosed)))
          let closed : Except OperationError Unit :=
            await (LeanIn.Async.Machine.awaitOp route (Channel.abort channel))
          match closed with
          | .ok () => return ()
          | .error error =>
              throw (IO.userError s!"Channel.abort failed: {channelOperationErrorText error}")
      | .ok (some epoch0) =>
          let epoch : Nat := epoch0
          let readerRoute : DispatchRoute :=
            await (LeanIn.Async.Machine.awaitOp route (DispatchRoute.capture))
          let _readerCell : LeanIn.Runtime.RawCell (Except IO.Error Unit) :=
            await (wsConnectionReader.spawn push readerRoute client epoch channel)
          let _greeting : Unit :=
            await (LeanIn.Async.Machine.awaitOp route
              (startGreetingDeadlineOp setup client epoch))
          let running : Bool := true
          while running do
            let turn : OwnerTurn :=
              await (LeanIn.Async.Machine.awaitOp route (ownerTurn client engineCell))
            match turn with
            | .closed =>
                let _set : Unit :=
                  await (LeanIn.Async.Machine.awaitOp route
                    (LeanIn.Task.Async.ofIO (record.write .terminalClosed)))
                let running := false
            | .empty =>
                throw (IO.userError
                  "Client.wsConnectionBody: a blocking receive reported an empty open queue")
            | .step step0 =>
                let step : EpisodeStep := step0
                match step with
                | .proceed => pure ()
                | .finished =>
                    let _set : Unit :=
                      await (LeanIn.Async.Machine.awaitOp route
                        (LeanIn.Task.Async.ofIO (record.write .terminalClosed)))
                    let running := false
                | .redial =>
                    let _set : Unit :=
                      await (LeanIn.Async.Machine.awaitOp route
                        (LeanIn.Task.Async.ofIO (record.write .redial)))
                    let _closed : Except OperationError Unit :=
                      await (LeanIn.Async.Machine.awaitOp route (Channel.abort channel))
                    throw (IO.userError connectionRedialMarker)
          let closed : Except OperationError Unit :=
            await (LeanIn.Async.Machine.awaitOp route (Channel.close channel))
          match closed with
          | .ok () => return ()
          | .error error =>
              throw (IO.userError s!"Channel.close failed: {channelOperationErrorText error}")

/-- How one dial-and-episode attempt ended: carrier setup failed before a body
existed, or the body ran and the connect route reported its close outcome. -/
private inductive EpisodeRun where
  | setupFailed (error : Channel.Error)
  | bodyCompleted (closeError? : Option IO.Error)

/-- Run one episode: `tcp`/`tls` dial through `Runtime.connectPinned` with the
compiled `PinnedConn` connection body, while `ws`/`wss` spawn the compiled
non-PinnedConn owner machine on the worker lane (inheriting its owner-stop
identity and dispatch route), which dials the worker's pinned `WebSocketLeanin`
connection through `setupWebSocketChannel`. -/
private def runEpisode {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (client : Client) (engineCell : EngineCell) (setup : EpisodeSetup)
    (record : EpisodeRecord) : LeanIn.Task.Async EpisodeRun := do
  match validateEndpointConfig setup.endpoint with
  | .error error => pure (.setupFailed (.tls error))
  | .ok () =>
    match setup.endpoint with
    | .ws _ _ _ _ | .wss _ _ _ _ _ =>
        let push : LeanIn.Task.Item → BaseIO Unit :=
          fun item => LeanIn.Sched.Executor.pushPinnedRaw e (clientLane client).worker item
        let route ← DispatchRoute.capture
        let handle ← LeanIn.Task.Async.spawn
          (wsConnectionBody push route client engineCell setup record)
        match ← LeanIn.Task.Async.await handle with
        | .ok () => pure (.bodyCompleted none)
        | .error cause => pure (.bodyCompleted (some cause))
    | .tcp _ _ _ | .tls _ _ _ _ => do
        let (host, port) := Channel.endpointHostPort setup.endpoint
        match ← captureOutcome (LeanIn.Net.Resolver.default.resolveUntracked host port.toNat) with
        | .error (failure, _) =>
          pure (.setupFailed (.connect (resolveFailureToNet failure)))
        | .ok (records, _) =>
          match records[0]? with
          | none =>
            pure (.setupFailed (.connect (.dns s!"the resolver returned no address for {host}")))
          | some record0 =>
            let address := record0.address
            let push : LeanIn.Task.Item → BaseIO Unit :=
              fun item => LeanIn.Sched.Executor.pushPinnedRaw e (clientLane client).worker item
            let body : LeanIn.Runtime.PinnedConn → LeanIn.Runtime.Pinned (Except IO.Error Unit) :=
              fun pc => (LeanIn.Runtime.PinnedConn.route pc).run
                (fun c => connectionBody c push client engineCell setup record)
            let outcome ← (LeanIn.Runtime.connectPinned e address setup.timeoutMs.toUInt32 body :
              LeanIn.Task.Async
                (Except LeanIn.Runtime.Io.ConnectFailure (LeanIn.Runtime.PinnedBodyExit Unit)))
            match outcome with
            | .error failure => pure (.setupFailed (.connect (connectFailureToNet failure)))
            | .ok (.done _) => pure (.bodyCompleted none)
            | .ok (.lost cause) => pure (.bodyCompleted (some cause))

/-- Whether a failed start may be retried: a greeting that demands a credential
none was supplied for and a WebSocket protocol, text or bounds refusal cannot
be repaired by dialing the same endpoint again, so they are terminal; every
other establishment failure is the kind a listener that is not up yet produces. -/
private def initialRetryEligible : ClientError → Bool
  | .handshake .authRequired => false
  | .tls .insecureSkipVerify => false
  | .tls .clientIdentityPair => false
  | .tls .invalidServerName => false
  | .transport (.websocket (.transport _)) => true
  | .transport (.websocket _) => false
  | .protocol _ => false
  | .cleanupFailed primary _ => initialRetryEligible primary
  | _ => true

/-- Enter the initial-retry state for a retry-eligible first failure: select the
next known seed after the failed initial endpoint, announce attempt 1, schedule
its retry wait, and resolve the start's ready cell so the caller receives a live
client. -/
private def enterInitialRetry (client : Client) (engineCell : EngineCell)
    (ready : ResultCell (Except ClientError Unit)) (error : ClientError) :
    LeanIn.Task.Async Unit := do
  let base := initialEngine client.config (initialState client.config false)
  let chosen := selectNextEndpoint base client.config.endpoint
  let engine : Engine := { chosen with reconnecting := true, attempt := 1 }
  LeanIn.Task.Async.ofIO (engineCell.write engine)
  LeanIn.Task.Async.ofIO (Client.syncRouteState client engine)
  pushEvent client (.reconnecting 1 error)
  LeanIn.Task.background (recoveryDriver client engine.selected 1)
  ResultCell.offer ready (.ok ())

/-- One replacement episode: build a fresh setup for the attempt, run the
compiled episode body through `Runtime.connectPinned`, then either finish the
client or schedule the next retry. Returns `true` once the client has reached
its terminal end and been drained. -/
private def runReplacementEpisode {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (client : Client) (engineCell : EngineCell) (attempt : Nat) :
    LeanIn.Task.Async Bool := do
  let config := client.config
  let engine0 ← LeanIn.Task.Async.ofIO (engineCell.read)
  let selected := engine0.selected
  let hooks ← LeanIn.Task.Async.ofIO LeanIn.Runtime.Hooks.new
  let clock := LeanIn.Runtime.Clock.live hooks
  let prefaceDeadlineMs ←
    match selected with
    | .tls _ _ _ _ => do
      let started ← LeanIn.Task.Async.ofIO client.recoveryClock.nowMs
      pure (some (started + config.connectTimeoutMs) : Option Nat)
    | _ => pure (none : Option Nat)
  let setup : EpisodeSetup :=
    { endpoint := selected
      timeoutMs := config.connectTimeoutMs
      readSize := Channel.endpointReadSize selected
      prefaceDeadlineMs
      initial := false
      attempt
      deadline := 0
      hooks
      clock
      greetingClock := clock
      ready := none }
  let record ← LeanIn.Task.Async.ofIO EpisodeRecord.new
  LeanIn.Task.Async.ofIO (clearRedialRequest client)
  match ← runEpisode e client engineCell setup record with
  | .setupFailed error =>
    let engine ← LeanIn.Task.Async.ofIO (engineCell.read)
    let mapped := channelErrorToClient selected error
    let keeper ← attemptFailedNow client engine mapped
    LeanIn.Task.Async.ofIO (engineCell.write keeper)
    if keeper.closed then do
      completeTerminal client keeper none
      finishOwnerTask client keeper
      pure true
    else do
      LeanIn.Task.Async.ofIO (clearRedialRequest client)
      LeanIn.Task.background (recoveryDriver client keeper.selected keeper.attempt)
      pure false
  | .bodyCompleted closeError? =>
    let report? ← LeanIn.Task.Async.ofIO (EpisodeRecord.read record)
    let engine ← LeanIn.Task.Async.ofIO (engineCell.read)
    match report? with
    | some (.setupFailed error) =>
      let mapped := channelErrorToClient selected error
      let keeper ← attemptFailedNow client engine mapped
      LeanIn.Task.Async.ofIO (engineCell.write keeper)
      if keeper.closed then do
        completeTerminal client keeper none
        finishOwnerTask client keeper
        pure true
      else do
        LeanIn.Task.Async.ofIO (clearRedialRequest client)
        LeanIn.Task.background (recoveryDriver client keeper.selected keeper.attempt)
        pure false
    | some .terminalClosed =>
      completeTerminal client engine closeError?
      finishOwnerTask client engine
      pure true
    | some .redial =>
      LeanIn.Task.Async.ofIO (clearRedialRequest client)
      LeanIn.Task.background (recoveryDriver client engine.selected engine.attempt)
      pure false
    | some (.initialHandshakeFailed _) =>
      completeTerminal client engine closeError?
      finishOwnerTask client engine
      pure true
    | none =>
      let engine ← latchUnrecordedBodyEnd client engine closeError?
      LeanIn.Task.Async.ofIO (engineCell.write engine)
      completeTerminal client engine closeError?
      finishOwnerTask client engine
      pure true

/-- The outer connection loop on the worker lane: with no episode active it
owns the owner queue for public commands and retry events, dials one
`Runtime.connectPinned` episode per recovery attempt, consumes the typed
`PinnedBodyExit`, and ends the client through phase-two cleanup and the queue
drain. -/
private partial def clientDriverLoop {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (client : Client) (engineCell : EngineCell) : LeanIn.Task.Async Unit := do
  match ← OwnerChannel.recv client.owner with
  | .closed => pure ()
  | .empty =>
    LeanIn.Task.Async.ofIO
      (throw (IO.userError
        "Client.clientDriverLoop: a blocking receive reported an empty open queue"))
  | .value event =>
    match event with
    | .command command =>
      let engine ← LeanIn.Task.Async.ofIO (engineCell.read)
      let keeper ← command.run engine
      LeanIn.Task.Async.ofIO (engineCell.write keeper)
      if keeper.closed then do
        completeTerminal client keeper none
        finishOwnerTask client keeper
        pure ()
      else do
        let redial ← LeanIn.Task.Async.ofIO (takeRedialRequest client)
        if redial then
          LeanIn.Task.background (recoveryDriver client keeper.selected keeper.attempt)
        clientDriverLoop e client engineCell
    | .retryDue attempt =>
      let engine ← LeanIn.Task.Async.ofIO (engineCell.read)
      if engine.closed || !engine.reconnecting || engine.attempt != attempt then
        clientDriverLoop e client engineCell
      else do
        let finished ← runReplacementEpisode e client engineCell attempt
        if finished then pure () else clientDriverLoop e client engineCell
    | .lost epoch loss =>
      let engine ← LeanIn.Task.Async.ofIO (engineCell.read)
      if engine.closed || epoch != engine.epoch then
        clientDriverLoop e client engineCell
      else do
        let keeper ← handleLost client engine loss
        LeanIn.Task.Async.ofIO (engineCell.write keeper)
        if keeper.closed then do
          completeTerminal client keeper none
          finishOwnerTask client keeper
          pure ()
        else do
          let redial ← LeanIn.Task.Async.ofIO (takeRedialRequest client)
          if redial then
            LeanIn.Task.background (recoveryDriver client keeper.selected keeper.attempt)
          clientDriverLoop e client engineCell
    | .bytes _ _ => clientDriverLoop e client engineCell
    | .greetingDeadline _ => clientDriverLoop e client engineCell

/-- The initial episode on the worker lane: dial the initial endpoint through
`Runtime.connectPinned`, settle the start's ready cell, and hand off to the
connection loop. A retry-eligible first failure with `retryOnFailedConnect`
returns a live client in the retry state instead. -/
private def clientDriverStart {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (client : Client) (engineCell : EngineCell)
    (ready : ResultCell (Except ClientError Unit))
    (greetingClockOverride : Option LeanIn.Runtime.Clock) :
    LeanIn.Task.Async Unit := do
  let config := client.config
  let deadline ←
    match config.endpoint with
    | .tcp _ _ _ => do
      let started ← LeanIn.Task.Async.ofIO IO.monoMsNow
      pure (started + config.connectTimeoutMs)
    | .tls _ _ _ _ => do
      let started ← LeanIn.Task.Async.ofIO IO.monoMsNow
      pure (started + config.connectTimeoutMs)
    | .ws _ _ _ _ => pure 0
    | .wss _ _ _ _ _ => pure 0
  let hooks ← LeanIn.Task.Async.ofIO LeanIn.Runtime.Hooks.new
  let clock := LeanIn.Runtime.Clock.live hooks
  let greetingClock := greetingClockOverride.getD clock
  let prefaceDeadlineMs ←
    match config.endpoint with
    | .tls _ _ _ _ => pure (some deadline)
    | _ => pure (none : Option Nat)
  let setup : EpisodeSetup :=
    { endpoint := config.endpoint
      timeoutMs := config.connectTimeoutMs
      readSize := Channel.endpointReadSize config.endpoint
      prefaceDeadlineMs
      initial := true
      attempt := 0
      deadline
      hooks
      clock
      greetingClock
      ready := some ready }
  let record ← LeanIn.Task.Async.ofIO EpisodeRecord.new
  LeanIn.Task.Async.ofIO (clearRedialRequest client)
  match ← runEpisode e client engineCell setup record with
  | .setupFailed error =>
    let mapped := channelErrorToClient config.endpoint error
    match Nats.Client.Recovery.initialFailure (recoveryConfig config)
        (initialRetryEligible mapped) with
    | .reportFailure => ResultCell.offer ready (.error mapped)
    | .retryInitial =>
      enterInitialRetry client engineCell ready mapped
      clientDriverLoop e client engineCell
  | .bodyCompleted closeError? =>
    let report? ← LeanIn.Task.Async.ofIO (EpisodeRecord.read record)
    match report? with
    | some (.setupFailed error) =>
      let mapped := channelErrorToClient config.endpoint error
      match Nats.Client.Recovery.initialFailure (recoveryConfig config)
          (initialRetryEligible mapped) with
      | .reportFailure => ResultCell.offer ready (.error mapped)
      | .retryInitial =>
        enterInitialRetry client engineCell ready mapped
        clientDriverLoop e client engineCell
    | some (.initialHandshakeFailed error) =>
      let cleanupMapped : ClientError :=
        match closeError? with
        | some cause => .transport (.transport (ioToNetError cause))
        | none => error
      match Nats.Client.Recovery.initialFailure (recoveryConfig config)
          (initialRetryEligible error) with
      | .reportFailure => ResultCell.offer ready (.error cleanupMapped)
      | .retryInitial =>
        enterInitialRetry client engineCell ready error
        clientDriverLoop e client engineCell
    | some .terminalClosed =>
      let engine ← LeanIn.Task.Async.ofIO (engineCell.read)
      completeTerminal client engine closeError?
      finishOwnerTask client engine
      pure ()
    | some .redial =>
      let engine ← LeanIn.Task.Async.ofIO (engineCell.read)
      LeanIn.Task.Async.ofIO (clearRedialRequest client)
      LeanIn.Task.background (recoveryDriver client engine.selected engine.attempt)
      clientDriverLoop e client engineCell
    | none =>
      let engine ← LeanIn.Task.Async.ofIO (engineCell.read)
      let engine ← latchUnrecordedBodyEnd client engine closeError?
      LeanIn.Task.Async.ofIO (engineCell.write engine)
      completeTerminal client engine closeError?
      finishOwnerTask client engine
      pure ()

/-- Build one client's shared state: mailboxes, clocks, the owner queue, the
terminal and cleanup cells, and the cross-episode control cells. -/
private def makeClient (config : Config) (lane : Lane) (tableId : Nat)
    (clock : LeanIn.Runtime.Clock) (recoveryClock : Testing.RecoveryClock) :
    LeanIn.Task.EAsync ClientError Client := do
  let events ← (liftIO (Mailbox.new Nats.Event) :
    LeanIn.Task.EAsync ClientError (Mailbox Nats.Event))
  let factsSlot ← (liftIO (Std.Mutex.new (none : Option Tls.Facts)) :
    LeanIn.Task.EAsync ClientError (Std.Mutex (Option Tls.Facts)))
  let routeSlot ← (liftIO (Std.Mutex.new
      ({ servers := effectiveSeedEndpoints config, current := none } : RouteState)) :
    LeanIn.Task.EAsync ClientError (Std.Mutex RouteState))
  let cleanup ← (liftIO (ReplayCell.new (Option ClientError)) :
    LeanIn.Task.EAsync ClientError (ReplayCell (Option ClientError)))
  let terminal ← (liftIO (ReplayCell.new (Option ClientError)) :
    LeanIn.Task.EAsync ClientError (ReplayCell (Option ClientError)))
  let owner ← (liftIO (OwnerChannel.new OwnerEvent 64) :
    LeanIn.Task.EAsync ClientError (OwnerChannel OwnerEvent))
  let eventSlot ← (liftIO (Std.Mutex.new (none : Option ReconnectEvent)) :
    LeanIn.Task.EAsync ClientError (Std.Mutex (Option ReconnectEvent)))
  let terminalHooks ← (liftIO (Std.Mutex.new ([] : List (IO Unit))) :
    LeanIn.Task.EAsync ClientError (Std.Mutex (List (IO Unit))))
  let batchSlot ← (liftIO (LeanIn.Task.Sync.Semaphore.new 1) :
    LeanIn.Task.EAsync ClientError (LeanIn.Task.Sync.Semaphore))
  let slowConsumerReports ← (liftIO (Std.Mutex.new ([] : List (String × Nat))) :
    LeanIn.Task.EAsync ClientError (Std.Mutex (List (String × Nat))))
  let finished ← (liftIO (ReplayCell.new Unit) :
    LeanIn.Task.EAsync ClientError (ReplayCell Unit))
  let finishState ← (liftIO (Std.Mutex.new ({} : TerminalFinish)) :
    LeanIn.Task.EAsync ClientError (Std.Mutex TerminalFinish))
  let control ← (liftIO (Std.Mutex.new ({} : ClientControl)) :
    LeanIn.Task.EAsync ClientError (Std.Mutex ClientControl))
  pure ((spec).ofImpl
    { owner
      events
      clock
      fetchClock := clock
      recoveryClock
      config
      eventSlot
      factsSlot
      routeSlot
      inboxId := config.inboxId
      terminal
      cleanupOutcome := cleanup
      terminalHooks
      lane
      tableId
      batchSlot
      slowConsumerReports
      finished
      finishState
      control })

/-- Start one client: build its state, register the lane connection, start the
worker-lane connection loop, and wait for the initial handshake (or the
retry-eligible failure's retry state) before returning. -/
private def startClient {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (lane : Lane) (tableId : Nat) (config : Config)
    (greetingClockOverride : Option LeanIn.Runtime.Clock)
    (recoveryClockOverride : Option Testing.RecoveryClock) :
    LeanIn.Task.EAsync ClientError Client := do
  let hooks ← (liftIO LeanIn.Runtime.Hooks.new :
    LeanIn.Task.EAsync ClientError LeanIn.Runtime.Hooks)
  let clock := LeanIn.Runtime.Clock.live hooks
  let recoveryClock :=
    recoveryClockOverride.getD (Testing.RecoveryClock.ofClock clock)
  let client ← makeClient config lane tableId clock recoveryClock
  liftIO (registerLaneConnection tableId client)
  let ready ← (liftIO (ResultCell.new (α := Except ClientError Unit)) :
    LeanIn.Task.EAsync ClientError (ResultCell (Except ClientError Unit)))
  let initial := initialEngine config (initialState config false)
  let engineCell ← (liftIO (EngineCell.new initial) :
    LeanIn.Task.EAsync ClientError EngineCell)
  liftIO (Client.syncRouteState client initial)
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.background
    (clientDriverStart e client engineCell ready greetingClockOverride))
  let _ ← (ResultCell.await ready : LeanIn.Task.EAsync ClientError Unit)
  pure client

private def startOnInternal {cap : Nat} (e : LeanIn.Runtime.Executor cap) (config : Config)
    (greetingClockOverride : Option LeanIn.Runtime.Clock)
    (recoveryClockOverride : Option Testing.RecoveryClock) :
    LeanIn.Task.EAsync ClientError Client := do
  let raw? ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.currentOwnerLane?
  let lane? := laneOf? raw?
  match lane? with
  | none => throw .workerUnbound
  | some lane =>
    if !(LeanIn.Sched.Executor.OwnerToken.same (LeanIn.Sched.Executor.ownerToken e) lane.token) then
      throw .wrongWorker
    else
      match validateEndpointConfig config.endpoint with
      | .error error => throw (.tls error)
      | .ok () =>
        match ← (liftIO (claimLane lane) :
            LeanIn.Task.EAsync ClientError (Option Nat)) with
        | none => throw .connectionExists
        | some tableId =>
          match ← captureAs
              (startClient e lane tableId config greetingClockOverride recoveryClockOverride) with
          | .error error =>
            liftIO (releaseLane tableId)
            throw error
          | .ok client => pure client

def startOn {cap : Nat} (e : LeanIn.Runtime.Executor cap) (config : Config := {})
    (greetingClockOverride : Option LeanIn.Runtime.Clock := none) :
    LeanIn.Task.EAsync ClientError Client :=
  startOnInternal e config greetingClockOverride none

/-- Verify that the calling step runs on the worker lane that owns this client,
refusing an unbound context with `workerUnbound` and another worker with
`wrongWorker`. -/
def verifyLane (client : Client) : LeanIn.Task.EAsync ClientError Unit :=
  ensureLane client

/-- Close the client abruptly.

The session's own close is the transition: it settles every pending request with
`.closed none` and hands over the queued prefix. The protocol has no close
command, so no drain `PING` is sent and nothing waits for further server
activity; the one wire effect a close can carry is the core's `UNSUB` for each
pending request's inbox, which withdraws interest this client is done with.
The handover and the end are carried out in the owning carrier's step, with no
other transition between them, then the mailboxes are
ended, so a subscription's reader takes the messages already handed to it and
then observes the end. The terminal finalizer latches the clean detailed
result, releases the channel, and records that release's typed outcome, which
this call returns when it failed; the reader stops at the latched result without
feeding anything further. A client already
ended by another path waits for that release's outcome: a stored release
failure is replayed as this call's result, while a successful release keeps the
client layer's typed `Phase.closed` refusal, and neither releases the channel
again. A client still draining is refused by the session's own typed phase
refusal. -/
private inductive CloseCommandResult where
  | immediate
  | initiated (primary : Option ClientError)

def close (client : Client) : LeanIn.Task.EAsync ClientError Unit := do
  let result : CloseCommandResult ← submitCommand client (fun engine => do
    if engine.closed then
      -- The finalizer that ended the client is the one that released the
      -- channel, and it records this outcome before its own step returns, so a
      -- concurrent or later close never reports the phase refusal while the
      -- release is still pending and never releases the channel a second time.
      match ← cleanupOutcomeOf client with
      | some error => pure (engine, .error error)
      | none => pure (engine, .error (terminalRefusal engine))
    else
      match Nats.Client.Session.close engine.session with
      | .error error => pure (engine, .error (.command error))
      | .ok outcome =>
        match ← captureOutcome (executeEffects (some client) engine.pulls engine.channel
            engine.mailboxes client.events engine.requests engine.flushes
            outcome.effects) with
        | .error error => do
          let (keeper, _) ← finishTerminal client engine engine (some error) engine.mailboxes
          pure (keeper, .ok (.initiated (some error)))
        | .ok terminal => do
          let next := { engine with session := outcome.state }
          -- A close is terminal: a write failure during its effects also
          -- completes the caller's stop, so the engine is ended with the
          -- effect's cause rather than entering recovery.
          let cause :=
            match terminal with
            | .done => none
            | .ended cause => cause.map ClientError.protocol
            | .lost loss => some (lossCause loss)
          let (keeper, _) ← finishTerminal client next next cause next.mailboxes
          pure (keeper, .ok (.initiated none)))
    (closeFromClient client)
  match result with
  | .immediate => pure ()
  | .initiated primary? =>
    match ← LeanIn.Task.EAsync.ofAsync (cleanupOutcomeOf client) with
    | some error => throw error
    | none =>
      match primary? with
      | some error => throw error
      | none => pure ()

/-- Request one answer on a subject.

The session allocates the instance's reply inbox (`INBOX.<inboxId>.<counter>`)
and its handle, then emits the inbox's `SUB` and the request's publish in that
order. The waiter is registered against that handle before those effects run,
so the answer, a timeout or a close can only settle the call that started it.
The result is the session's own settlement: `.ok` carries the answer delivered
on this request's inbox, `.error .noResponders` the broker's status 503,
`.error .timeout` this call's deadline, and `.error (.closed cause)` the close
that ended the client while the request was pending.

`timeoutMs` is the core's own deadline input: a background timer wakes it once
and hands `Session.onTimeout` for this handle to the owning carrier. The
session fences the instance on settlement, so a deadline after an answer is a
no-op and the call receives exactly one outcome. A supplied header block
travels with the request's own publish; the generated inbox remains the reply
subject either way. -/
def request (client : Client) (subject : String) (payload : ByteArray)
    (timeoutMs : Nat := 5000)
    (headers : Option Nats.Headers.HeaderBlock := none) :
    LeanIn.Task.EAsync ClientError Nats.RequestResult := do
  let cell ← (liftIO (ResultCell.new Nats.RequestResult) :
    LeanIn.Task.EAsync ClientError (ResultCell Nats.RequestResult))
  let handle ← submitCommand client fun engine => do
    if engine.closed then pure (engine, .error (terminalRefusal engine))
    else if engine.reconnecting then
      match Nats.Client.Recovery.pendingDecision (recoveryConfig engine.config)
          engine.pending.size with
      | .refuse => pure (engine, .error .reconnectBufferExceeded)
      | .admit =>
        match Nats.Client.Session.requestWhileReconnecting engine.session client.inboxId
            subject payload headers engine.pending.size (engine.pending.size + 1) with
        | .error error => pure (engine, .error (commandError error))
        | .ok (handle, outcome) => do
          let next :=
            { engine with
                session := outcome.state,
                requests := { handle := handle, cell := cell } :: engine.requests }
          match applyOfflineEffects next outcome.effects with
          | .error error => pure (engine, .error error)
          | .ok next => pure (next, .ok handle)
    else
      match Nats.Client.Session.request engine.session client.inboxId subject payload headers with
      | .error error => pure (engine, .error (.command error))
      | .ok (handle, outcome) => do
        let next :=
          { engine with
              session := outcome.state,
              requests := { handle := handle, cell := cell } :: engine.requests }
        match ← captureOutcome (executeEffects (some client) next.pulls next.channel
            next.mailboxes client.events next.requests next.flushes outcome.effects) with
        | .error error => do
          let (keeper, _) ← finishTerminal client engine next (some error) engine.mailboxes
          pure (keeper, .error error)
        | .ok (.lost loss) => do
          -- The instance is recorded and settles through its own handle: a
          -- retryable loss enters recovery, and the caller still waits for the
          -- answer, a deadline or the client's end.
          let keeper ← handleLost client next loss
          pure (keeper, .ok handle)
        | .ok (.ended cause) => do
          let (keeper, _) ← finishTerminal client next next
            (cause.map ClientError.protocol) next.mailboxes
          pure (keeper, .ok handle)
        | .ok .done => pure (next, .ok handle)
  LeanIn.Task.background do
    LeanIn.Task.EAsync.ofAsync
      (LeanIn.Runtime.Time.sleep client.clock (Std.Time.Millisecond.Offset.ofNat timeoutMs))
    submitTransition client (applyRequestTimeout client · handle)
  LeanIn.Task.EAsync.ofAsync (ResultCell.await cell)

/-- Ask the server to confirm everything sent so far and wait for the matching
`PONG`.

The session has no flush of its own, so the connection's numbered flush is
absorbed into the session: its `PING` is written inside the transition and the
number it registered is recorded with this call's cell. The call completes only
when that number leaves the pending set through its own acknowledgement; a
`PONG` that answers an earlier, timed-out number leaves this one pending. If
`timeoutMs` expires first the call returns `ClientError.flushTimeout timeoutMs`
and the core's number stays pending until its `PONG` or the client's end. -/
def flush (client : Client) (timeoutMs : Nat := 5000) :
    LeanIn.Task.EAsync ClientError Unit := do
  let cell ← (liftIO (ResultCell.new (Except ClientError Unit)) :
    LeanIn.Task.EAsync ClientError (ResultCell (Except ClientError Unit)))
  let id ← submitCommand client fun engine => do
    if engine.closed then pure (engine, .error (terminalRefusal engine))
    else if engine.reconnecting then
      match Nats.Client.Session.flushWhileReconnecting engine.session with
      | .error error => pure (engine, .error (commandError error))
      | .ok (id, outcome) =>
        -- The number is taken now; its `PING` is written by the replacement's
        -- replay, and the waiter settles through the ordinary `PONG` path.
        pure ({ engine with
                 session := outcome.state,
                 flushes := { id := id, cell := cell } :: engine.flushes },
          .ok id)
    else
      let id := engine.session.connection.nextFlush
      match Nats.Connection.flush engine.session.connection with
      | .error reason => pure (engine, .error (.command (.connection reason)))
      | .ok flushed =>
        let absorbed := Nats.Client.Session.absorb engine.session flushed none
        let next :=
          { engine with
              session := absorbed.state,
              flushes := { id := id, cell := cell } :: engine.flushes }
        match ← captureOutcome (executeEffects (some client) next.pulls next.channel
            next.mailboxes client.events next.requests next.flushes
            absorbed.effects) with
        | .error error => do
          let (keeper, _) ← finishTerminal client engine next (some error) engine.mailboxes
          pure (keeper, .error error)
        | .ok (.lost loss) => do
          -- The waiter is recorded; a retryable loss settles it with
          -- `flushConnectionClosed` and a terminal one with the end's cause.
          let keeper ← handleLost client next loss
          pure (keeper, .ok id)
        | .ok (.ended cause) => do
          let (keeper, _) ← finishTerminal client next next
            (cause.map ClientError.protocol) next.mailboxes
          pure (keeper, .ok id)
        | .ok .done => pure (next, .ok id)
  LeanIn.Task.background do
    LeanIn.Task.EAsync.ofAsync
      (LeanIn.Runtime.Time.sleep client.clock (Std.Time.Millisecond.Offset.ofNat timeoutMs))
    submitTransition client (fun engine => applyFlushTimeout engine id timeoutMs)
  match ← LeanIn.Task.EAsync.ofAsync (ResultCell.await cell) with
  | .ok () => pure ()
  | .error error => throw error

/-- Drain and close, ending cleanly once the session's own conditions are met.

The session stops accepting new interest and new publishes, issues its own
numbered flush, and moves to `draining`; the call stays pending until every
pending request has settled and the flush is acknowledged, when the session
closes cleanly. If `timeoutMs` elapses first, the drain deadline closes the
session cleanly instead, so a server that stopped answering cannot leave the
client stuck. The call returns once the client's end is clean and its channel
release has completed; the terminal finalizer latches the clean detailed result,
releases the channel, and records the release's typed outcome, which a clean
drain returns when it failed. An end that carries a cause is returned as its
typed failure unless the channel release itself failed, in which case the drain
returns that later typed failure; drain completion waits for the release
outcome either way. -/
def drain (client : Client) (timeoutMs : Nat := 5000) :
    LeanIn.Task.EAsync ClientError Unit := do
  let cell ← (liftIO (ResultCell.new (Except ClientError Unit)) :
    LeanIn.Task.EAsync ClientError (ResultCell (Except ClientError Unit)))
  let started ← (liftIO IO.monoMsNow : LeanIn.Task.EAsync ClientError Nat)
  let _ ← submitCommand client fun engine =>
    if engine.closed then pure (engine, .error (terminalRefusal engine))
    else if engine.reconnecting then do
      -- A drain asked for while a replacement connection is awaited is the
      -- caller's stop hitting a reconnect: end with the typed reconnecting
      -- cause instead of pretending the drain completed.
      let stopped := { engine with drain := some cell }
      let (keeper, _) ← finishTerminal client stopped stopped (some .reconnecting)
        engine.mailboxes
      pure (keeper, .error .reconnecting)
    else
      match Nats.Client.Session.drain engine.session with
      | .error error => pure (engine, .error (.command error))
      | .ok outcome => do
        let next :=
          { engine with
              session := outcome.state,
              drain := some cell }
        /- Test-only: `NATS_LEANIN_CLIENT_DRAIN_TEST_MODE` is unset in every
        ordinary run, so the transition's effects run unchanged. `fail-flush-send`
        reports the fixed typed failure in place of this drain's own `PING` send,
        so a contract can observe a drain whose effect failed before the
        finalizer released the channel. -/
        let mode ← LeanIn.Task.Async.ofIO
          (IO.getEnv "NATS_LEANIN_CLIENT_DRAIN_TEST_MODE")
        let effects ←
          match mode with
          | some "fail-flush-send" =>
            pure (.error (.transport (.transport
              (.io "test-injected drain effect failure"))) :
              Except ClientError EffectStop)
          | _ =>
            captureOutcome (executeEffects (some client) next.pulls next.channel
              next.mailboxes client.events next.requests next.flushes
              outcome.effects)
        match effects with
        | .error error => do
          let (keeper, _) ← finishTerminal client engine next (some error) engine.mailboxes
          pure (keeper, .ok ())
        | .ok (.lost loss) => do
          -- The session was draining, so a retryable loss ends the drain as
          -- the typed reconnecting close; a terminal cause ends it directly.
          let keeper ← handleLost client next loss
          pure (keeper, .ok ())
        | .ok (.ended cause) => do
          let (keeper, _) ← finishTerminal client next next
            (cause.map ClientError.protocol) next.mailboxes
          pure (keeper, .ok ())
        | .ok .done => pure (next, .ok ())
  let now ← (liftIO IO.monoMsNow : LeanIn.Task.EAsync ClientError Nat)
  let deadline := started + timeoutMs
  let remaining := if now ≥ deadline then 0 else deadline - now
  LeanIn.Task.background do
    LeanIn.Task.EAsync.ofAsync
      (LeanIn.Runtime.Time.sleep client.clock (Std.Time.Millisecond.Offset.ofNat remaining))
    submitTransition client (applyDrainDeadline client)
  match ← LeanIn.Task.EAsync.ofAsync (ResultCell.await cell) with
  | .ok () => pure ()
  | .error error => throw error

/-- Publish one message on a subject, optionally carrying a header block.

The payload is carried whole in the `PUB` frame the session builds; when
`headers` is `some`, the block travels with it in an `HPUB` and the server parses
both as one message. The session's typed refusal — a malformed subject, a phase
that no longer accepts publishes, a server that did not announce header support,
or a complete body over its limit — is returned before any effect exists. The
write happens in the owning carrier's transition, so the command reaches the wire
in the session's effect order with no other transition's bytes between them. -/
def publish (client : Client) (subject : String) (payload : ByteArray)
    (headers : Option Nats.Headers.HeaderBlock := none) :
    LeanIn.Task.EAsync ClientError Unit :=
  submitCommand client fun engine =>
    if !engine.closed && engine.reconnecting then
      -- The publication joins the bounded pending writer and is replayed on the
      -- replacement after its retained subscriptions.
      match Nats.Client.Recovery.pendingDecision (recoveryConfig engine.config)
          engine.pending.size with
      | .refuse => pure (engine, .error .reconnectBufferExceeded)
      | .admit =>
        match Nats.Client.Session.publishWhileReconnecting engine.session subject none
            payload headers engine.pending.size (engine.pending.size + 1) with
        | .error error => pure (engine, .error (commandError error))
        | .ok outcome =>
          match applyOfflineEffects engine outcome.effects with
          | .error error => pure (engine, .error error)
          | .ok next => pure (next, .ok ())
    else
      applyTransition client engine fun base =>
        match Nats.Client.Session.publish base.session subject none payload headers with
        | .error error => .error error
        | .ok outcome =>
          .ok ((), { base with session := outcome.state }, outcome.effects)

/-- Publish one message on a subject with an optional reply subject and header
block, through the connection's serialized owner transition. -/
def publishWithReply (client : Client) (subject : String) (payload : ByteArray)
    (replyTo : Option String := none)
    (headers : Option Nats.Headers.HeaderBlock := none) :
    LeanIn.Task.EAsync ClientError Unit :=
  submitCommand client fun engine =>
    if !engine.closed && engine.reconnecting then
      match Nats.Client.Recovery.pendingDecision (recoveryConfig engine.config)
          engine.pending.size with
      | .refuse => pure (engine, .error .reconnectBufferExceeded)
      | .admit =>
        match Nats.Client.Session.publishWhileReconnecting engine.session subject replyTo
            payload headers engine.pending.size (engine.pending.size + 1) with
        | .error error => pure (engine, .error (commandError error))
        | .ok outcome =>
          match applyOfflineEffects engine outcome.effects with
          | .error error => pure (engine, .error error)
          | .ok next => pure (next, .ok ())
    else
      applyTransition client engine fun base =>
        match Nats.Client.Session.publish base.session subject replyTo payload headers with
        | .error error => .error error
        | .ok outcome =>
          .ok ((), { base with session := outcome.state }, outcome.effects)

/-- Subscribe to a subject, returning the subscription whose `next` hands over
its messages.

The session allocates the sid, and the mailbox is created before the transition
so it already exists when the `SUB` reaches the wire and the server can answer
it. The transition that records it runs in the owning carrier's step, so no read
can route a delivery to a sid whose mailbox is not yet recorded. The queue bounds
in `options` are the session's own per-subscription bounds; this client adds no
second bound.

`queueGroup` is the NATS queue group the `SUB` names, or `none` for an ordinary
subscription that receives every message on the subject. The value is the
session's to check and write: a group that is not one subject token is refused
with the session's typed `queueGroup` cause before any effect exists, and a
group that is accepted travels in the `SUB` beside the subject. Subscriptions
that carry the same subject and group share that subject's deliveries, so a
message published to it reaches one of them rather than each. -/
def subscribe (client : Client) (subject : String) (options : Nats.Options := {})
    (queueGroup : Option String := none) :
    LeanIn.Task.EAsync ClientError Subscription := do
  let mailbox ← (liftIO (Mailbox.new Nats.Msg) :
    LeanIn.Task.EAsync ClientError (Mailbox Nats.Msg))
  submitCommand client fun engine =>
    if !engine.closed && engine.reconnecting then
      -- The interest enters the session's replay table; the replacement writes
      -- its `SUB` before any buffered publication.
      match
        Nats.Client.Session.subscribeWhileReconnecting engine.session subject queueGroup
          options with
      | .error error => pure (engine, .error (commandError error))
      | .ok (sid, outcome) =>
        pure ({ engine with
                  session := outcome.state,
                  mailboxes := { sid := sid, mailbox := mailbox } :: engine.mailboxes },
          .ok ((Subscription.spec).ofImpl
            { subject := subject, sid := sid, mailbox := mailbox,
              lane := clientLane client } : Subscription))
    else
      applyTransition client engine fun base =>
        match
          Nats.Client.Session.subscribe base.session subject queueGroup options with
        | .error error => .error error
        | .ok (sid, outcome) =>
          .ok (((Subscription.spec).ofImpl
                  { subject := subject, sid := sid, mailbox := mailbox,
                    lane := clientLane client } : Subscription),
            { base with
                session := outcome.state,
                mailboxes := { sid := sid, mailbox := mailbox } :: base.mailboxes },
            outcome.effects)

/-- Withdraw a subscription's interest.

The session refuses a sid it does not know with its typed subscription refusal,
and a refused withdrawal ends nothing: that mailbox and its routing stay as they
were. On a successful withdrawal the `UNSUB` is written in the session's effect
order, the sid leaves the delivery-routing registry, and the subscription's
mailbox is ended in the same owner step. A reader already parked in
`Subscription.next` wakes and observes the end, and a message the mailbox had
already handed over stays takeable before the end, so `next` returns the queued
prefix in order and then `none`. A delivery the server still had in flight for
the withdrawn interest is the core's protocol rule to apply — this client
neither invents a second filter nor re-orders the frames. -/
private def unsubscribeCommand (client : Client) (subscription : Subscription)
    (callerResultRoute : Bool) :
    LeanIn.Task.EAsync ClientError Unit :=
  submitCommand (callerResultRoute := callerResultRoute) client fun engine =>
    if !engine.closed && engine.reconnecting then
      -- The interest leaves the replay table without writing on the lost
      -- connection, and its mailbox is ended in this same owner step.
      match Nats.Client.Session.unsubscribeWhileReconnecting engine.session
          subscription.sid with
      | .error error => pure (engine, .error (commandError error))
      | .ok outcome => do
        Mailbox.close subscription.mailbox
        pure ({ engine with
                  session := outcome.state,
                  mailboxes := engine.mailboxes.filter
                    (fun entry => entry.sid != subscription.sid) },
          .ok ())
    else
      applyTransition client engine
        (fun base =>
          match Nats.Client.Session.unsubscribe base.session subscription.sid with
          | .error error => .error error
          | .ok outcome =>
            .ok ((), { base with
                         session := outcome.state,
                         mailboxes := base.mailboxes.filter
                           (fun entry => entry.sid != subscription.sid) },
                 outcome.effects))
        (fun _ => Mailbox.close subscription.mailbox)

def unsubscribe (client : Client) (subscription : Subscription) :
    LeanIn.Task.EAsync ClientError Unit :=
  unsubscribeCommand client subscription false

/-- Wait for the client's terminal end and report its typed cause.

The first terminal path — a peer end, an established transport failure, a
protocol-fatal frame, or a failed caller effect — latches its typed
`ClientError` here and settles every other public waiter with the same cause.
`none` means the client ended cleanly, through an explicit close or a completed
drain, including the drain deadline's clean close. The cause is selected once,
but the latched result replays: concurrent waiters and later sequential calls
each read the same value, and later cleanup never replaces it. A caller parked
here before the latch is woken by that terminal path. -/
def waitClosedDetailed (client : Client) :
    LeanIn.Task.EAsync ClientError (Option ClientError) := do
  ensureLane client
  LeanIn.Task.EAsync.ofAsync (ReplayCell.await client.terminal)

/-- Wait for the client's terminal result and then for the terminal finalizer to
release the connection's lane, reporting the same latched cause. -/
def waitClosedSettled (client : Client) :
    LeanIn.Task.EAsync ClientError (Option ClientError) := do
  let cause ← waitClosedDetailed client
  LeanIn.Task.EAsync.ofAsync (ReplayCell.await client.finished)
  pure cause

/-- Register a callback to run once the client's terminal result is latched,
or immediately if it is already latched. Observation only; it changes no
delivery behaviour. -/
def onTerminal (client : Client) (hook : IO Unit) : IO Unit := do
  let now ← client.terminalHooks.atomically do
    match ← ReplayCell.peek client.terminal with
    | some _ => pure true
    | none =>
      modify (fun hooks => hook :: hooks)
      pure false
  if now then hook

/-- The next recoverable event the session reported, or `none` once the client
has ended and the events already handed over have been taken.

The events are the session's own: a recoverable server report in its exact text,
a `slowConsumer` drop at a subscription's bound, or a `suspended` arrival under
the `block` policy. The value is handed over unchanged. -/
def nextEvent (client : Client) : LeanIn.Task.EAsync ClientError (Option Nats.Event) := do
  ensureLane client
  LeanIn.Task.EAsync.ofAsync (Mailbox.take client.events)

/-- The negotiated TLS facts of the carrier currently attached to this client,
read without the owner lane: `some { serverName, verified := true }` after a
verified `tls://` or `wss://` carrier is attached — naming the effective server
name — and `none` for `tcp://`/`ws://`, while no TLS carrier is attached, and
after the connection reached its terminal end. A reconnect replaces the value
with the replacement carrier's facts. `verified = true` is derived from the
endpoint's effective server name and mandatory-verification `sc_tls` handshake
completion, not an independently observed flag: `sc_tls` v0.9.0 exposes no
verified query (sc-tls-lean #27). -/
def tlsFacts? (client : Client) : IO (Option Tls.Facts) :=
  client.factsSlot.atomically do pure (← get)

/-- The known server endpoints in selection order, read without the owner lane:
the latest advertised `connect_urls` first, configured seeds appended as
fallback, deduplicated by host:port. An advertised address resolves to an
endpoint derived from the advertising route's scheme, TLS configuration, target
and read size; a configured seed address keeps the configured seed `Endpoint`
shape. The slot is initialized from the configured seeds and retained after a
carrier loss and after the terminal end. -/
def serverPool (client : Client) : IO (List Endpoint) :=
  client.routeSlot.atomically do pure (← get).servers

/-- The endpoint of the currently attached carrier, read without the owner lane:
`some` after an initial establishment and after a replacement carrier attaches,
`none` before attach, while reconnecting between carriers, after a failed
attempt and after the terminal end. -/
def currentEndpoint? (client : Client) : IO (Option Endpoint) :=
  client.routeSlot.atomically do pure (← get).current

/-- Pop the latest unread lifecycle event, without waiting.

`none` means no event is queued now — whether the client is active or terminal —
and never means the stream has ended; use `waitClosedDetailed` for terminal
state. At most one event is held: a new one replaces an unread event and adds
one to its coalescing count. The values are `.reconnecting attempt cause` when a
retry is announced, `.reconnected` once a replacement handshake and replay
completed, and `.closed cause attempts` when the client ended. The slot is read
without the owner, so the terminal event stays observable after it has stopped. -/
def nextReconnectEvent? (client : Client) : IO (Option ReconnectEvent) :=
  client.eventSlot.atomically do
    let current ← get
    match current with
    | none => pure none
    | some event => do
      set (none : Option ReconnectEvent)
      pure (some event)

/-! ## Pulling a batch -/

/-- The typed failure a fetch reports when the client ended under it: the same
terminal refusal every other public command reads after the client has ended,
carrying the first terminal cause's text (or `none` for a clean end). -/
private def fetchEndedError (client : Client) :
    LeanIn.Task.EAsync ClientError ClientError :=
  submitCommand (callerResultRoute := true) client fun engine =>
    pure (engine, .ok (terminalRefusal engine))

/-- Withdraw a fetch's reply inbox, treating the client's own end as benign.

The fetch owns this inbox, so every path withdraws it. When the client has
ended, the terminal finalizer already ended the inbox and a refusal is that
end's consequence rather than a second failure; any other refusal is returned
so the caller reads it beside the batch it was already returning. -/
private def withdrawFetchInbox (client : Client) (subscription : Subscription) :
    LeanIn.Task.EAsync ClientError Unit := do
  match ← captureAs (unsubscribeCommand client subscription true) with
  | .ok () => pure ()
  | .error error =>
    match error with
    | .command (.phase (.closed _)) => pure ()
    | .transport _ => pure ()
    | .tls _ => pure ()
    | .peerClosed => pure ()
    | .protocol _ => pure ()
    | _ => throw error

/-- The longest a receive loop parks before it re-reads its absolute deadline.
A value already handed over is taken without waiting; only an idle mailbox
sleeps, and the sleep never outlives the remaining budget. -/
private def fetchPollQuantumMs : Nat := 5

/-- The number of nanoseconds in one millisecond, the unit a clock's `now` reads
in and a `Runtime.Time.sleep` offset is stated in. -/
private def nanosecondsPerMillisecond : Nat := 1_000_000

/-- Finish a fetch at its local deadline: take every reply the mailbox has
already handed over, then report the batch accumulated so far.

The read does not wait, so a message already available is never discarded by
the deadline, and a mailbox that ended at the same moment yields the batch
rather than the end's failure: the deadline wins a tie, as the TCP fetch's
return does. -/
private async def fetchDrain (subscription : Subscription)
    (route : DispatchRoute)
    (state0 : Nats.JetStream.Fetch.Receive.State) :
    Nats.JetStream.Fetch.Batch := do
  let push : DispatchRoute := route
  let state : Nats.JetStream.Fetch.Receive.State := state0
  let running : Bool := true
  while running do
    if state.finished || !state.hasRoom then
      let running := false
    else
      let taken : MailboxTake Nats.Msg :=
        await (LeanIn.Async.Machine.awaitOp push
          (LeanIn.Task.Async.ofIO (Mailbox.tryTake subscription.mailbox)))
      match taken with
      | .value rawMessage =>
        let message : Nats.Msg := rawMessage
        let state := Nats.JetStream.Fetch.Receive.stepMessage state message
      | .ended =>
        let running := false
      | .empty =>
        let running := false
  return state.toBatch

/-- How one fetch receive ended: the batch it accumulated, or the client ending
under it before the local deadline. -/
private inductive FetchReceiveOutcome where
  | batch (batch : Nats.JetStream.Fetch.Batch)
  | ended

/-- Receive on a fetch's reply inbox until the batch is complete or its local
deadline passes.

The state machine's own decisions end the loop: a terminal status or the
requested count returns the batch it holds. Otherwise one reply is taken
without waiting and fed to `Fetch.Receive.stepMessage`; an idle heartbeat
changes nothing, so the loop keeps reading. An empty open mailbox sleeps for at
most the remaining budget, in whole milliseconds and at least one, and then
re-reads the absolute deadline, which is why the deadline can never discard a
value that was already handed over. The deadline and the sleep are both read
from the client's fetch clock, so a production fetch uses one monotone source.
A mailbox that ended before the deadline is the client's end, reported with its
first typed cause. The ended observation re-reads that clock before it decides:
an end observed at or past the deadline is a tie the deadline wins, so the
already handed-over prefix is drained and returned rather than replaced by the
end's failure. -/
private async def fetchReceive (client : Client)
    (route : DispatchRoute) (subscription : Subscription)
    (deadline : Nat) (state0 : Nats.JetStream.Fetch.Receive.State) :
    FetchReceiveOutcome := do
  let push : DispatchRoute := route
  let state : Nats.JetStream.Fetch.Receive.State := state0
  let outcome : FetchReceiveOutcome := .batch state.toBatch
  let running : Bool := true
  while running do
    if state.finished || !state.hasRoom then
      let outcome := .batch state.toBatch
      let running := false
    else
      let now : Nat :=
        await (LeanIn.Async.Machine.awaitOp push
          (LeanIn.Task.Async.ofIO client.fetchClock.now))
      if now ≥ deadline then
        let drained : Nats.JetStream.Fetch.Batch :=
          await (fetchDrain.run subscription push state)
        let outcome := .batch drained
        let running := false
      else
        let taken : MailboxTake Nats.Msg :=
          await (LeanIn.Async.Machine.awaitOp push
            (LeanIn.Task.Async.ofIO (Mailbox.tryTake subscription.mailbox)))
        match taken with
        | .value rawMessage =>
          let message : Nats.Msg := rawMessage
          let state := Nats.JetStream.Fetch.Receive.stepMessage state message
        | .ended =>
          -- The end and the local deadline can be reached by the same poll.
          -- Re-read the fetch clock after observing the end: at or past the
          -- deadline the deadline wins and drains the prefix already handed
          -- over, exactly as the deadline branch above; only an earlier end is
          -- the client's failure.
          let endedAt : Nat :=
            await (LeanIn.Async.Machine.awaitOp push
              (LeanIn.Task.Async.ofIO client.fetchClock.now))
          if endedAt ≥ deadline then
            let drained : Nats.JetStream.Fetch.Batch :=
              await (fetchDrain.run subscription push state)
            let outcome := .batch drained
            let running := false
          else
            let outcome := .ended
            let running := false
        | .empty =>
          -- The remaining budget is nanoseconds; `Runtime.Time.sleep` takes
          -- whole milliseconds. Rounding up sleeps at most one millisecond past
          -- the deadline and never zero, so an idle receive does not busy-spin.
          let remaining := deadline - now
          let whole := remaining / nanosecondsPerMillisecond
          let roundedUp :=
            if remaining % nanosecondsPerMillisecond == 0 then whole else whole + 1
          let quantum :=
            if roundedUp < fetchPollQuantumMs then roundedUp else fetchPollQuantumMs
          await (LeanIn.Async.Machine.awaitOp push
            (LeanIn.Runtime.Time.sleep client.fetchClock
              (Std.Time.Millisecond.Offset.ofNat quantum)))
  return outcome

/-- Run the compiled fetch receive loop on the client's error channel, reading
the terminal refusal on the owner when the client ended before the deadline. -/
private def fetchReceiveBatch (client : Client) (subscription : Subscription)
    (deadline : Nat) (state : Nats.JetStream.Fetch.Receive.State) :
    LeanIn.Task.EAsync ClientError Nats.JetStream.Fetch.Batch := do
  let push ← LeanIn.Task.EAsync.ofAsync DispatchRoute.capture
  let received ← LeanIn.Task.EAsync.ofAsync
    (unwrapTask (fetchReceive client push subscription deadline state))
  match received with
  | .batch batch => pure batch
  | .ended => throw (← fetchEndedError client)

/-- How one fetch request transition opened its inbox and published its request. -/
private inductive FetchOpenOutcome where
  | subscribeFailed (error : ClientError)
  | subscribed (inbox : String) (subscription : Subscription)
      (publishError? : Option ClientError)

/-- Join the subscription and request effects in wire order, merging adjacent
single sends into one write unless the C4 seam requires a hold between sends. -/
private def combineFetchEffects (coalesce : Bool)
    (first second : List Nats.Client.Session.Effect) :
    List Nats.Client.Session.Effect :=
  match first, second with
  | [.send init], [.send request] =>
    if coalesce then [.send (init ++ request)]
    else [.send init, .send request]
  | _, _ => first ++ second

/-- Allocate the next fetch inbox counter, subscribe its reply inbox and publish
the fetch request in one owner transition. -/
private def fetchOpenTransition (client : Client) (stream consumer : String)
    (apiPrefix : Nats.JetStream.ApiPrefix)
    (mailbox : Mailbox Nats.Msg) (payload : ByteArray) (coalesce : Bool)
    (engine : Engine) :
    Except Nats.Client.Session.CommandError
      (FetchOpenOutcome × Engine × List Nats.Client.Session.Effect) :=
  let inbox := s!"FETCH.{client.inboxId}.{engine.fetchCounter}"
  let advanced := { engine with fetchCounter := engine.fetchCounter + 1 }
  let requestSubject :=
    apiPrefix.subject s!"CONSUMER.MSG.NEXT.{stream}.{consumer}"
  if !advanced.closed && advanced.reconnecting then
    match Nats.Client.Session.subscribeWhileReconnecting advanced.session inbox none {} with
    | .error error => .ok (.subscribeFailed (commandError error), advanced, [])
    | .ok (sid, replay) =>
      let subscription : Subscription :=
        (Subscription.spec).ofImpl
          { subject := inbox, sid := sid, mailbox := mailbox,
            lane := clientLane client }
      let nextEngine :=
        { advanced with
            session := replay.state,
            mailboxes := { sid := sid, mailbox := mailbox } :: advanced.mailboxes }
      match Nats.Client.Session.publish nextEngine.session requestSubject
          (some inbox) payload with
      | .error error =>
        .ok (.subscribed inbox subscription (some (.command error)), nextEngine, [])
      | .ok pubOutcome =>
        .ok (.subscribed inbox subscription none,
          { nextEngine with session := pubOutcome.state }, pubOutcome.effects)
  else
    match Nats.Client.Session.subscribe advanced.session inbox none {} with
    | .error error => .ok (.subscribeFailed (.command error), advanced, [])
    | .ok (sid, subOutcome) =>
      let subscription : Subscription :=
        (Subscription.spec).ofImpl
          { subject := inbox, sid := sid, mailbox := mailbox,
            lane := clientLane client }
      let nextEngine :=
        { advanced with
            session := subOutcome.state,
            mailboxes := { sid := sid, mailbox := mailbox } :: advanced.mailboxes }
      match Nats.Client.Session.publish nextEngine.session requestSubject
          (some inbox) payload with
      | .error error =>
        .ok (.subscribed inbox subscription (some (.command error)),
          nextEngine, subOutcome.effects)
      | .ok pubOutcome =>
        .ok (.subscribed inbox subscription none,
          { nextEngine with session := pubOutcome.state },
          combineFetchEffects coalesce subOutcome.effects pubOutcome.effects)

/-- Fetch one batch of messages from one pull consumer.

The request is published on
`apiPrefix.subject "CONSUMER.MSG.NEXT.<stream>.<consumer>"` — the default prefix
gives `$JS.API.CONSUMER.MSG.NEXT.<stream>.<consumer>`, a configured domain or
custom prefix gives `$JS.<domain>.API.CONSUMER.MSG.NEXT.<stream>.<consumer>` —
with a reply inbox from this
client's fetch namespace: `FETCH.<inboxId>.<counter>`, where the counter is
allocated by the client owner per command. It is a namespace of its own, so a
fetch's inbox never collides with the request tracker's
`INBOX.<inboxId>.<counter>`, and concurrent fetches on one client answer on
distinct inboxes. The inbox is subscribed before the request is published, so
no reply can arrive before the subscription exists.

Only a request this client can honestly send is sent. A stream or consumer
name that is not a single subject token is refused with
`ClientError.fetchRequest`, and so is a request that
`Nats.JetStream.Fetch.FetchRequest.toJson?` will not write — a batch below one,
for instance. Neither refusal publishes anything.

Replies are classified by `Nats.JetStream.Fetch.classify` and counted by
`Nats.JetStream.Fetch.Receive.stepMessage`: an ordinary delivery fills the
batch in arrival order, an idle heartbeat changes nothing, and a terminal
status (404 no messages, 408 request timeout, 409 consumer deleted, or an
unrecognized one) ends the batch and is reported as the batch's own `status`.
The call stops at the requested count, at a terminal status, when the client
ends, or when `timeoutMs` elapses.

`timeoutMs` is this client's local deadline, not the server's `expires`. It is
measured in monotone nanoseconds on the client's fetch clock from the moment
the request was published, and the idle receive's sleeps are taken on the same
clock, so one source decides both the deadline and each wait. For a client from
`start` that clock is the live monotone clock; the test seam in
`Client.Testing` is the only way it is replaced.
When the deadline elapses with part of the batch in hand, the call returns the
deliveries already received and no status, so the deadline never discards them,
and `Batch.messages.length` against `FetchRequest.batch` tells the caller how
far the batch got. A server's 408 is that status, reported separately when it
arrives before the deadline.

The call fails in two cases: a client that ends under the fetch, with the
client's first terminal cause (or a clean end's completion refusal), and a
fetch inbox this open client refuses to withdraw, which is that refusal itself
rather than the batch it would have reported. A deadline that is due at the
same moment as the end wins and returns the batch instead, and an earlier
publish or receive failure stays the failure the call returns even when its
cleanup also fails.

The inbox is withdrawn on every completion, refusal and deadline path. This is
a one-shot batch primitive, and a caller that wants another batch calls `fetch`
again once the current batch has been processed. -/
def fetch (client : Client) (stream consumer : String)
    (request : Nats.JetStream.Fetch.FetchRequest) (timeoutMs : Nat := 30000)
    (apiPrefix : Nats.JetStream.ApiPrefix := .default) :
    LeanIn.Task.EAsync ClientError Nats.JetStream.Fetch.Batch := do
  ensureLane client
  if !Nats.isToken stream then
    throw (.fetchRequest
      s!"{stream} is not a stream name: a stream name is a single nonempty subject token")
  if !Nats.isToken consumer then
    throw (.fetchRequest
      s!"{consumer} is not a consumer name: a consumer name is a single \
        nonempty subject token")
  let payload ←
    match Nats.JetStream.Fetch.FetchRequest.toJson? request with
    | .ok json => pure json.compress.toUTF8
    | .error message => throw (.fetchRequest message)
  let mailbox ← (liftIO (Mailbox.new Nats.Msg) :
    LeanIn.Task.EAsync ClientError (Mailbox Nats.Msg))
  let opened ← submitCommand (callerResultRoute := true) client fun engine => do
    let batching ← C4Seam.batching
    applyTransition client engine
      (fetchOpenTransition client stream consumer apiPrefix mailbox payload !batching)
  match opened with
  | .subscribeFailed error => throw error
  | .subscribed inbox subscription publishError? =>
    match publishError? with
    | some error => do
      let _ ← captureAs (withdrawFetchInbox client subscription)
      throw error
    | none =>
      -- One monotone source: the starting instant and every later poll read the
      -- client's fetch clock, which is the live clock for a production client.
      let started ← (liftIO client.fetchClock.now : LeanIn.Task.EAsync ClientError Nat)
      let received ← captureAs
        (fetchReceiveBatch client subscription
          (started + timeoutMs * nanosecondsPerMillisecond)
          (Nats.JetStream.Fetch.Receive.State.initial request))
      let cleanup ← captureAs (withdrawFetchInbox client subscription)
      match received with
      | .error error => throw error
      | .ok batch =>
        match cleanup with
        | .error error => throw error
        | .ok () => pure batch

/-! ## Collecting replies bounded by a deadline -/

/-- Take every message already handed over to a collect's reply inbox and
append it to the accumulated list. The read does not wait, so a message
already available is never discarded by the deadline. -/
private async def collectDrain (subscription : Subscription)
    (route : DispatchRoute) (messages0 : Array Nats.Msg) :
    Array Nats.Msg := do
  let push : DispatchRoute := route
  let messages : Array Nats.Msg := messages0
  let running : Bool := true
  while running do
    let taken : MailboxTake Nats.Msg :=
      await (LeanIn.Async.Machine.awaitOp push
        (LeanIn.Task.Async.ofIO (Mailbox.tryTake subscription.mailbox)))
    match taken with
    | .value rawMessage =>
      let message : Nats.Msg := rawMessage
      let messages := messages.push message
    | .ended =>
      let running := false
    | .empty =>
      let running := false
  return messages

/-- How one collect receive ended: the messages it accumulated, or the client
ending under it before the local deadline. -/
private inductive CollectReceiveOutcome where
  | collected (messages : Array Nats.Msg)
  | ended

/-- Receive on a collect's reply inbox until its local deadline or, when
`stopOnEmpty` is set, the first empty-payload message.

One message is taken without waiting per turn; an empty open mailbox sleeps for
at most the remaining budget in whole milliseconds and at least one, then
re-reads the absolute deadline, so an idle collect never busy-spins and the
deadline never discards a value already handed over. With `stopOnEmpty`, an
empty-payload message ends the collection and is returned as its last entry.
The deadline and the sleep are both read from the client's fetch clock, so a
production collect uses one monotone source. A mailbox that ended before the
deadline is the client's end; an end observed at or past the deadline loses to
the deadline and drains the prefix already handed over. -/
private async def collectReceive (client : Client)
    (route : DispatchRoute) (subscription : Subscription)
    (deadline : Nat) (stopOnEmpty : Bool) (messages0 : Array Nats.Msg) :
    CollectReceiveOutcome := do
  let push : DispatchRoute := route
  let messages : Array Nats.Msg := messages0
  let outcome : CollectReceiveOutcome := .collected messages
  let running : Bool := true
  while running do
    let now : Nat :=
      await (LeanIn.Async.Machine.awaitOp push
        (LeanIn.Task.Async.ofIO client.fetchClock.now))
    if now ≥ deadline then
      let drained : Array Nats.Msg :=
        await (collectDrain.run subscription push messages)
      let outcome := .collected drained
      let running := false
    else
      let taken : MailboxTake Nats.Msg :=
        await (LeanIn.Async.Machine.awaitOp push
          (LeanIn.Task.Async.ofIO (Mailbox.tryTake subscription.mailbox)))
      match taken with
      | .value rawMessage =>
        let message : Nats.Msg := rawMessage
        let messages := messages.push message
        if stopOnEmpty && message.payload.size == 0 then
          let outcome := .collected messages
          let running := false
        else
          pure ()
      | .ended =>
        let endedAt : Nat :=
          await (LeanIn.Async.Machine.awaitOp push
            (LeanIn.Task.Async.ofIO client.fetchClock.now))
        if endedAt ≥ deadline then
          let drained : Array Nats.Msg :=
            await (collectDrain.run subscription push messages)
          let outcome := .collected drained
          let running := false
        else
          let outcome := .ended
          let running := false
      | .empty =>
        let remaining := deadline - now
        let whole := remaining / nanosecondsPerMillisecond
        let roundedUp :=
          if remaining % nanosecondsPerMillisecond == 0 then whole else whole + 1
        let quantum :=
          if roundedUp < fetchPollQuantumMs then roundedUp else fetchPollQuantumMs
        await (LeanIn.Async.Machine.awaitOp push
          (LeanIn.Runtime.Time.sleep client.fetchClock
            (Std.Time.Millisecond.Offset.ofNat quantum)))
  return outcome

/-- Run the compiled collect receive loop on the client's error channel,
reading the terminal refusal on the owner when the client ended before the
deadline. -/
private def collectReceiveMessages (client : Client) (subscription : Subscription)
    (deadline : Nat) (stopOnEmpty : Bool) (messages : Array Nats.Msg) :
    LeanIn.Task.EAsync ClientError (Array Nats.Msg) := do
  let push ← LeanIn.Task.EAsync.ofAsync DispatchRoute.capture
  let received ← LeanIn.Task.EAsync.ofAsync
    (unwrapTask (collectReceive client push subscription deadline stopOnEmpty messages))
  match received with
  | .collected messages => pure messages
  | .ended => throw (← fetchEndedError client)

/-- How one collect request transition opened its inbox and published its
request. -/
private inductive CollectOpenOutcome where
  | subscribeFailed (error : ClientError)
  | subscribed (inbox : String) (subscription : Subscription)
      (publishError? : Option ClientError)

/-- Allocate the next collect inbox counter, subscribe its reply inbox and
publish the request in one owner transition. -/
private def collectOpenTransition (client : Client) (subject : String)
    (mailbox : Mailbox Nats.Msg) (payload : ByteArray) (coalesce : Bool)
    (engine : Engine) :
    Except Nats.Client.Session.CommandError
      (CollectOpenOutcome × Engine × List Nats.Client.Session.Effect) :=
  let inbox := s!"COLLECT.{client.inboxId}.{engine.collectCounter}"
  let advanced := { engine with collectCounter := engine.collectCounter + 1 }
  if !advanced.closed && advanced.reconnecting then
    match Nats.Client.Session.subscribeWhileReconnecting advanced.session inbox none {} with
    | .error error => .ok (.subscribeFailed (commandError error), advanced, [])
    | .ok (sid, replay) =>
      let subscription : Subscription :=
        (Subscription.spec).ofImpl
          { subject := inbox, sid := sid, mailbox := mailbox,
            lane := clientLane client }
      let nextEngine :=
        { advanced with
            session := replay.state,
            mailboxes := { sid := sid, mailbox := mailbox } :: advanced.mailboxes }
      match Nats.Client.Session.publish nextEngine.session subject
          (some inbox) payload with
      | .error error =>
        .ok (.subscribed inbox subscription (some (.command error)), nextEngine, [])
      | .ok pubOutcome =>
        .ok (.subscribed inbox subscription none,
          { nextEngine with session := pubOutcome.state }, pubOutcome.effects)
  else
    match Nats.Client.Session.subscribe advanced.session inbox none {} with
    | .error error => .ok (.subscribeFailed (.command error), advanced, [])
    | .ok (sid, subOutcome) =>
      let subscription : Subscription :=
        (Subscription.spec).ofImpl
          { subject := inbox, sid := sid, mailbox := mailbox,
            lane := clientLane client }
      let nextEngine :=
        { advanced with
            session := subOutcome.state,
            mailboxes := { sid := sid, mailbox := mailbox } :: advanced.mailboxes }
      match Nats.Client.Session.publish nextEngine.session subject
          (some inbox) payload with
      | .error error =>
        .ok (.subscribed inbox subscription (some (.command error)),
          nextEngine, subOutcome.effects)
      | .ok pubOutcome =>
        .ok (.subscribed inbox subscription none,
          { nextEngine with session := pubOutcome.state },
          combineFetchEffects coalesce subOutcome.effects pubOutcome.effects)

/-- Publish one request on `subject` with a reply inbox and collect every
reply delivered to that inbox for up to `timeoutMs`.

The request's reply inbox comes from this client's collect namespace:
`COLLECT.<inboxId>.<counter>`, where the counter is allocated by the client
owner per command. It is a namespace of its own, so a collect's inbox never
collides with the request tracker's `INBOX.<inboxId>.<counter>` or a fetch's
`FETCH.<inboxId>.<counter>`, and concurrent collects on one client answer on
distinct inboxes. The inbox is subscribed before the request is published, so
no reply can arrive before the subscription exists.

Every message delivered to the inbox is collected in arrival order until
`timeoutMs` elapses on the client's fetch clock, or — when `stopOnEmpty` is set
— until the first empty-payload message, which is returned as the last entry.
The deadline drains every message already handed over, so a delivered reply is
never discarded by the bound, and the idle receive sleeps in bounded quanta on
the same clock, so no carrier step blocks. A request the session refuses to
publish is reported with its own command error after the inbox is withdrawn.

The call fails in two cases: a client that ends under the collect before the
deadline, with the client's first terminal cause (or a clean end's completion
refusal), and a collect inbox this open client refuses to withdraw, which is
that refusal itself rather than the replies it would have reported. A deadline
that is due at the same moment as the end wins and returns the replies
collected so far instead, and an earlier publish or receive failure stays the
failure the call returns even when its cleanup also fails.

The inbox is withdrawn on every completion, refusal and deadline path. This is
a one-shot bounded collection primitive, and a caller that wants another
collection calls `collect` again once the current replies have been processed. -/
def collect (client : Client) (subject : String) (payload : ByteArray)
    (timeoutMs : Nat := 5000) (stopOnEmpty : Bool := false) :
    LeanIn.Task.EAsync ClientError (Array Nats.Msg) := do
  ensureLane client
  let mailbox ← (liftIO (Mailbox.new Nats.Msg) :
    LeanIn.Task.EAsync ClientError (Mailbox Nats.Msg))
  let opened ← submitCommand (callerResultRoute := true) client fun engine => do
    let batching ← C4Seam.batching
    applyTransition client engine
      (collectOpenTransition client subject mailbox payload !batching)
  match opened with
  | .subscribeFailed error => throw error
  | .subscribed inbox subscription publishError? =>
    match publishError? with
    | some error => do
      let _ ← captureAs (withdrawFetchInbox client subscription)
      throw error
    | none =>
      let started ← (liftIO client.fetchClock.now : LeanIn.Task.EAsync ClientError Nat)
      let received ← captureAs
        (collectReceiveMessages client subscription
          (started + timeoutMs * nanosecondsPerMillisecond) stopOnEmpty #[])
      let cleanup ← captureAs (withdrawFetchInbox client subscription)
      match received with
      | .error error => throw error
      | .ok messages =>
        match cleanup with
        | .error error => throw error
        | .ok () => pure messages

/-! ## Durable handler registrations on the worker connection -/

/-- The text of an `IO.Error`, its user message unchanged. -/
private def ioCauseText : IO.Error → String
  | .userError message => message
  | other => toString other

/-- How one handler publication attempt ended on the connection's owner. -/
private inductive HandlerPublishOutcome where
  /-- The publication was written or buffered on the connection. -/
  | sent
  /-- The connection is terminal; the batch stops without a fault. -/
  | closed
  /-- The publication was refused or failed. -/
  | failure (failure : HandlerFailure)

/-- Apply one handler publication on the connection's serialized owner step.

The publication is encoded through the core session and written on the same
connection in effect order; while a replacement connection is awaited it joins
the bounded offline buffer, as a client publication does. A terminal connection
reports `closed`, so the handler batch stops silently after the service has
retired its accepted entries. -/
private def publishHandlerTransition (client : Client) (engine : Engine)
    (publication : HandlerPublication) :
    LeanIn.Task.Async (Engine × HandlerPublishOutcome) := do
  if engine.closed then pure (engine, .closed)
  else if engine.reconnecting then
    match Nats.Client.Recovery.pendingDecision (recoveryConfig engine.config)
        engine.pending.size with
    | .refuse => pure (engine, .failure (.publicationRefused .reconnectBufferExceeded))
    | .admit =>
      match Nats.Client.Session.publishWhileReconnecting engine.session
          publication.subject none publication.payload publication.headers
          engine.pending.size (engine.pending.size + 1) with
      | .error error => pure (engine, .failure (.publicationCommand error))
      | .ok outcome =>
        match applyOfflineEffects engine outcome.effects with
        | .error error => pure (engine, .failure (.publicationRefused error))
        | .ok next => pure (next, .sent)
  else
    match Nats.Client.Session.publish engine.session publication.subject none
        publication.payload publication.headers with
    | .error error => pure (engine, .failure (.publicationCommand error))
    | .ok outcome =>
      let next := { engine with session := outcome.state }
      match ← captureOutcome (executeEffects (some client) next.pulls next.channel
          next.mailboxes client.events next.requests next.flushes outcome.effects) with
      | .error error => do
        let (keeper, _) ← finishTerminal client engine next (some error) engine.mailboxes
        pure (keeper, .failure (.publicationRefused error))
      | .ok (.lost loss) => do
        let failure : HandlerFailure :=
          match loss with
          | .carrier (.transport error) => .publicationWrite error
          | .carrier error => .publicationRefused error
          | .session reason => .publicationRefused (.protocol reason)
        let keeper ← handleLost client next loss
        pure (keeper, .failure failure)
      | .ok (.ended cause) => do
        let (keeper, _) ← finishTerminal client next next
          (cause.map ClientError.protocol) next.mailboxes
        pure (keeper, .closed)
      | .ok .done =>
        match ← drainInterests client next with
        | (keeper, .error error) =>
          pure (keeper, .failure (.publicationRefused error))
        | (drained, .ok ended) =>
          if ended then pure (drained, .closed)
          else do
            let keeper ← settleWaiters client drained
            pure (keeper, if keeper.closed then .closed else .sent)

/-- Send one handler publication to the connection's owner loop and wait for
its outcome. The dispatcher runs on the connection's worker, so the owner step
serializes the write with every other connection transition. -/
private def submitHandlerPublication (client : Client) (publication : HandlerPublication) :
    LeanIn.Task.Async HandlerPublishOutcome := do
  let cell ← LeanIn.Task.Async.ofIO
    (LeanIn.Task.Join.new (α := HandlerPublishOutcome))
  let command : OwnerCommand :=
    ⟨fun engine => do
      let (keeper, outcome) ← publishHandlerTransition client engine publication
      let push ← LeanIn.Task.Async.push
      LeanIn.Task.Async.ofIO (LeanIn.Task.Join.resolve cell push outcome)
      pure keeper⟩
  match ← OwnerChannel.send client.owner (.command command) with
  | .sent => awaitJoin cell
  | .closed => pure .closed
  | .full =>
    LeanIn.Task.Async.ofIO
      (throw (IO.userError
        "WorkerEngine.submitHandlerPublication: a blocking send reported a full queue"))

private inductive HandlerWriteOutcome where
  | ok
  | closed
  | failed (failure : HandlerFailure)

/-- Write one ordered batch of handler publications, awaiting the test gate and
consulting the batch's publication predicate before each attempt. The first
refusal, refusal to publish, or failure stops the tail. -/
private async def writeHandlerPublications (client : Client)
    (route : DispatchRoute) (batch : HandlerBatch)
    (publications : List HandlerPublication) : HandlerWriteOutcome := do
  let push : DispatchRoute := route
  let pending : List HandlerPublication := publications
  let outcome : HandlerWriteOutcome := .ok
  let running : Bool := true
  while running do
    match pending with
    | [] =>
      let running := false
    | rawPublication :: rest =>
      let pending : List HandlerPublication := rest
      let publication : HandlerPublication := rawPublication
      await (LeanIn.Async.Machine.awaitOp push batch.beforePublication)
      let allowed : Bool :=
        await (LeanIn.Async.Machine.awaitOp push
          (LeanIn.Task.Async.ofIO batch.publicationAllowed))
      if allowed then
        let published : HandlerPublishOutcome :=
          await (LeanIn.Async.Machine.awaitOp push
            (submitHandlerPublication client publication))
        match published with
        | .sent => pure ()
        | .closed =>
          let outcome := .closed
          let running := false
        | .failure failure =>
          let outcome := .failed failure
          let running := false
      else
        let running := false
  return outcome

/-- Run one handler invocation's ordered batch on the connection: queued
publications in order, the completion transition, then the answer publications,
with one active batch per connection. A terminal connection stops without
commit or fault; a failure reports exactly once through the batch's callback. -/
private def runHandlerBatch (client : Client) (batch : HandlerBatch) :
    LeanIn.Task.Async Unit := do
  let push ← LeanIn.Task.Async.push
  let route ← DispatchRoute.capture
  let _ ← LeanIn.Task.Sync.Semaphore.acquire (batchSlot client)
  let closed? ← LeanIn.Task.Async.ofIO do
    match ← ReplayCell.peek client.terminal with
    | some _ => pure true
    | none => pure false
  if !closed? then do
    let failBatch (completed : Bool) (failure : HandlerFailure) : LeanIn.Task.Async Unit :=
      batch.fail completed failure
    match ← unwrapTask (writeHandlerPublications client route batch batch.publications) with
    | .closed => pure ()
    | .failed failure => failBatch false failure
    | .ok =>
      let completed ← LeanIn.Task.Async.ofIO (try
        pure ((.ok (← batch.complete)) :
          Except IO.Error (Option (List HandlerPublication)))
      catch error => pure (.error error))
      match completed with
      | .error error => failBatch false (.handler (ioCauseText error))
      | .ok none =>
        let err ← LeanIn.Task.Async.ofIO (try
          batch.commit
          pure (none : Option IO.Error)
        catch error => pure (some error))
        match err with
        | none => pure ()
        | some error => failBatch false (.handler (ioCauseText error))
      | .ok (some answers) =>
        match ← unwrapTask (writeHandlerPublications client route batch answers) with
        | .closed => pure ()
        | .failed failure => failBatch true failure
        | .ok =>
          let err ← LeanIn.Task.Async.ofIO (try
            batch.commit
            pure (none : Option IO.Error)
          catch error => pure (some error))
          match err with
          | none => pure ()
          | some error => failBatch false (.handler (ioCauseText error))
  LeanIn.Task.Sync.Semaphore.release (batchSlot client) push

/-- Run one handler fault completion under the connection's batch permit. -/
private def runHandlerFault (client : Client) (text : String)
    (fail : Bool → HandlerFailure → LeanIn.Task.Async Unit) :
    LeanIn.Task.Async Unit := do
  let push ← LeanIn.Task.Async.push
  let _ ← LeanIn.Task.Sync.Semaphore.acquire (batchSlot client)
  let closed? ← LeanIn.Task.Async.ofIO do
    match ← ReplayCell.peek client.terminal with
    | some _ => pure true
    | none => pure false
  if !closed? then do
    fail false (.handler text)
  LeanIn.Task.Sync.Semaphore.release (batchSlot client) push

/-- The worker-local dispatcher of one durable handler registration: take one
message at a time from the subscription's mailbox in order, run the handler
callback as a non-blocking child of this worker, apply its completions in
order, and then take the next message. The loop ends when the registration is
withdrawn or the client reaches its terminal latch, discarding any queued
messages beyond the accepted work. -/
private async def runHandlerDispatcher (client : Client)
    (route : DispatchRoute) (mailbox : Mailbox Nats.Msg)
    (stopped : IO.Ref Bool) (handler : HandlerCallback) : Unit := do
  let push : DispatchRoute := route
  let running : Bool := true
  while running do
    let stoppedNow : Bool :=
      await (LeanIn.Async.Machine.awaitOp push
        (LeanIn.Task.Async.ofIO do
          if ← stopped.get then pure true
          else
            match ← ReplayCell.peek client.terminal with
            | some _ => pure true
            | none => pure false))
    if stoppedNow then
      let running := false
    else
      let taken : Option Nats.Msg :=
        await (LeanIn.Async.Machine.awaitOp push (Mailbox.take mailbox))
      match taken with
      | none =>
        let running := false
      | some rawMessage =>
        let message : Nats.Msg := rawMessage
        let stoppedAfter : Bool :=
          await (LeanIn.Async.Machine.awaitOp push
            (LeanIn.Task.Async.ofIO do
              if ← stopped.get then pure true
              else
                match ← ReplayCell.peek client.terminal with
                | some _ => pure true
                | none => pure false))
        if stoppedAfter then
          let running := false
        else
          let completions : List HandlerCompletion :=
            await (LeanIn.Async.Machine.awaitOp push (handler message))
          let pendingCompletions : List HandlerCompletion := completions
          let processing : Bool := true
          while processing do
            match pendingCompletions with
            | [] =>
              let processing := false
            | rawCompletion :: rest =>
              let pendingCompletions : List HandlerCompletion := rest
              let completion : HandlerCompletion := rawCompletion
              match completion with
              | .batch rawBatch =>
                let batch : HandlerBatch := rawBatch
                await (LeanIn.Async.Machine.awaitOp push (runHandlerBatch client batch))
              | .fault rawText rawFail =>
                let text : String := rawText
                let fail : Bool → HandlerFailure → LeanIn.Task.Async Unit := rawFail
                await (LeanIn.Async.Machine.awaitOp push
                  (runHandlerFault client text fail))
  return ()

/-- Register a durable handler on the calling worker's connection: subscribe
the subject on the session, create its mailbox and worker-local dispatcher, and
return the sealed registration handle. The calling step must run on the worker
that owns the client. -/
def registerHandler (client : Client) (subject : String) (handler : HandlerCallback)
    (queueGroup : Option String := none) (options : Nats.Options := {})
    (onRegistered : String → IO Unit := fun _ => pure ()) :
    LeanIn.Task.EAsync ClientError HandlerRegistration := do
  ensureLane client
  let mailbox ← (liftIO (Mailbox.new Nats.Msg) :
    LeanIn.Task.EAsync ClientError (Mailbox Nats.Msg))
  let stopped ← (liftIO (IO.mkRef false) :
    LeanIn.Task.EAsync ClientError (IO.Ref Bool))
  let sid ← submitCommand client fun engine =>
    if engine.closed then pure (engine, .error (terminalRefusal engine))
    else if engine.reconnecting then
      match Nats.Client.Session.subscribeWhileReconnecting engine.session
          subject queueGroup options with
      | .error error => pure (engine, .error (commandError error))
      | .ok (sid, outcome) =>
        pure ({ engine with
                  session := outcome.state,
                  mailboxes := { sid := sid, mailbox := mailbox } :: engine.mailboxes },
          .ok sid)
    else
      applyTransition client engine fun base =>
        match Nats.Client.Session.subscribe base.session subject queueGroup options with
        | .error error => .error error
        | .ok (sid, outcome) =>
          .ok (sid,
            { base with
                session := outcome.state,
                mailboxes := { sid := sid, mailbox := mailbox } :: base.mailboxes },
            outcome.effects)
  let _ ← (liftIO (onRegistered sid) :
    LeanIn.Task.EAsync ClientError Unit)
  let dispatcher : LeanIn.Task.Async Unit := do
    let push ← DispatchRoute.capture
    unwrapTask (runHandlerDispatcher client push mailbox stopped handler)
  LeanIn.Task.background (LeanIn.Task.EAsync.ofAsync dispatcher)
  pure ((handlerRegistrationSpec).ofImpl
    { sid := sid, lane := clientLane client, mailbox := mailbox, stopped := stopped })

/-- Withdraw a durable handler registration: stop its dispatcher, unsubscribe
its interest on the connection's session, and close its mailbox. A withdrawal
while a replacement connection is awaited removes the retained interest without
writing on the lost connection. -/
def unregisterHandler (client : Client) (registration : HandlerRegistration) :
    LeanIn.Task.EAsync ClientError Unit := do
  ensureLane client
  let impl := registrationImpl registration
  liftIO (impl.stopped.set true)
  submitCommand client fun engine =>
    if !engine.closed && engine.reconnecting then
      match Nats.Client.Session.unsubscribeWhileReconnecting engine.session impl.sid with
      | .error error => pure (engine, .error (commandError error))
      | .ok outcome => do
        Mailbox.close impl.mailbox
        pure ({ engine with
                  session := outcome.state,
                  mailboxes := engine.mailboxes.filter
                    (fun entry => entry.sid != impl.sid) },
          .ok ())
    else
      applyTransition client engine
        (fun base =>
          match Nats.Client.Session.unsubscribe base.session impl.sid with
          | .error error => .error error
          | .ok outcome =>
            .ok ((), { base with
                         session := outcome.state,
                         mailboxes := base.mailboxes.filter
                           (fun entry => entry.sid != impl.sid) },
                 outcome.effects))
        (fun _ => Mailbox.close impl.mailbox)

/-! **Test-only seam.** Nothing here is part of the production client surface:
`start` installs the live clock as the fetch clock, and a caller of the
production API never observes this namespace. -/
namespace Testing

/-- **Test-only:** start a client whose fetch deadline runs on the supplied
clock.

The client is established by the same `start` as production, so the greeting,
the handshake acknowledgement and every request, flush and drain deadline keep
the live clock. Only the fetch clock — the one `fetch` reads its starting
instant from and sleeps its idle polls on — is replaced by `fetchClock`. Its
`now` is the monotone-nanosecond reading `Runtime.Clock.now` promises, and its
`sleep`/`schedule` are the supplied clock's own, so a run that wraps a harness
clock's scheduling to signal a timer and advances it manually can drive a
fetch's deadline and polling sleeps without waiting on the wall clock, while the
client's other deadlines are unaffected.

A caller must control and advance the supplied clock explicitly: it decides
when an armed poll or the deadline is reached. It must not run a
pending-before-deadline check under an auto-advancing driver such as
`Runtime.runVirtual`, because that driver advances the clock on every idle round
and would reach the deadline before the check could observe the fetch still
pending. -/
def startWithFetchClock {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (config : Config) (fetchClock : LeanIn.Runtime.Clock) :
    LeanIn.Task.EAsync ClientError Client := do
  let client ← startOn e config
  pure ((spec).withFetchClock client fetchClock)

/-- **Test-only:** start a client whose recovery retry waits, jitter samples and
replacement greeting deadlines read `recoveryClock`.

The initial establishment keeps the production live clock for its greeting and
handshake acknowledgement, and every fetch keeps the live fetch clock. Only the
recovery waits and the replacement greeting deadlines read the supplied clock,
so a check can release each retry and each replacement's deadline exactly. It is
not part of the supported end-user API. -/
def startWithRecoveryClock {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (config : Config) (recoveryClock : RecoveryClock) :
    LeanIn.Task.EAsync ClientError Client :=
  startOnInternal e config none (some recoveryClock)

end Testing

end Client

/-! ## Facade support on the worker connection engine -/

/-- The session-side observation of one subscription, read on the owner step. -/
structure SubscriptionObservationData where
  /-- Core subscription queue depth. -/
  queued : Nat
  /-- Whether the `block` policy holds its single pending message. -/
  blocked : Bool
  /-- Messages the core queue received. -/
  received : Nat
  /-- Messages the core queue delivered. -/
  delivered : Nat
  /-- Messages the core queue dropped at its bound. -/
  dropped : Nat
  /-- Rising-edge slow-consumer reports observed for this sid. -/
  slowConsumerReports : Nat

/-- Read the session-side observation of one subscription without changing any
runtime decision. Returns `none` for an unknown or withdrawn sid. -/
def observeSubscriptionData (client : Client) (sid : String) :
    LeanIn.Task.EAsync ClientError (Option SubscriptionObservationData) := do
  ensureLane client
  submitCommand client fun engine => do
    let reports ← LeanIn.Task.Async.ofIO
      (Client.slowConsumerReports client |>.atomically do
        let current ← get
        pure (((current.find? (fun entry => entry.1 == sid)).map (fun entry => entry.2)).getD 0))
    let value :=
      match engine.session.interests.find? (fun interest => interest.subscription.sid == sid) with
      | none => none
      | some interest => some {
          queued := interest.subscription.queue.length
          blocked := interest.subscription.blocked.isSome
          received := interest.subscription.received
          delivered := interest.subscription.delivered
          dropped := interest.subscription.dropped
          slowConsumerReports := reports }
    pure (engine, .ok value)

/-- Run one IO action in the connection's owner step and settle once it has
run. -/
def runOwnerAction (client : Client) (action : IO Unit) :
    LeanIn.Task.EAsync ClientError Unit := do
  ensureLane client
  submitCommand client fun engine => do
    let result ← LeanIn.Task.Async.ofIO (try
        action
        pure (none : Option IO.Error)
      catch error => pure (some error))
    match result with
    | none => pure (engine, .ok ())
    | some error => pure (engine, .error (.protocol (Client.ioCauseText error)))

/-- Register a pull subscription on the calling worker's connection. The
session owns the bounded queue and its drop policy; a take announces readiness
and pumps at most one accepted head into the caller's mailbox. -/
def subscribePull (client : Client) (subject : String)
    (queueGroup : Option String := none) (options : Nats.Options := {}) :
    LeanIn.Task.EAsync ClientError PullRegistration := do
  ensureLane client
  let mailbox ← (liftIO (Mailbox.new Nats.Msg) :
    LeanIn.Task.EAsync ClientError (Mailbox Nats.Msg))
  let state ← (liftIO (Std.Mutex.new ({} : PullState)) :
    LeanIn.Task.EAsync ClientError (Std.Mutex PullState))
  let lane := Client.clientLane client
  let sid ← submitCommand client fun engine =>
    if engine.closed then pure (engine, .error (terminalRefusal engine))
    else if engine.reconnecting then
      match Nats.Client.Session.subscribeWhileReconnecting engine.session
          subject queueGroup options with
      | .error error => pure (engine, .error (commandError error))
      | .ok (sid, outcome) =>
        pure ({ engine with
                  session := outcome.state,
                  pulls :=
                    { sid := sid, subject := subject, lane := lane,
                      mailbox := mailbox, state := state } :: engine.pulls },
          .ok sid)
    else
      applyTransition client engine fun base =>
        match Nats.Client.Session.subscribe base.session subject queueGroup options with
        | .error error => .error error
        | .ok (sid, outcome) =>
          .ok (sid,
            { base with
                session := outcome.state,
                pulls :=
                  { sid := sid, subject := subject, lane := lane,
                    mailbox := mailbox, state := state } :: base.pulls },
            outcome.effects)
  pure ((pullRegistrationSpec).ofImpl
    { entry := { sid := sid, subject := subject, lane := lane,
                 mailbox := mailbox, state := state } })

/-- Take one accepted pull delivery, announcing readiness on the first call.
The caller's computation parks on the pull mailbox until one accepted message
is available or admission seals; an accepted message stays readable after
sealing before a later take reports `none`. -/
def pullTake (client : Client) (registration : PullRegistration) :
    LeanIn.Task.EAsync ClientError (Option Nats.Msg) := do
  let entry := pullEntryOf registration
  requireLane entry.lane
  let announce ← LeanIn.Task.EAsync.ofAsync
    (LeanIn.Task.Async.ofIO
      (entry.state.atomically do
        let current ← get
        if current.announced || current.closed then pure false
        else
          set { current with announced := true }
          pure true))
  if announce then
    let _ ← LeanIn.Task.EAsync.ofAsync
      (captureOutcome (submitCommand client fun engine => do
        let engine ← pumpPulls client engine
        pure (engine, .ok ())))
    LeanIn.Task.EAsync.ofAsync (Mailbox.take entry.mailbox)
  else
    LeanIn.Task.EAsync.ofAsync (Mailbox.take entry.mailbox)

/-- Acknowledge the taken pull delivery, releasing the home for the next
queued head. Acknowledging an already released home is a no-op. -/
def pullAck (client : Client) (registration : PullRegistration) :
    LeanIn.Task.EAsync ClientError Unit := do
  let entry := pullEntryOf registration
  requireLane entry.lane
  let was ← LeanIn.Task.EAsync.ofAsync
    (LeanIn.Task.Async.ofIO
      (entry.state.atomically do
        let current ← get
        if current.inFlight then
          set { current with inFlight := false }
          pure true
        else pure false))
  if was then do
    let _ ← LeanIn.Task.EAsync.ofAsync
      (captureOutcome (submitCommand client fun engine => do
        let engine ← pumpPulls client engine
        pure (engine, .ok ())))
    pure ()
  else pure ()

/-- Withdraw a pull subscription: unsubscribe its session interest, seal
admission and close its mailbox while already accepted messages stay readable,
and remove its pull entry. -/
def pullUnsubscribe (client : Client) (registration : PullRegistration) :
    LeanIn.Task.EAsync ClientError Unit := do
  ensureLane client
  let entry := pullEntryOf registration
  submitCommand client fun engine =>
    if engine.closed then pure (engine, .error (terminalRefusal engine))
    else if engine.reconnecting then
      match Nats.Client.Session.unsubscribeWhileReconnecting engine.session entry.sid with
      | .error error => pure (engine, .error (commandError error))
      | .ok outcome => do
        LeanIn.Task.Async.ofIO
          (entry.state.atomically do
            let current ← get
            set { current with closed := true })
        Mailbox.close entry.mailbox
        pure ({ engine with
                  session := outcome.state,
                  pulls := engine.pulls.filter (fun pull => pull.sid != entry.sid) },
          .ok ())
    else
      applyTransition client engine
        (fun base =>
          match Nats.Client.Session.unsubscribe base.session entry.sid with
          | .error error => .error error
          | .ok outcome =>
            .ok ((), { base with
                         session := outcome.state,
                         pulls := base.pulls.filter (fun pull => pull.sid != entry.sid) },
                 outcome.effects))
        (fun _ => do
          LeanIn.Task.Async.ofIO
            (entry.state.atomically do
              let current ← get
              set { current with closed := true })
          Mailbox.close entry.mailbox)

/-- Whether the pull subscription currently holds an accepted or
unacknowledged delivery. -/
def pullInFlight (registration : PullRegistration) : IO Bool :=
  (pullEntryOf registration).state.atomically do
    return (← get).inFlight

private def operationErrorText : OperationError → String
  | .transport error =>
    match error with
    | .connect message => message
    | .dns message => message
    | .deadline => "the deadline expired"
    | .cancelled => "the operation was cancelled"
    | .busy => "the client was already busy"
    | .closed => "the connection was already closed"
    | .io message => message
  | .websocket error => WebSocketError.describe error

private def returnPublicationToHandler (publication : Dispatch.ReturnPublication) :
    HandlerPublication :=
  { subject := publication.subject
    headers := publication.headers
    payload := publication.payload }

private def returnPublicationFailureOf : HandlerFailure → Dispatch.ReturnFailure
  | .handler text => .handler text
  | .publicationCommand error => .publication (.command error)
  | .publicationWrite error =>
    .publication (.write (.userError (operationErrorText error)))
  | .publicationRefused error =>
    .publication (.write (.userError (ClientError.message error)))

private def guardBackground (act : LeanIn.Task.Async Unit)
    (onError : IO.Error → IO Unit) : LeanIn.Task.Async Unit :=
  ⟨fun k ctx => do
    try
      act.step (fun _ ctx' => k () ctx') ctx
    catch error =>
      try onError error catch _ => pure ()
      k () ctx⟩

private def spawnBackground (act : LeanIn.Task.Async Unit) :
    LeanIn.Task.EAsync ClientError Unit :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.background act)

private def scheduleReturnBatch (client : Client) (item : Dispatch.ReturnItem)
    (complete : IO (Option (List HandlerPublication)))
    (commit : IO Unit) : LeanIn.Task.EAsync ClientError Unit := do
  let batch : HandlerBatch :=
    { publications := item.publications.map returnPublicationToHandler
      complete := complete
      commit := commit
      fail := fun completed failure =>
        LeanIn.Task.Async.ofIO (try
            item.fail completed (returnPublicationFailureOf failure)
          catch _ => pure ())
      beforePublication := item.beforePublication }
  let act := guardBackground
    (show LeanIn.Task.Async Unit from Client.runHandlerBatch client batch)
    (fun error => try item.fail false (.handler (Client.ioCauseText error)) catch _ => pure ())
  spawnBackground act

/-- Admit one typed return item on the connection's ordered publication path
and return once the batch computation is scheduled. The batch writes queued
publications in order, runs the completion transition, writes answers and runs
the commit or failure callback exactly once. -/
def submitReturn (client : Client) (item : Dispatch.ReturnItem) :
    LeanIn.Task.EAsync ClientError Unit := do
  ensureLane client
  let latch ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO
    (Client.terminal client |> ReplayCell.peek))
  match latch with
  | some cause => throw (.command (.phase (.closed (cause.map endCauseText))))
  | none =>
    match item.outcome with
    | .fault text =>
      let failAction : Bool → HandlerFailure → LeanIn.Task.Async Unit :=
        fun completed _ =>
          LeanIn.Task.Async.ofIO (try
              item.fail completed (.handler text)
            catch _ => pure ())
      let act := guardBackground
        (show LeanIn.Task.Async Unit from Client.runHandlerFault client text failAction)
        (fun error => try item.fail false (.handler (Client.ioCauseText error)) catch _ => pure ())
      spawnBackground act
    | .ack => scheduleReturnBatch client item (pure none) item.commit
    | .completion complete =>
      let committed ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO (IO.mkRef false))
      let commitOnce : IO Unit := do
        let already ← committed.get
        if !already then
          committed.set true
          item.commit
      let completeAction : IO (Option (List HandlerPublication)) := do
        let answers? ← complete
        match answers? with
        | none =>
          committed.set true
          item.commit
          pure none
        | some answers =>
          pure (some (answers.map returnPublicationToHandler))
      scheduleReturnBatch client item completeAction commitOnce

end Nats.Transport.LeanIn.WorkerEngine

namespace Nats.Transport.LeanIn.Dispatch

open Nats

/-! ## Facade over the worker connection engine -/

private def socketHostPort (address : Std.Net.SocketAddress) : String × UInt16 :=
  (address.ipAddr.toString, address.port)

private def toEngineConfig (config : Config) : WorkerEngine.Config :=
  let (host, port) := socketHostPort config.address
  let endpoint :=
    match config.tls with
    | some (tlsHost, tlsConfig) => .tls tlsHost port tlsConfig config.readSize
    | none => .tcp host port config.readSize
  let recovery := config.recovery
  { endpoint := endpoint
    credential := config.credential
    signer := config.signer
    inboxId := config.inboxId
    connectTimeoutMs := config.connectTimeoutMs.toNat
    allowReconnect := recovery.allowReconnect
    retryOnFailedConnect := recovery.retryOnFailedConnect
    maxReconnect := recovery.maxReconnect
    reconnectWaitMs := recovery.reconnectWaitMs
    reconnectJitterMs := recovery.reconnectJitterMs
    reconnectJitterTlsMs := recovery.reconnectJitterTlsMs
    reconnectBufferBytes := recovery.reconnectBufferBytes }

private def netErrorText : LeanIn.Net.Error → String
  | .connect message => message
  | .dns message => message
  | .deadline => "the deadline expired"
  | .cancelled => "the operation was cancelled"
  | .busy => "the client was already busy"
  | .closed => "the connection was already closed"
  | .io message => message

private def operationErrorText : OperationError → String
  | .transport error => netErrorText error
  | .websocket error => WebSocketError.describe error

private def mapClientError : WorkerEngine.ClientError → Error
  | .unsupportedScheme scheme => .connect (.local s!"unsupported scheme {scheme}")
  | .connect error =>
    .connect
      (match error with
       | .connect message => .failed message
       | .dns message => .failed message
       | .deadline => .timedOut
       | .cancelled => .local "the connection was cancelled"
       | .busy => .local "the connection was already busy"
       | .closed => .local "the connection was already closed"
       | .io message => .failed message)
  | .connectTimeout _ => .connect .timedOut
  | .tls error => .tls error
  | .handshake error =>
    .protocol s!"the session refused the greeting: {repr error}"
  | .command (.phase (.closed _)) => .closed
  | .command error => .command error
  | .transport error => .connectionLost (.userError (operationErrorText error))
  | .protocol reason => .protocol reason
  | .peerClosed => .connectionLost (.userError "the peer closed the connection")
  | .flushTimeout timeoutMs =>
    .connectionLost (.userError s!"the flush was not acknowledged within {timeoutMs} ms")
  | .fetchRequest message => .protocol message
  | .noServers =>
    .connectionLost (.userError "nats: no servers available for connection")
  | .reconnecting => .connectionLost (.userError "nats: connection reconnecting")
  | .flushConnectionClosed => .closed
  | .reconnectBufferExceeded => .protocol "nats: outbound buffer limit exceeded"
  | .workerUnbound => .workerUnbound
  | .wrongWorker => .wrongWorker
  | .connectionExists =>
    .connect (.local (WorkerEngine.ClientError.message .connectionExists))
  | .cleanupFailed primary failures =>
    .cleanupFailed (mapClientError primary) failures

private def liftEngine {α : Type}
    (computation : LeanIn.Task.EAsync WorkerEngine.ClientError α) :
    LeanIn.Task.EAsync Error α :=
  ⟨fun k ctx => computation.step (fun result ctx' => match result with
    | .ok value => k (.ok value) ctx'
    | .error error => k (.error (mapClientError error)) ctx') ctx⟩

private def liftIO {α : Type} (act : IO α) : LeanIn.Task.EAsync Error α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO act)

private def handlerFaultText : IO.Error → String
  | .userError message => message
  | other => toString other

private structure FacadeSubState where
  sidRef : IO.Ref String
  inFlight : Std.Mutex Bool
  faults : Std.Mutex Nat
  lastFault : Std.Mutex (Option SubscriptionFault)

private def FacadeSubState.new : IO FacadeSubState := do
  let sidRef ← (IO.mkRef "" : IO (IO.Ref String))
  let inFlight ← Std.Mutex.new false
  let faults ← Std.Mutex.new (0 : Nat)
  let lastFault ← Std.Mutex.new (none : Option SubscriptionFault)
  pure { sidRef, inFlight, faults, lastFault }

private def FacadeSubState.recordFault (state : FacadeSubState) (text : String) : IO Unit := do
  let sid ← state.sidRef.get
  state.faults.atomically do
    let current ← get
    set (current + 1)
  state.lastFault.atomically do
    set (some ({ sid := sid, message := text } : SubscriptionFault))

private def FacadeSubState.snapshot (state : FacadeSubState) :
    IO (Bool × Nat × Option SubscriptionFault) := do
  let inFlight ← state.inFlight.atomically do return (← get)
  let faults ← state.faults.atomically do return (← get)
  let lastFault ← state.lastFault.atomically do return (← get)
  pure (inFlight, faults, lastFault)

private def runFacadeHandler (hooks : OwnerHooks) (state : FacadeSubState)
    (handler : DeliveryHandler) (message : Nats.Msg) :
    LeanIn.Task.Async (List WorkerEngine.HandlerCompletion) :=
  ⟨fun k ctx => do
    let outcomeCell ← (LeanIn.Task.Join.new :
      IO (LeanIn.Task.Join (Except IO.Error Unit)))
    let faultCancel ← LeanIn.Task.Cancel.freshCleanup (fun error => do
      let _ ← LeanIn.Task.Join.resolveFirst? outcomeCell ctx.resume (.error error)
      pure ())
    let handlerCtx := { ctx with cancel := faultCancel }
    let sid ← state.sidRef.get
    state.inFlight.atomically do set true
    let run : LeanIn.Task.Async Unit := do
      LeanIn.Task.Async.ofIO (hooks.onDeliver sid message)
      handler message
    try
      run.step
        (fun _ _ => do
          let _ ← LeanIn.Task.Join.resolveFirst? outcomeCell ctx.resume (.ok ()))
        handlerCtx
    catch error =>
      let _ ← LeanIn.Task.Join.resolveFirst? outcomeCell ctx.resume (.error error)
    LeanIn.Task.Join.onReady outcomeCell ctx (fun outcome _ => do
      state.inFlight.atomically do set false
      match outcome with
      | .ok () => k ([] : List WorkerEngine.HandlerCompletion) ctx
      | .error error =>
        let text := handlerFaultText error
        let failAction : Bool → WorkerEngine.HandlerFailure →
            LeanIn.Task.Async Unit :=
          fun _ _ => LeanIn.Task.Async.ofIO (state.recordFault text)
        k ([WorkerEngine.HandlerCompletion.fault text failAction]) ctx)⟩

private structure FacadeEpisode where
  client : WorkerEngine.Client
  hooks : OwnerHooks
  subs : Std.Mutex
    (List (String × WorkerEngine.HandlerRegistration × FacadeSubState))
  pulls : Std.Mutex (List (String × WorkerEngine.PullRegistration))

private structure EpisodeSpec where
  ty : Type
  ofImpl : FacadeEpisode → ty
  toImpl : ty → FacadeEpisode

private def episodeSpecImpl : EpisodeSpec where
  ty := FacadeEpisode
  ofImpl := id
  toImpl := id

private opaque episodeSpec : EpisodeSpec := episodeSpecImpl

/-- A dispatch connection facade over the calling worker's connection engine.
Its representation is private: a caller drives the subscription, pull,
observation, publication, return, flush, close and terminal-wait operations
below and cannot reach the engine, session or socket. -/
def Episode : Type := (episodeSpec).ty

private def episodeImpl (episode : Episode) : FacadeEpisode :=
  (episodeSpec).toImpl episode

private structure PullCore where
  episode : Episode
  registration : WorkerEngine.PullRegistration

private structure PullSubscriptionSpec where
  ty : Type
  ofImpl : PullCore → ty
  toImpl : ty → PullCore

private def pullSubscriptionSpecImpl : PullSubscriptionSpec where
  ty := PullCore
  ofImpl := id
  toImpl := id

private opaque pullSubscriptionSpec : PullSubscriptionSpec := pullSubscriptionSpecImpl

/-- A caller-owned pull subscription over the worker connection. Its
representation is private: the caller reads its subject and sid, takes and
acknowledges deliveries, and withdraws it. -/
def PullSubscription : Type := (pullSubscriptionSpec).ty

namespace PullSubscription

private def core (subscription : PullSubscription) : PullCore :=
  (pullSubscriptionSpec).toImpl subscription

/-- The subject this pull subscription was made on. -/
def subject (subscription : PullSubscription) : String :=
  WorkerEngine.PullRegistration.subject (core subscription).registration

/-- The subscription id the session allocated. -/
def sid (subscription : PullSubscription) : String :=
  WorkerEngine.PullRegistration.sid (core subscription).registration

end PullSubscription

private def exitCauseOf : WorkerEngine.ClientError → ExitCause
  | .protocol reason => .protocolFailure reason
  | .peerClosed => .connectionLost (.userError "the peer closed the connection")
  | .transport error => .connectionLost (.userError (operationErrorText error))
  | .connect error => .connectionLost (.userError s!"the connection failed: {netErrorText error}")
  | other => .connectionLost (.userError (WorkerEngine.ClientError.message other))

/-- Start the calling worker's connection through the worker connection engine
with the supplied owner hooks. -/
def startWithHooks {cap : Nat} (e : LeanIn.Runtime.Executor cap) (config : Config)
    (ownerHooks : OwnerHooks) : LeanIn.Task.EAsync Error Episode := do
  let client ← liftEngine (WorkerEngine.Client.startOn e (toEngineConfig config))
  liftIO (WorkerEngine.Client.onTerminal client ownerHooks.onEnd)
  let subs ← liftIO (Std.Mutex.new
    ([] : List (String × WorkerEngine.HandlerRegistration × FacadeSubState)))
  let pulls ← liftIO (Std.Mutex.new ([] : List (String × WorkerEngine.PullRegistration)))
  pure ((episodeSpec).ofImpl
    { client := client, hooks := ownerHooks, subs := subs, pulls := pulls })

/-- Start one dispatch facade over the supplied executor's worker connection. -/
def start {cap : Nat} (e : LeanIn.Runtime.Executor cap) (config : Config) :
    LeanIn.Task.EAsync Error Episode :=
  startWithHooks e config {}

namespace Episode

/-- Start the calling worker's connection through the worker connection engine
with the supplied owner hooks. -/
def startWithHooks {cap : Nat} (e : LeanIn.Runtime.Executor cap) (config : Config)
    (ownerHooks : OwnerHooks) : LeanIn.Task.EAsync Error Episode :=
  _root_.Nats.Transport.LeanIn.Dispatch.startWithHooks e config ownerHooks

/-- Start one dispatch facade over the supplied executor's worker connection. -/
def start {cap : Nat} (e : LeanIn.Runtime.Executor cap) (config : Config) :
    LeanIn.Task.EAsync Error Episode :=
  _root_.Nats.Transport.LeanIn.Dispatch.start e config

private def registerPush (episode : Episode) (subject : String)
    (handler : DeliveryHandler) (queueGroup : Option String)
    (options : Nats.Options) (onRegistered : String → IO Unit) :
    LeanIn.Task.EAsync Error String := do
  let impl := episodeImpl episode
  let state ← liftIO FacadeSubState.new
  let core ← liftEngine
    (WorkerEngine.Client.registerHandler impl.client subject
      (fun message => runFacadeHandler impl.hooks state handler message)
      queueGroup options (fun sid => state.sidRef.set sid))
  let sid := WorkerEngine.HandlerRegistration.sid core
  liftIO (state.sidRef.set sid)
  liftIO (onRegistered sid)
  liftIO (impl.subs.atomically do
    modify fun entries => entries ++ [(sid, core, state)])
  pure sid

/-- Subscribe to a subject and bind its delivery handler on the connection's
worker. The handler runs as a non-blocking task child of that worker, one
in-flight delivery per subscription in subscription order; both affinities
deliver on the connection's worker. -/
def subscribeWithHandler (episode : Episode) (subject : String)
    (handler : DeliveryHandler)
    (affinity : SubscriptionAffinity := .bound)
    (queueGroup : Option String := none) (options : Nats.Options := {}) :
    LeanIn.Task.EAsync Error String := do
  let _ := affinity
  registerPush episode subject handler queueGroup options (fun _ => pure ())

/-- Subscribe to a subject with a caller-owned pull loop. -/
def subscribePull (episode : Episode) (subject : String)
    (queueGroup : Option String := none) (options : Nats.Options := {}) :
    LeanIn.Task.EAsync Error PullSubscription := do
  let impl := episodeImpl episode
  let registration ← liftEngine
    (WorkerEngine.subscribePull impl.client subject queueGroup options)
  let sid := WorkerEngine.PullRegistration.sid registration
  liftIO (impl.pulls.atomically do
    modify fun entries => entries ++ [(sid, registration)])
  pure ((pullSubscriptionSpec).ofImpl
    { episode := episode, registration := registration })

/-- Subscribe to a subject with a no-op handler, reporting the allocated sid. -/
def subscribeWith (episode : Episode) (subject : String)
    (queueGroup : Option String := none) (options : Nats.Options := {})
    (onRegistered : String → IO Unit) :
    LeanIn.Task.EAsync Error String :=
  registerPush episode subject (fun _ => pure ()) queueGroup options onRegistered

/-- Subscribe to a subject with a no-op handler. -/
def subscribe (episode : Episode) (subject : String)
    (queueGroup : Option String := none) (options : Nats.Options := {}) :
    LeanIn.Task.EAsync Error String :=
  subscribeWith episode subject queueGroup options (fun _ => pure ())

/-- Withdraw a subscription by sid, running `onForgotten` after the withdrawal
succeeds. -/
def unsubscribeWith (episode : Episode) (sid : String) (onForgotten : IO Unit) :
    LeanIn.Task.EAsync Error Unit := do
  let impl := episodeImpl episode
  let push? ← liftIO (impl.subs.atomically do
    let entries ← get
    pure (entries.find? (fun entry => entry.1 == sid)))
  match push? with
  | some (_, registration, _) =>
    liftEngine (WorkerEngine.Client.unregisterHandler impl.client registration)
    liftIO (impl.subs.atomically do
      modify fun entries => entries.filter (fun entry => entry.1 != sid))
    liftIO onForgotten
  | none =>
    let pull? ← liftIO (impl.pulls.atomically do
      let entries ← get
      pure (entries.find? (fun entry => entry.1 == sid)))
    match pull? with
    | some (_, registration) =>
      liftEngine (WorkerEngine.pullUnsubscribe impl.client registration)
      liftIO (impl.pulls.atomically do
        modify fun entries => entries.filter (fun entry => entry.1 != sid))
      liftIO onForgotten
    | none =>
      throw (.command (.subscription sid))

/-- Withdraw a subscription by sid. -/
def unsubscribe (episode : Episode) (sid : String) :
    LeanIn.Task.EAsync Error Unit :=
  unsubscribeWith episode sid (pure ())

/-- Read-only observation of one subscription's session counters, in-flight bit
and scoped fault observation. Returns `none` for an unknown or withdrawn sid. -/
def observeSubscription (episode : Episode) (sid : String) :
    LeanIn.Task.EAsync Error (Option SubscriptionObservation) := do
  let impl := episodeImpl episode
  let data? ← liftEngine (WorkerEngine.observeSubscriptionData impl.client sid)
  match data? with
  | none => pure none
  | some data => do
    let push? ← liftIO (impl.subs.atomically do
      let entries ← get
      pure (entries.find? (fun entry => entry.1 == sid)))
    let (inFlight, faults, lastFault) ←
      match push? with
      | some (_, _, state) => liftIO state.snapshot
      | none =>
        let pull? ← liftIO (impl.pulls.atomically do
          let entries ← get
          pure (entries.find? (fun entry => entry.1 == sid)))
        match pull? with
        | some (_, registration) => do
          let flight ← liftIO (WorkerEngine.pullInFlight registration)
          pure (flight, 0, none)
        | none => pure (false, 0, none)
    pure (some
      { sid := sid
        queued := data.queued
        blocked := data.blocked
        received := data.received
        delivered := data.delivered
        dropped := data.dropped
        slowConsumer := data.slowConsumerReports > 0
        slowConsumerReports := data.slowConsumerReports
        inFlight := inFlight
        faults := faults
        lastFault := lastFault })

/-- Run one owner-step action and settle once it has run. -/
def runHost (episode : Episode) (action : IO Unit) :
    LeanIn.Task.EAsync Error Unit :=
  liftEngine (WorkerEngine.runOwnerAction (episodeImpl episode).client action)

/-- Publish one message, optionally with a reply subject and header block. -/
def publish (episode : Episode) (subject : String) (payload : ByteArray)
    (replyTo : Option String := none)
    (headers : Option Nats.Headers.HeaderBlock := none) :
    LeanIn.Task.EAsync Error Unit :=
  liftEngine (WorkerEngine.Client.publishWithReply (episodeImpl episode).client
    subject payload replyTo headers)

/-- Admit one typed return item on the connection's ordered publication path. -/
def sendReturn (episode : Episode) (item : ReturnItem) :
    LeanIn.Task.EAsync Error Unit :=
  liftEngine (WorkerEngine.submitReturn (episodeImpl episode).client item)

/-- Issue the connection's next numbered flush and await its acknowledgement. -/
def flush (episode : Episode) : LeanIn.Task.EAsync Error Unit :=
  liftEngine (WorkerEngine.Client.flush (episodeImpl episode).client)

/-- Close the worker connection cleanly. -/
def close (episode : Episode) : LeanIn.Task.EAsync Error Unit :=
  liftEngine (WorkerEngine.Client.close (episodeImpl episode).client)

/-- Wait for the connection's terminal typed cause: a clean local close is
`bodyEnded`, a peer close or carrier loss is `connectionLost`, and a terminal
protocol input is `protocolFailure`. -/
def waitClosed (episode : Episode) : LeanIn.Task.EAsync Error ExitCause := do
  let cause? ← liftEngine
    (WorkerEngine.Client.waitClosedSettled (episodeImpl episode).client)
  match cause? with
  | none => pure .bodyEnded
  | some cause => pure (exitCauseOf cause)

end Episode

namespace PullSubscription

/-- Park the caller's computation until one accepted pull delivery is
available or admission seals, returning `some message` or `none`. -/
def take (subscription : PullSubscription) :
    LeanIn.Task.EAsync Error (Option Nats.Msg) :=
  let core := core subscription
  liftEngine (WorkerEngine.pullTake (episodeImpl core.episode).client core.registration)

/-- Acknowledge the taken delivery and release the subscription for its next
queued head. -/
def ack (subscription : PullSubscription) :
    LeanIn.Task.EAsync Error Unit :=
  let core := core subscription
  liftEngine (WorkerEngine.pullAck (episodeImpl core.episode).client core.registration)

/-- Withdraw this pull subscription; an already accepted message remains
readable by `take` before a later `take` reports `none`. -/
def unsubscribe (subscription : PullSubscription) :
    LeanIn.Task.EAsync Error Unit :=
  let core := core subscription
  Episode.unsubscribe core.episode
    (WorkerEngine.PullRegistration.sid core.registration)

end PullSubscription

end Nats.Transport.LeanIn.Dispatch
