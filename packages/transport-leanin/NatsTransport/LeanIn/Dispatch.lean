import Nats.Client
import Nats.Client.Session
import Nats.Client.Recovery
import Nats.Connection
import Nats.Headers
import Nats.Msg
import Nats.JetStream.Fetch.Json
import Nats.JetStream.Fetch.Receive
import NatsTransport.LeanIn.Tls
import NatsTransport.LeanIn.Channel
import NatsTransport.LeanIn.WebSocket
import NatsTransport.S3Gate
import LeanIn.Net.Tcp
import LeanIn.Net.Transport
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Net
import LeanIn.Runtime.Time
import LeanIn.Task.Sync

/-!
# The dispatch connection support

One NATS connection episode is owned by one carrier from birth. `start` dials
through the unified byte-transport abstraction: plain TCP connects a
`LeanIn.Net.Tcp.PinnedClient` and uses `PinnedClient.transport`; direct TLS
connects the same way, reads the plaintext `INFO` preface with
`Tls.readPrefaceUntil`, upgrades the handle with `Tls.start`, and uses
`Tls.Stream.transport`. The owning carrier is the handle's owner for the whole
episode. A clean body end is the connection ending on its own; a carrier failure
or body error is the connection-lost arm that the retry loop re-dials under the
pure `Nats.Client.Recovery` policy. A protocol failure is a normal body end with
the protocol's own cause, so it is never mistaken for a redial. Teardown closes
the selected transport and classifies a close failure as the lost arm, as a
body error combined with a close error is also lost.

Inside the owner loop one Task computation holds every connection value: the
`Nats.Client.Session.State` is carried through the loop and advanced only there,
the owner is the sole socket reader and sole socket writer, and its effects run
in order. Control items (subscribe, unsubscribe, publish, flush, close), home
events, read-outcome wakes, return-item wakes and batch-completion signals ride
the bounded control handoff `controls : Handoff Unit Control` (capacity one on
its data ring and `controlChannelCapacity` on its control ring), whose strict
owner wake route is the retained `SharedWake` registration for worker 0. The
owner takes a bounded control prefix per turn without parking on an item and
settles each taken item's in-flight count; when no control, read outcome,
takeable return or immediate work is available it parks on `controls`' owner
wake, whose unused data ring keeps it from waking for a queued return item.

The handshake is the protocol's own: the server's `INFO` is fed to the session,
its `CONNECT` effect is written, and a numbered flush `PING` follows; the
episode is established once the matching `PONG` is acknowledged by the session
(or, on a replacement connection, once the retained subscriptions replay and
the replacement's handshake flush is acknowledged). Frame delivery is wire
order: each read chunk is fed to `Nats.Client.Session.feed`, whose splitter
keeps partial frames buffered until the rest arrives, so frames are applied in
the order their bytes arrived.

**The live reader and the no-loss read discipline.** The live loop uses one
persistent reader task (`liveReader`) per connection body. The reader calls the
transport's size-aware selectable read (`Transport.recvSized?`) once at a time,
appends the resulting `ReadOutcome` to the owner's ordered read-outcome buffer
under its mutex, offers a private `Control.wake` on `controls` through the
blocking control lane, and only then issues the next read. The stop task passed
to the carrier is never resolved while the episode is live, so no read is
stopped or reissued across a control wake: bytes arriving in a wake-to-reissue
window remain in the carrier's `ReadSlot` and are drained by the persistent
reader in order before `Session.feed` sees the next outcome. The owner loop
drains a bounded control prefix, takes the oldest read outcome, and for a plain
data frame with no wire effects or due flush waiters feeds the core session and
offers delivery heads in the same owner-lane step. `finishStop` cancels the
reader task when the body stops; the transport close settles the parked read
and the cancelled continuation is skipped. The underlying `PinnedClient` and
`Tls.Stream` read-slot stop/deadline contract is the
`lbc1tcp`/`lbc2tcp`/`lbc1tls`/`lbc2tls` family (a stop or deadline ends the
pending read without consuming a byte, and any retained suffix stays for the
next read).

**Subscription homes.** A public push subscription created with
`Episode.subscribeWithHandler` carries its affinity in the subscribe control
item. `.bound` gives the subscription one owner-created per-home
`ExternalWorker`: a dedicated OS thread outside the connection executor runs
each handler body (`Task.Async` step) under the ExternalWorker task context with
a fresh per-delivery fault token, so a blocking handler never occupies the owner
lane. A handler result returns to the owner as one typed item on the `returns`
handoff's data lane (an ack or scoped fault correlated by home/worker id; a
service completion or fault item correlated by pending id); accepting a return
item signals the owner with `Control.wake` on `controls`, and the owner updates
home/worker readiness. Closing a bound home shuts its ExternalWorker on a
background task rather than blocking the owner, and spawns after shutdown are
treated as the closed home.
`.shared` declares the subscription stateless and serves it from the episode's
fixed pool of `sharedWorkerCount` capacity-one `ParkedLane.Home` homes carrying
`SharedOffer`, each attached to its own fixed single-worker handler executor lane
and created by the owner on the first shared subscription. The core
`Nats.Client.Session` subscription queue is the only FIFO/drop store: the owner
enqueues through the core `Queue.receive` policy, peeks a subscription's head,
offers it to a ready lane home with `ParkedLane.Home.tryOffer` (`.offered
ticket` dequeues the core head and marks the lane busy; `.full` and `.closed`
leave the head in the core queue), and dequeues the head through the core
`dequeue` transition only after the offer is accepted. At most one delivery is
unacknowledged per bound home. A subscription created with
`Episode.subscribePull` keeps the caller-owned pull form: the owner creates one
capacity-one `Handoff Nats.Msg Unit`, and the caller's first `take` attaches a
strict owner wake target built from the calling step's recorded owner route (or
a strict wrapper over its shared route), announces home readiness, awaits owner
work on the handoff, takes one data batch, and returns the message; `ack`
announces home completion and settles the taken item's in-flight count, while
unsubscribe and episode teardown seal both admission cuts so a parked or later
`take` drains any already accepted message before observing closure and
returning `none`. A shared subscription has no per-subscription order promise:
the owner rotates over ready lane homes and withholds the head when no worker is
ready.

**Per-home failure scoping.** A bound or shared handler runs each delivery
under a per-delivery fault token whose step-failure handler catches a failure
thrown on the first step or on any later continuation. A failing handler
produces exactly one `.fault` return item correlated to its home or shared
worker; the owner records one typed `SubscriptionFault` scoped to that
subscription, frees the home/worker flags exactly once, and keeps the
subscription registered so its next core-queue head is offered (keep-serving,
no unsubscribe). Siblings and the connection continue throughout. A faulting
handler that faults on every message therefore frees and re-offers once per
delivery without accumulating state beyond the bounded per-subscription fault
counters. Transport loss and protocol/feed failures remain connection-level:
`finishStop` closes every home with the episode. The pull form is caller-owned:
`PullSubscription.take`/`ack` run as the caller's own computation, so a failure
there is contained by that caller computation and is not an episode home fault.

**Backpressure and the not-yet-scheduled window.** The subscribe-time
`Nats.Options` (`queueCapacity`, optional `queueByteCap`, and `queuePolicy`
`dropNewest`/`dropOldest`/`block`) is carried by the subscribe control into the
core session's interest, and every arriving message is admitted through the
core `Queue.receive` policy: capacity and byte-cap drops are counted by the
core `dropped` counter with its edge-triggered `slowConsumer` signal, while the
retained messages stay in the core subscription queue (C45-C49 remain the store
contract). The dispatch owner holds no second queue: it peeks the core head,
offers it to a ready home, and dequeues through the core `dequeue` transition
only after the offer is accepted; messages waiting for a handler therefore stay
at the core queue head and are re-offered when the home is ready. `block` is a
compatibility policy only (one pending message outside the queue, later
arrivals counted as drops), not per-subscription backpressure; whole-connection
read withholding is not offered by this transport. `Episode.observeSubscription`
exposes a read-only owner-lane snapshot of these counters, signals, and the
home's `faults`/`lastFault` scoped-fault observation.

**The return handoff and owner batch path.** Handler and home results ride the
data ring of the bounded `returns : Handoff ReturnItem Unit` (capacity 16, with
an unused capacity-one control ring). A handler sends its result with a
blocking `Handoff.offer` on `returns`; on acceptance it signals the owner with a
blocking `Control.wake` offer on `controls` (a `.closed` result is visible,
never a silent drop): the correlation names a home, a shared worker, or an
accepted pending id, and the item carries the handler-issued publication list in
append order and an ack, a completion transition, or a handler fault. The owner
takes one return item with `Handoff.takeDataBatch 1` only when no control is
queued and no batch is active, settling the taken item's in-flight count once
it is applied or handed to the batch computation; an ack or a home/worker-scoped
fault updates home or worker readiness and fault observation inline, while a
service completion or pending-id fault runs as a separate owner-lane Task batch
computation so the event loop keeps draining controls and read events while the
batch awaits a publication seam, a socket write, or a failure callback. The
batch encodes and writes each queued publication in order (using the core
session's publish validation and policy snapshot), stops at the first refusal
dropping the tail, then applies the completion transition and writes its answer
publications only after every queued publication succeeded. Only one batch is
active at a time, so invocations may interleave at batch boundaries but not
within one ordered batch; a finished batch signals `Control.batchDone` on
`controls` so the owner clears its active batch.

**Teardown.** Terminal teardown seals both handoffs' admission cuts (waking
parked producers with `.closed`), fails queued control callers, discards
residual return items, settles all taken in-flight counts, destroys both
handoffs, closes and drains retained delivery homes and cancels active shared
handler lane steps (awaiting their typed exits and stopping their executors),
collects already-completed bound-worker shutdown failures without waiting for
pending background shutdown tasks, and closes the strict `SharedWake` owner
registration last. Live bound-worker cleanup failures are queued for the
owner-lane `observeSubscription` fault observation; failures arriving after the
control lane closes, or still undrained at terminal close, are retained and
returned by `Episode.takeWorkerCleanupFaults`, the post-close read-only
observation path. A synchronously blocking handler that never returns remains
the base executor-stop limit.

The module is transport-only: it re-hosts `Nats.Client.Session` and
`Nats.Client.Recovery` over the pure core modules and does not import or rewire
`Nats.Transport.LeanIn.Client`'s engine.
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
a clean end (`closed`). -/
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
  | .tls error => s!"the TLS connection failed: {reprStr error}"
  | .command error => s!"the session refused the command: {repr error}"
  | .protocol reason => s!"the connection ended on protocol input: {reason}"
  | .connectionLost error => s!"the connection was lost: {causeText error}"
  | .closed => "the dispatch episode is closed"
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

/-- Which handler home serves a subscription.

`.bound` binds the subscription to an owner-created per-subscription home off
the connection owner lane: a bound push home on its own `ExternalWorker`, or a
caller-owned pull home on a capacity-one handoff. `.shared` declares the
subscription stateless and serves it from the episode's fixed pool of
capacity-one `ParkedLane.Home` handler lane homes; shared subscriptions carry
no per-subscription delivery-order promise. -/
inductive SubscriptionAffinity where
  /-- Serve each delivery from an owner-created per-subscription home off the owner lane. -/
  | bound
  /-- Serve deliveries from the episode's fixed shared handler lane pool. -/
  | shared
  deriving Repr, BEq, DecidableEq

/-- The push-form handler a delivery subscription runs for each message.

The handler runs on the subscription's home carrier, never on the connection
owner lane. Its returned computation may park; returning acknowledges the
delivery so the owner can offer the subscription's next queued head. Generic
subscription delivery is fire-and-forget: the return acknowledges and frees the
home, and emits no answer publication and consumes no service pending entry.
Service request/reply uses `Nats.Service.Session.step` and `completeWith` on
top of the accepted entry; the pull form is `PullSubscription.take`/`ack`. -/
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

/-- One typed fault scoped to a subscription home. A handler computation that
fails is reported as one of these for the delivery it was running; the
subscription stays registered and keeps receiving. Bound-worker cleanup
failures use the same shape: live ones reach `observeSubscription`, and
retained ones are returned by `Episode.takeWorkerCleanupFaults` after close. -/
structure SubscriptionFault where
 sid : String
 message : String
 deriving Repr, BEq, DecidableEq, Inhabited

/-- A read-only snapshot of one subscription's delivery state, taken in the
owner lane without changing any runtime decision. `queued` is the core
subscription queue depth (not counting an offer in flight), `blocked` reports
the `block` policy's single pending message, `received`/`delivered`/`dropped`
are the core queue's counters, `slowConsumer` records whether a rising-edge
slow-consumer report has been observed for this subscription on this episode,
`slowConsumerReports` is that report count, `inFlight` reports whether the
subscription's home currently holds one unacknowledged delivery, and `faults`/
`lastFault` count and name the typed faults scoped to this subscription's home. -/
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

/-- Owner-lane hooks one serving route registers with the episode. Both run only
inside the pinned owner loop; the transport supplies empty hooks when it only
serves the public episode operations.

`onDeliver` receives a message handed over directly by a session effect (the
legacy path for subscriptions with no home); `onEnd` runs once in the owner lane
when the body reaches a terminal return (clean close or protocol failure), before
the body settles. -/
structure OwnerHooks where
  /-- One message delivered to a subscription, run in the owner lane. -/
  onDeliver : String → Nats.Msg → IO Unit := fun _ _ => pure ()
  /-- The episode reached a terminal body return, run in the owner lane. -/
  onEnd : IO Unit := pure ()

/-- Where a new subscription's home runs. `bound` gets one owner-created
per-home `ExternalWorker`; `shared` uses the episode's fixed `ParkedLane` pool. -/
private inductive Placement where
  | bound
  | shared

/-- One item offered to a shared handler lane. Shared subscriptions carry no
per-subscription delivery-order promise, and the fixed set of capacity-one
lane homes is the only concurrency bound. -/
private structure SharedOffer where
  message : Nats.Msg
  handler : DeliveryHandler

/-- A bound home's shared shutdown ownership claim: the worker handle and the
one-shot claim bit survive every copied subscription record so repeatedly
closing/unsubscribing/terminating the same home schedules shutdown once. -/
private structure BoundWorkerClaim where
  worker : LeanIn.Runtime.ExternalWorker
  claimed : Std.Mutex Bool

/-- A subscription home owned by the episode. A pull record owns the
capacity-one handoff its caller receives from; a bound push home owns its
external worker claim; a shared record is served by the shared pool. -/
private structure SubscriptionRecord where
  sid : String
  /-- The push handler when one exists; `none` for a caller-owned pull home. -/
  handler : Option DeliveryHandler
  affinity : SubscriptionAffinity
  /-- The capacity-one pull handoff; its data ring carries the single in-flight
  offered message. The core subscription queue remains the only FIFO/drop
  store. -/
  pull : Option (Handoff Nats.Msg Unit) := none
  ready : Bool := false
  inFlight : Bool := false
  /-- The shared claim handle of a bound push home's external worker, so a
  blocking handler body runs on its own dedicated OS thread off the owner lane
  and repeated close paths transfer that worker to cleanup exactly once. -/
  handlerWorker : Option BoundWorkerClaim := none
  /-- How many rising-edge slow-consumer reports this episode observed for the
  subscription. Observation data only; no runtime decision reads it. -/
  slowConsumerReports : Nat := 0
  /-- How many handler-computation faults were scoped to this subscription's
  home. Observation data only; the semantics are keep-serving. -/
  faults : Nat := 0
  /-- The most recent typed fault scoped to this subscription's home. -/
  lastFault : Option SubscriptionFault := none

/-- One fixed handler lane in the stateless shared pool: a capacity-one
`ParkedLane.Home` attached to its own single-worker handler executor lane, the
executor's stop action, and the owner's readiness tracking. -/
private structure SharedWorker where
  id : Nat
  /-- The capacity-one lane home the owner offers `SharedOffer`s to. -/
  home : LeanIn.Runtime.ParkedLane.Home SharedOffer Unit
  /-- The attached lane loop handle, observed and awaited on pool teardown. -/
  lane : LeanIn.Runtime.ParkedLane.Lane Unit
  /-- Durable signal resolved by the carrier exit hook after this worker's
  carrier shift ends, including post-attachment exits. -/
  carrierExit : LeanIn.Task.Join Unit
  /-- Stop and join this worker's fixed single-worker handler executor. -/
  stop : IO Unit
  ready : Bool := false
  /-- The subscription whose delivery this shared worker is currently running;
  cleared when the worker returns its ack or scoped fault. -/
  currentSid : Option String := none

/-- The fixed pool of capacity-one shared handler lane homes owned by one
episode. -/
private structure SharedPool where
  workers : List SharedWorker
  rotation : Nat := 0

/-- One control item a caller hands to the owner loop. Each carries the reply
cell its caller waits on; the owner is the only receiver of the control lane
and the only writer of the session. Delivery-home events and internal signals
carry no reply cell: a home receiver only announces readiness and completion to
the owner, the live reader signals a new read outcome, and a finished return
batch signals that the owner may clear its active batch. -/
private inductive Control where
  | subscribe (subject : String) (queueGroup : Option String) (options : Nats.Options)
      (placement : Placement) (handler : DeliveryHandler)
      (onRegistered : String → IO Unit)
      (cell : LeanIn.Task.Join (Except Error String))
  | subscribePull (subject : String) (queueGroup : Option String) (options : Nats.Options)
      (cell : LeanIn.Task.Join (Except Error (String × Handoff Nats.Msg Unit)))
  | unsubscribe (sid : String) (onForgotten : IO Unit)
      (cell : LeanIn.Task.Join (Except Error Unit))
  | publish (subject : String) (replyTo : Option String) (payload : ByteArray)
      (headers : Option Nats.Headers.HeaderBlock)
      (cell : LeanIn.Task.Join (Except Error Unit))
  | flush (cell : LeanIn.Task.Join (Except Error Unit))
  | close (cell : LeanIn.Task.Join (Except Error Unit))
  | host (action : IO Unit) (cell : LeanIn.Task.Join (Except Error Unit))
  | observe (sid : String)
      (cell : LeanIn.Task.Join (Except Error (Option SubscriptionObservation)))
  | homeReady (sid : String)
  | homeDone (sid : String)
  /-- The live reader appended a read outcome or a return item was accepted. -/
  | wake
  /-- The active owner-lane return batch has finished. -/
  | batchDone

/-- One public flush call waiting for the `PONG` that acknowledges its numbered
`PING`. -/
private structure FlushWaiter where
  id : Nat
  cell : LeanIn.Task.Join (Except Error Unit)


/-- The connection configuration of one dispatch episode, plus the bounded
control and return handoffs, retained strict owner wake registration, readiness
cell and terminal cell its public operations share. -/
private structure Resources where
  /-- The bounded control handoff: caller commands, home events, read-outcome
  wakes, return-item wakes and batch-completion signals ride its control ring.
  Its unused data ring keeps it at capacity one, so the owner's await on this
  handoff wakes only for an actionable control, seal or close, never for a
  queued return item the owner must hold while a batch is active. -/
  controls : Handoff Unit Control
  /-- The bounded return handoff: handler and home results ride its data ring
  and its unused control ring keeps it at capacity one. -/
  returns : Handoff ReturnItem Unit
  /-- The retained strict owner wake route registration for worker 0; closed on
  terminal teardown. -/
  wakeRegistration : LeanIn.Runtime.WakeRegistration
  /-- Resolved once with the first establishment, or with the terminal start
  failure when the initial establishment never happened. -/
  ready : LeanIn.Task.Join (Except Error Unit)
  /-- Resolved once with the episode's typed exit cause. -/
  closed : LeanIn.Task.Join (Except Error ExitCause)
  /-- The serving route's owner-lane hooks; empty for a plain episode. -/
  hooks : OwnerHooks := {}
  /-- Teardown handles for the fixed shared handler pool, created lazily on the
  first shared subscription and cleared on terminal pool teardown. -/
  sharedTeardown : Std.Mutex (Option SharedPool)
  /-- Background `ExternalWorker.shutdownAndWait` tasks of closed or retired
  bound homes, each tagged with its sid. Pending tasks and completed failures
  are retained only while live; completed `.ok ()` tasks are reaped during live
  operation. The terminal scan consumes and clears all handles without waiting,
  surfacing completed failures once; detached pending tasks report late faults
  independently through the retained ledger. -/
  boundShutdowns : Std.Mutex (List (String × _root_.Task (Except IO.Error Unit)))
  /-- Actual `ExternalWorker.shutdownAndWait` failures queued by background
  cleanup tasks for owner-lane delivery into the live subscription fault
  observation (`observeSubscription` faults/lastFault). -/
  boundWorkerFaults : Std.Mutex (List SubscriptionFault)
  /-- Retained typed bound-worker cleanup faults that survive episode close;
  drained by `Episode.takeWorkerCleanupFaults`. -/
  workerCleanupFaults : Std.Mutex (List SubscriptionFault)
  /-- Foreign-safe push onto the owner worker derived from the retained strict
  owner wake route; used to deliver owner-lane continuation cells from handler
  lanes before terminal teardown closes the registration. -/
  offerPush : LeanIn.Task.Item -> BaseIO Unit := fun _ => pure ()

/-- The bounded return-lane capacity. The data ring bounds how many
completed-but-unwritten handler results can queue ahead of the owner's batch
drain; a sender parks when it is full and observes `.closed` when the episode
ends. -/
private def returnChannelCapacity : Nat := 16

/-- The bounded control-lane capacity. The control ring bounds queued caller
commands and owner events ahead of the owner's drain; a sender parks when it is
full and observes `.closed` when the episode ends. -/
private def controlChannelCapacity : Nat := 64

/-- The maximum number of control items the owner applies in one turn before it
gives a queued read outcome or return item a turn. -/
private def controlDrainCap : Nat := 8

/-- A wake-attach refusal in words, for the typed setup error. -/
private def wakeRefusalText : LeanIn.Runtime.WakeRefusal → String
  | .wrongOwner => "the wake target names a different owner"
  | .alreadyAttached => "an owner wake registration is already attached"
  | .stopped => "the owner executor has stopped"
  | .invalidWorker => "the owner worker index is out of range"
  | .closed => "the wake registration slot is closed"

/-- Send one typed return item on the bounded return lane and signal the owner
through the control lane once the data offer is accepted. The blocking data
offer parks the handler computation on a full ring; the returned outcome is
visible to the caller (`.accepted` or `.closed`). The wake is offered after the
item is visible in the data ring, so the owner cannot miss the item; its own
outcome does not change the return item's accepted result. -/
private def sendReturnItem (controls : @& Handoff Unit Control)
    (returns : @& Handoff ReturnItem Unit) (item : ReturnItem) :
    LeanIn.Task.Async LeanIn.Runtime.LaneHandoff.OfferOutcome := do
  match ← Handoff.offer returns item with
  | .accepted =>
      let _ ← Handoff.offerControl controls .wake
      pure .accepted
  | .closed => pure .closed
  | .full => pure .full

private def handlerFaultText : IO.Error → String
  | .userError message => message
  | other => toString other

/-- Run one delivery handler body on the current handler lane, under a fresh
per-delivery fault token whose step-failure handler catches failures thrown
after an await as well as the synchronous catch, then send its ack or one
scoped fault item on the return lane. The ambient context routes are kept, so
every continuation stays on the delivery's own lane and never on the connection
owner lane. -/
private def runDeliveryHandler (resources : Resources)
    (correlation : ReturnCorrelation) (handler : DeliveryHandler)
    (message : Nats.Msg) : LeanIn.Task.Async Unit :=
  ⟨fun k ctx => do
    let outcomeCell ← (LeanIn.Task.Join.new :
      IO (LeanIn.Task.Join (Except IO.Error Unit)))
    let faultCancel ← LeanIn.Task.Cancel.freshCleanup (fun error => do
      let _ ← LeanIn.Task.Join.resolveFirst? outcomeCell ctx.resume (.error error)
      pure ())
    let handlerCtx := { ctx with cancel := faultCancel }
    try
      (handler message).step
        (fun _ _ => do
          let _ ← LeanIn.Task.Join.resolveFirst? outcomeCell ctx.resume (.ok ()))
        handlerCtx
    catch error =>
      let _ ← LeanIn.Task.Join.resolveFirst? outcomeCell ctx.resume (.error error)
    let finish (outcome : Except IO.Error Unit) : IO Unit := do
      let item : ReturnItem :=
        match outcome with
        | .ok () =>
            { correlation := correlation, publications := [], outcome := .ack }
        | .error error =>
            { correlation := correlation, publications := [],
              outcome := .fault (handlerFaultText error) }
      try
        (sendReturnItem resources.controls resources.returns item).step
          (fun _ _ => k () ctx) ctx
      catch error =>
        -- A failure while sending the normal ack/fault is converted into the
        -- normal scoped fault item; only a failure to report that fault reaches
        -- the worker's infrastructure failure path (which teardown surfaces).
        let faultItem : ReturnItem :=
          { correlation := correlation, publications := [],
            outcome := .fault (handlerFaultText error) }
        try
          (sendReturnItem resources.controls resources.returns faultItem).step
            (fun _ _ => k () ctx) ctx
        catch fallbackError =>
          throw (IO.userError
            s!"{handlerFaultText error}; scoped fault return failed: {handlerFaultText fallbackError}")
    LeanIn.Task.Join.onReady outcomeCell ctx (fun outcome _ => finish outcome)⟩

/-- Run one bound-home handler body on its dedicated external-worker thread,
then send its ack or scoped fault on the return lane. -/
private def handleBoundDelivery (resources : Resources) (homeSid : String)
    (handler : DeliveryHandler) (message : Nats.Msg) : LeanIn.Task.Async Unit :=
  runDeliveryHandler resources (.home homeSid) handler message

/-- Everything one connection episode keeps between owner-loop iterations: the
pure session state carried as a value, the flush calls awaiting their `PONG`,
whether the retained interests have been replayed on this connection, and the
subscription homes and shared pool owned by this episode. -/
private structure Engine where
  /-- The pure client session state, advanced only by this owner loop. -/
  session : Nats.Client.Session.State
  /-- Public flush calls waiting for their numbered acknowledgement. -/
  flushWaiters : List FlushWaiter := []
  /-- Whether retained interests still need replaying on this connection. -/
  needsReplay : Bool := false
  /-- Owner-lane hooks, carried through every iteration of the body. -/
  hooks : OwnerHooks := {}
  /-- Subscription homes and their readiness/in-flight state. -/
  subscriptions : List SubscriptionRecord := []
  /-- The fixed shared handler lane pool, created on the first shared subscription. -/
  sharedPool : Option SharedPool := none
  /-- The live reader task, cancelled when the connection body stops. -/
  readerTask : Option (LeanIn.Task.Task (Except IO.Error Unit)) := none
  /-- The active owner-lane return-batch computation, cancelled when the body stops. -/
  batchTask : Option (LeanIn.Task.Task (Except IO.Error Unit)) := none

/-- What survives one connection episode in a replacement.

The session state retains its interests and request bookkeeping through
`Nats.Client.Session.onLoss`; `needsReplay` drives the pure core's replay order
on the replacement; `episodeEstablished` lets the retry loop tell a replacement
attempt that failed before establishment from an established loss. The homes and
the shared pool survive a replacement so their external workers, pull handoffs
and lane homes stay live across a reconnect. -/
private structure Retained where
  session : Nats.Client.Session.State
  needsReplay : Bool := false
  episodeEstablished : Bool := false
  subscriptions : List SubscriptionRecord := []
  sharedPool : Option SharedPool := none

/-- The episode body's outcome: a clean end or a terminal protocol failure are
normal body returns, while carrier loss travels on the Owner error channel. -/
private inductive BodyExit where
  | ended
  | protocol (reason : String)

/-- Why a step stopped the owner loop, before mapping to the pinned body's two
outcomes. -/
private inductive Stop where
  | ended
  | protocol (reason : String)
  | lost (error : IO.Error)

/-- One step's result against the engine the owner keeps. -/
private inductive StepOutcome where
  | live (engine : Engine)
  | stopped (engine : Engine) (stop : Stop)

/-- One socket read's classified outcome. -/
private inductive ReadOutcome where
  | data (bytes : ByteArray)
  | eof
  | stopped
  | failed (error : IO.Error)

/-- The inert session an inhabitant witness is built from; it is never run. -/
private def witnessSession : Nats.Client.Session.State :=
  { connection := Nats.Connection.start none Nats.Connection.noSigner }

/-- The inert engine used only to witness that the partial owner loops' return
types are nonempty. -/
private def witnessEngine : Engine :=
  { session := witnessSession, hooks := {} }

private instance : Nonempty StepOutcome := ⟨StepOutcome.live witnessEngine⟩

/-- The owner-lane computation monad over the byte transport. Both transport
schemes run the same `Task.EAsync IO.Error` owner loop on the dedicated
carrier's owner lane. -/
private abbrev Owner (α : Type) := LeanIn.Task.EAsync IO.Error α

private instance : Nonempty (Owner StepOutcome) :=
  ⟨pure (StepOutcome.live witnessEngine)⟩

private instance : Nonempty (Owner BodyExit) := ⟨pure BodyExit.ended⟩

/-- What the handshake walk prepares next. -/
private inductive HandshakeStep where
  | read
  | waitFlush (engine : Engine) (id : Nat)
  | live (engine : Engine)
  | stopped (engine : Engine) (stop : Stop)

/-- Starting the handshake flush: either its numbered `PING` went out, or the
walk stopped before it could. -/
private inductive FlushStart where
  | started (engine : Engine) (id : Nat)
  | stopped (engine : Engine) (stop : Stop)

/-! ## Owner-lane crossings -/

/-- Await a runtime `Task.Async` value on the owner lane. -/
private def pinnedAsync {α : Type} (a : LeanIn.Task.Async α) : Owner α :=
  LeanIn.Task.EAsync.ofAsync a

/-- Run a plain `IO` action on the owner lane. -/
private def pinnedIO {α : Type} (act : IO α) : Owner α :=
  pinnedAsync (LeanIn.Task.Async.ofIO act)

/-- Run a fallible `IO` action on the owner lane, carrying its `IO.Error` as a
value so the owner control path can resolve a typed reply and roll back. -/
private def pinnedIOCatch {α : Type} (act : IO α) : Owner (Except IO.Error α) :=
  pinnedIO (try pure (.ok (← act)) catch error => pure (.error error))

/-- Resolve a `Join` cell from the owner lane, first-writer-wins so an owner
that stopped is never reported a second time. -/
private def pinnedResolve {α : Type} (cell : LeanIn.Task.Join α) (value : α) :
    Owner Unit := do
  let _ ← pinnedAsync (show LeanIn.Task.Async Bool from
    ⟨fun k ctx => do
      let _ ← LeanIn.Task.Join.resolveFirst? cell ctx.resume value
      k true ctx⟩)
  pure ()

/-- Spawn a child computation on the current owner lane and return its handle. -/
private def ownerSpawn (task : Owner Unit) :
    Owner (LeanIn.Task.Task (Except IO.Error Unit)) :=
  LeanIn.Task.MonadAsync.spawn task

/-- Await a computation while keeping the caller's continuation on the owner
lane: the computation resolves an interim cell through the strict owner push,
and the caller waits on that cell under its own owner-lane context. -/
private def awaitViaOwner {α : Type} (resources : Resources)
    (act : LeanIn.Task.Async α) : LeanIn.Task.Async α :=
  ⟨fun k ctx => do
    let cell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join α))
    act.step (fun value _ => do
      let _ ← LeanIn.Task.Join.resolveFirst? cell resources.offerPush value
      pure ()) ctx
    LeanIn.Task.Join.onReady cell ctx k⟩

/-- Cancel a child owner-lane computation, first-wins. -/
private def ownerCancel (task : LeanIn.Task.Task (Except IO.Error Unit)) : Owner Unit := do
  let push ← pinnedAsync LeanIn.Task.Async.push
  let _ ← pinnedIO (LeanIn.Task.Task.cancel task push
    (.error (.userError "the owner task was cancelled")))
  pure ()

/-- Send one owner event from a home receiver or shared worker through the
blocking control lane. Delivery-home events carry no reply cell; a sealed or
destroyed control lane means the episode is ending and the receiver returns
`false` to stop. The blocking offer parks on a full ring rather than dropping
the item. -/
private def sendOwnerEvent (queue : @& Handoff Unit Control) (item : Control) :
    LeanIn.Task.Async Bool := do
  match ← Handoff.offerControl queue item with
  | .accepted => pure true
  | .closed => pure false
  | .full => pure false

/-- The fixed number of capacity-one handler lane homes the shared stateless
route creates when its first shared subscription arrives. -/
private def sharedWorkerCount : Nat := 4

/-- Unwind one partially created shared worker, preserving the originating
setup error alongside any cleanup failure. -/
private def unwindSharedSetup
    (home : LeanIn.Runtime.ParkedLane.Home SharedOffer Unit)
    (stop : Option (IO Unit)) (cause : IO.Error) : IO IO.Error := do
  let mut result := cause
  try
    LeanIn.Runtime.ParkedLane.Home.cancel home
      (.userError "dispatch: shared handler pool setup failed")
  catch error =>
    result := .userError
      s!"{handlerFaultText result}; shared home cancel failed: {handlerFaultText error}"
  match stop with
  | some stopAction =>
      try stopAction
      catch error =>
        result := .userError
          s!"{handlerFaultText result}; shared executor stop failed: {handlerFaultText error}"
  | none => pure ()
  pure result

/-- Create one fixed handler lane: a capacity-one `ParkedLane.Home` attached
from a runtime step on its own single-worker handler executor lane. Any partial
acquisition is unwound before the originating error is rethrown. -/
private def createSharedWorker (resources : Resources) (id : Nat) : Owner SharedWorker := do
  let homeResult ← pinnedIOCatch
    (LeanIn.Runtime.ParkedLane.Home.new (α := SharedOffer) (β := Unit) 1)
  let home ← match homeResult with
    | .ok home => pure home
    | .error error => throw error
  let executorResult ← pinnedIOCatch
    (LeanIn.Sched.Executor.new LeanIn.Task.Item 1024 1)
  let executor ← match executorResult with
    | .ok executor => pure executor
    | .error error =>
        let final ← pinnedIO (unwindSharedSetup home none error)
        throw final
  let readyResult ← pinnedIOCatch
    (LeanIn.Task.Join.new :
      IO (LeanIn.Task.Join (Except IO.Error (LeanIn.Runtime.ParkedLane.Lane Unit))))
  let readyCell ← match readyResult with
    | .ok cell => pure cell
    | .error error =>
        let final ← pinnedIO (unwindSharedSetup home none error)
        throw final
  let carrierExitResult ← pinnedIOCatch
    (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let carrierExitCell ← match carrierExitResult with
    | .ok cell => pure cell
    | .error error =>
        let final ← pinnedIO (unwindSharedSetup home none error)
        throw final
  let carrierExit : Nat → IO Unit := fun _ => do
    let _ ← LeanIn.Task.Join.resolveFirst? readyCell resources.offerPush
      (.error (.userError
        "dispatch: shared handler carrier exited before handler lane attachment"))
    let _ ← LeanIn.Task.Join.resolveFirst? carrierExitCell resources.offerPush ()
    pure ()
  let carriersResult ← pinnedIOCatch
    (LeanIn.Runtime.startCarriersFromOnExit executor 0 1 carrierExit)
  let carriers ← match carriersResult with
    | .ok carriers => pure carriers
    | .error error =>
        let final ← pinnedIO (unwindSharedSetup home none error)
        throw final
  let stop : IO Unit := do
    LeanIn.Runtime.Carriers.stop carriers
    LeanIn.Runtime.Carriers.join carriers
  let step : LeanIn.Task.Task Unit → SharedOffer →
      LeanIn.Task.EAsync IO.Error (LeanIn.Runtime.ParkedLane.Step Unit Unit) :=
    fun _ offer => do
      let _ ← LeanIn.Task.EAsync.ofAsync
        (runDeliveryHandler resources (.worker id) offer.handler offer.message)
      pure (.continue ())
  let attachTask : LeanIn.Task.Async Unit :=
    ⟨fun k ctx => do
      try
        (LeanIn.Runtime.ParkedLane.attach home step).step
          (fun result _ => do
            let _ ← LeanIn.Task.Join.resolveFirst? readyCell resources.offerPush result
            k () ctx) ctx
      catch error => do
        let _ ← LeanIn.Task.Join.resolveFirst? readyCell resources.offerPush (.error error)
        k () ctx⟩
  let spawnResult ← pinnedIOCatch do
    let _ ← LeanIn.Runtime.spawnShared executor attachTask
    LeanIn.Runtime.wakeOwnerLoops
  match spawnResult with
  | .error error =>
      let final ← pinnedIO (unwindSharedSetup home (some stop) error)
      throw final
  | .ok () =>
      let attached ← pinnedAsync
        (show LeanIn.Task.Async (Except IO.Error (LeanIn.Runtime.ParkedLane.Lane Unit)) from
          ⟨fun k ctx => LeanIn.Task.Join.onReady readyCell ctx k⟩)
      match attached with
      | .ok lane =>
          pure { id := id, home := home, lane := lane,
                 carrierExit := carrierExitCell, stop := stop,
                 ready := true, currentSid := none }
      | .error error =>
          let final ← pinnedIO (unwindSharedSetup home (some stop) error)
          throw final

private def mergeIOFailures : Option IO.Error → Option IO.Error → Option IO.Error
  | none, second => second
  | first, none => first
  | some first, some second =>
      some (.userError s!"{handlerFaultText first}; {handlerFaultText second}")

/-- Race the attached lane's typed exit against the carrier exit signal. A lane
exit wins first-wins when it settles; `.failed` becomes a worker failure while
`.cancelled`/`.closed` are accepted teardown exits. If the carrier exits first,
the sole carrier died before the lane child could publish its exit, so that
failure is reported explicitly instead of waiting forever. -/
private def awaitSharedWorkerExit (resources : Resources) (worker : SharedWorker) :
    LeanIn.Task.Async (Option String) :=
  ⟨fun k ctx => do
      try
        let resultCell ← (LeanIn.Task.Join.new :
          IO (LeanIn.Task.Join (Option (LeanIn.Runtime.ParkedLane.Exit Unit))))
        (awaitViaOwner resources
          (LeanIn.Runtime.ParkedLane.Lane.awaitExit worker.lane)).step
          (fun exit _ => do
            let _ ← LeanIn.Task.Join.resolveFirst? resultCell resources.offerPush
              (some exit)
            pure ()) ctx
        LeanIn.Task.Join.onReady worker.carrierExit ctx (fun () _ => do
          let _ ← LeanIn.Task.Join.resolveFirst? resultCell resources.offerPush
            (none : Option (LeanIn.Runtime.ParkedLane.Exit Unit))
          pure ())
        LeanIn.Task.Join.onReady resultCell ctx (fun outcome ctx' =>
          match outcome with
          | none =>
              k (some s!"shared worker {worker.id} carrier exited before lane exit completed") ctx'
          | some (.failed cause) =>
              k (some s!"shared worker {worker.id} lane failed: {handlerFaultText cause}") ctx'
          | some _ => k none ctx')
      catch error =>
        k (some s!"shared worker {worker.id} lane exit: {handlerFaultText error}") ctx⟩

/-- Unwind one fully created shared worker during a later worker's setup
failure: cancel its home, race its lane exit against carrier exit, then stop and
join its executor. -/
private def unwindSharedWorker (resources : Resources) (worker : SharedWorker) :
    Owner (Option IO.Error) := do
  let cancelResult ← pinnedIOCatch
    (LeanIn.Runtime.ParkedLane.Home.cancel worker.home
      (.userError "dispatch: shared handler pool setup failed"))
  let exitFailure? ← pinnedAsync (awaitSharedWorkerExit resources worker)
  let stopResult ← pinnedIOCatch worker.stop
  let cancelError? := match cancelResult with
    | .ok () => none
    | .error error => some error
  let exitError? := match exitFailure? with
    | some message => some (.userError message)
    | none => none
  let stopError? := match stopResult with
    | .ok () => none
    | .error error => some error
  pure (mergeIOFailures (mergeIOFailures cancelError? exitError?) stopError?)

private partial def unwindSharedWorkers (resources : Resources)
    (workers : List SharedWorker) : Owner (Option IO.Error) := do
  match workers with
  | [] => pure none
  | worker :: rest =>
      let first? ← unwindSharedWorker resources worker
      let rest? ← unwindSharedWorkers resources rest
      pure (match first?, rest? with
        | some first, some second =>
            some (.userError s!"{handlerFaultText first}; {handlerFaultText second}")
        | some first, none => some first
        | none, rest => rest)

private partial def createSharedWorkers (resources : Resources) (id remaining : Nat)
    (acc : List SharedWorker) : Owner (List SharedWorker) := do
  if remaining == 0 then pure acc.reverse
  else
    let created ← try
        let worker ← createSharedWorker resources id
        pure (.ok worker : Except IO.Error SharedWorker)
      catch error => pure (.error error)
    match created with
    | .ok worker =>
        createSharedWorkers resources (id + 1) (remaining - 1) (worker :: acc)
    | .error error => do
        let cleanupResult? ← unwindSharedWorkers resources acc
        let final := match cleanupResult? with
          | some cleanupError =>
              .userError
                s!"{handlerFaultText error}; shared worker unwind failed: {handlerFaultText cleanupError}"
          | none => error
        throw final

/-- Create the episode's fixed shared handler pool once, on the first shared
subscription. Every worker is a capacity-one lane home attached to its own
single-worker handler executor lane and owned here; the teardown handles are
also recorded for terminal cleanup. -/
private def ensureSharedPool (resources : Resources) (engine : Engine) :
    Owner Engine := do
  match engine.sharedPool with
  | some _ => pure engine
  | none =>
      let workers ← createSharedWorkers resources 0 sharedWorkerCount []
      let pool : SharedPool := { workers := workers, rotation := 0 }
      let _ ← pinnedIO (resources.sharedTeardown.atomically do
        set (some pool : Option SharedPool))
      pure { engine with sharedPool := some pool }

/-- Update one subscription's readiness/in-flight flags in the owner state. -/
private def setSubscriptionFlags (engine : Engine) (sid : String)
    (ready inFlight : Bool) : Engine :=
  { engine with
      subscriptions := engine.subscriptions.map fun record =>
        if record.sid == sid then
          { record with ready := ready, inFlight := inFlight }
        else record }

/-- Reap successfully completed background bound-worker shutdown tasks; pending
tasks and completed failure tasks stay in the tracker for later reporting. -/
private partial def reapBoundShutdownList :
    List (String × _root_.Task (Except IO.Error Unit)) →
    IO (List (String × _root_.Task (Except IO.Error Unit)))
  | [] => pure []
  | entry :: rest => do
      let keptRest ← reapBoundShutdownList rest
      if ← IO.hasFinished entry.2 then
        match ← IO.wait entry.2 with
        | .ok () => pure keptRest
        | .error _ => pure (entry :: keptRest)
      else pure (entry :: keptRest)

private def reapCompletedBoundShutdowns (resources : Resources) : IO Unit := do
  let entries? ← resources.boundShutdowns.atomically do
    let current ← get
    if current.isEmpty then pure (none : Option (List (String × _root_.Task (Except IO.Error Unit))))
    else
      set ([] : List (String × _root_.Task (Except IO.Error Unit)))
      pure (some current)
  match entries? with
  | none => pure ()
  | some entries =>
      let kept ← reapBoundShutdownList entries
      if !kept.isEmpty then
        resources.boundShutdowns.atomically do
          modify (fun current => kept ++ current)
      pure ()

private def claimBoundWorkerShutdown (claim : BoundWorkerClaim) : IO Bool :=
  claim.claimed.atomically do
    let current ← get
    if current then pure false
    else
      set true
      pure true

/-- Move any undrained live bound-worker fault events into the retained ledger
that survives episode close. Atomic swap prevents loss or duplication. -/
private def transferPendingWorkerFaults (resources : Resources) : IO Unit := do
  let pending ← resources.boundWorkerFaults.atomically do
    let current ← get
    set ([] : List SubscriptionFault)
    pure current
  if !pending.isEmpty then
    resources.workerCleanupFaults.atomically do
      modify (fun retained => pending ++ retained)
  pure ()

/-- Run one bound home worker's shutdown off the owner lane exactly once for
its shared claim handle and keep it in the cleanup tracker. A shutdown failure
records one typed `SubscriptionFault` for live owner-lane observation
(transferred to the retained ledger when the control lane is closed or the
episode ends) and is rethrown in the background task so completed failures can
be collected without waiting at terminal teardown. A one-shot S3Gate cleanup
failure fixture, when armed, is consumed after a successful shutdown wait and
released on this dedicated background thread before raising its message.
Successful completed tasks are reaped during live operation. -/
private def scheduleBoundWorkerShutdown (resources : Resources) (sid : String)
    (claim : BoundWorkerClaim) : IO Unit := do
  reapCompletedBoundShutdowns resources
  if ← claimBoundWorkerShutdown claim then
    let handle ← IO.asTask (do
        try
          LeanIn.Runtime.ExternalWorker.shutdownAndWait claim.worker
          match ← NatsTransport.takeWorkerCleanupFailure? with
          | some (message, release) =>
              let _ ← IO.wait (IO.Promise.result? release)
              throw (IO.userError message)
          | none => pure ()
        catch error =>
          let fault : SubscriptionFault :=
            { sid := sid, message := handlerFaultText error }
          resources.boundWorkerFaults.atomically do
            modify (fun entries => fault :: entries)
          let wakeOutcome ← Handoff.tryOfferControl resources.controls .wake
          match wakeOutcome with
          | .closed => transferPendingWorkerFaults resources
          | _ => pure ()
          throw error) _root_.Task.Priority.dedicated
    resources.boundShutdowns.atomically do
      modify (fun entries => (sid, handle) :: entries)
    pure ()
  else pure ()

/-- Retire a bound home after its external worker refuses admission: record one
typed scoped fault for its sid, stop offering it, and leave the core queue head
in place. The acquired worker handle has been transferred to the cleanup
tracker, so the record clears it and repeated paths cannot reuse it. -/
private def retireSubscriptionHome (engine : Engine) (sid : String)
    (message : String) : Engine :=
  { engine with
      subscriptions := engine.subscriptions.map fun record =>
        if record.sid == sid then
          { record with
              handler := none
              handlerWorker := none
              ready := false
              inFlight := false
              faults := record.faults + 1
              lastFault := some { sid := sid, message := message } }
        else record }

/-- Observe one subscription from the owner state without changing it. Returns
`none` when the sid has no live subscription. -/
private def observeSubscriptionIn (engine : Engine) (sid : String) :
    Option SubscriptionObservation := do
  let record ← engine.subscriptions.find? (fun record => record.sid == sid)
  let interest ← engine.session.interests.find?
    (fun interest => interest.subscription.sid == sid)
  let subscription := interest.subscription
  pure
    { sid := sid
      queued := subscription.queue.length
      blocked := subscription.blocked.isSome
      received := subscription.received
      delivered := subscription.delivered
      dropped := subscription.dropped
      slowConsumer := record.slowConsumerReports > 0
      slowConsumerReports := record.slowConsumerReports
      inFlight := record.inFlight
      faults := record.faults
      lastFault := record.lastFault }

/-- Update one shared worker's readiness in the owner state. -/
private def setWorkerReady (engine : Engine) (workerId : Nat) (ready : Bool) : Engine :=
  match engine.sharedPool with
  | none => engine
  | some pool =>
      { engine with
          sharedPool := some { pool with
            workers := pool.workers.map fun worker =>
              if worker.id == workerId then
                { worker with
                  ready := ready
                  currentSid := if ready then none else worker.currentSid }
              else worker } }

/-- Record one typed fault scoped to a subscription home and release its home
so the subscription keeps serving. Observation-only counters; readiness and
in-flight flags are the ordinary home release. -/
private def recordSubscriptionFault (engine : Engine) (sid : String)
    (message : String) : Engine :=
  { engine with
      subscriptions := engine.subscriptions.map fun record =>
        if record.sid == sid then
          { record with
              ready := true
              inFlight := false
              faults := record.faults + 1
              lastFault := some { sid := sid, message := message } }
        else record }

/-- Record one asynchronously reported bound-worker cleanup/shutdown fault
without reclaiming a retired home's readiness. Observation data only. -/
private def recordWorkerShutdownFault (engine : Engine) (sid : String)
    (message : String) : Engine :=
  { engine with
      subscriptions := engine.subscriptions.map fun record =>
        if record.sid == sid then
          { record with
              faults := record.faults + 1
              lastFault := some { sid := sid, message := message } }
        else record }

/-- Drain background bound-worker cleanup failures queued through the owner
lane control event, reap successful completed shutdown tasks, and record the
typed faults in the live subscription observation. -/
private def drainBoundWorkerFaults (resources : Resources) (engine : Engine) :
    IO Engine := do
  reapCompletedBoundShutdowns resources
  let entries ← resources.boundWorkerFaults.atomically do
    let current ← get
    set ([] : List SubscriptionFault)
    pure current
  let belongs (fault : SubscriptionFault) : Bool :=
    engine.subscriptions.any (fun record => record.sid == fault.sid)
  let liveFaults := entries.filter belongs
  let orphaned := entries.filter (fun fault => !belongs fault)
  if !orphaned.isEmpty then
    resources.workerCleanupFaults.atomically do
      modify (fun retained => orphaned ++ retained)
  pure ((liveFaults.reverse).foldl
    (fun engine fault =>
      recordWorkerShutdownFault engine fault.sid fault.message)
    engine)

/-- Record one typed fault for the subscription a shared worker was running and
return the worker to ready. -/
private def recordWorkerFault (engine : Engine) (workerId : Nat)
    (message : String) : Engine :=
  match engine.sharedPool with
  | none => engine
  | some pool =>
      match pool.workers.find? (fun worker => worker.id == workerId) with
      | none => setWorkerReady engine workerId true
      | some worker =>
          let engine :=
            match worker.currentSid with
            | some sid => recordSubscriptionFault engine sid message
            | none => engine
          setWorkerReady engine workerId true

/-- The first ready shared worker at or after the pool's rotation cursor. -/
private def readyWorkerIndex (pool : SharedPool) : Option Nat :=
  let len := pool.workers.length
  if len == 0 then none
  else
    let ordered := (List.range len).map (fun offset => (pool.rotation + offset) % len)
    ordered.find? fun index =>
      match pool.workers[index]? with
      | some worker => worker.ready
      | none => false

/-- The head of one subscription's core queue, without removing it. Used to
offer only when its home can accept the offer; the core queue remains the store
until the offer is accepted. -/
private def peekHead (engine : Engine) (sid : String) : Option Nats.Msg :=
  match engine.session.interests.find? (fun interest => interest.subscription.sid == sid) with
  | none => none
  | some interest =>
      match interest.subscription.queue with
      | [] => none
      | head :: _ => some head

/-- Dequeue one subscription's core-queue head through the core session's
`dequeue` transition. The session state is threaded forward; the returned
message is the single in-flight offer when there was a head. -/
private def takeHead (engine : Engine) (sid : String) : Engine × Option Nats.Msg :=
  let (next, effects) := Nats.Client.Session.stepInput engine.session (.dequeue sid)
  let delivered := effects.findSome? fun effect =>
    match effect with
    | .deliver _ message => some message
    | _ => none
  ({ engine with session := next }, delivered)

/-- Offer one subscription's core-queue head when its home can accept it. The
head is read without removing it and offered non-blockingly: a bound push home
through its `ExternalWorker.spawn`, a pull home through `Handoff.tryOffer`, and
a shared subscription through `ParkedLane.Home.tryOffer` on a ready lane home
selected by rotation. The head is dequeued from the core session only after the
offer is accepted; a full pull handoff, an unready or busy bound home, or a
full or closed shared lane home leaves the message at the head of the core
subscription queue. -/
private def offerOne (resources : Resources) (engine : Engine) (sid : String) :
    IO (Engine × Bool) := do
  if engine.session.phase != .open then pure (engine, false)
  else
    match engine.subscriptions.find? (fun record => record.sid == sid) with
    | none => pure (engine, false)
    | some record =>
        match record.affinity with
        | .bound =>
            if record.ready && !record.inFlight then
              match peekHead engine sid with
              | none => pure (engine, false)
              | some message =>
                  match record.handler with
                  | some handler =>
                      match record.handlerWorker with
                      | some claim =>
                          let homeSid := record.sid
                          let task := handleBoundDelivery resources homeSid handler message
                          let spawned : Except IO.Error Unit ← try
                              let _ ← LeanIn.Runtime.ExternalWorker.spawn claim.worker task
                              pure (.ok ())
                            catch error => pure (.error error)
                          match spawned with
                          | .ok () =>
                              let (engine, _) := takeHead engine sid
                              pure (setSubscriptionFlags engine sid false true, true)
                          | .error error =>
                              scheduleBoundWorkerShutdown resources sid claim
                              let engine := retireSubscriptionHome engine sid
                                (handlerFaultText error)
                              pure (engine, false)
                      | none => pure (engine, false)
                  | none =>
                      match record.pull with
                      | some handoff =>
                          match ← Handoff.tryOffer handoff message with
                          | .accepted =>
                              let (engine, _) := takeHead engine sid
                              pure (setSubscriptionFlags engine sid false true, true)
                          | .full => pure (engine, false)
                          | .closed => pure (engine, false)
                      | none => pure (engine, false)
            else pure (engine, false)
        | .shared =>
            match engine.sharedPool with
            | none => pure (engine, false)
            | some pool =>
                match readyWorkerIndex pool, peekHead engine sid with
                | some index, some message =>
                    match pool.workers[index]? with
                    | none => pure (engine, false)
                    | some worker =>
                        match record.handler with
                        | none => pure (engine, false)
                        | some handler =>
                            let offer : SharedOffer :=
                              { message := message, handler := handler }
                            match ← LeanIn.Runtime.ParkedLane.Home.tryOffer
                                worker.home offer with
                            | .offered _ =>
                                let (engine, _) := takeHead engine sid
                                let engine :=
                                  match engine.sharedPool with
                                  | some current =>
                                      { engine with
                                          sharedPool := some { current with
                                            rotation :=
                                              (index + 1) % current.workers.length
                                            workers := current.workers.map fun candidate =>
                                              if candidate.id == worker.id then
                                                { candidate with
                                                    ready := false, currentSid := some sid }
                                              else candidate } }
                                  | none => engine
                                pure (engine, true)
                            | .full => pure (engine, false)
                            | .closed => pure (engine, false)
                | _, _ => pure (engine, false)

/-- Re-offer every subscription's core-queue head at a delivery opportunity.
The loop repeats while any offer was made so a shared subscription can fill
several ready workers in one opportunity; a bound home accepts at most one
offer until its receiver returns the acknowledgement. -/
private partial def offerHeadsInterests (resources : Resources) (engine : Engine)
    (interests : List Nats.Client.Session.Interest) (progress : Bool) : IO Engine := do
  match interests with
  | [] =>
      if progress then
        offerHeadsInterests resources engine engine.session.interests false
      else pure engine
  | interest :: rest =>
      let (engine, offered) ← offerOne resources engine interest.subscription.sid
      offerHeadsInterests resources engine rest (progress || offered)

private def offerHeads (resources : Resources) (engine : Engine) : IO Engine :=
  offerHeadsInterests resources engine engine.session.interests false

/-- Close a subscription's home when its subscription is withdrawn or the
episode ends. A pull home seals both admission cuts so an accepted message stays
readable by `take`; a subsequent `take` observes closure and returns `none`, and
the handoff is never destroyed here. A bound push home schedules its external
worker's shutdown off the owner lane and tracks the background task; a shutdown
failure is queued for live owner-lane `observeSubscription` faults, completed
failures are collected without waiting at terminal teardown, and a pending task
never holds close. -/
private def closeSubscriptionHome (resources : Resources)
    (record : SubscriptionRecord) : IO Unit := do
  match record.pull with
  | some handoff =>
      Handoff.sealData handoff
      Handoff.sealControl handoff
  | none => pure ()
  match record.handlerWorker with
  | some claim => scheduleBoundWorkerShutdown resources record.sid claim
  | none => pure ()

/-- Close every bound home and every shared handler lane home. Idempotent; used
on subscription withdrawal and terminal episode end. -/
private def closeDelivery (resources : Resources) (subscriptions : List SubscriptionRecord)
    (pool : Option SharedPool) : IO Unit := do
  for record in subscriptions do
    closeSubscriptionHome resources record
  match pool with
  | none => pure ()
  | some shared =>
      for worker in shared.workers do
        LeanIn.Runtime.ParkedLane.Home.close worker.home

/-- Drop one subscription's home record and close its home, keeping the
owner-only state advanced in one place. -/
private def dropSubscription (resources : Resources) (engine : Engine) (sid : String) :
    Owner Engine := do
  match engine.subscriptions.find? (fun record => record.sid == sid) with
  | some record => pinnedIO (closeSubscriptionHome resources record)
  | none => pure ()
  pure { engine with
    subscriptions := engine.subscriptions.filter (fun record => record.sid != sid) }

/-- The scheme-independent byte source/sink of one connection episode. `read`
returns one chunk or a classified end/failure; `write` writes one whole wire
buffer and awaits its completion; `close` releases the carrier. The read
implementation uses the carrier's size-aware selectable read
(`Transport.recvSized?`) with a stop task the live episode never resolves, so a
persistent reader keeps exactly one read admitted and never reissues a stopped
read; the underlying `PinnedClient`/`Tls.Stream` ReadSlot contract is the
lbc1tcp/lbc2tcp/lbc1tls/lbc2tls stop-consumes-no-byte family. -/
private structure ByteTransport where
  read : UInt64 -> Owner ReadOutcome
  write : ByteArray -> Owner (Except IO.Error Unit)
  close : Owner (Except IO.Error Unit)

private def ioErrorOfNet : LeanIn.Net.Error -> IO.Error
  | .connect message => .userError message
  | .dns message => .userError message
  | .deadline => .userError "the byte transport deadline expired"
  | .cancelled => .userError "the byte transport operation was cancelled"
  | .busy => .userError "the byte transport already has an active operation"
  | .closed => .userError "the byte transport is closed"
  | .io message => .userError message

private def captureNet {α : Type} (a : LeanIn.Task.EAsync LeanIn.Net.Error α) :
    Owner (Except LeanIn.Net.Error α) :=
  ⟨fun k ctx => a.step (fun r ctx' => k (.ok r) ctx') ctx⟩

private def captureTls {α : Type} (a : LeanIn.Task.EAsync Tls.Error α) :
    Owner (Except Tls.Error α) :=
  ⟨fun k ctx => a.step (fun r ctx' => k (.ok r) ctx') ctx⟩

private def normalizeReadSize (n : UInt64) : Nat :=
  if n == 0 || 65536 < n then 65536 else n.toNat

private def transportReadThrough {α : Type} (tr : LeanIn.Net.Transport α)
    (conn : α) (readSize : UInt64) (hooks : LeanIn.Runtime.Hooks)
    (clock : LeanIn.Runtime.Clock) (stop : LeanIn.Task.Task Unit) : Owner ReadOutcome := do
  match tr.recvSized? with
  | some recvSized =>
      match ← captureNet (recvSized hooks clock conn readSize stop none) with
      | .ok none => pure .stopped
      | .ok (some none) => pure .eof
      | .ok (some (some bytes)) => pure (.data bytes)
      | .error error => pure (.failed (ioErrorOfNet error))
  | none => pure (.failed (.userError "the byte transport offers no sized read"))

private def transportWriteThrough {α : Type} (tr : LeanIn.Net.Transport α)
    (conn : α) (bytes : ByteArray) : Owner (Except IO.Error Unit) := do
  match ← captureNet (tr.sendAll conn #[bytes]) with
  | .ok () => pure (.ok ())
  | .error error => pure (.error (ioErrorOfNet error))

private def transportCloseThrough {α : Type} (tr : LeanIn.Net.Transport α)
    (conn : α) : Owner (Except IO.Error Unit) := do
  match ← captureNet (tr.close conn) with
  | .ok () => pure (.ok ())
  | .error error => pure (.error (ioErrorOfNet error))

private def tcpByteTransport (client : LeanIn.Net.Tcp.PinnedClient)
    (readSize : UInt64) (hooks : LeanIn.Runtime.Hooks)
    (clock : LeanIn.Runtime.Clock) (stop : LeanIn.Task.Task Unit) : ByteTransport :=
  { read := fun size =>
      transportReadThrough LeanIn.Net.Tcp.PinnedClient.transport client
        (if size == 0 then readSize else size) hooks clock stop
    write := fun bytes =>
      transportWriteThrough LeanIn.Net.Tcp.PinnedClient.transport client bytes
    close :=
      transportCloseThrough LeanIn.Net.Tcp.PinnedClient.transport client }

/-- A direct-TLS byte transport: `preface` is the plaintext greeting
`Tls.readPrefaceUntil` read before the handshake, delivered in `readSize`
chunks before any upgraded application byte. -/
private def tlsByteTransport (stream : Tls.Stream) (preface : ByteArray)
    (readSize : UInt64) (hooks : LeanIn.Runtime.Hooks)
    (clock : LeanIn.Runtime.Clock) (stop : LeanIn.Task.Task Unit) :
    Owner ByteTransport := do
  let remaining ← pinnedIO (Std.Mutex.new preface)
  pure
    { read := fun size => do
        let bound := normalizeReadSize (if size == 0 then readSize else size)
        let prefix? ← pinnedIO (remaining.atomically do
          let bytes ← get
          if bytes.isEmpty then pure (none : Option ByteArray)
          else
            let count := Nat.min bytes.size bound
            let chunk := bytes.extract 0 count
            set (bytes.extract count bytes.size)
            pure (some chunk))
        match prefix? with
        | some chunk => pure (.data chunk)
        | none =>
            transportReadThrough (Tls.Stream.transport stream) stream
              (if size == 0 then readSize else size) hooks clock stop
      write := fun bytes =>
        transportWriteThrough (Tls.Stream.transport stream) stream bytes
      close := transportCloseThrough (Tls.Stream.transport stream) stream }

private def newNeverStopTask : IO (LeanIn.Task.Task Unit) := do
  let cell ← LeanIn.Task.Join.new
  let token ← LeanIn.Task.Cancel.new
  pure { cell := cell, token := token }

private inductive DialFailure where
  | connect (failure : LeanIn.Runtime.Io.ConnectFailure)
  | tls (error : Tls.Error)

private def dialFailureError : DialFailure -> Error
  | .connect failure => .connect failure
  | .tls error => .tls error

private def netErrorToConnectFailure : LeanIn.Net.Error -> LeanIn.Runtime.Io.ConnectFailure
  | .deadline => .timedOut
  | .connect message => .failed message
  | .dns message => .failed message
  | .io message => .failed message
  | .cancelled => .failed "the connection attempt was cancelled"
  | .busy => .failed "the connection transport was busy"
  | .closed => .failed "the connection transport was closed"

private def dialRetryEligible : DialFailure -> Bool
  | .connect (.local _) => false
  | .connect _ => true
  | .tls _ => true

/-- Establish one connection attempt's byte transport. TCP dials the
owner-pinned `Tcp.PinnedClient`; direct TLS does the same, reads the plaintext
`INFO` preface on that handle, then upgrades that same handle with `Tls.start`
and serves the preface bytes before the upgraded application stream. -/
private def dialTransport (config : Config) :
    Owner (Except DialFailure ByteTransport) := do
  let hooks ← pinnedIO LeanIn.Runtime.Hooks.new
  let clock := LeanIn.Runtime.Clock.live hooks
  let stop ← pinnedIO newNeverStopTask
  match ← captureNet (LeanIn.Net.Tcp.PinnedClient.connect config.address) with
  | .error error =>
      pure (.error (.connect (netErrorToConnectFailure error)))
  | .ok client =>
      match config.tls with
      | none =>
          pure (.ok (tcpByteTransport client config.readSize hooks clock stop))
      | some (host, tlsConfig) =>
          let now ← pinnedIO IO.monoMsNow
          let deadline := now + config.connectTimeoutMs.toNat
          match ← captureTls (Tls.readPrefaceUntil client 65536 deadline) with
          | .error error =>
              let _ ← captureNet (LeanIn.Net.Tcp.PinnedClient.close client)
              pure (.error (.tls error))
          | .ok preface =>
              match ← captureTls
                  (Tls.start client host tlsConfig
                    (Std.Time.Millisecond.Offset.ofNat config.connectTimeoutMs.toNat)) with
              | .error error => pure (.error (.tls error))
              | .ok stream =>
                  let transport ←
                    tlsByteTransport stream preface config.readSize hooks clock stop
                  pure (.ok transport)

/-- Read one chunk through the byte transport. -/
private def readOnce (transport : ByteTransport) (size : UInt64) : Owner ReadOutcome :=
  transport.read size

/-- Write one buffer whole through the byte transport, capturing its IO failure.
The protocol's payload lengths are byte counts on the wire; the session's
encode effects are already whole wire buffers. -/
private def sendBytes (transport : ByteTransport) (bytes : ByteArray) :
    Owner (Except IO.Error Unit) :=
  transport.write bytes

/-! ## Owner-loop helpers -/

/-- The text of an IO error, its `userError` message unchanged. -/
private def causeText : IO.Error → String
  | .userError message => message
  | other => toString other

/-- The wire bytes a publish transition emitted, if any. -/
private partial def firstSendEffect : List Nats.Client.Session.Effect → Option ByteArray
  | [] => none
  | .send bytes :: _ => some bytes
  | _ :: rest => firstSendEffect rest

/-- Encode and write one ordered list of return publications on the pinned
socket, awaiting each write. The first refusal stops immediately; the remaining
tail is not attempted. `item.beforePublication` runs before each publication
attempt on the owner's batch computation, so a held test seam parks the batch
computation rather than the owner event loop. -/
private partial def writeReturnPublications (transport : ByteTransport)
    (session : Nats.Client.Session.State) (item : ReturnItem)
    (publications : List ReturnPublication) :
    Owner (Except ReturnPublicationFailure Unit) := do
  match publications with
  | [] => pure (.ok ())
  | publication :: rest => do
      let _ ← pinnedAsync item.beforePublication
      match Nats.Client.Session.publish session publication.subject none
          publication.payload publication.headers with
      | .error error => pure (.error (.command error))
      | .ok outcome =>
          match firstSendEffect outcome.effects with
          | none =>
              pure (.error (.command (.connection "publish produced no wire effect")))
          | some bytes =>
              match ← sendBytes transport bytes with
              | .ok () => writeReturnPublications transport session item rest
              | .error error => pure (.error (.write error))

/-- The owner-lane batch execution for one drained return item: queued
publications in list order, then the typed completion/ack transition, then the
answer publications in order. The first failed write or refused encode stops
the tail and invokes the item's single failure callback. -/
private def runReturnBatchBody (transport : ByteTransport)
    (session : Nats.Client.Session.State) (item : ReturnItem) :
    Owner Unit := do
  match item.outcome with
  | .ack =>
      match ← writeReturnPublications transport session item item.publications with
      | .ok () => pinnedIO item.commit
      | .error failure => pinnedIO (item.fail false (.publication failure))
  | .fault text =>
      pinnedIO (item.fail false (.handler text))
  | .completion complete =>
      match ← writeReturnPublications transport session item item.publications with
      | .error failure => pinnedIO (item.fail false (.publication failure))
      | .ok () =>
          let answers? ← pinnedIO complete
          match answers? with
          | none => pure ()
          | some answers =>
              match ← writeReturnPublications transport session item answers with
              | .ok () => pinnedIO item.commit
              | .error failure => pinnedIO (item.fail true (.publication failure))

/-- Run one return item's owner-lane batch computation and signal the owner
that the batch is finished by offering `Control.batchDone` on the control lane.
The batch is its own owner-lane computation, so a held publication seam or a
pending socket write parks that computation while the owner event loop keeps
draining controls and return items. -/
private def runReturnBatch (transport : ByteTransport) (resources : Resources)
    (session : Nats.Client.Session.State) (item : ReturnItem) :
    Owner Unit := do
  try
    runReturnBatchBody transport session item
  catch error =>
    try
      pinnedIO (item.fail false (.handler (causeText error)))
    catch _ => pure ()
  let _ ← pinnedAsync (Handoff.offerControl resources.controls .batchDone)
  pure ()

/-- The text of a session greeting refusal. -/
private def connectErrorText : Nats.Client.Session.ConnectError → String
  | .tlsRequired =>
      "the server requires TLS, but this connection's carrier does not provide it"
  | .authRequired =>
      "the server requires authentication and no credential was supplied"
  | .credential reason => s!"the credential could not be bound: {reason}"

/-- The typed operation error a stopped step hands its pending caller. -/
private def stopError : Stop → Error
  | .ended => .closed
  | .protocol reason => .protocol reason
  | .lost error => .connectionLost error

/-- Resolve every flush waiter whose numbered flush is no longer pending,
reporting `.ok ()`: the core removes a flush from `pendingFlushes` exactly when
its matching `PONG` was applied. -/
private def settleFlushes (engine : Engine) : Owner Engine := do
  let pending := engine.session.connection.pendingFlushes
  let (done, rest) := engine.flushWaiters.partition
    (fun waiter => !(pending.any (fun id => id == waiter.id)))
  for waiter in done do
    let _ ← pinnedResolve waiter.cell (.ok ())
  pure { engine with flushWaiters := rest }

/-- Fail every still-waiting flush caller with the transition's own error. -/
private def failWaiters (engine : Engine) (error : Error) :
    Owner Engine := do
  for waiter in engine.flushWaiters do
    let _ ← pinnedResolve waiter.cell (.error error)
  pure { engine with flushWaiters := [] }

/-- Carry out one session outcome's effects in wire order, on the owner lane.

A `send` is written whole before the next effect runs, so the effect order is
the wire order. A failed write stops the walk with the typed IO cause; a
session-level `reconnect` (malformed frame remainder or stale-connection
retry), a fatal `closed cause`, and any effect this slice cannot carry out end
as protocol failures; a clean `closed none` is the clean end. `.flushClosed`
settles its caller with the connection-closed cause. -/
private partial def runEffects (pc : ByteTransport) (engine : Engine) :
    List Nats.Client.Session.Effect → Owner StepOutcome
  | [] => pure (.live engine)
  | effect :: rest => do
    match effect with
    | .send bytes =>
        match ← sendBytes pc bytes with
        | .ok () => runEffects pc engine rest
        | .error error => pure (.stopped engine (.lost error))
    | .deliver sid msg =>
        let _ ← pinnedIO (engine.hooks.onDeliver sid msg)
        runEffects pc engine rest
    | .event (.slowConsumer sid) =>
        -- Count the core queue's rising-edge report for the read-only
        -- observation surface; no owner transition is changed.
        let engine :=
          { engine with
              subscriptions := engine.subscriptions.map fun record =>
                if record.sid == sid then
                  { record with slowConsumerReports := record.slowConsumerReports + 1 }
                else record }
        runEffects pc engine rest
    | .event _ =>
        -- Recoverable server reports and the suspended signal are not exposed
        -- as a handoff item; the owner never parks on an unread report while it
        -- is the sole socket writer.
        runEffects pc engine rest
    | .settle _ =>
        pure (.stopped engine
          (.protocol "dispatch: the session settled a request this slice does not offer"))
    | .buffer _ =>
        pure (.stopped engine
          (.protocol "dispatch: the session asked to buffer a publication with a connection attached"))
    | .flushClosed id =>
        let hit := engine.flushWaiters.filter (fun waiter => waiter.id == id)
        let restWaiters := engine.flushWaiters.filter (fun waiter => waiter.id != id)
        for waiter in hit do
          let _ ← pinnedResolve waiter.cell
            (.error (.connectionLost (.userError "nats: connection closed")))
        runEffects pc { engine with flushWaiters := restWaiters } rest
    | .reconnect cause =>
        pure (.stopped engine (.protocol cause))
    | .closed cause =>
        match cause with
        | none => pure (.stopped engine .ended)
        | some reason => pure (.stopped engine (.protocol reason))

/-- Feed one read chunk into the owner's session and carry out its effects in
order. `Session.feed` joins the connection's buffered partial frame across
reads, so a frame split across two chunks completes once, in wire order.
After the feed lands, every subscription home gets a delivery opportunity. -/
private def applyFeed (pc : ByteTransport) (resources : Resources)
    (engine : Engine) (bytes : ByteArray) : Owner StepOutcome := do
  match Nats.Client.Session.feed engine.session bytes with
  | .error error =>
      pure (.stopped engine (.protocol (connectErrorText error)))
  | .ok outcome =>
      let engine := { engine with session := outcome.state }
      match ← runEffects pc engine outcome.effects with
      | .live engine =>
          let engine ← settleFlushes engine
          let engine ← pinnedIO (offerHeads resources engine)
          pure (.live engine)
      | .stopped engine stop => pure (.stopped engine stop)

/-- Create one subscription's home in the owner lane. A bound home gets one
dedicated external worker; the shared pool is created by the owner before the
first shared subscription's wire effects. -/
private def registerHome (_resources : Resources) (engine : Engine) (sid : String)
    (handler : DeliveryHandler) (placement : Placement) : Owner Engine := do
  match placement with
  | .bound =>
      let claimedResult ← pinnedIOCatch (Std.Mutex.new false)
      let claimed ← match claimedResult with
        | .ok claimed => pure claimed
        | .error error => throw error
      let workerResult ← pinnedIOCatch LeanIn.Runtime.ExternalWorker.new
      let worker ← match workerResult with
        | .ok worker => pure worker
        | .error error => throw error
      let claim : BoundWorkerClaim := { worker := worker, claimed := claimed }
      let record : SubscriptionRecord :=
        { sid := sid, handler := some handler, affinity := .bound
          ready := true, inFlight := false, handlerWorker := some claim }
      pure { engine with subscriptions := record :: engine.subscriptions }
  | .shared =>
      let record : SubscriptionRecord :=
        { sid := sid, handler := some handler, affinity := .shared }
      pure { engine with subscriptions := record :: engine.subscriptions }

/-- Undo a session subscription whose home registration failed: remove its
installed session interest and write the unsubscribe effects so no orphaned
`SUB` or interest remains. -/
private def rollbackSubscription (pc : ByteTransport) (engine : Engine)
    (sid : String) : Owner StepOutcome := do
  match Nats.Client.Session.unsubscribe engine.session sid with
  | .error _ => pure (.live engine)
  | .ok outcome =>
      let engine := { engine with session := outcome.state }
      match ← runEffects pc engine outcome.effects with
      | .live engine =>
          let engine ← settleFlushes engine
          pure (.live engine)
      | .stopped engine stop => pure (.stopped engine stop)

/-- Apply one control item to the owner's session, write its effects in order,
and resolve its caller only after those effects have run. The control item's
subject/payload checks happen before anything reaches the wire, through the
session's own typed command refusal. -/
private def applyControl (pc : ByteTransport) (resources : Resources)
    (engine : Engine) (control : Control) : Owner StepOutcome := do
  match control with
  | .subscribe subject queueGroup options placement handler onRegistered cell =>
      let poolResult : Owner (Except Error Engine) := do
        match placement with
        | .bound => pure (.ok engine)
        | .shared =>
            match engine.sharedPool with
            | some _ => pure (.ok engine)
            | none =>
                try
                  let engine ← ensureSharedPool resources engine
                  pure (.ok engine)
                catch error =>
                  pure (.error
                    (.protocol s!"shared handler pool setup failed: {handlerFaultText error}"))
      match ← poolResult with
      | .error error =>
          let _ ← pinnedResolve cell (.error error)
          pure (.live engine)
      | .ok engine =>
          match Nats.Client.Session.subscribe engine.session subject queueGroup options with
          | .error error =>
              let _ ← pinnedResolve cell (.error (.command error))
              pure (.live engine)
          | .ok (sid, outcome) =>
              let engine := { engine with session := outcome.state }
              match ← runEffects pc engine outcome.effects with
              | .live engine =>
                  let engine ← settleFlushes engine
                  let registered : Except IO.Error Engine ← try
                      let engine ← registerHome resources engine sid handler placement
                      pure (.ok engine)
                    catch error => pure (.error error)
                  match registered with
                  | .error error =>
                      let engine ← dropSubscription resources engine sid
                      let rollback ← rollbackSubscription pc engine sid
                      let _ ← pinnedResolve cell (.error
                        (.protocol s!"subscription home registration failed: {handlerFaultText error}"))
                      pure rollback
                  | .ok engine =>
                      match ← pinnedIOCatch (onRegistered sid) with
                      | .ok () =>
                          let _ ← pinnedResolve cell (.ok sid)
                          pure (.live engine)
                      | .error error =>
                          let engine ← dropSubscription resources engine sid
                          let rollback ← rollbackSubscription pc engine sid
                          let _ ← pinnedResolve cell (.error
                            (.protocol s!"subscription home registration failed: {handlerFaultText error}"))
                          pure rollback
              | .stopped engine stop =>
                  let _ ← pinnedResolve cell (.error (stopError stop))
                  pure (.stopped engine stop)
  | .subscribePull subject queueGroup options cell =>
      match Nats.Client.Session.subscribe engine.session subject queueGroup options with
      | .error error =>
          let _ ← pinnedResolve cell (.error (.command error))
          pure (.live engine)
      | .ok (sid, outcome) =>
          let engine := { engine with session := outcome.state }
          match ← runEffects pc engine outcome.effects with
          | .live engine =>
              let engine ← settleFlushes engine
              let handoff ← pinnedIO
                (Handoff.new (α := Nats.Msg) (γ := Unit) 1 1)
              let record : SubscriptionRecord :=
                { sid := sid, handler := none, affinity := .bound
                  pull := some handoff, ready := false, inFlight := false }
              let engine :=
                { engine with subscriptions := record :: engine.subscriptions }
              let _ ← pinnedResolve cell (.ok (sid, handoff))
              pure (.live engine)
          | .stopped engine stop =>
              let _ ← pinnedResolve cell (.error (stopError stop))
              pure (.stopped engine stop)
  | .unsubscribe sid onForgotten cell =>
      match Nats.Client.Session.unsubscribe engine.session sid with
      | .error error =>
          let _ ← pinnedResolve cell (.error (.command error))
          pure (.live engine)
      | .ok outcome =>
          let engine := { engine with session := outcome.state }
          match ← runEffects pc engine outcome.effects with
          | .live engine =>
              let engine ← settleFlushes engine
              let engine ← dropSubscription resources engine sid
              let _ ← pinnedIO onForgotten
              let _ ← pinnedResolve cell (.ok ())
              pure (.live engine)
          | .stopped engine stop =>
              let _ ← pinnedResolve cell (.error (stopError stop))
              pure (.stopped engine stop)
  | .homeReady sid =>
      pure (.live (setSubscriptionFlags engine sid true false))
  | .homeDone sid =>
      pure (.live (setSubscriptionFlags engine sid true false))
  | .publish subject replyTo payload headers cell =>
      match Nats.Client.Session.publish engine.session subject replyTo payload headers with
      | .error error =>
          let _ ← pinnedResolve cell (.error (.command error))
          pure (.live engine)
      | .ok outcome =>
          let engine := { engine with session := outcome.state }
          match ← runEffects pc engine outcome.effects with
          | .live engine =>
              let engine ← settleFlushes engine
              let _ ← pinnedResolve cell (.ok ())
              pure (.live engine)
          | .stopped engine stop =>
              let _ ← pinnedResolve cell (.error (stopError stop))
              pure (.stopped engine stop)
  | .flush cell =>
      let id := engine.session.connection.nextFlush
      match Nats.Connection.flush engine.session.connection with
      | .error reason =>
          let _ ← pinnedResolve cell (.error (.command (.connection reason)))
          pure (.live engine)
      | .ok flushed =>
          let absorbed := Nats.Client.Session.absorb engine.session flushed none
          let waiter : FlushWaiter := { id := id, cell := cell }
          let engine := { engine with
            session := absorbed.state
            flushWaiters := engine.flushWaiters ++ [waiter] }
          match ← runEffects pc engine absorbed.effects with
          | .live engine =>
              let engine ← settleFlushes engine
              pure (.live engine)
          | .stopped engine stop => pure (.stopped engine stop)
  | .close cell =>
      let _ ← pinnedResolve cell (.ok ())
      pure (.stopped engine .ended)
  | .host action cell =>
      pinnedIO action
      let _ ← pinnedResolve cell (.ok ())
      pure (.live engine)
  | .observe sid cell =>
      let _ ← pinnedResolve cell (.ok (observeSubscriptionIn engine sid))
      pure (.live engine)
  | .wake =>
      pure (.live engine)
  | .batchDone =>
      pure (.live { engine with batchTask := none })

/-- The replay a replacement connection performs, in the order the pure
`Nats.Client.Recovery.replayPlan` names. Retained subscriptions are written
first; this slice holds no offline publication buffer and fails a lost
connection's flush callers rather than re-arming them, so those two plan steps
are skipped. `Session.replayOnRecovery` emits the current-state `SUB`/`UNSUB`
effects. -/
private partial def replaySteps (pc : ByteTransport) (engine : Engine) :
    List Nats.Client.Recovery.ReplayStep → Owner StepOutcome
  | [] => pure (.live { engine with needsReplay := false })
  | step :: rest => do
    match step with
    | .replaySubscriptions =>
        match Nats.Client.Session.replayOnRecovery engine.session with
        | .error reason => pure (.stopped engine (.protocol reason))
        | .ok outcome =>
            let engine := { engine with session := outcome.state }
            match ← runEffects pc engine outcome.effects with
            | .live engine =>
                let engine ← settleFlushes engine
                replaySteps pc engine rest
            | .stopped engine stop => pure (.stopped engine stop)
    | .writePendingPublishes => replaySteps pc engine rest
    | .resendQueuedFlushes => replaySteps pc engine rest

/-- Replay retained interests on this connection when a replacement needs it. -/
private def replayIfNeeded (pc : ByteTransport) (engine : Engine) :
    Owner StepOutcome := do
  if !engine.needsReplay then pure (.live engine)
  else
    let plan := Nats.Client.Recovery.replayPlan false false
    replaySteps pc engine plan

/-- Write the handshake flush `PING` after `CONNECT` (and any replay) and keep
its number, so the owner knows exactly which `PONG` acknowledges it. -/
private def startHandshakeFlush (pc : ByteTransport) (engine : Engine) :
    Owner FlushStart := do
  let id := engine.session.connection.nextFlush
  match Nats.Connection.flush engine.session.connection with
  | .error reason => pure (.stopped engine (.protocol reason))
  | .ok flushed =>
      let absorbed := Nats.Client.Session.absorb engine.session flushed none
      let engine := { engine with session := absorbed.state }
      match ← runEffects pc engine absorbed.effects with
      | .live engine =>
          let engine ← settleFlushes engine
          pure (.started engine id)
      | .stopped engine stop => pure (.stopped engine stop)

/-! ## The owner carrier loop -/

/-- Finish a stopped episode from the body's perspective: settle waiters,
reconcile the session on a loss, and return the body's typed outcome. A loss
runs `Session.onLoss` so the next episode's session state retains its interests
and the disconnect reset, and records the replacement state for the next
handshake. -/
private def finishStop (resources : Resources) (retained : IO.Ref Retained)
    (engine : Engine) (stop : Stop) : Owner BodyExit := do
  let _ ← match engine.readerTask with
    | some task => ownerCancel task
    | none => pure ()
  let _ ← match engine.batchTask with
    | some task => ownerCancel task
    | none => pure ()
  match stop with
  | .ended =>
      let _ ← pinnedIO engine.hooks.onEnd
      let _ ← pinnedIO (closeDelivery resources engine.subscriptions engine.sharedPool)
      let _ ← failWaiters engine .closed
      pure .ended
  | .protocol reason =>
      let _ ← pinnedIO engine.hooks.onEnd
      let _ ← pinnedIO (closeDelivery resources engine.subscriptions engine.sharedPool)
      let _ ← failWaiters engine (.protocol reason)
      pure (.protocol reason)
  | .lost error =>
      let lost := Nats.Client.Session.onLoss engine.session (causeText error)
      let engine := { engine with session := lost.state }
      let _ ← failWaiters engine (.connectionLost error)
      let current ← pinnedIO retained.get
      let _ ← pinnedIO (retained.set { current with
        session := engine.session
        needsReplay := current.needsReplay || !engine.session.interests.isEmpty
        subscriptions := engine.subscriptions
        sharedPool := engine.sharedPool })
      throw error

/-- Decide what the handshake walk does next: still read, wait for the flush's
`PONG`, enter the live loop, or stop. -/
private def handshakePrepare (pc : ByteTransport)
    (resources : Resources) (retained : IO.Ref Retained) (engine : Engine)
    (flushId? : Option Nat) : Owner HandshakeStep := do
  match flushId? with
  | some id =>
      if engine.session.connection.phase == .connected &&
          !(engine.session.connection.pendingFlushes.any (fun pending => pending == id)) then
        -- The handshake `PONG` acknowledged the flush: the peer has parsed
        -- `CONNECT` (and replay), so this connection episode is established.
        let current ← pinnedIO retained.get
        let _ ← pinnedIO (retained.set { current with
          session := engine.session
          needsReplay := false
          episodeEstablished := true
          subscriptions := engine.subscriptions
          sharedPool := engine.sharedPool })
        let _ ← pinnedResolve resources.ready (.ok ())
        pure (.live engine)
      else
        pure .read
  | none =>
      match engine.session.connection.phase with
      | .awaitingInfo => pure .read
      | .connected =>
          -- The greeting's `CONNECT` effect has been written; replay retained
          -- interests if this is a replacement, then issue the numbered flush.
          match ← replayIfNeeded pc engine with
          | .live engine =>
              match ← startHandshakeFlush pc engine with
              | .started engine id => pure (.waitFlush engine id)
              | .stopped engine stop => pure (.stopped engine stop)
          | .stopped engine stop => pure (.stopped engine stop)
      | _ =>
          pure (.stopped engine
            (.protocol "the connection left the greeting phase without a usable session"))

/-- The connection's single live reader task. It reads one chunk at a time,
appends the outcome to the owner's read-outcome queue under its mutex, offers a
private `Control.wake` through the control lane, and immediately reads the next
chunk; no read is abandoned or reticketed, and the owner drains read outcomes
in append order. A sealed control lane ends the reader. -/
private partial def liveReader (pc : ByteTransport) (readSize : UInt64)
    (resources : Resources) (outcomes : Std.Mutex (List ReadOutcome)) :
    Owner Unit := do
  let outcome ← readOnce pc readSize
  let _ ← pinnedIO do
    outcomes.atomically do
      modify (fun entries => entries ++ [outcome])
  match ← pinnedAsync (Handoff.offerControl resources.controls .wake) with
  | .closed => pure ()
  | .accepted => liveReader pc readSize resources outcomes
  | .full => liveReader pc readSize resources outcomes

/-- What one bounded control-drain turn reached. `drained` means the control
lane reported no queued item this turn; `capped` means the turn's budget ran
out with the last take still returning an item, so more controls may remain. -/
private inductive ControlPrefix where
  | drained (engine : Engine)
  | capped (engine : Engine)
  | closed (engine : Engine)
  | stopped (engine : Engine) (stop : Stop)

/-- Take and apply up to `limit` control items on the owner lane, charging one
in-flight unit per taken item and settling it after the item is applied. -/
private partial def drainControlPrefix (pc : ByteTransport)
    (resources : Resources) (limit : Nat) (engine : Engine) :
    Owner ControlPrefix := do
  if limit == 0 then pure (.capped engine)
  else
    match ← pinnedIO (Handoff.takeControl resources.controls) with
    | .item item =>
        let outcome ← applyControl pc resources engine item
        let _ ← pinnedIO (Handoff.settleInFlight resources.controls 1)
        match outcome with
        | .stopped engine stop => pure (.stopped engine stop)
        | .live engine => drainControlPrefix pc resources (limit - 1) engine
    | .empty => pure (.drained engine)
    | .closed => pure (.closed engine)

/-- The live owner loop. Each turn takes a bounded control prefix from the
control lane and applies its items, takes the oldest completed read outcome,
drains one return item only when no control remains queued and no batch is
active, and applies completed push-handler signals. A plain data frame with no
wire effects or due flush waiters is fed to the core session and offered to
delivery homes in that same step, so a sibling delivery is dispatched without
another scheduling roundtrip.

Takes and offers are settled through the handoff's in-flight accounting: each
control item is settled after it is applied, and a return item is settled once
it is applied directly or handed to `runReturnBatch`. A home/shared
acknowledgement returns the home to ready directly in this step; a completion or
fault starts one owner-lane batch computation (`runReturnBatch`) and the owner
loop keeps draining controls and read events while that batch awaits its
publication seam, writes, or failure callback. Only one return batch is active
at a time; the bounded data ring holds later results until the active batch
finishes and its `Control.batchDone` clears it. When no control, read outcome,
return item or immediate work is available, the owner parks on
`Handoff.awaitOwner`. -/
private partial def liveLoop (pc : ByteTransport) (readSize : UInt64)
    (resources : Resources) (retained : IO.Ref Retained) (engine : Engine)
    (outcomes : Std.Mutex (List ReadOutcome)) :
    Owner BodyExit := do
  let engine ← pinnedIO (drainBoundWorkerFaults resources engine)
  let drained ← drainControlPrefix pc resources controlDrainCap engine
  let (engine, controlEmpty) ←
    match drained with
    | .stopped engine stop =>
        let exit ← finishStop resources retained engine stop
        return exit
    | .closed engine =>
        let exit ← finishStop resources retained engine .ended
        return exit
    | .drained engine => pure (engine, true)
    | .capped engine => pure (engine, false)
  let (outcome?, engine0, returnItem?, returnImmediate) ← pinnedIO do
      let outcome? ← outcomes.atomically do
        let entries ← get
        match entries with
        | [] => pure none
        | outcome :: rest =>
            set rest
            pure (some outcome)
      match controlEmpty, engine.batchTask with
      | true, none =>
          let returnResult ← Handoff.takeDataBatch resources.returns 1
          match returnResult with
          | .batch items =>
              match items with
              | [] => pure (outcome?, engine, none, false)
              | item :: _ =>
                  match item.outcome with
                  | .ack =>
                      if item.publications.isEmpty then
                        let engine' :=
                          match item.correlation with
                          | .home sid =>
                              setSubscriptionFlags engine sid true false
                          | .worker id => setWorkerReady engine id true
                          | .pending _ => engine
                        let _ ← Handoff.settleInFlight resources.returns 1
                        pure (outcome?, engine', none, true)
                      else
                        pure (outcome?, engine, some item, false)
                  | .completion _ =>
                      pure (outcome?, engine, some item, false)
                  | .fault text =>
                      match item.correlation with
                      | .home sid =>
                          let engine' := recordSubscriptionFault engine sid text
                          let _ ← Handoff.settleInFlight resources.returns 1
                          pure (outcome?, engine', none, true)
                      | .worker id =>
                          let engine' := recordWorkerFault engine id text
                          let _ ← Handoff.settleInFlight resources.returns 1
                          pure (outcome?, engine', none, true)
                      | .pending _ =>
                          pure (outcome?, engine, some item, false)
          | .empty => pure (outcome?, engine, none, false)
          | .closed => pure (outcome?, engine, none, false)
      | _, _ => pure (outcome?, engine, none, false)
    let batchTask? ← match returnItem? with
      | some item =>
          let task ← ownerSpawn
            (runReturnBatch pc resources engine0.session item)
          let _ ← pinnedIO (Handoff.settleInFlight resources.returns 1)
          pure (some task)
      | none => pure none
    let attachBatch (current : Engine) : Engine :=
      match batchTask? with
      | some task => { current with batchTask := some task }
      | none => current
    let (fastEngine?, outcomeOut) ←
      match outcome?, controlEmpty with
      | some (.data bytes), true =>
          match Nats.Client.Session.feed engine0.session bytes with
          | .ok result =>
              if result.effects.isEmpty &&
                  !(engine0.flushWaiters.any (fun waiter =>
                    !(result.state.connection.pendingFlushes.any
                      (fun id => id == waiter.id)))) then
                let engine1 := { engine0 with session := result.state }
                let engine2 ← pinnedIO (offerHeads resources engine1)
                pure (some engine2, (none : Option ReadOutcome))
              else
                pure (none, outcome?)
          | .error _ => pure (none, outcome?)
      | _, _ => pure (none, outcome?)
    match fastEngine? with
    | some fastEngine =>
        liveLoop pc readSize resources retained (attachBatch fastEngine) outcomes
    | none =>
        let engine := attachBatch engine0
        match outcomeOut with
        | some outcome =>
            match outcome with
            | .data bytes =>
                match ← applyFeed pc resources engine bytes with
                | .live engine =>
                    liveLoop pc readSize resources retained engine outcomes
                | .stopped engine stop => finishStop resources retained engine stop
            | .eof =>
                finishStop resources retained engine
                  (.lost (.userError "the peer closed the connection"))
            | .stopped =>
                finishStop resources retained engine
                  (.lost (.userError "the connection owner's executor closed"))
            | .failed error => finishStop resources retained engine (.lost error)
        | none =>
            if !controlEmpty then
              liveLoop pc readSize resources retained engine outcomes
            else
              let engine ← pinnedIO (offerHeads resources engine)
              if returnImmediate then
                liveLoop pc readSize resources retained engine outcomes
              else
                match ← pinnedAsync (Handoff.awaitOwner resources.controls) with
                | .work =>
                    liveLoop pc readSize resources retained engine outcomes
                | .sealed => finishStop resources retained engine .ended
                | .closed => finishStop resources retained engine .ended

/-- Read the greeting, write `CONNECT`, replay retained interests if this is a
replacement, and wait for the handshake flush's `PONG`. A control item queued
during this phase stays queued in the bounded control lane until the live loop
drains it; the owner does not park on controls before it is established. -/
private partial def handshakeLoop (pc : ByteTransport) (readSize : UInt64)
    (resources : Resources) (retained : IO.Ref Retained) (engine : Engine)
    (flushId? : Option Nat) : Owner BodyExit := do
  let step ← handshakePrepare pc resources retained engine flushId?
  match step with
  | .live engine =>
      let outcomes ← pinnedIO (Std.Mutex.new ([] : List ReadOutcome))
      let readerTask ← ownerSpawn
        (liveReader pc readSize resources outcomes)
      let engine := { engine with readerTask := some readerTask }
      liveLoop pc readSize resources retained engine outcomes
  | .stopped engine stop => finishStop resources retained engine stop
  | .read =>
      match ← readOnce pc readSize with
      | .data bytes =>
          match ← applyFeed pc resources engine bytes with
          | .live engine =>
              handshakeLoop pc readSize resources retained engine flushId?
          | .stopped engine stop => finishStop resources retained engine stop
      | .eof =>
          finishStop resources retained engine
            (.lost (.userError "the peer closed the connection during the handshake"))
      | .stopped =>
          finishStop resources retained engine
            (.lost (.userError "the connection owner's executor closed"))
      | .failed error => finishStop resources retained engine (.lost error)
  | .waitFlush engine id =>
      match ← readOnce pc readSize with
      | .data bytes =>
          match ← applyFeed pc resources engine bytes with
          | .live engine =>
              handshakeLoop pc readSize resources retained engine (some id)
          | .stopped engine stop => finishStop resources retained engine stop
      | .eof =>
          finishStop resources retained engine
            (.lost (.userError "the peer closed the connection during the handshake"))
      | .stopped =>
          finishStop resources retained engine
            (.lost (.userError "the connection owner's executor closed"))
      | .failed error => finishStop resources retained engine (.lost error)

/-- One body for one connection episode over the selected byte transport. The
body starts from the retained session state, completes the handshake (with
replay when retained interests exist), then runs the live owner loop. Its
return value is the clean end or protocol failure; an IO failure is the lost arm
the retry loop consumes. -/
private def episodeBody (config : Config) (resources : Resources)
    (retained : IO.Ref Retained) (pc : ByteTransport) :
    Owner BodyExit := do
  let current ← pinnedIO retained.get
  let _ ← pinnedIO (retained.set { current with episodeEstablished := false })
  let engine : Engine :=
    { session := current.session
      needsReplay := current.needsReplay
      hooks := resources.hooks
      subscriptions := current.subscriptions
      sharedPool := current.sharedPool }
  handshakeLoop pc config.readSize resources retained engine none

/-! ## The outer retry loop consuming attempt outcomes -/

/-- Resolve a one-shot cell from the retry loop's own route, first writer wins. -/
private def resolveOnce {α : Type} (cell : LeanIn.Task.Join α) (value : α) :
    LeanIn.Task.Async Unit := do
  let push ← LeanIn.Task.Async.push
  let _ ← LeanIn.Task.Async.ofIO (LeanIn.Task.Join.resolveFirst? cell push value)
  pure ()

/-- Wait out one retry's budget on the supplied clock, using the pure core's
jitter bound and retry deadline. -/
private def sleepRetry (clock : LeanIn.Runtime.Clock)
    (policy : Nats.Client.Recovery.Config) : LeanIn.Task.Async Unit := do
  let nowNs ← LeanIn.Task.Async.ofIO clock.now
  let now := nowNs / 1000000
  let bound := Nats.Client.Recovery.jitterBound policy false
  let jitter ←
    if bound == 0 then pure 0
    else LeanIn.Task.Async.ofIO (do return (← IO.monoMsNow) % bound)
  let target := Nats.Client.Recovery.retryDeadline policy now jitter
  let wait := if target ≤ now then 0 else target - now
  if wait == 0 then pure ()
  else LeanIn.Runtime.Time.sleep clock (Std.Time.Millisecond.Offset.ofNat wait)

/-- The text an initial dial failure carries as an IO cause when the episode
never established a connection. -/
private def connectFailureCause : LeanIn.Runtime.Io.ConnectFailure → IO.Error
  | .timedOut => .userError "the born-pinned dial deadline expired"
  | .failed message => .userError message
  | .local message => .userError message

/-- Why a dial failure may be retried: a refused or timed-out dial is the kind a
listener that is not up yet produces, while a local producer refusal names the
caller or executor and will not improve by dialling again. -/
private def connectRetryEligible : LeanIn.Runtime.Io.ConnectFailure → Bool
  | .local _ => false
  | .timedOut => true
  | .failed _ => true

/-- Fail one queued control item's caller with the episode's terminal error. -/
private def failControl (error : Error) (control : Control) : LeanIn.Task.Async Unit := do
  let push ← LeanIn.Task.Async.push
  match control with
  | .subscribe _ _ _ _ _ _ cell =>
      let _ ← LeanIn.Task.Async.ofIO (LeanIn.Task.Join.resolveFirst? cell push (.error error))
      pure ()
  | .subscribePull _ _ _ cell =>
      let _ ← LeanIn.Task.Async.ofIO (LeanIn.Task.Join.resolveFirst? cell push (.error error))
      pure ()
  | .unsubscribe _ _ cell =>
      let _ ← LeanIn.Task.Async.ofIO (LeanIn.Task.Join.resolveFirst? cell push (.error error))
      pure ()
  | .publish _ _ _ _ cell =>
      let _ ← LeanIn.Task.Async.ofIO (LeanIn.Task.Join.resolveFirst? cell push (.error error))
      pure ()
  | .flush cell =>
      let _ ← LeanIn.Task.Async.ofIO (LeanIn.Task.Join.resolveFirst? cell push (.error error))
      pure ()
  | .close cell =>
      let _ ← LeanIn.Task.Async.ofIO (LeanIn.Task.Join.resolveFirst? cell push (.error error))
      pure ()
  | .host _ cell =>
      let _ ← LeanIn.Task.Async.ofIO (LeanIn.Task.Join.resolveFirst? cell push (.error error))
      pure ()
  | .observe _ cell =>
      let _ ← LeanIn.Task.Async.ofIO (LeanIn.Task.Join.resolveFirst? cell push (.error error))
      pure ()
  | .homeReady _ => pure ()
  | .homeDone _ => pure ()
  | .wake => pure ()
  | .batchDone => pure ()

/-- Drain whatever control items are buffered in the control lane and fail
their callers, settling each taken item. -/
private partial def failQueuedControls (resources : Resources) (error : Error) :
    LeanIn.Task.Async Unit := do
  let result ← LeanIn.Task.Async.ofIO (Handoff.takeControl resources.controls)
  match result with
  | .item control =>
      failControl error control
      let _ ← LeanIn.Task.Async.ofIO
        (Handoff.settleInFlight resources.controls 1)
      failQueuedControls resources error
  | .empty => pure ()
  | .closed => pure ()

/-- Drain and discard residual return items from the data lane, settling each
taken item. -/
private partial def discardQueuedReturns (resources : Resources) :
    LeanIn.Task.Async Unit := do
  let result ← LeanIn.Task.Async.ofIO
    (Handoff.takeDataBatch resources.returns 1)
  match result with
  | .batch items =>
      let _ ← LeanIn.Task.Async.ofIO
        (Handoff.settleInFlight resources.returns items.length)
      discardQueuedReturns resources
  | .empty => pure ()
  | .closed => pure ()

/-- Settle any owner-taken item still counted in-flight on one queue so terminal
teardown leaves it with zero in-flight work. -/
private def settleResidualInFlight {α γ : Type} (queue : @& Handoff α γ) :
    LeanIn.Task.Async Unit := do
  let remaining ← LeanIn.Task.Async.ofIO (Handoff.inFlight queue)
  if remaining != 0 then
    let _ ← LeanIn.Task.Async.ofIO
      (Handoff.settleInFlight queue remaining.toNat)
    pure ()
  else pure ()

private def renderCleanupFailures : List String → String
  | [] => ""
  | [one] => one
  | one :: rest => s!"{one}; {renderCleanupFailures rest}"

private def mergeCleanupFailures (parts : List (Option String)) : Option String :=
  match parts.filterMap id with
  | [] => none
  | failures => some (renderCleanupFailures failures)

private def ioCleanupCaught (label : String) (act : IO Unit) :
    LeanIn.Task.Async (Option String) :=
  LeanIn.Task.Async.ofIO (try
      act
      pure (none : Option String)
    catch error =>
      pure (some s!"{label}: {handlerFaultText error}"))

private def asyncCleanupCaught (label : String) (act : LeanIn.Task.Async Unit) :
    LeanIn.Task.Async (Option String) :=
  ⟨fun k ctx => do
      try
        act.step (fun _ ctx' => k none ctx') ctx
      catch error =>
        k (some s!"{label}: {handlerFaultText error}") ctx⟩

private def asyncOptionCleanupCaught (label : String)
    (act : LeanIn.Task.Async (Option String)) : LeanIn.Task.Async (Option String) :=
  ⟨fun k ctx => do
      try
        act.step
          (fun result ctx' =>
            k (match result with
              | some failure => some s!"{label}: {failure}"
              | none => none) ctx') ctx
      catch error =>
        k (some s!"{label}: {handlerFaultText error}") ctx⟩

/-- Close every subscription home and shared handler lane home a terminal end
leaves behind, from the retained state. Idempotent with the owner-lane cleanup
`finishStop` already performed for a clean or protocol end. -/
private def closeRetainedDelivery (resources : Resources) (retained : IO.Ref Retained) :
    LeanIn.Task.Async (Option String) := do
  let current ← LeanIn.Task.Async.ofIO retained.get
  LeanIn.Task.Async.ofIO (try
      closeDelivery resources current.subscriptions current.sharedPool
      pure (none : Option String)
    catch error =>
      pure (some s!"retained delivery close: {handlerFaultText error}"))

private partial def collectSharedCancelFailures :
    List SharedWorker → LeanIn.Task.Async (List String)
  | [] => pure []
  | worker :: rest => do
      let failure? ← LeanIn.Task.Async.ofIO (try
          LeanIn.Runtime.ParkedLane.Home.cancel worker.home
            (.userError "dispatch: shared handler lane closed at episode teardown")
          pure (none : Option String)
        catch error =>
          pure (some s!"shared worker {worker.id} cancel: {handlerFaultText error}"))
      let restFailures ← collectSharedCancelFailures rest
      pure (match failure? with
        | some failure => failure :: restFailures
        | none => restFailures)

private partial def collectSharedExitFailures (resources : Resources) :
    List SharedWorker → LeanIn.Task.Async (List String)
  | [] => pure []
  | worker :: rest => do
      let failure? ← awaitSharedWorkerExit resources worker
      let restFailures ← collectSharedExitFailures resources rest
      pure (match failure? with
        | some failure => failure :: restFailures
        | none => restFailures)

private partial def collectSharedStopFailures :
    List SharedWorker → LeanIn.Task.Async (List String)
  | [] => pure []
  | worker :: rest => do
      let failure? ← LeanIn.Task.Async.ofIO (try
          worker.stop
          pure (none : Option String)
        catch error =>
          pure (some s!"shared worker {worker.id} executor stop: {handlerFaultText error}"))
      let restFailures ← collectSharedStopFailures rest
      pure (match failure? with
        | some failure => failure :: restFailures
        | none => restFailures)

/-- Close shared handler lane homes for admission and cancel their active lane
steps, then observe and await each lane's typed exit and stop/join its dedicated
single-worker handler executor. Every worker's cancel, exit and stop phases are
attempted even after an error, collecting failures instead of aborting; a
synchronously blocking handler that never returns remains the base executor-stop
limit. The teardown cell is cleared so repeated teardown is harmless. -/
private def stopSharedPool (resources : Resources) : LeanIn.Task.Async (Option String) := do
  let pool? ← LeanIn.Task.Async.ofIO (resources.sharedTeardown.atomically do
    let current ← get
    set (none : Option SharedPool)
    pure current)
  match pool? with
  | none => pure none
  | some pool => do
      let cancelFailures ← collectSharedCancelFailures pool.workers
      let exitFailures ← collectSharedExitFailures resources pool.workers
      let stopFailures ← collectSharedStopFailures pool.workers
      match cancelFailures ++ exitFailures ++ stopFailures with
      | [] => pure none
      | failures => pure (some (renderCleanupFailures failures))

private partial def inspectBoundShutdowns :
    List (String × _root_.Task (Except IO.Error Unit)) → IO (List String)
  | [] => pure []
  | entry :: rest => do
      let failures ← inspectBoundShutdowns rest
      if ← IO.hasFinished entry.2 then
        match ← IO.wait entry.2 with
        | .ok () => pure failures
        | .error error =>
            pure (s!"{entry.1}: {handlerFaultText error}" :: failures)
      else pure failures

/-- Collect already-completed background bound-worker shutdown failures without
waiting on pending tasks, consuming and clearing every retained shutdown handle.
Pending tasks are detached: they never hold terminal close or `waitClosed`, and
their late failures still reach the retained ledger independently. Live
failures are reported through the owner-lane `observeSubscription` fault path
and the retained ledger. -/
private def collectCompletedBoundShutdownFailures (resources : Resources) :
    LeanIn.Task.Async (Option String) := do
  let entries ← LeanIn.Task.Async.ofIO (resources.boundShutdowns.atomically do
    let current ← get
    set ([] : List (String × _root_.Task (Except IO.Error Unit)))
    pure current)
  let failures ← LeanIn.Task.Async.ofIO (inspectBoundShutdowns entries)
  match failures with
  | [] => pure none
  | failures => pure (some (renderCleanupFailures failures))

/-- Seal both admission cuts so parked and later producers observe `.closed`,
fail every queued control caller, discard residual return items, settle all
taken in-flight work, destroy the handoff, release the delivery homes and
shared handler pool, move leftover live cleanup faults to the retained ledger,
close the strict owner wake registration last, and report collected cleanup
failure for the caller's teardown result. Every cleanup phase is attempted and
collected so no cleanup exception prevents `closed` from being resolved. -/
private def terminateResources (resources : Resources) (retained : IO.Ref Retained)
    (error : Error) : LeanIn.Task.Async (Option String) := do
  let controlSealFailure? ← ioCleanupCaught "control seal"
    (Handoff.sealControl resources.controls)
  let controlDataSealFailure? ← ioCleanupCaught "control data seal"
    (Handoff.sealData resources.controls)
  let returnDataSealFailure? ← ioCleanupCaught "return data seal"
    (Handoff.sealData resources.returns)
  let returnControlSealFailure? ← ioCleanupCaught "return control seal"
    (Handoff.sealControl resources.returns)
  let queuedControlFailure? ← asyncCleanupCaught "queued control drain"
    (failQueuedControls resources error)
  let queuedReturnFailure? ← asyncCleanupCaught "queued return discard"
    (discardQueuedReturns resources)
  let controlSettleFailure? ← asyncCleanupCaught "control in-flight settle"
    (settleResidualInFlight resources.controls)
  let returnSettleFailure? ← asyncCleanupCaught "return in-flight settle"
    (settleResidualInFlight resources.returns)
  let controlDestroyFailure? ← ioCleanupCaught "control destroy"
    (Handoff.destroy resources.controls)
  let returnDestroyFailure? ← ioCleanupCaught "return destroy"
    (Handoff.destroy resources.returns)
  let retainedFailure? ← closeRetainedDelivery resources retained
  let sharedFailure? ← stopSharedPool resources
  let boundFailure? ← asyncOptionCleanupCaught "bound cleanup collection"
    (collectCompletedBoundShutdownFailures resources)
  let faultTransferFailure? ← ioCleanupCaught "cleanup fault transfer"
    (transferPendingWorkerFaults resources)
  let wakeFailure? ← ioCleanupCaught "wake registration close"
    (LeanIn.Runtime.WakeRegistration.close resources.wakeRegistration)
  pure (mergeCleanupFailures
    [controlSealFailure?, controlDataSealFailure?, returnDataSealFailure?,
     returnControlSealFailure?, queuedControlFailure?, queuedReturnFailure?,
     controlSettleFailure?, returnSettleFailure?, controlDestroyFailure?,
     returnDestroyFailure?, retainedFailure?, sharedFailure?, boundFailure?,
     faultTransferFailure?, wakeFailure?])

private inductive AttemptResult where
  | dialFailure (failure : DialFailure)
  | ended
  | protocol (reason : String)
  | lost (cause : IO.Error)

private def flattenOwner {α : Type} : Except IO.Error (Except IO.Error α) -> Except IO.Error α
  | .error error => .error error
  | .ok (.ok value) => .ok value
  | .ok (.error error) => .error error

private def dialFailureCause : DialFailure -> IO.Error
  | .connect failure => connectFailureCause failure
  | .tls error => .userError (Error.message (.tls error))

/-- Surface a worker-cleanup failure collected by terminal resource teardown
as the episode's terminal typed error, keeping an already-failed terminal
result unchanged. -/
private def surfaceShutdownFailure (shutdownFailure? : Option String)
    (outcome : Except Error ExitCause) : Except Error ExitCause :=
  match outcome, shutdownFailure? with
  | .error error, _ => .error error
  | .ok _, some message =>
      .error (.protocol s!"worker cleanup failed: {message}")
  | .ok _, none => outcome

/-- Run one connection attempt over the scheme-selected byte transport: dial,
run the shared episode body, then close the carrier and classify the attempt's
typed outcome for the recovery policy. -/
private def runAttempt (config : Config) (resources : Resources)
    (retained : IO.Ref Retained) : LeanIn.Task.Async AttemptResult := do
  let dialed ← dialTransport config
  match dialed with
  | .error error => pure (.dialFailure (.connect (.failed (causeText error))))
  | .ok (.error failure) => pure (.dialFailure failure)
  | .ok (.ok transport) =>
      let bodyOutcome ← episodeBody config resources retained transport
      let closeOutcome ← transport.close
      match bodyOutcome, flattenOwner closeOutcome with
      | .ok .ended, .ok () => pure .ended
      | .ok .ended, .error closeError => pure (.lost closeError)
      | .ok (.protocol reason), .ok () => pure (.protocol reason)
      | .ok (.protocol _), .error closeError => pure (.lost closeError)
      | .error bodyError, .ok () => pure (.lost bodyError)
      | .error bodyError, .error closeError =>
          pure (.lost (.userError
            s!"{causeText bodyError}; closing the connection also failed: {causeText closeError}"))

/-- The outer retry loop: run one connection attempt over the byte transport
with the same body closure and consume its typed outcome under the pure
`Nats.Client.Recovery` policy. `.ended` is the clean end, `.protocol` a terminal
protocol failure, and `.lost cause` an established loss that may be redialled.
An initial dial failure consults `initialFailure`; a failed replacement attempt
consults `attemptFailed`; an established loss consults `lossDecision`, a
drain-in-progress is terminal, and an exhausted budget closes with the typed
connection-lost cause. -/
private partial def retryLoop {cap : Nat} (_e : LeanIn.Runtime.Executor cap)
    (config : Config) (clock : LeanIn.Runtime.Clock) (resources : Resources)
    (retained : IO.Ref Retained) : LeanIn.Task.Async Unit := do
  let policy := config.recovery
  let rec loop (initial : Bool) (attempt : Nat) : LeanIn.Task.Async Unit := do
    let outcome ← runAttempt config resources retained
    match outcome with
    | .dialFailure failure =>
        let error := dialFailureError failure
        if initial then
          match Nats.Client.Recovery.initialFailure policy (dialRetryEligible failure) with
          | .reportFailure =>
              let shutdownFailure? ← terminateResources resources retained error
              resolveOnce resources.ready (.error error)
              resolveOnce resources.closed
                (surfaceShutdownFailure shutdownFailure? (.error error))
          | .retryInitial =>
              sleepRetry clock policy
              loop false 1
        else
          match Nats.Client.Recovery.attemptFailed policy attempt with
          | .exhausted =>
              let shutdownFailure? ← terminateResources resources retained error
              resolveOnce resources.ready (.error error)
              resolveOnce resources.closed
                (surfaceShutdownFailure shutdownFailure?
                  (.ok (.connectionLost (dialFailureCause failure))))
          | .retry next =>
              sleepRetry clock policy
              loop false next
    | .ended =>
        let shutdownFailure? ← terminateResources resources retained .closed
        resolveOnce resources.ready (.error .closed)
        resolveOnce resources.closed
          (surfaceShutdownFailure shutdownFailure? (.ok .bodyEnded))
    | .protocol reason =>
        let shutdownFailure? ← terminateResources resources retained (.protocol reason)
        resolveOnce resources.ready (.error (.protocol reason))
        resolveOnce resources.closed
          (surfaceShutdownFailure shutdownFailure? (.ok (.protocolFailure reason)))
    | .lost cause =>
        let current ← LeanIn.Task.Async.ofIO retained.get
        if current.episodeEstablished then
          match Nats.Client.Recovery.lossDecision policy
              (current.session.phase == .draining) with
          | .closeDraining =>
              let error := Error.connectionLost (.userError "nats: connection reconnecting")
              let shutdownFailure? ← terminateResources resources retained error
              resolveOnce resources.closed
                (surfaceShutdownFailure shutdownFailure?
                  (.ok (.connectionLost (.userError "nats: connection reconnecting"))))
          | .closeTerminal =>
              let shutdownFailure? ← terminateResources resources retained (.connectionLost cause)
              resolveOnce resources.closed
                (surfaceShutdownFailure shutdownFailure? (.ok (.connectionLost cause)))
          | .closeNoServers =>
              let error := Error.connectionLost
                (.userError "nats: no servers available for connection")
              let shutdownFailure? ← terminateResources resources retained error
              resolveOnce resources.closed
                (surfaceShutdownFailure shutdownFailure?
                  (.ok (.connectionLost (.userError "nats: no servers available for connection"))))
          | .reconnect =>
              sleepRetry clock policy
              loop false 1
        else if initial then
          match Nats.Client.Recovery.initialFailure policy true with
          | .reportFailure =>
              let shutdownFailure? ← terminateResources resources retained
                (.connectionLost cause)
              resolveOnce resources.ready (.error (.connectionLost cause))
              resolveOnce resources.closed
                (surfaceShutdownFailure shutdownFailure? (.error (.connectionLost cause)))
          | .retryInitial =>
              sleepRetry clock policy
              loop false 1
        else
          match Nats.Client.Recovery.attemptFailed policy attempt with
          | .exhausted =>
              let shutdownFailure? ← terminateResources resources retained
                (.connectionLost cause)
              resolveOnce resources.ready (.error (.connectionLost cause))
              resolveOnce resources.closed
                (surfaceShutdownFailure shutdownFailure? (.ok (.connectionLost cause)))
          | .retry next =>
              sleepRetry clock policy
              loop false next
  loop true 0

/-! ## The public handle -/

private structure EpisodeSpec where
  ty : Type
  ofImpl : Resources → ty
  toImpl : ty → Resources
  controls : ty → Handoff Unit Control
  returns : ty → Handoff ReturnItem Unit
  ready : ty → LeanIn.Task.Join (Except Error Unit)
  closed : ty → LeanIn.Task.Join (Except Error ExitCause)
  workerCleanupFaults : ty → Std.Mutex (List SubscriptionFault)

private def episodeSpecImpl : EpisodeSpec where
  ty := Resources
  ofImpl := id
  toImpl := id
  controls := fun resources => resources.controls
  returns := fun resources => resources.returns
  ready := fun resources => resources.ready
  closed := fun resources => resources.closed
  workerCleanupFaults := fun resources => resources.workerCleanupFaults

private opaque episodeSpec : EpisodeSpec := episodeSpecImpl

/-- A service-owned dispatch connection. Its representation is the
private spec above: a caller can issue the operations below and observe a typed
result, but cannot reach the owner loop, the session state or the socket. -/
def Episode : Type := (episodeSpec).ty

namespace Episode

private def controls (episode : Episode) : Handoff Unit Control :=
  (episodeSpec).controls episode
private def returns (episode : Episode) : Handoff ReturnItem Unit :=
  (episodeSpec).returns episode
private def ready (episode : Episode) : LeanIn.Task.Join (Except Error Unit) :=
  (episodeSpec).ready episode
private def closed (episode : Episode) : LeanIn.Task.Join (Except Error ExitCause) :=
  (episodeSpec).closed episode
private def workerCleanupFaults (episode : Episode) :
    Std.Mutex (List SubscriptionFault) :=
  (episodeSpec).workerCleanupFaults episode

end Episode

/-- The caller side's readiness and outstanding-ack flags for one pull home. -/
private structure PullState where
  announced : Bool := false
  hasUnacked : Bool := false

/-- The strict owner wake target a pull caller attaches on first `take`: the
calling step's recorded owner route when there is one, or a strict wrapper that
enqueues on the caller's shared route when the context records no owner lane. -/
private def pullWakeTarget (ctx : LeanIn.Task.Ctx) :
    LeanIn.Runtime.LaneHandoff.WakeTarget :=
  let sharedPush : LeanIn.Task.Item → BaseIO LeanIn.Sched.Executor.PinnedAdmission :=
    fun item => do
      ctx.resumeShared item
      pure .accepted
  match ctx.ownerWake? with
  | some push =>
      { ownerPush := some push, fallback := ctx.resumeShared }
  | none =>
      { ownerPush := some sharedPush, fallback := ctx.resumeShared }

/-- Pull-home implementation behind the opaque `PullSubscription` handle. -/
private structure PullCore where
  episode : Episode
  sid : String
  handoff : Handoff Nats.Msg Unit
  state : Std.Mutex PullState

private structure PullSubscriptionSpec where
  ty : Type
  ofImpl : PullCore → ty
  toImpl : ty → PullCore

private def pullSubscriptionSpecImpl : PullSubscriptionSpec where
  ty := PullCore
  ofImpl := id
  toImpl := id

private opaque pullSubscriptionSpec : PullSubscriptionSpec := pullSubscriptionSpecImpl

/-- A caller-owned pull subscription home. Its representation is private: the
caller can park on the home's owner wake route with `take`, take the single
offered message, run its work, and release the home with `ack`. -/
def PullSubscription : Type := (pullSubscriptionSpec).ty

namespace PullSubscription

private def core (subscription : PullSubscription) : PullCore :=
  (pullSubscriptionSpec).toImpl subscription

private partial def takeLoop (core : PullCore) :
    LeanIn.Task.Async (Option Nats.Msg) := do
  match ← Handoff.awaitOwner core.handoff with
  | .work =>
      match ← LeanIn.Task.Async.ofIO (Handoff.takeDataBatch core.handoff 1) with
      | .batch items =>
          match items with
          | message :: _ => pure (some message)
          | [] => pure none
      | .empty => pure none
      | .closed => pure none
  | .sealed => pure none
  | .closed => pure none

/-- Park the caller's computation on the subscription home's handoff owner wake
until one offered message is available, take that message, and return
`some message`.
The first call attaches the caller's strict owner wake target to the handoff
and announces the home's readiness to the owner; the owner holds at most one
unacknowledged delivery in flight. An accepted message remains readable by
`take` before closure is observed; a subsequent `take` after the home closes
returns `none`. The caller runs its work and calls `ack` before calling `take`
again.

Generic subscription delivery is fire-and-forget: the message is delivered to
the caller and the later `ack` only frees the home; no answer publication is
emitted and no service pending entry is consumed. -/
def take (subscription : PullSubscription) :
    LeanIn.Task.Async (Option Nats.Msg) :=
  ⟨fun k ctx => do
    let core := core subscription
    let announce ← core.state.atomically do
      let current ← get
      if current.announced then pure false
      else
        set { current with announced := true }
        pure true
    let action : LeanIn.Task.Async (Option Nats.Msg) := do
      if announce then
        let target := pullWakeTarget ctx
        let _ ← LeanIn.Task.Async.ofIO (Handoff.attachOwner core.handoff target)
        let sent ← sendOwnerEvent (Episode.controls core.episode) (.homeReady core.sid)
        let message? ←
          if sent then takeLoop core
          else
            match ← LeanIn.Task.Async.ofIO (Handoff.takeDataBatch core.handoff 1) with
            | .batch items =>
                match items with
                | message :: _ => pure (some message)
                | [] => pure none
            | .empty => pure none
            | .closed => pure none
        match message? with
        | some message =>
            LeanIn.Task.Async.ofIO (core.state.atomically do
              let current ← get
              set { current with hasUnacked := true })
            pure (some message)
        | none => pure none
      else do
        let message? ← takeLoop core
        match message? with
        | some message =>
            LeanIn.Task.Async.ofIO (core.state.atomically do
              let current ← get
              set { current with hasUnacked := true })
            pure (some message)
        | none => pure none
    action.step k ctx⟩

/-- Acknowledge the taken delivery and free the home so the owner may offer its
next queued head. Generic subscription delivery is fire-and-forget: this sends
no answer publication and consumes no service pending entry. -/
def ack (subscription : PullSubscription) : LeanIn.Task.Async Unit := do
  let core := core subscription
  let claim ← LeanIn.Task.Async.ofIO (core.state.atomically do
    let current ← get
    if current.hasUnacked then
      set { current with hasUnacked := false }
      pure true
    else pure false)
  if claim then
    let _ ← sendOwnerEvent (Episode.controls core.episode) (.homeDone core.sid)
    let _ ← LeanIn.Task.Async.ofIO (Handoff.settleInFlight core.handoff 1)
    pure ()
  else pure ()

end PullSubscription

/-! ## Small public-call seams -/

/-- Lift an `IO` action onto the operation error channel. -/
private def liftIO {α : Type} (act : IO α) : LeanIn.Task.EAsync Error α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO act)

/-- Await a one-shot cell from a caller's task, parking without occupying the
carrier. -/
private def awaitCell {α : Type} (cell : LeanIn.Task.Join α) :
    LeanIn.Task.EAsync Error α :=
  LeanIn.Task.EAsync.ofAsync (show LeanIn.Task.Async α from
    ⟨fun k ctx => LeanIn.Task.Join.onReady cell ctx k⟩)

/-- Send one control item through the blocking control lane and wait for its
reply cell. -/
private def submitControl {α : Type} (episode : Episode) (control : Control)
    (cell : LeanIn.Task.Join (Except Error α)) : LeanIn.Task.EAsync Error α := do
  match ← LeanIn.Task.EAsync.ofAsync
      (Handoff.offerControl (Episode.controls episode) control) with
  | .accepted => pure ()
  | .closed => throw .closed
  | .full =>
      throw (.protocol "dispatch: a blocking control offer reported a full lane")
  match ← awaitCell cell with
  | .ok value => pure value
  | .error error => throw error

/-! ## Starting an episode -/

/-- Start one dispatch episode on the supplied executor.

The calling step must fire on a carrier of executor `e`, because the transport
dialer records that carrier as the `PinnedClient`/`Tls.Stream` owner and the
background owner and retry loop it starts run on that executor's carrier lane.
The call returns once
the first connection is established — the greeting is applied, `CONNECT` (and
the replacement replay, when this is a retry) is written, and the handshake
flush's matching `PONG` is acknowledged — or once establishment fails terminally
under the core recovery policy. The returned handle stays valid across the
retry loop's replacement connections until the episode ends. -/
def startWithHooks {cap : Nat} (e : LeanIn.Runtime.Executor cap) (config : Config)
    (ownerHooks : OwnerHooks) : LeanIn.Task.EAsync Error Episode := do
  let hooks ← liftIO LeanIn.Runtime.Hooks.new
  let clock := LeanIn.Runtime.Clock.live hooks
  let wakeHandle ← liftIO (LeanIn.Runtime.SharedWake.new e 0)
  let registration ←
    match ← liftIO (LeanIn.Runtime.SharedWake.attach wakeHandle) with
    | .attached registration => pure registration
    | .refused reason =>
        throw (.connect (.local
          s!"the owner wake registration for worker 0 was refused: {wakeRefusalText reason}"))
  let controls ← liftIO
    (Handoff.new (α := Unit) (γ := Control) 1 controlChannelCapacity)
  let returns ← liftIO
    (Handoff.new (α := ReturnItem) (γ := Unit) returnChannelCapacity 1)
  let target := LeanIn.Runtime.WakeRegistration.target registration
  let _ ← liftIO (Handoff.attachOwner controls target)
  let ownerPush : LeanIn.Task.Item → BaseIO LeanIn.Sched.Executor.PinnedAdmission ←
    match target.ownerPush with
    | some push => pure push
    | none =>
        throw (.connect (.local
          "the retained owner wake registration has no strict owner push"))
  let offerPush : LeanIn.Task.Item -> BaseIO Unit := fun item => do
    let _ ← ownerPush item
    pure ()
  let ready ← liftIO (LeanIn.Task.Join.new : IO (LeanIn.Task.Join (Except Error Unit)))
  let closed ← liftIO
    (LeanIn.Task.Join.new : IO (LeanIn.Task.Join (Except Error ExitCause)))
  let initial : Nats.Client.Session.State :=
    { connection :=
        { (Nats.Connection.start config.credential config.signer) with
            carrierTlsEstablished := config.carrierTlsEstablished } }
  let retained ← liftIO (IO.mkRef
    ({ session := initial, needsReplay := false, episodeEstablished := false } : Retained))
  let sharedTeardown ← liftIO (Std.Mutex.new (none : Option SharedPool))
  let boundShutdowns ← liftIO
    (Std.Mutex.new ([] : List (String × _root_.Task (Except IO.Error Unit))))
  let boundWorkerFaults ← liftIO
    (Std.Mutex.new ([] : List SubscriptionFault))
  let workerCleanupFaults ← liftIO
    (Std.Mutex.new ([] : List SubscriptionFault))
  let resources : Resources :=
    { controls, returns, wakeRegistration := registration, ready, closed,
      hooks := ownerHooks, sharedTeardown, boundShutdowns,
      boundWorkerFaults, workerCleanupFaults, offerPush }
  let episode : Episode := (episodeSpec).ofImpl resources
  LeanIn.Task.background
    (show LeanIn.Task.EAsync Error Unit from
      LeanIn.Task.EAsync.ofAsync (retryLoop e config clock resources retained))
  match ← awaitCell ready with
  | .ok () => pure episode
  | .error error => throw error

/-- Start one dispatch episode on the supplied executor with the owner-lane
hooks a serving route needs. The public `start` is this with the empty hooks. -/
def start {cap : Nat} (e : LeanIn.Runtime.Executor cap) (config : Config) :
    LeanIn.Task.EAsync Error Episode :=
  startWithHooks e config {}

namespace Episode

private def subscribeCore (episode : Episode) (subject : String)
    (queueGroup : Option String) (options : Nats.Options)
    (handler : DeliveryHandler) (onRegistered : String → IO Unit)
    (affinity : SubscriptionAffinity) :
    LeanIn.Task.EAsync Error String := do
  let placement : Placement := match affinity with
    | .bound => .bound
    | .shared => .shared
  let cell ← liftIO (LeanIn.Task.Join.new :
    IO (LeanIn.Task.Join (Except Error String)))
  submitControl episode
    (Control.subscribe subject queueGroup options placement handler onRegistered cell) cell

/-- Subscribe to a subject and bind its owner-created delivery home to `handler`.
The returned sid is the session's allocation once the `SUB` is on the wire and
the home exists. `options` is the subscribe-time core queue policy stored on the
session interest and applied by the core `Queue.receive` on every arriving
message; the owner offers only the core queue head, one unacknowledged delivery
per bound home. `.bound` gives the subscription one owner-created per-home
`ExternalWorker` that runs each handler body off the connection owner lane under
a fresh per-delivery fault token; `.shared` declares the subscription stateless
and serves it from the episode's fixed pool of capacity-one `ParkedLane.Home`
handler lane homes. A bound home delivers at most one unacknowledged message at
a time, in the core subscription queue's order; returning from the handler
acknowledges the delivery. -/
def subscribeWithHandler (episode : Episode) (subject : String)
    (handler : DeliveryHandler)
    (affinity : SubscriptionAffinity := .bound)
    (queueGroup : Option String := none) (options : Nats.Options := {}) :
    LeanIn.Task.EAsync Error String :=
  subscribeCore episode subject queueGroup options handler (fun _ => pure ()) affinity

/-- Subscribe to a subject with a caller-owned pull loop. The owner creates one
per-subscription capacity-one handoff; the returned opaque `PullSubscription` is
the single receiver. A caller's computation calls `PullSubscription.take` to
attach its recorded owner wake route on first use, park on the handoff owner
wake, and take one offered message; it runs its work and calls
`PullSubscription.ack` before the next `take`. The core subscription queue stays
the only FIFO/drop store, and no receiver computation is spawned for this home. -/
def subscribePull (episode : Episode) (subject : String)
    (queueGroup : Option String := none) (options : Nats.Options := {}) :
    LeanIn.Task.EAsync Error PullSubscription := do
  let cell ← liftIO (LeanIn.Task.Join.new :
    IO (LeanIn.Task.Join (Except Error (String × Handoff Nats.Msg Unit))))
  let home ← submitControl episode
    (Control.subscribePull subject queueGroup options cell) cell
  let state ← liftIO (Std.Mutex.new ({} : PullState))
  pure ((pullSubscriptionSpec).ofImpl
    { episode := episode
      sid := home.1
      handoff := home.2
      state := state })

/-- Subscribe to a subject. The returned sid is the session's allocation; the
`SUB` bytes have been written to the socket before this resolves. The home runs
no-op deliveries; a caller that observes messages uses `subscribeWithHandler`. -/
def subscribeWith (episode : Episode) (subject : String)
    (queueGroup : Option String := none) (options : Nats.Options := {})
    (onRegistered : String → IO Unit) :
    LeanIn.Task.EAsync Error String :=
  subscribeCore episode subject queueGroup options (fun _ => pure ()) onRegistered .bound

/-- Subscribe to a subject. The returned sid is the session's allocation; the
`SUB` bytes have been written to the socket before this resolves. -/
def subscribe (episode : Episode) (subject : String)
    (queueGroup : Option String := none) (options : Nats.Options := {}) :
    LeanIn.Task.EAsync Error String :=
  subscribeWith episode subject queueGroup options (fun _ => pure ())

/-- Withdraw a subscription by sid; its `UNSUB` bytes are written before this
resolves. -/
def unsubscribeWith (episode : Episode) (sid : String) (onForgotten : IO Unit) :
    LeanIn.Task.EAsync Error Unit := do
  let cell ← liftIO (LeanIn.Task.Join.new :
    IO (LeanIn.Task.Join (Except Error Unit)))
  submitControl episode (Control.unsubscribe sid onForgotten cell) cell

/-- Withdraw a subscription by sid; its `UNSUB` bytes are written before this
resolves. -/
def unsubscribe (episode : Episode) (sid : String) :
    LeanIn.Task.EAsync Error Unit :=
  unsubscribeWith episode sid (pure ())

/-- Read-only observation of one subscription's owner-held delivery state:
its core queue depth, blocked policy slot, received/delivered/dropped counters,
rising-edge slow-consumer report flag/count, and home in-flight bit. Returns
`none` for an unknown or withdrawn sid; it submits one owner-lane read and
changes no runtime decision. -/
def observeSubscription (episode : Episode) (sid : String) :
    LeanIn.Task.EAsync Error (Option SubscriptionObservation) := do
  let cell ← liftIO (LeanIn.Task.Join.new :
    IO (LeanIn.Task.Join (Except Error (Option SubscriptionObservation))))
  submitControl episode (Control.observe sid cell) cell

/-- Run one owner-lane action and settle once it has run. The action receives no
owner state; a serving route uses its private cells to carry results. -/
def runHost (episode : Episode) (action : IO Unit) :
    LeanIn.Task.EAsync Error Unit := do
  let cell ← liftIO (LeanIn.Task.Join.new :
    IO (LeanIn.Task.Join (Except Error Unit)))
  submitControl episode (Control.host action cell) cell

/-- Publish one message. `payload` is a byte string and its length is the
protocol's byte count. `replyTo` is the optional reply subject, and `headers`
is the optional header block that makes the session emit `HPUB` instead of
`PUB`. The publish bytes are written before this resolves. -/
def publish (episode : Episode) (subject : String) (payload : ByteArray)
    (replyTo : Option String := none)
    (headers : Option Nats.Headers.HeaderBlock := none) :
    LeanIn.Task.EAsync Error Unit := do
  let cell ← liftIO (LeanIn.Task.Join.new :
    IO (LeanIn.Task.Join (Except Error Unit)))
  submitControl episode (Control.publish subject replyTo payload headers cell) cell

/-- Send one typed handler-to-owner result on the connection's bounded return
lane. The blocking offer parks the handler computation while the data ring is
full; a closed send surfaces as the episode's typed error rather than a silent
drop. -/
def sendReturn (episode : Episode) (item : ReturnItem) :
    LeanIn.Task.EAsync Error Unit := do
  let result ← LeanIn.Task.EAsync.ofAsync
    (sendReturnItem (Episode.controls episode) (Episode.returns episode) item)
  match result with
  | .accepted => pure ()
  | .full => throw (.protocol "the return lane refused a blocking offer")
  | .closed => throw .closed

/-- Issue the connection's next numbered flush `PING` and resolve when the
matching `PONG` is acknowledged by the core session (or with the connection's
typed failure when it is lost before the acknowledgement). -/
def flush (episode : Episode) : LeanIn.Task.EAsync Error Unit := do
  let cell ← liftIO (LeanIn.Task.Join.new :
    IO (LeanIn.Task.Join (Except Error Unit)))
  submitControl episode (Control.flush cell) cell

/-- End the episode cleanly. The owner resolves this call's reply, returns from
the episode body, and the selected byte transport closes; the body's normal
return is the clean-close arm the retry loop reads as `ExitCause.bodyEnded`. -/
def close (episode : Episode) : LeanIn.Task.EAsync Error Unit := do
  let cell ← liftIO (LeanIn.Task.Join.new :
    IO (LeanIn.Task.Join (Except Error Unit)))
  submitControl episode (Control.close cell) cell


/-- Wait for the episode's terminal typed cause: a clean body end, a terminal
connection loss, or a protocol failure. An initial establishment failure that
already answered `start` with its error is replayed here as the same typed
error. -/
def waitClosed (episode : Episode) : LeanIn.Task.EAsync Error ExitCause := do
  match ← awaitCell (Episode.closed episode) with
  | .ok cause => pure cause
  | .error error => throw error

/-- Drain the typed bound-worker cleanup faults retained for observation after
or during the episode. This read-only ledger survives episode close; it returns
only faults reported since the previous call, and later calls return only new
ones. It changes no runtime decision. -/
def takeWorkerCleanupFaults (episode : Episode) :
    LeanIn.Task.Async (List SubscriptionFault) := do
  let entries ← LeanIn.Task.Async.ofIO
    ((Episode.workerCleanupFaults episode).atomically do
      let current ← get
      set ([] : List SubscriptionFault)
      pure current)
  pure entries.reverse

end Episode

namespace PullSubscription

/-- Withdraw this pull subscription from the episode; its home handoff seals
admission so an already accepted message remains readable by `take` before a
subsequent `take` observes closure and returns `none`. -/
def unsubscribe (subscription : PullSubscription) :
    LeanIn.Task.EAsync Error Unit :=
  let core := core subscription
  Episode.unsubscribe core.episode core.sid

end PullSubscription

end Nats.Transport.LeanIn.Dispatch

namespace Nats.Transport.LeanIn.WorkerEngine

/-- What a client needs to reach a server.

The endpoint is the channel's own `Endpoint`, so host, port, read size and the
direct-TLS trust configuration are stated once and in the layer that uses them;
this module adds no URL parser and no second copy of those fields. The
credential and the signer are the core connection's values, and `inboxId` is the
token the core builds request inboxes from. `connectTimeoutMs` bounds the wait
for the server's greeting, so a listener that accepts and never speaks does not
hang `start`. -/
structure Config where
  /-- Where and how to connect. -/
  endpoint : Endpoint := .tcp "127.0.0.1" 4222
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
by the configuration values that produced them. -/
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
semaphore, not a `Task.Sync.Channel`: the owner is the only receiver, and a send
after close reports `.closed` without enqueueing. -/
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

private def currentLane? : LeanIn.Task.Async (Option Lane) :=
  ⟨fun k ctx => k (match ctx.currentOwnerLane? with
    | some (token, worker) => some { token, worker }
    | none => none) ctx⟩

private structure LaneEntry where
  lane : Lane
  id : Nat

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

private def workerUnboundError : ClientError := .workerUnbound
private def wrongWorkerError : ClientError := .wrongWorker
private def connectionExistsError : ClientError := .connectionExists

private def requireLane (expected : Lane) : LeanIn.Task.EAsync ClientError Unit := do
  let current? ← LeanIn.Task.EAsync.ofAsync currentLane?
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
which is the test-only publication gate. -/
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

/-- Wait on a join cell from an async step. -/
private def awaitJoinAsync {α : Type} (cell : LeanIn.Task.Join α) :
    LeanIn.Task.Async α :=
  ⟨fun k ctx => LeanIn.Task.Join.onReady cell ctx k⟩

/-- Resolve a join cell from an async step, first writer wins. -/
private def resolveJoinAsync {α : Type} (cell : LeanIn.Task.Join α) (value : α) :
    LeanIn.Task.Async Unit :=
  ⟨fun k ctx => do
    let _ ← LeanIn.Task.Join.resolveFirst? cell ctx.resume value
    k () ctx⟩

/-- Run an async computation inside a pinned body. -/
private def pinnedAsync {α : Type} (computation : LeanIn.Task.Async α) :
    LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.Pinned.awaitShared
    (LeanIn.Runtime.Shared.ofEAsync (LeanIn.Task.EAsync.ofAsync computation))

/-- Run one IO action inside a pinned body. -/
private def pinnedIO {α : Type} (act : IO α) : LeanIn.Runtime.Pinned α :=
  pinnedAsync (LeanIn.Task.Async.ofIO act)

private def stoppedLoopText : String :=
  match LeanIn.Runtime.Io.stoppedLoopError with
  | .userError message => message
  | error => toString error

/-- The synchronous `Io.close` refusal the runtime reports when the calling
carrier loop is gone. A connection whose owning loop was released behaves as a
closed handle, so this refusal is the transport's typed closed cause. -/
private def closeRefusedText : String :=
  "Io.close: the shim refused to close the connection"

private def ioToNetError (error : IO.Error) : LeanIn.Net.Error :=
  match error with
  | .userError message =>
      if message == stoppedLoopText || message == closeRefusedText then .closed
      else .io message
  | other => .io (toString other)

private def connectFailureToNet : LeanIn.Runtime.Io.ConnectFailure → LeanIn.Net.Error
  | .timedOut => .deadline
  | .failed message => .connect message
  | .local message => .connect message

private def resolveFailureToNet : LeanIn.Runtime.Io.ResolveFailure → LeanIn.Net.Error
  | .failed message => .dns message
  | .local message => .io message

/-- One command the engine sends to a connection's pinned writer child. -/
private inductive BridgeCommand where
  | sendAll (chunks : Array ByteArray) (done : ResultCell (Except IO.Error Unit))
  | stop

/-- The byte bridge over the episode's one `PinnedConn`. Reads go directly through
`PinnedConn.recvAsync`/`recvWith?`; sends are serviced by the pinned writer child
on the same worker lane and close ends the episode so `connectPinned` releases
the connection through its own guarded close. -/
private structure Bridge where
  pc : LeanIn.Runtime.PinnedConn
  commands : Mailbox BridgeCommand
  endCell : LeanIn.Task.Join Unit
  /-- The episode's final close outcome, resolved by the episode task once
  `connectPinned` returns. -/
  closeOutcome : ResultCell (Except LeanIn.Net.Error Unit)
  closed : Std.Mutex Bool
  /-- Whether carrier setup has returned. A close issued from inside setup (the
  carrier closing a failed upgrade) ends the episode without waiting for a
  close outcome only setup's own return can produce. -/
  setupDone : Std.Mutex Bool
  readSize : UInt64

namespace Bridge

private def writeAll (bridge : Bridge) (chunks : Array ByteArray) :
    LeanIn.Task.EAsync LeanIn.Net.Error Unit := do
  if chunks.size == 0 then pure ()
  else
    let closed ← bridgeIO (bridge.closed.atomically do pure (← get))
    if closed then throw .closed
    else do
      let cell ← bridgeIO (ResultCell.new (Except IO.Error Unit))
      LeanIn.Task.EAsync.ofAsync (Mailbox.push bridge.commands (.sendAll chunks cell))
      let outcome ← LeanIn.Task.EAsync.ofAsync (ResultCell.await cell)
      match outcome with
      | .ok () => pure ()
      | .error error => throw (ioToNetError error)

private def closeConnection (bridge : Bridge) :
    LeanIn.Task.EAsync LeanIn.Net.Error Unit := do
  let already ← bridgeIO (bridge.closed.atomically do
    let closed ← get
    if closed then pure true
    else do
      set true
      pure false)
  if already then pure ()
  else
    let setupDone ← bridgeIO (bridge.setupDone.atomically do pure (← get))
    let _ ← LeanIn.Task.EAsync.ofAsync (resolveJoinAsync bridge.endCell ())
    if !setupDone then pure ()
    else
      let outcome ← LeanIn.Task.EAsync.ofAsync (ResultCell.await bridge.closeOutcome)
      match outcome with
      | .ok () => pure ()
      | .error error => throw error

end Bridge

/-- The transport dictionary a WebSocket upgrade and session use over the bridge. -/
private def bridgeTransport : LeanIn.Net.Transport Bridge where
  recv := fun bridge size => LeanIn.Runtime.PinnedConn.recvAsync bridge.pc size
  sendAll := fun bridge chunks => bridge.writeAll chunks
  recv? := fun _hooks clock bridge stop deadline => do
    let controls : LeanIn.Runtime.PinnedRecvControls :=
      { size := 65536, deadline := deadline, stop := some stop }
    match ← captureEAs (LeanIn.Runtime.PinnedConn.recvWith? bridge.pc clock controls) with
    | .ok none => throw .deadline
    | .ok (some none) => pure (some none)
    | .ok (some (some bytes)) => pure (some (some bytes))
    | .error .cancelled => pure none
    | .error error => throw error
  close := fun bridge => bridge.closeConnection
  recvSized? := some (fun _hooks clock bridge size stop deadline => do
    let controls : LeanIn.Runtime.PinnedRecvControls :=
      { size := LeanIn.Net.normalizeReadSize size, deadline := deadline, stop := some stop }
    match ← captureEAs (LeanIn.Runtime.PinnedConn.recvWith? bridge.pc clock controls) with
    | .ok none => throw .deadline
    | .ok (some none) => pure (some none)
    | .ok (some (some bytes)) => pure (some (some bytes))
    | .error .cancelled => pure none
    | .error error => throw error)

/-- The pinned writer child: it takes send commands from the engine on the same
worker lane and performs them on the `PinnedConn`. -/
private partial def bridgeWriter (pc : LeanIn.Runtime.PinnedConn)
    (commands : Mailbox BridgeCommand) : LeanIn.Runtime.Pinned Unit := do
  let command? ← pinnedAsync (Mailbox.take commands)
  match command? with
  | none => pure ()
  | some .stop => pure ()
  | some (.sendAll chunks cell) => do
    let outcome ← try
        do
          LeanIn.Runtime.PinnedConn.sendAll pc chunks
          pure (.ok () : Except IO.Error Unit)
      catch error => pure (.error error)
    pinnedAsync (ResultCell.offer cell outcome)
    bridgeWriter pc commands

namespace Channel

/-- Why establishing a worker connection failed. -/
inductive Error where
  | connect (error : LeanIn.Net.Error)
  | tls (error : Tls.Error)
  | websocket (error : WebSocketError)

/-- The plaintext preface a direct-TLS connection received before its upgrade. -/
private structure ChannelPreface where
  bytes : ByteArray
  delivered : Nat := 0

private inductive Connected where
  | tcp (bridge : Bridge)
  | tls (stream : Tls.Stream) (preface : Std.Mutex ChannelPreface)
  | ws (client : WebSocket.Client Bridge)
  | wss (client : WebSocket.Client Tls.Stream)

private structure ChannelImpl where
  connected : Connected
  readSize : UInt64
  hooks : LeanIn.Runtime.Hooks
  clock : LeanIn.Runtime.Clock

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

/-- The bridge episode body: create the writer child, run the carrier setup that
builds the connected channel, publish it through the open cell, and hold the
episode until the engine resolves the end cell. -/
private def bridgeEpisodeBody
    (pc : LeanIn.Runtime.PinnedConn)
    (endCell : LeanIn.Task.Join Unit)
    (closeOutcome : ResultCell (Except LeanIn.Net.Error Unit))
    (openCell : ResultCell (Except Channel.Error Channel))
    (readSize : UInt64) (_hooks : LeanIn.Runtime.Hooks) (_clock : LeanIn.Runtime.Clock)
    (setup : Bridge → LeanIn.Runtime.Pinned (Except Channel.Error Channel)) :
    LeanIn.Runtime.Pinned (Except IO.Error Unit) := do
  let commands ← pinnedIO (Mailbox.new BridgeCommand)
  let closed ← pinnedIO (Std.Mutex.new false)
  let setupDone ← pinnedIO (Std.Mutex.new false)
  let bridge : Bridge := { pc, commands, endCell, closeOutcome, closed, setupDone, readSize }
  let writer ← LeanIn.Runtime.Pinned.spawn (bridgeWriter pc commands)
  try
    let setupResult ← setup bridge
    pinnedIO (setupDone.atomically do set true)
    match setupResult with
    | .error error =>
        pinnedAsync (ResultCell.offer openCell (.error error))
        pinnedIO (closed.atomically do set true)
        pinnedAsync (Mailbox.push commands .stop)
        let _ ← LeanIn.Runtime.Pinned.await writer
        pure (.ok ())
    | .ok channel =>
        pinnedAsync (ResultCell.offer openCell (.ok channel))
        let _ ← pinnedAsync (awaitJoinAsync endCell)
        pinnedIO (closed.atomically do set true)
        pinnedAsync (Mailbox.push commands .stop)
        let _ ← LeanIn.Runtime.Pinned.await writer
        pure (.ok ())
  catch error =>
    pinnedIO (closed.atomically do set true)
    pinnedAsync (Mailbox.push commands .stop)
    try
      let _ ← LeanIn.Runtime.Pinned.await writer
      pure ()
    catch _ => pure ()
    throw error

namespace Channel

private def ofImpl (impl : ChannelImpl) : Channel := (channelSpec).ofImpl impl
private def toImpl (channel : Channel) : ChannelImpl := (channelSpec).toImpl channel

private def mkTcp (bridge : Bridge) (readSize : UInt64)
    (hooks : LeanIn.Runtime.Hooks) (clock : LeanIn.Runtime.Clock) : Channel :=
  ofImpl { connected := .tcp bridge, readSize, hooks, clock }

private def mkTls (stream : Tls.Stream) (preface : Std.Mutex ChannelPreface)
    (readSize : UInt64) (hooks : LeanIn.Runtime.Hooks) (clock : LeanIn.Runtime.Clock) : Channel :=
  ofImpl { connected := .tls stream preface, readSize, hooks, clock }

private def mkWs (_bridge : Bridge) (client : WebSocket.Client Bridge)
    (readSize : UInt64) (hooks : LeanIn.Runtime.Hooks) (clock : LeanIn.Runtime.Clock) : Channel :=
  ofImpl { connected := .ws client, readSize, hooks, clock }

private def mkWss (client : WebSocket.Client Tls.Stream)
    (readSize : UInt64) (hooks : LeanIn.Runtime.Hooks) (clock : LeanIn.Runtime.Clock) : Channel :=
  ofImpl { connected := .wss client, readSize, hooks, clock }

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

/-- Read the next chunk of the byte stream. -/
def read? (channel : Channel) :
    LeanIn.Task.EAsync OperationError (Option ByteArray) := do
  let impl := toImpl channel
  match impl.connected with
  | .tcp bridge =>
    match ← captureEAs (LeanIn.Runtime.PinnedConn.recvAsync bridge.pc impl.readSize) with
    | .ok bytes => pure bytes
    | .error error => throw (.transport error)
  | .tls stream preface =>
    match ← bridgeIO (takeChannelPreface preface impl.readSize) with
    | some bytes => pure (some bytes)
    | none =>
      match ← captureEAs (Tls.recv stream impl.readSize) with
      | .ok bytes => pure bytes
      | .error error => throw (.transport error)
  | .ws client =>
    match ← captureEAs (WebSocket.recv client) with
    | .ok bytes => pure bytes
    | .error error => throw (.websocket error)
  | .wss client =>
    match ← captureEAs (WebSocket.recv client) with
    | .ok bytes => pure bytes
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
    match ← captureEAs (Tls.sendAll stream #[bytes]) with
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

/-- Release the connection. -/
def close (channel : Channel) : LeanIn.Task.EAsync OperationError Unit := do
  let impl := toImpl channel
  match impl.connected with
  | .tcp bridge =>
    match ← captureEAs (bridgeTransport.close bridge) with
    | .ok () => pure ()
    | .error error => throw (.transport error)
  | .tls stream _ =>
    match ← captureEAs (Tls.close stream) with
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

/-- Open one `Runtime.connectPinned` episode and await its connected channel. -/
private def openEpisode {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (address : Std.Net.SocketAddress) (timeoutMs : Nat) (readSize : UInt64)
    (hooks : LeanIn.Runtime.Hooks) (clock : LeanIn.Runtime.Clock)
    (setup : Bridge → LeanIn.Runtime.Pinned (Except Error Channel)) :
    LeanIn.Task.EAsync Error Channel := do
  let openCell ← bridgeIO (ResultCell.new (Except Error Channel))
  let endCell ← bridgeIO (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let closeOutcome ← bridgeIO (ResultCell.new (Except LeanIn.Net.Error Unit))
  LeanIn.Task.background (show LeanIn.Task.EAsync Error Unit from do
    let body : LeanIn.Runtime.PinnedConn → LeanIn.Runtime.Pinned (Except IO.Error Unit) :=
      fun pc => bridgeEpisodeBody pc endCell closeOutcome openCell readSize hooks clock setup
    match ← captureEAs (LeanIn.Runtime.connectPinned e address timeoutMs.toUInt32 body) with
    | .error failure =>
      LeanIn.Task.EAsync.ofAsync
        (ResultCell.offer openCell
          (.error (.connect (connectFailureToNet failure))))
      LeanIn.Task.EAsync.ofAsync
        (ResultCell.offer closeOutcome (.error (connectFailureToNet failure)))
    | .ok (.done _) =>
      LeanIn.Task.EAsync.ofAsync
        (ResultCell.offer openCell (.error (.connect .closed)))
      LeanIn.Task.EAsync.ofAsync (ResultCell.offer closeOutcome (.ok ()))
    | .ok (.lost cause) =>
      let error := ioToNetError cause
      LeanIn.Task.EAsync.ofAsync
        (ResultCell.offer openCell (.error (.connect error)))
      LeanIn.Task.EAsync.ofAsync (ResultCell.offer closeOutcome (.error error)))
  match ← LeanIn.Task.EAsync.ofAsync (ResultCell.await openCell) with
  | .ok channel => pure channel
  | .error error => throw error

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

/-- Spawn one pinned connection episode and return the connected channel once its
carrier setup succeeded. The background episode task holds the `Runtime.connectPinned`
body for the channel's whole lifetime and consumes the typed `PinnedBodyExit`. -/
private def openOn {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (timeoutMs : Nat) (endpoint : Endpoint) (prefaceDeadlineMs : Option Nat) :
    LeanIn.Task.EAsync Error Channel := do
  let hooks ← bridgeIO (LeanIn.Runtime.Hooks.new : IO LeanIn.Runtime.Hooks)
  let clock := LeanIn.Runtime.Clock.live hooks
  let hostPort ← match endpoint with
    | .tcp host port _ => pure (host, port)
    | .ws host port _ _ => pure (host, port)
    | .tls host port _ _ => pure (host, port)
    | .wss host port _ _ _ => pure (host, port)
  let address ←
    match ← captureEAs (LeanIn.Net.Resolver.default.resolveUntracked hostPort.1 hostPort.2.toNat) with
    | .error (failure, _) => throw (.connect (resolveFailureToNet failure))
    | .ok (records, _) =>
      match records[0]? with
      | some record => pure record.address
      | none => throw (.connect (.dns s!"the resolver returned no address for {hostPort.1}"))
  match endpoint with
  | .tcp _ _ readSize =>
    let setup : Bridge → LeanIn.Runtime.Pinned (Except Error Channel) :=
      fun bridge => pure (.ok (mkTcp bridge readSize hooks clock))
    openEpisode e address timeoutMs readSize hooks clock setup
  | .ws _ _ target readSize =>
    let setup : Bridge → LeanIn.Runtime.Pinned (Except Error Channel) :=
      fun bridge => do
        let result ← pinnedAsync
          (WebSocket.connect bridgeTransport hooks clock bridge hostPort.1 hostPort.2 target)
        match result with
        | .ok ws => pure (.ok (mkWs bridge ws readSize hooks clock))
        | .error error => pure (.error (.websocket error))
    openEpisode e address timeoutMs readSize hooks clock setup
  | .tls host _port tlsConfig readSize =>
    let setup : Bridge → LeanIn.Runtime.Pinned (Except Error Channel) :=
      fun bridge => do
        let prefaceResult ← pinnedAsync (readTlsPreface bridge clock prefaceDeadlineMs)
        match prefaceResult with
        | .error error => pure (.error (.tls error))
        | .ok preface => do
          let started ← pinnedAsync (Tls.startOn bridgeTransport bridge host tlsConfig)
          match started with
          | .error error => pure (.error (.tls error))
          | .ok stream => do
            let prefaceCell ← pinnedIO
              (Std.Mutex.new ({ bytes := preface, delivered := 0 } : ChannelPreface))
            pure (.ok (mkTls stream prefaceCell readSize hooks clock))
    openEpisode e address timeoutMs readSize hooks clock setup
  | .wss host port tlsConfig target readSize =>
    let setup : Bridge → LeanIn.Runtime.Pinned (Except Error Channel) :=
      fun bridge => do
        let started ← pinnedAsync (Tls.startOn bridgeTransport bridge host tlsConfig)
        match started with
        | .error error => pure (.error (.tls error))
        | .ok stream => do
          let wsResult ← pinnedAsync
            (WebSocket.connect (Tls.Stream.transport stream) hooks clock stream
              host port target)
          match wsResult with
          | .ok ws => pure (.ok (mkWss ws readSize hooks clock))
          | .error error => pure (.error (.websocket error))
    openEpisode e address timeoutMs readSize hooks clock setup

end Channel

/-- How one worker connection starts an episode's carrier. -/
private structure Dialer where
  connect : Endpoint → Option Nat → LeanIn.Task.EAsync Channel.Error Channel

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

/-- Everything the live client keeps between transitions: the core session, the
subscriptions' mailboxes, the public calls waiting on the session's settlements,
and the terminal state. -/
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
  /-- The public drain call waiting for a clean session end, when one is live. -/
  drain : Option (ResultCell (Except ClientError Unit)) := none
  /-- Whether the client has ended; no transition runs once it has. -/
  closed : Bool := false
  /-- The typed cause the client ended with, or `none` for a clean end. The
  first terminal path records it; later cleanup never replaces it. -/
  terminal : Option ClientError := none
  /-- The configuration this client was built from. A replacement dials the
  retained endpoint and reads the retry, jitter and buffer policy from it. -/
  config : Config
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
  /-- A replacement dial succeeded; attach its carrier. -/
  | attach (attempt : Nat) (channel : Channel)
  /-- One replacement attempt failed before the connection was usable. -/
  | attemptFailed (attempt : Nat) (cause : ClientError)
  /-- A replacement's greeting deadline expired. -/
  | greetingDeadline (epoch : Nat)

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
  /-- The executor-bound carrier dialer for retries. -/
  dialer : Dialer
  /-- The worker lane that owns this connection. -/
  lane : Lane
  /-- The worker-table entry id, released on terminal end. -/
  tableId : Nat
  /-- One permit serializing handler publication/completion batches on this
  connection, so queued publications and answers are written in one ordered
  batch at a time. -/
  batchSlot : LeanIn.Task.Sync.Semaphore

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
  /-- The token the core builds request inboxes from. -/
  inboxId : ty → String
  /-- The latched detailed terminal result. -/
  terminal : ty → ReplayCell (Option ClientError)
  /-- The one channel release's typed outcome. -/
  cleanupOutcome : ty → ReplayCell (Option ClientError)
  /-- The terminal-observation callback list. -/
  terminalHooks : ty → Std.Mutex (List (IO Unit))
  /-- The executor-bound carrier dialer for retries. -/
  dialer : ty → Dialer
  /-- The worker lane that owns this connection. -/
  lane : ty → Lane
  /-- The worker-table entry id, released on terminal end. -/
  tableId : ty → Nat
  /-- The handler batch serialization permit. -/
  batchSlot : ty → LeanIn.Task.Sync.Semaphore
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
  inboxId := fun client => client.inboxId
  terminal := fun client => client.terminal
  cleanupOutcome := fun client => client.cleanupOutcome
  terminalHooks := fun client => client.terminalHooks
  dialer := fun client => client.dialer
  lane := fun client => client.lane
  tableId := fun client => client.tableId
  batchSlot := fun client => client.batchSlot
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

private def dialer (client : Client) : Dialer := (spec).dialer client
private def clientLane (client : Client) : Lane := (spec).lane client
private def clientTableId (client : Client) : Nat := (spec).tableId client
private def batchSlot (client : Client) : LeanIn.Task.Sync.Semaphore :=
  (spec).batchSlot client

private def ensureLane (client : Client) : LeanIn.Task.EAsync ClientError Unit :=
  requireLane (clientLane client)

end Client

private def ensureLane (client : Client) : LeanIn.Task.EAsync ClientError Unit :=
  requireLane (Client.clientLane client)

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
private def closeFromClient (client : Client) :
    LeanIn.Task.EAsync ClientError Unit := do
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
    (closedWith : LeanIn.Task.EAsync ClientError α := refusalFromClient client) :
    LeanIn.Task.EAsync ClientError α := do
  ensureLane client
  let cell ← (liftIO (LeanIn.Task.Join.new (α := Except ClientError α)) :
    LeanIn.Task.EAsync ClientError (LeanIn.Task.Join (Except ClientError α)))
  let command : OwnerCommand :=
    ⟨fun engine => do
      let (keeper, result) ← run engine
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

/-- Read one chunk, reporting the channel's typed operation cause. -/
private def readChannel (channel : Channel) :
    LeanIn.Task.EAsync ClientError (Option ByteArray) := do
  match ← captureAs (Channel.read? channel) with
  | .ok bytes => pure bytes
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
private partial def failRequestWaiters (cause : Option String) :
    List RequestWaiter → LeanIn.Task.Async Unit
  | [] => pure ()
  | waiter :: rest => do
    ResultCell.offer waiter.cell (.error (.closed cause))
    failRequestWaiters cause rest

/-- Fail every flush waiter whose acknowledgement can no longer arrive. -/
private partial def failFlushWaiters (error : ClientError) :
    List FlushWaiter → LeanIn.Task.Async Unit
  | [] => pure ()
  | waiter :: rest => do
    ResultCell.offer waiter.cell (.error error)
    failFlushWaiters error rest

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
private partial def resolveFlushWaiters (pending : List Nat) :
    List FlushWaiter → LeanIn.Task.Async Unit
  | [] => pure ()
  | waiter :: rest => do
    if !pending.contains waiter.id then
      ResultCell.offer waiter.cell (.ok ())
    resolveFlushWaiters pending rest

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
private def finishTerminal (client : Client) (state : Engine) (settle : Engine)
    (cause : Option ClientError) (mailboxes : List MailboxEntry) :
    LeanIn.Task.Async (Engine × Bool) := do
  if state.closed then pure (state, false)
  else do
    let keeper := { state with closed := true, terminal := cause }
    let causeText := cause.map endCauseText
    let failure := match cause with
      | some error => error
      | none => terminalFailure none
    failRequestWaiters causeText settle.requests
    failFlushWaiters failure settle.flushes
    closeMailboxes client mailboxes
    pushEvent client (.closed cause state.attempt)
    ReplayCell.offer client.terminal cause
    let hooks ← LeanIn.Task.Async.ofIO
      (client.terminalHooks.atomically do
        let pending ← get
        set ([] : List (IO Unit))
        return pending)
    LeanIn.Task.Async.ofIO (for hook in hooks do hook)
    let cleanup ← captureOutcome (CloseSeam.close client state.channel)
    let outcome : Option ClientError :=
      match cleanup with
      | .ok () => none
      | .error error => some error
    ReplayCell.offer client.cleanupOutcome outcome
    finishDrainWaiter settle.drain cause outcome
    LeanIn.Task.Async.ofIO (releaseLane (Client.clientTableId client))
    pure (keeper, true)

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
    resolveFlushWaiters engine.session.connection.pendingFlushes engine.flushes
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

/-- The runtime's own description of a loop that stopped before an operation
could be parked.

The pinned client's data path reports this refusal for a connection whose owning
carrier loop is gone — released, or already stopping before the write could park
— so the text is read from the runtime's exported
`LeanIn.Runtime.Io.stoppedLoopError` rather than restated here: if the runtime
changes its wording, both sides move together. -/
private def stoppedLoopRefusal : String :=
  match LeanIn.Runtime.Io.stoppedLoopError with
  | .userError message => message
  | error => toString error

/-- The cause a session's write effect reports, with the pinned client's released
owning loop read as the transport's typed closed cause.

The pinned data path refuses a write on a connection whose owned loop is gone
with the runtime's stopped-loop refusal, while the same handle's close reports
that condition as its canonical loop-gone cause. So exactly that sentinel becomes
`.transport .closed`; every ordinary `.io` description and every WebSocket cause
is returned unchanged. -/
private def writeFailureCause (error : OperationError) : OperationError :=
  match error with
  | .transport (.io message) =>
    if message == stoppedLoopRefusal then .transport .closed else error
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
private partial def executeEffectsWith (flushClose : ClientError)
    (connection : Option Channel)
    (mailboxes : List MailboxEntry) (events : Mailbox Nats.Event)
    (requests : List RequestWaiter) (flushes : List FlushWaiter) :
    List Nats.Client.Session.Effect → LeanIn.Task.EAsync ClientError EffectStop
  | [] => pure .done
  | .send bytes :: rest => do
    match connection with
    | none =>
      throw (.protocol
        "the session asked to write to a server, but the client has no connection")
    | some channel =>
      match ← captureAs (Channel.write channel bytes) with
      | .error error =>
        pure (.lost (.carrier (.transport (writeFailureCause error))))
      | .ok () => do
        if ← LeanIn.Task.EAsync.ofAsync (C4Seam.holdAfterSend rest) then
          LeanIn.Task.EAsync.ofAsync C4Seam.holdUntilReleased
        else pure ()
        executeEffectsWith flushClose connection mailboxes events requests flushes rest
  | .deliver sid msg :: rest =>
    match mailboxes.find? (fun entry => entry.sid == sid) with
    | some entry => do
      LeanIn.Task.EAsync.ofAsync (Mailbox.push entry.mailbox msg)
      executeEffectsWith flushClose connection mailboxes events requests flushes rest
    | none =>
      throw (.protocol
        s!"the session delivered to subscription {sid}, which has no mailbox")
  | .event event :: rest => do
    LeanIn.Task.EAsync.ofAsync (Mailbox.push events event)
    executeEffectsWith flushClose connection mailboxes events requests flushes rest
  | .settle settlement :: rest =>
    match requests.find? (fun waiter => waiter.handle == settlement.handle) with
    | some waiter => do
      LeanIn.Task.EAsync.ofAsync (ResultCell.offer waiter.cell settlement.result)
      executeEffectsWith flushClose connection mailboxes events requests flushes rest
    | none =>
      throw (.protocol
        s!"the session settled request handle {settlement.handle}, which nobody waits on")
  | .buffer _ :: _ =>
    throw (.protocol
      "the session asked to buffer a publication while a connection was attached")
  | .flushClosed id :: rest =>
    match flushes.find? (fun waiter => waiter.id == id) with
    | none => executeEffectsWith flushClose connection mailboxes events requests flushes rest
    | some waiter => do
      LeanIn.Task.EAsync.ofAsync
        (ResultCell.offer waiter.cell (.error flushClose))
      executeEffectsWith flushClose connection mailboxes events requests
        (flushes.filter (fun other => other.id != id)) rest
  | .reconnect cause :: _ => pure (.lost (.session cause))
  | .closed cause :: _ => pure (.ended cause)

/-- Carry out one transition's effects, failing a flush the connection closed
with that connection's own typed failure. -/
private def executeEffects (connection : Option Channel)
    (mailboxes : List MailboxEntry) (events : Mailbox Nats.Event)
    (requests : List RequestWaiter) (flushes : List FlushWaiter) :
    List Nats.Client.Session.Effect → LeanIn.Task.EAsync ClientError EffectStop :=
  executeEffectsWith .flushConnectionClosed connection mailboxes events requests flushes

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
    match ← captureAs (executeEffects (some channel) [] events [] [] outcome.effects) with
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
private partial def awaitGreeting (channel : Channel) (events : Mailbox Nats.Event)
    (state : Nats.Client.Session.State) :
    LeanIn.Task.EAsync ClientError Nats.Client.Session.State := do
  match ← readChannel channel with
  | none => throw .peerClosed
  | some bytes =>
    match ← applyBytes channel events state bytes with
    | .error error => throw error
    | .ok state =>
      match state.connection.phase with
      | .awaitingInfo => awaitGreeting channel events state
      | _ => pure state

/-- Read until the flush issued for the handshake is acknowledged.

The `PING` went out after `CONNECT`, and the server answers `PONG` only after it
has parsed `CONNECT`, so the acknowledgement is the event that says the peer has
the handshake. A `PONG` settles the oldest outstanding flush, and the handshake
issues exactly one, so the pending list becoming empty is that acknowledgement.
-/
private partial def awaitPong (channel : Channel) (events : Mailbox Nats.Event)
    (state : Nats.Client.Session.State) :
    LeanIn.Task.EAsync ClientError Nats.Client.Session.State := do
  if state.connection.pendingFlushes.isEmpty then return state
  else
    match ← readChannel channel with
    | none => throw .peerClosed
    | some bytes =>
      match ← applyBytes channel events state bytes with
      | .error error => throw error
      | .ok state => awaitPong channel events state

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

/-- Establish the channel, keeping the channel's establishment stages distinct.
The optional deadline bounds the direct-TLS preface inside the channel, where
the TCP socket it reads from is still reachable for cleanup.

The WebSocket stage is establishment on both WebSocket routes, so its refusal
takes the route's establishment category: `ClientError.connect` on the plaintext
route, and `ClientError.tls` once the secure route's TLS handshake has already
succeeded. The refusal carries the WebSocket layer's description on the channel's
own `.connect` constructor, because that layer has no constructor this client's
error type could carry instead. -/
private def openChannel (dialer : Dialer) (endpoint : Endpoint)
    (prefaceDeadlineMs : Option Nat) :
    LeanIn.Task.EAsync ClientError Channel := do
  match ← captureAs (dialer.connect endpoint prefaceDeadlineMs) with
  | .ok channel => pure channel
  | .error (.connect error) => throw (.connect error)
  | .error (.tls error) => throw (.tls error)
  | .error (.websocket error) =>
    match endpoint with
    | .ws _ _ _ _ =>
      throw (.connect (.connect (WebSocketError.describe error)))
    | .wss _ _ _ _ _ =>
      throw (.tls (.connect (WebSocketError.describe error)))
    | .tcp _ _ _ =>
      throw (.protocol
        s!"the channel reported a WebSocket establishment failure for a tcp endpoint: \
{WebSocketError.describe error}")
    | .tls _ _ _ _ =>
      throw (.protocol
        s!"the channel reported a WebSocket establishment failure for a direct-TLS \
endpoint: {WebSocketError.describe error}")

/-- Release the channel after a failure, reporting the release's own failure when
it has one.

The failure under report is the caller's result, so a successful release leaves
it unchanged. A release that itself fails means the connection was not left
cleanly, which is the actionable fact and is reported as the operation failure
rather than hidden behind the first one. -/
private def releaseAndFail {α : Type} (channel : Channel) (primary : ClientError) :
    LeanIn.Task.EAsync ClientError α := do
  match ← captureAs (Channel.close channel) with
  | .ok () => throw primary
  | .error error => throw (.transport error)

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

/-- Whether this endpoint's carrier completed verified TLS before the greeting,
so the session can answer a `tls_required` greeting and declare TLS in
`CONNECT`. -/
private def endpointTlsEstablished : Endpoint → Bool
  | .tls _ _ _ _ => true
  | .wss _ _ _ _ _ => true
  | .tcp _ _ _ => false
  | .ws _ _ _ _ => false

/-- Whether an established carrier failure is terminal rather than a loss the
policy may retry.

A WebSocket protocol refusal — a text frame, a message past the layer's bounds,
a busy read admission or a close release failure — cannot become a usable NATS
stream, so it ends the client with the carrier's typed cause. A byte-carrier
transport failure, a direct-TLS stream failure, a peer end and a WebSocket
transport failure are losses. -/
private def carrierTerminal : ClientError → Bool
  | .transport (.websocket (.transport _)) => false
  | .transport (.websocket _) => true
  | .transport (.transport _) => false
  | _ => false

/-- Reset only the connection-local session state for another attempt. The
retained subscriptions, live requests and queued offline flushes stay; the
parser buffer and the INFO-derived policy are cleared so the next attempt
parses its own greeting. -/
private def detachSession (session : Nats.Client.Session.State) :
    Nats.Client.Session.State :=
  { session with
      connection :=
        { session.connection with
            phase := .awaitingInfo
            policy := {}
            buffer := Nats.Wire.Buffer.empty
            missedPings := 0
            carrierTlsEstablished := false } }

/-- Stop carrying a current connection: forget the carrier, advance the
connection identity, and reset the connection-local session state. Retained
interests, live requests and queued offline flushes stay. -/
private def detachEngine (engine : Engine) : Engine :=
  { engine with
      channel := none
      epoch := engine.epoch + 1
      session := detachSession engine.session }

/-- Close a carrier the client no longer uses. Its failure cannot change the
caller's result, so it is reported to the process log rather than replacing the
connection's own cause. -/
private def closeAbandoned (channel : Channel) : LeanIn.Task.Async Unit := do
  match ← captureOutcome (Channel.close channel) with
  | .ok () => pure ()
  | .error error =>
    LeanIn.Task.Async.ofIO
      (IO.eprintln s!"Nats transport: closing a replaced channel failed: \
        {(ClientError.transport error).message}")

/-- The reader for one connection: read one chunk, hand it to the owning
carrier tagged with its connection, and read again.

It owns no session state. While the C4 seam is armed it waits for two complete
`PING\r\n` frames and hands over exactly that buffer once, so the two server
PINGs are one transition; while the C11 seam is armed it waits for the exact
thirteen-byte acknowledgement-plus-terminal batch. When neither seam is armed
every chunk is handed over unchanged.

`carried` holds bytes a seam has accumulated but not yet handed over; it is empty
in every ordinary run. The next read starts before the owner has processed the
handover, so the reader is parked in the carrier's read while a transition runs —
the state the client's terminal cause depends on — and a chunk the owner has not
taken yet is still fed in arrival order behind the ones it has. A read failure
reports the connection's loss; a read failure after the caller closed the client
is that close's own end, not a second failure; the reader stops once the terminal
result is latched. -/
private partial def readLoop (client : Client) (epoch : Nat) (channel : Channel)
    (carried : ByteArray) : LeanIn.Task.Async Unit := do
  if (← LeanIn.Task.Async.ofIO (ReplayCell.peek client.terminal)).isSome then pure ()
  else
    match ← captureOutcome (Channel.read? channel) with
    | .error error => do
      let _ ← sendOwnerEvent client (.lost epoch (.carrier (.transport error)))
      pure ()
    | .ok none => do
      let _ ← sendOwnerEvent client (.lost epoch (.carrier .peerClosed))
      pure ()
    | .ok (some bytes) => do
      let pending := if carried.size == 0 then bytes else carried ++ bytes
      if ← C11Seam.batching then
        if C11Seam.isComplete pending then do
          C11Seam.announceBatch
          let _ ← sendOwnerEvent client (.bytes epoch pending)
          readLoop client epoch channel ByteArray.empty
        else if C11Seam.isPartial pending then
          readLoop client epoch channel pending
        else do
          -- Unexpected input: hand over every buffered byte rather than dropping it.
          let _ ← sendOwnerEvent client (.bytes epoch pending)
          readLoop client epoch channel ByteArray.empty
      else if ← C4Seam.batching then
        let pings := C4Seam.completePings pending
        if pings < 2 then readLoop client epoch channel pending
        else do
          C4Seam.announceBatch pending pings
          let _ ← sendOwnerEvent client (.bytes epoch pending)
          readLoop client epoch channel ByteArray.empty
      else do
        let _ ← sendOwnerEvent client (.bytes epoch pending)
        readLoop client epoch channel ByteArray.empty

/-- A replacement greeting's deadline: wait the configured attempt budget on the
recovery clock and report the deadline for this connection. -/
private def greetingDeadline (client : Client) (epoch : Nat) :
    LeanIn.Task.Async Unit := do
  client.recoveryClock.sleep
    (Std.Time.Millisecond.Offset.ofNat client.config.connectTimeoutMs)
  let _ ← sendOwnerEvent client (.greetingDeadline epoch)
  pure ()

/-- Attach a dialed replacement carrier: record the connection identity and its
carrier TLS fact, start its reader, and arm its greeting deadline. A dial the
client no longer wants is closed. -/
private def attachEngine (client : Client) (engine : Engine) (attempt : Nat)
    (channel : Channel) : LeanIn.Task.Async Engine := do
  if engine.closed || !engine.reconnecting || engine.attempt != attempt then do
    closeAbandoned channel
    pure engine
  else do
    let epoch := engine.epoch + 1
    let engine :=
      { engine with
          channel := some channel
          epoch
          session :=
            { engine.session with
                connection :=
                  { engine.session.connection with
                      carrierTlsEstablished :=
                        endpointTlsEstablished engine.config.endpoint } } }
    LeanIn.Task.background (readLoop client epoch channel ByteArray.empty)
    LeanIn.Task.background (greetingDeadline client epoch)
    pure engine

/-- One replacement attempt: wait the shared policy's delay on the recovery
clock, dial the retained endpoint, and hand the carrier to the owner.

The dial's failure is handed back as the attempt's own failure; the greeting is
bounded by the owner's greeting deadline. A client that ended while the wait or
dial was in flight stops without attaching anything. -/
private def recoveryDriver (client : Client) (attempt : Nat) :
    LeanIn.Task.Async Unit := do
  if (← LeanIn.Task.Async.ofIO (ReplayCell.peek client.terminal)).isSome then pure ()
  else
    let config := client.config
    let policy := recoveryConfig config
    let clock := client.recoveryClock
    let tls := endpointTlsEstablished config.endpoint
    let jitter ← LeanIn.Task.Async.ofIO
      (clock.jitterBelow (Nats.Client.Recovery.jitterBound policy tls))
    let now ← LeanIn.Task.Async.ofIO clock.nowMs
    let target := Nats.Client.Recovery.retryDeadline policy now jitter
    clock.sleep
      (Std.Time.Millisecond.Offset.ofNat (if target ≤ now then 0 else target - now))
    if (← LeanIn.Task.Async.ofIO (ReplayCell.peek client.terminal)).isSome then pure ()
    else
      let prefaceDeadline ←
        match config.endpoint with
        | .tls _ _ _ _ => do
          let started ← LeanIn.Task.Async.ofIO clock.nowMs
          pure (some (started + config.connectTimeoutMs) : Option Nat)
        | _ => pure (none : Option Nat)
      match ← captureOutcome (openChannel client.dialer config.endpoint prefaceDeadline) with
      | .error error => do
        let _ ← sendOwnerEvent client (.attemptFailed attempt error)
        pure ()
      | .ok channel =>
        match ← sendOwnerEvent client (.attach attempt channel) with
        | .sent => pure ()
        | .closed => closeAbandoned channel
        | .full =>
          LeanIn.Task.Async.ofIO
            (throw (IO.userError
              "Client.recoveryDriver: a blocking send reported a full queue"))

/-- Record a failed replacement attempt and decide what follows it.

The shared policy either announces and starts the next attempt or ends the
client as `noServers` with the number of attempts made. -/
private def attemptFailedNow (client : Client) (engine : Engine)
    (cause : ClientError) : LeanIn.Task.Async Engine := do
  if engine.closed then pure engine
  else
    let attached := engine.channel
    let engine := detachEngine engine
    match attached with
    | some channel => LeanIn.Task.background (closeAbandoned channel)
    | none => pure ()
    match Nats.Client.Recovery.attemptFailed (recoveryConfig engine.config) engine.attempt with
    | .retry attempt => do
      let engine := { engine with attempt }
      pushEvent client (.reconnecting attempt cause)
      LeanIn.Task.background (recoveryDriver client attempt)
      pure engine
    | .exhausted => do
      let (keeper, _) ← finishTerminal client engine engine (some .noServers)
        engine.mailboxes
      pure keeper

/-- Enter recovery for an established carrier loss: reset the session, keep the
retained state, announce attempt 1 and start its driver.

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
  match old with
  | some channel => LeanIn.Task.background (closeAbandoned channel)
  | none => pure ()
  let engine :=
    { engine with
        session := applied.state
        channel := none
        epoch := engine.epoch + 1
        reconnecting := true
        attempt := 1
        pending := ByteArray.empty }
  let engine ←
    match old with
    | none => pure engine
    | some channel =>
      match ← captureOutcome (executeEffects (some channel) engine.mailboxes client.events
          engine.requests engine.flushes effects) with
      | .error error => do
        let (keeper, _) ← finishTerminal client engine engine (some error) engine.mailboxes
        pure keeper
      | .ok _ => pure engine
  let engine ← LeanIn.Task.Async.ofIO
    (pruneWaiters engine engine.session.connection.pendingFlushes)
  if engine.closed then pure engine
  else do
    pushEvent client (.reconnecting 1 cause)
    LeanIn.Task.background (recoveryDriver client 1)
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
    let plan := Nats.Client.Recovery.replayPlan
      (!engine.pending.isEmpty)
      (!engine.session.connection.pendingPings.isEmpty)
    let rec replay (engine : Engine) : List Nats.Client.Recovery.ReplayStep →
        LeanIn.Task.Async (Except ReplayFailure Engine)
      | [] => pure (.ok engine)
      | .replaySubscriptions :: rest => do
        match Nats.Client.Session.replayOnRecovery engine.session with
        | .error reason => pure (.error (.terminal (.protocol reason)))
        | .ok outcome =>
          match ← captureOutcome (executeEffects (some channel) engine.mailboxes
              client.events engine.requests engine.flushes outcome.effects) with
          | .error error => pure (.error (.terminal error))
          | .ok .done => replay { engine with session := outcome.state } rest
          | .ok (.ended cause) => pure (.error (.terminal (terminalFailure cause)))
          | .ok (.lost loss) => pure (.error (.loss loss))
      | .writePendingPublishes :: rest => do
        if engine.pending.isEmpty then replay engine rest
        else
          match ← captureOutcome (Channel.write channel engine.pending) with
          | .error error => pure (.error (.loss (.carrier (.transport error))))
          | .ok () => replay { engine with pending := ByteArray.empty } rest
      | .resendQueuedFlushes :: rest => do
        let resent := Nats.Client.Session.resendFlushesOnRecovery engine.session
        match ← captureOutcome (executeEffects (some channel) engine.mailboxes
            client.events engine.requests engine.flushes resent.effects) with
        | .error error => pure (.error (.terminal error))
        | .ok .done => replay { engine with session := resent.state } rest
        | .ok (.ended cause) => pure (.error (.terminal (terminalFailure cause)))
        | .ok (.lost loss) => pure (.error (.loss loss))
    match ← replay engine plan with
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
private partial def drainSid (client : Client) (engine : Engine) (sid : String) :
    LeanIn.Task.Async (Engine × Except ClientError Bool) := do
  if engine.closed || engine.session.phase != .open then pure (engine, .ok false)
  else
    let (session, effects) := Nats.Client.Session.dequeueInto engine.session sid
    if effects.isEmpty then pure (engine, .ok false)
    else
      let advanced := { engine with session := session }
      match ← captureOutcome (executeEffects advanced.channel advanced.mailboxes
          client.events advanced.requests advanced.flushes effects) with
      | .error error => do
        let (keeper, _) ← finishTerminal client advanced advanced (some error)
          advanced.mailboxes
        pure (keeper, .error error)
      | .ok .done => drainSid client advanced sid
      | .ok (.lost loss) => do
        let cause :=
          match loss with
          | .carrier error => error
          | .session reason => .protocol reason
        let (keeper, _) ← finishTerminal client advanced advanced (some cause)
          advanced.mailboxes
        pure (keeper, .error cause)
      | .ok (.ended cause) => do
        let (keeper, _) ← finishTerminal client advanced advanced
          (cause.map ClientError.protocol) advanced.mailboxes
        pure (keeper, .ok true)

/-- Drain every client subscription's queue, in subscription order. The walk is
over the interests themselves, so no sid list is built for it. -/
private partial def drainInterestsFrom (client : Client) (engine : Engine) :
    List Nats.Client.Session.Interest →
      LeanIn.Task.Async (Engine × Except ClientError Bool)
  | [] => pure (engine, .ok false)
  | interest :: rest => do
    match ← drainSid client engine interest.subscription.sid with
    | (engine, .ok false) => drainInterestsFrom client engine rest
    | (engine, .ok true) => pure (engine, .ok true)
    | (engine, .error error) => pure (engine, .error error)

/-- Drain every subscription's queue the engine's session currently holds. -/
private def drainInterests (client : Client) (engine : Engine) :
    LeanIn.Task.Async (Engine × Except ClientError Bool) :=
  drainInterestsFrom client engine engine.session.interests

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
      match ← captureOutcome (executeEffectsWith flushClose engine.channel
          engine.mailboxes client.events engine.requests engine.flushes
          outcome.effects) with
      | .error error => do
        let (keeper, _) ← finishTerminal client engine engine (some error) engine.mailboxes
        pure (keeper, true)
      | .ok (.lost loss) => do
        let advanced := { engine with session := outcome.state }
        if refusal?.isSome then
          resolveFlushWaiters unacknowledged advanced.flushes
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
          resolveFlushWaiters pending advanced.flushes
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
            else pure (keeper, false)

/-- End the owner after the client has ended: close the queue, answer the
commands that were already accepted against the closed engine, and return.

Closing before the drain is what makes the handover exact: a command the queue
accepted before the close is buffered and is answered here, while one sent after
it is refused to its sender, which answers from the client's latched result. The
closed engine turns every transition into the terminal refusal (or, for `close`,
into the recorded release outcome), so nothing writes to the wire and nothing
outlives the end. The owner then stops, so an ended client keeps no carrier task
and no session state alive behind its queue. -/
private partial def finishOwner (client : Client) (engine : Engine) :
    LeanIn.Task.Async Unit := do
  OwnerChannel.close client.owner
  match ← OwnerChannel.recv client.owner with
  | .closed => pure ()
  | .empty =>
    LeanIn.Task.Async.ofIO
      (throw (IO.userError
        "Client.finishOwner: a blocking receive reported an empty closed queue"))
  | .value event =>
    let keeper ←
      match event with
      | .command command => command.run engine
      | .bytes _ _ => pure engine
      | .lost _ _ => pure engine
      | .attach _ channel => do
        closeAbandoned channel
        pure engine
      | .attemptFailed _ _ => pure engine
      | .greetingDeadline _ => pure engine
    finishOwner client keeper

/-- The owning carrier: the one computation that holds the session state.

Every event that changes the engine runs here — a public command's transition, a
read the reader returned, or a recovery step — in the order the events arrived.
A command's result is delivered through its `Task.Join` on this step's own
route, and the engine the command produced is carried into the next iteration
instead of being stored behind a lock. A read or loss is applied only for the
connection it belongs to. Once the client has ended the owner hands over to
`finishOwner`, so the ended client keeps no carrier task. -/
private partial def ownerLoop (client : Client) (engine : Engine) :
    LeanIn.Task.Async Unit := do
  match ← OwnerChannel.recv client.owner with
  | .closed => pure ()
  | .empty =>
    LeanIn.Task.Async.ofIO
      (throw (IO.userError
        "Client.ownerLoop: a blocking receive reported an empty open queue"))
  | .value event =>
    let keeper ←
      match event with
      | .command command => command.run engine
      | .bytes epoch bytes => do
        if engine.closed || epoch != engine.epoch then pure engine
        else do
          let (keeper, _) ← pumpStep client engine bytes
          pure keeper
      | .lost epoch loss => do
        if engine.closed || epoch != engine.epoch then pure engine
        else handleLost client engine loss
      | .attach attempt channel =>
        attachEngine client engine attempt channel
      | .attemptFailed attempt cause => do
        if engine.closed || !engine.reconnecting || engine.attempt != attempt then
          pure engine
        else attemptFailedNow client engine cause
      | .greetingDeadline epoch => do
        if engine.closed || !engine.reconnecting || epoch != engine.epoch then pure engine
        else if engine.session.connection.phase == .connected then pure engine
        else attemptFailedNow client engine (.connectTimeout engine.config.connectTimeoutMs)
    if keeper.closed then finishOwner client keeper else ownerLoop client keeper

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
      match ← captureOutcome (executeEffects next.channel next.mailboxes client.events
          next.requests next.flushes effects) with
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
    match ← captureOutcome (executeEffects next.channel next.mailboxes client.events
        next.requests next.flushes timed.effects) with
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
    match ← captureOutcome (executeEffects next.channel next.mailboxes client.events
        next.requests next.flushes ended.effects) with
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
  match ← within clock config.connectTimeoutMs (awaitGreeting channel events initial) with
  | none => throw (.connectTimeout config.connectTimeoutMs)
  | some state => pure state

/-- Complete an establishment whose channel is already open.

Every step from the runtime setup through the handshake `PONG` reports its typed
failure to the caller, which owns the establishment's one channel release. No
failure branch here closes the channel, so a failed start cannot release it
twice. `greetingClockOverride` replaces only the clock for the greeting budget
that starts after establishment; the handshake acknowledgement and the client's
later deadlines keep the production live clock. `recoveryClockOverride` replaces
only the clock recovery retry waits and replacement greeting deadlines read. -/
private def completeStart (dialer : Dialer) (lane : Lane) (tableId : Nat)
    (config : Config) (endpoint : Endpoint)
    (carrierTlsEstablished : Bool) (channel : Channel) (deadline : Nat)
    (greetingClockOverride : Option LeanIn.Runtime.Clock)
    (recoveryClockOverride : Option Testing.RecoveryClock) :
    LeanIn.Task.EAsync ClientError Client := do
  StartSeam.afterChannelOpen
  let hooks ← (liftIO LeanIn.Runtime.Hooks.new : LeanIn.Task.EAsync ClientError LeanIn.Runtime.Hooks)
  let clock := LeanIn.Runtime.Clock.live hooks
  let greetingClock := greetingClockOverride.getD clock
  let recoveryClock :=
    recoveryClockOverride.getD (Testing.RecoveryClock.ofClock clock)
  let events ← (liftIO (Mailbox.new Nats.Event) :
    LeanIn.Task.EAsync ClientError (Mailbox Nats.Event))
  let initial := initialState config carrierTlsEstablished
  -- The plaintext route's greeting wait is raced against the deadline taken
  -- before the channel was opened, so it shares its budget with the connect and
  -- the direct-TLS preface. The direct-TLS route's only network wait before the
  -- greeting is that preface, already bounded inside the channel, so the
  -- greeting is read from the channel's buffer. A route whose establishment
  -- precedes the greeting is already established by now, so it starts a fresh
  -- greeting budget on the selected clock; that clock is used nowhere else.
  let state ←
    match endpoint with
    | .tcp _ _ _ => do
      match ← within clock (← remainingMs deadline) (awaitGreeting channel events initial) with
      | none => throw (.connectTimeout config.connectTimeoutMs)
      | some state => pure state
    | .ws _ _ _ _ =>
      awaitWebSocketGreeting config greetingClock channel events initial
    | .wss _ _ _ _ _ =>
      awaitWebSocketGreeting config greetingClock channel events initial
    | .tls _ _ _ _ => awaitGreeting channel events initial
  -- Send the flush's PING after CONNECT and wait for its PONG: that answer is
  -- the peer's proof that it parsed the handshake.
  match Nats.Connection.flush state.connection with
  | .error reason => throw (.command (.connection reason))
  | .ok flushed =>
    let absorbed := Nats.Client.Session.absorb state flushed none
    match ← captureAs (executeEffects (some channel) [] events [] [] absorbed.effects) with
    | .error error => throw error
    | .ok (.ended cause) => throw (terminalFailure cause)
    | .ok (.lost (.carrier error)) => throw error
    | .ok (.lost (.session reason)) => throw (.protocol reason)
    | .ok .done =>
      match ← within clock config.connectTimeoutMs (awaitPong channel events absorbed.state) with
      | none => throw (.connectTimeout config.connectTimeoutMs)
      | some state =>
        let cleanup ←
          (liftIO (ReplayCell.new (Option ClientError)) :
            LeanIn.Task.EAsync ClientError (ReplayCell (Option ClientError)))
        let terminal ←
          (liftIO (ReplayCell.new (Option ClientError)) :
            LeanIn.Task.EAsync ClientError (ReplayCell (Option ClientError)))
        let owner ←
          (liftIO (OwnerChannel.new OwnerEvent 64) :
            LeanIn.Task.EAsync ClientError (OwnerChannel OwnerEvent))
        let eventSlot ←
          (liftIO (Std.Mutex.new (none : Option ReconnectEvent)) :
            LeanIn.Task.EAsync ClientError (Std.Mutex (Option ReconnectEvent)))
        let terminalHooks ←
          (liftIO (Std.Mutex.new ([] : List (IO Unit))) :
            LeanIn.Task.EAsync ClientError (Std.Mutex (List (IO Unit))))
        let batchSlot ←
          (liftIO (LeanIn.Task.Sync.Semaphore.new 1) :
            LeanIn.Task.EAsync ClientError (LeanIn.Task.Sync.Semaphore))
        let client : Client :=
          (spec).ofImpl
            { owner
              events
              clock
              fetchClock := clock
              recoveryClock
              config
              eventSlot
              inboxId := config.inboxId
              terminal
              cleanupOutcome := cleanup
              terminalHooks
              dialer
              lane
              tableId
              batchSlot }
        let engine : Engine :=
          { session := state, config, channel := some channel, epoch := 1 }
        LeanIn.Task.background
          (LeanIn.Task.EAsync.ofAsync (ownerLoop client engine) :
            LeanIn.Task.EAsync ClientError Unit)
        LeanIn.Task.background
          (LeanIn.Task.EAsync.ofAsync
            (readLoop client engine.epoch channel ByteArray.empty) :
            LeanIn.Task.EAsync ClientError Unit)
        pure client

/-- Whether a failed start may be retried.

A greeting that demands a credential none was supplied for and a WebSocket
protocol, text or bounds refusal cannot be repaired by dialing the same endpoint
again, so they are terminal; every other establishment failure is the kind a
listener that is not up yet produces. -/
private def initialRetryEligible : ClientError → Bool
  | .handshake .authRequired => false
  | .transport (.websocket (.transport _)) => true
  | .transport (.websocket _) => false
  | .protocol _ => false
  | _ => true

/-- Build the live client around an engine that has not completed an
establishment: the initial attempt failed retry-eligibly, so the client is live
with attempt 1 announced and its recovery driver running. -/
private def enterInitialRetry (dialer : Dialer) (lane : Lane) (tableId : Nat)
    (config : Config) (clock : LeanIn.Runtime.Clock)
    (recoveryClock : Testing.RecoveryClock) (error : ClientError) :
    LeanIn.Task.EAsync ClientError Client := do
  let events ← (liftIO (Mailbox.new Nats.Event) :
    LeanIn.Task.EAsync ClientError (Mailbox Nats.Event))
  let cleanup ←
    (liftIO (ReplayCell.new (Option ClientError)) :
      LeanIn.Task.EAsync ClientError (ReplayCell (Option ClientError)))
  let terminal ←
    (liftIO (ReplayCell.new (Option ClientError)) :
      LeanIn.Task.EAsync ClientError (ReplayCell (Option ClientError)))
  let owner ←
    (liftIO (OwnerChannel.new OwnerEvent 64) :
      LeanIn.Task.EAsync ClientError (OwnerChannel OwnerEvent))
  let eventSlot ←
    (liftIO (Std.Mutex.new (none : Option ReconnectEvent)) :
      LeanIn.Task.EAsync ClientError (Std.Mutex (Option ReconnectEvent)))
  let terminalHooks ←
    (liftIO (Std.Mutex.new ([] : List (IO Unit))) :
      LeanIn.Task.EAsync ClientError (Std.Mutex (List (IO Unit))))
  let batchSlot ←
    (liftIO (LeanIn.Task.Sync.Semaphore.new 1) :
      LeanIn.Task.EAsync ClientError (LeanIn.Task.Sync.Semaphore))
  let client : Client :=
    (spec).ofImpl
      { owner
        events
        clock
        fetchClock := clock
        recoveryClock
        config
        eventSlot
        inboxId := config.inboxId
        terminal
        cleanupOutcome := cleanup
        terminalHooks
        dialer
        lane
        tableId
        batchSlot }
  let engine : Engine :=
    { session := initialState config false
      config
      reconnecting := true
      attempt := 1 }
  LeanIn.Task.EAsync.ofAsync (pushEvent client (.reconnecting 1 error))
  LeanIn.Task.background
    (LeanIn.Task.EAsync.ofAsync (ownerLoop client engine) :
      LeanIn.Task.EAsync ClientError Unit)
  LeanIn.Task.background
    (LeanIn.Task.EAsync.ofAsync (recoveryDriver client 1) :
      LeanIn.Task.EAsync ClientError Unit)
  pure client

/-- The construction both public constructors share: the initial attempt, the
retry entry for a retry-eligible failure, and the live client's tasks. -/
private def startInternal (dialer : Dialer) (lane : Lane) (tableId : Nat) (config : Config)
    (greetingClockOverride : Option LeanIn.Runtime.Clock)
    (recoveryClockOverride : Option Testing.RecoveryClock) :
    LeanIn.Task.EAsync ClientError Client := do
  -- The absolute deadline is the unchanged plaintext/direct-TLS budget. A route
  -- whose greeting budget starts after establishment never observes it, so that
  -- route takes no live-clock reading here and passes an unread placeholder
  -- through `completeStart`.
  let deadline ←
    match config.endpoint with
    | .tcp _ _ _ => do
      let started ← (liftIO IO.monoMsNow : LeanIn.Task.EAsync ClientError Nat)
      pure (started + config.connectTimeoutMs)
    | .tls _ _ _ _ => do
      let started ← (liftIO IO.monoMsNow : LeanIn.Task.EAsync ClientError Nat)
      pure (started + config.connectTimeoutMs)
    | .ws _ _ _ _ => pure 0
    | .wss _ _ _ _ _ => pure 0
  let carrierTlsEstablished := endpointTlsEstablished config.endpoint
  let opened ←
    match config.endpoint with
    | .tls _ _ _ _ => captureAs (openChannel dialer config.endpoint (some deadline))
    | _ => captureAs (openChannel dialer config.endpoint none)
  match opened with
  | .error error =>
    match Nats.Client.Recovery.initialFailure (recoveryConfig config)
        (initialRetryEligible error) with
    | .reportFailure => throw error
    | .retryInitial => do
      let hooks ← (liftIO LeanIn.Runtime.Hooks.new :
        LeanIn.Task.EAsync ClientError LeanIn.Runtime.Hooks)
      let clock := LeanIn.Runtime.Clock.live hooks
      let recoveryClock :=
        recoveryClockOverride.getD (Testing.RecoveryClock.ofClock clock)
      enterInitialRetry dialer lane tableId config clock recoveryClock error
  | .ok channel =>
    match ← captureAs (completeStart dialer lane tableId config config.endpoint
        carrierTlsEstablished channel deadline greetingClockOverride recoveryClockOverride) with
    | .ok client => pure client
    | .error error =>
      match Nats.Client.Recovery.initialFailure (recoveryConfig config)
          (initialRetryEligible error) with
      | .reportFailure => releaseAndFail channel error
      | .retryInitial => do
        -- The failed attempt's channel is released, and the client keeps no
        -- connection until a replacement succeeds.
        LeanIn.Task.EAsync.ofAsync (closeAbandoned channel)
        let hooks ← (liftIO LeanIn.Runtime.Hooks.new :
          LeanIn.Task.EAsync ClientError LeanIn.Runtime.Hooks)
        let clock := LeanIn.Runtime.Clock.live hooks
        let recoveryClock :=
          recoveryClockOverride.getD (Testing.RecoveryClock.ofClock clock)
        enterInitialRetry dialer lane tableId config clock recoveryClock error

/-- Connect one channel and complete the NATS handshake.

The endpoint is handed to the channel dial unchanged. On the plaintext and
direct-TLS routes the connect deadline is taken as an absolute monotonic instant
before the channel is opened, so the plaintext greeting wait and the direct-TLS
preface bound share one budget; a route whose greeting budget starts after
establishment begins it once the channel dial has returned.
`greetingClockOverride` supplies the clock for that later greeting budget; `none`
is the production live clock, and it changes no other deadline and is never
passed to the channel or the TLS layer. `recoveryClockOverride` supplies the
clock recovery waits read; `none` derives it from the production live clock.
Once the channel is open, every later failure passes through this call's one
release boundary: the channel is closed once, and an error from that close is
reported as the channel's typed `.transport` cause in place of the first one. A
successful result hands back a client whose session has sent `CONNECT`, whose
peer has answered the flush that follows it, and whose reader now drives every
later read over the same channel. A retry-eligible failure with
`retryOnFailedConnect` returns a live client instead: the failed attempt's
channel is released, attempt 1 is announced, and the recovery driver retries to
a successful initial session. -/
private def startOnInternal {cap : Nat} (e : LeanIn.Runtime.Executor cap) (config : Config)
    (greetingClockOverride : Option LeanIn.Runtime.Clock)
    (recoveryClockOverride : Option Testing.RecoveryClock) :
    LeanIn.Task.EAsync ClientError Client := do
  let lane? ← LeanIn.Task.EAsync.ofAsync currentLane?
  match lane? with
  | none => throw .workerUnbound
  | some lane =>
    if !(LeanIn.Sched.Executor.OwnerToken.same (LeanIn.Sched.Executor.ownerToken e) lane.token) then
      throw .wrongWorker
    else
      match ← (liftIO (claimLane lane) :
          LeanIn.Task.EAsync ClientError (Option Nat)) with
      | none => throw .connectionExists
      | some tableId =>
        let dialer : Dialer :=
          { connect := fun endpoint prefaceDeadline =>
              Channel.openOn e config.connectTimeoutMs endpoint prefaceDeadline }
        match ← captureAs
            (startInternal dialer lane tableId config greetingClockOverride recoveryClockOverride) with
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
def close (client : Client) : LeanIn.Task.EAsync ClientError Unit :=
  submitCommand client (fun engine => do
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
        match ← captureOutcome (executeEffects engine.channel engine.mailboxes client.events
            engine.requests engine.flushes outcome.effects) with
        | .error error => do
          let (keeper, _) ← finishTerminal client engine engine (some error) engine.mailboxes
          match ← cleanupOutcomeOf client with
          | some cleanupError => pure (keeper, .error cleanupError)
          | none => pure (keeper, .error error)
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
          match ← cleanupOutcomeOf client with
          | some error => pure (keeper, .error error)
          | none => pure (keeper, .ok ()))
    (closeFromClient client)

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
        match ← captureOutcome (executeEffects next.channel next.mailboxes client.events
            next.requests next.flushes outcome.effects) with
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
        match ← captureOutcome (executeEffects next.channel next.mailboxes client.events
            next.requests next.flushes absorbed.effects) with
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
            captureOutcome (executeEffects next.channel next.mailboxes client.events
              next.requests next.flushes outcome.effects)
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
def unsubscribe (client : Client) (subscription : Subscription) :
    LeanIn.Task.EAsync ClientError Unit :=
  submitCommand client fun engine =>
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
  submitCommand client fun engine => pure (engine, .ok (terminalRefusal engine))

/-- Withdraw a fetch's reply inbox, treating the client's own end as benign.

The fetch owns this inbox, so every path withdraws it. When the client has
ended, the terminal finalizer already ended the inbox and a refusal is that
end's consequence rather than a second failure; any other refusal is returned
so the caller reads it beside the batch it was already returning. -/
private def withdrawFetchInbox (client : Client) (subscription : Subscription) :
    LeanIn.Task.EAsync ClientError Unit := do
  match ← captureAs (Client.unsubscribe client subscription) with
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
private partial def fetchDrain (subscription : Subscription)
    (state : Nats.JetStream.Fetch.Receive.State) :
    LeanIn.Task.EAsync ClientError Nats.JetStream.Fetch.Batch := do
  if state.finished || !state.hasRoom then
    pure state.toBatch
  else
    match ← (liftIO (Mailbox.tryTake subscription.mailbox) :
        LeanIn.Task.EAsync ClientError (MailboxTake Nats.Msg)) with
    | .value message =>
      fetchDrain subscription (Nats.JetStream.Fetch.Receive.stepMessage state message)
    | .ended => pure state.toBatch
    | .empty => pure state.toBatch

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
private partial def fetchReceive (client : Client) (subscription : Subscription)
    (deadline : Nat) (state : Nats.JetStream.Fetch.Receive.State) :
    LeanIn.Task.EAsync ClientError Nats.JetStream.Fetch.Batch := do
  if state.finished || !state.hasRoom then
    pure state.toBatch
  else
    let now ← (liftIO client.fetchClock.now : LeanIn.Task.EAsync ClientError Nat)
    if now ≥ deadline then
      fetchDrain subscription state
    else
      match ← (liftIO (Mailbox.tryTake subscription.mailbox) :
          LeanIn.Task.EAsync ClientError (MailboxTake Nats.Msg)) with
      | .value message =>
        fetchReceive client subscription deadline
          (Nats.JetStream.Fetch.Receive.stepMessage state message)
      | .ended =>
        -- The end and the local deadline can be reached by the same poll. Re-read
        -- the fetch clock after observing the end: at or past the deadline the
        -- deadline wins and drains the prefix already handed over, exactly as the
        -- deadline branch above; only an earlier end is the client's failure.
        let endedAt ← (liftIO client.fetchClock.now : LeanIn.Task.EAsync ClientError Nat)
        if endedAt ≥ deadline then
          fetchDrain subscription state
        else
          throw (← fetchEndedError client)
      | .empty =>
        -- The remaining budget is nanoseconds; `Runtime.Time.sleep` takes whole
        -- milliseconds. Rounding up sleeps at most one millisecond past the
        -- deadline and never zero, so an idle receive does not busy-spin.
        let remaining := deadline - now
        let whole := remaining / nanosecondsPerMillisecond
        let roundedUp :=
          if remaining % nanosecondsPerMillisecond == 0 then whole else whole + 1
        let quantum :=
          if roundedUp < fetchPollQuantumMs then roundedUp else fetchPollQuantumMs
        (LeanIn.Task.EAsync.ofAsync
          (LeanIn.Runtime.Time.sleep client.fetchClock
            (Std.Time.Millisecond.Offset.ofNat quantum)) :
          LeanIn.Task.EAsync ClientError Unit)
        fetchReceive client subscription deadline state

/-- Fetch one batch of messages from one pull consumer.

The request is published on
`$JS.API.CONSUMER.MSG.NEXT.<stream>.<consumer>` with a reply inbox from this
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
    (request : Nats.JetStream.Fetch.FetchRequest) (timeoutMs : Nat := 30000) :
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
  let inbox ← submitCommand client fun engine =>
    if engine.closed then pure (engine, .error (terminalRefusal engine))
    else
      pure ({ engine with fetchCounter := engine.fetchCounter + 1 },
        .ok s!"FETCH.{client.inboxId}.{engine.fetchCounter}")
  let subscription ← subscribe client inbox
  let published ← captureAs
    (submitCommand client fun engine =>
      applyTransition client engine fun base =>
        match Nats.Client.Session.publish base.session
            s!"$JS.API.CONSUMER.MSG.NEXT.{stream}.{consumer}" (some inbox) payload with
        | .error error => .error error
        | .ok outcome =>
          .ok ((), { base with session := outcome.state }, outcome.effects))
  match published with
  | .error error => do
    let _ ← captureAs (withdrawFetchInbox client subscription)
    throw error
  | .ok () =>
    -- One monotone source: the starting instant and every later poll read the
    -- client's fetch clock, which is the live clock for a production client.
    let started ← (liftIO client.fetchClock.now : LeanIn.Task.EAsync ClientError Nat)
    let received ← captureAs
      (fetchReceive client subscription
        (started + timeoutMs * nanosecondsPerMillisecond)
        (Nats.JetStream.Fetch.Receive.State.initial request))
    let cleanup ← captureAs (withdrawFetchInbox client subscription)
    match received with
    | .error error => throw error
    | .ok batch =>
      match cleanup with
      | .error error => throw error
      | .ok () => pure batch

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
      match ← captureOutcome (executeEffects next.channel next.mailboxes client.events
          next.requests next.flushes outcome.effects) with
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

/-- Write one ordered batch of handler publications, awaiting the test gate
before each attempt. The first refusal or failure stops the tail. -/
private partial def writeHandlerPublications (client : Client)
    (batch : HandlerBatch) : List HandlerPublication → LeanIn.Task.Async HandlerWriteOutcome
  | [] => pure .ok
  | publication :: rest => do
    let _ ← batch.beforePublication
    match ← submitHandlerPublication client publication with
    | .sent => writeHandlerPublications client batch rest
    | .closed => pure .closed
    | .failure failure => pure (.failed failure)

/-- Run one handler invocation's ordered batch on the connection: queued
publications in order, the completion transition, then the answer publications,
with one active batch per connection. A terminal connection stops without
commit or fault; a failure reports exactly once through the batch's callback. -/
private def runHandlerBatch (client : Client) (batch : HandlerBatch) :
    LeanIn.Task.Async Unit := do
  let push ← LeanIn.Task.Async.push
  let _ ← LeanIn.Task.Sync.Semaphore.acquire (batchSlot client)
  let closed? ← LeanIn.Task.Async.ofIO do
    match ← ReplayCell.peek client.terminal with
    | some _ => pure true
    | none => pure false
  if !closed? then do
    let failBatch (completed : Bool) (failure : HandlerFailure) : LeanIn.Task.Async Unit :=
      batch.fail completed failure
    match ← writeHandlerPublications client batch batch.publications with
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
        match ← writeHandlerPublications client batch answers with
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
private partial def runHandlerDispatcher (client : Client) (mailbox : Mailbox Nats.Msg)
    (stopped : IO.Ref Bool) (callback : HandlerCallback) :
    LeanIn.Task.Async Unit := do
  let stoppedNow ← LeanIn.Task.Async.ofIO do
    if ← stopped.get then pure true
    else
      match ← ReplayCell.peek client.terminal with
      | some _ => pure true
      | none => pure false
  if stoppedNow then pure ()
  else
    match ← Mailbox.take mailbox with
    | none => pure ()
    | some message => do
      let stoppedAfter ← LeanIn.Task.Async.ofIO do
        if ← stopped.get then pure true
        else
          match ← ReplayCell.peek client.terminal with
          | some _ => pure true
          | none => pure false
      if stoppedAfter then pure ()
      else do
        let completions ← callback message
        for completion in completions do
          match completion with
          | .batch batch => runHandlerBatch client batch
          | .fault text fail => runHandlerFault client text fail
        runHandlerDispatcher client mailbox stopped callback

/-- Register a durable handler on the calling worker's connection: subscribe
the subject on the session, create its mailbox and worker-local dispatcher, and
return the sealed registration handle. The calling step must run on the worker
that owns the client. -/
def registerHandler (client : Client) (subject : String) (callback : HandlerCallback)
    (queueGroup : Option String := none) (options : Nats.Options := {}) :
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
  LeanIn.Task.background
    (LeanIn.Task.EAsync.ofAsync
      (runHandlerDispatcher client mailbox stopped callback))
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

end Nats.Transport.LeanIn.WorkerEngine
