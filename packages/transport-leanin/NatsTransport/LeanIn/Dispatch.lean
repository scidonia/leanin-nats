import Nats.Client.Session
import Nats.Client.Recovery
import Nats.Connection
import Nats.Headers
import Nats.Msg
import NatsTransport.LeanIn.Tls
import NatsTransport.S3Gate
import LeanIn.Net.Tcp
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
