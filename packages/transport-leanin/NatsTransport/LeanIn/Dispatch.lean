import Nats.Client.Session
import Nats.Client.Recovery
import Nats.Connection
import Nats.Headers
import Nats.Msg
import LeanIn.Runtime.Net
import LeanIn.Runtime.Time
import LeanIn.Task.Sync

/-!
# The born-pinned dispatch connection support

One NATS connection episode is owned by one carrier from birth. `start` dials
with `LeanIn.Runtime.connectPinned` (shape A: the `PinnedConn` handle lives for
the whole connection episode, the body's return closes the socket, and the
typed `PinnedBodyExit.done` / `.lost` result is what the retry loop consumes).
A successful body return is the connection ending on its own — the clean close —
while a pinned-channel failure or body error is the connection-lost arm that the
retry loop re-dials under the pure `Nats.Client.Recovery` policy. A protocol
failure is a normal body return with the protocol's own cause, so it is never
mistaken for a redial.

Inside the pinned body one owner loop holds every connection value: the
`Nats.Client.Session.State` is carried through the loop and advanced only there,
the owner is the sole socket reader and sole socket writer, and its effects run
in order. Control items (subscribe, unsubscribe, publish, flush, close) arrive
on one bounded control channel and are applied only by that owner loop; the
owner drains them with `tryRecv` and never parks on an item.

The handshake is the protocol's own: the server's `INFO` is fed to the session,
its `CONNECT` effect is written, and a numbered flush `PING` follows; the
episode is established once the matching `PONG` is acknowledged by the session
(or, on a replacement connection, once the retained subscriptions replay and
the replacement's handshake flush is acknowledged). Frame delivery is wire
order: each read chunk is fed to `Nats.Client.Session.feed`, whose splitter
keeps partial frames buffered until the rest arrives, so frames are applied in
the order their bytes arrived.

**The read race and leanin's abandoned-read rule.** The live loop races one
read arm (`PinnedConn.recv?`) against one wake arm (a one-shot owner wake
`Task.Join` cell) with `Pinned.race2`. The control channel is never a raced
receiver: a losing `Channel.recv` arm would stay parked and consume a later
control item, so senders enqueue a control item and then resolve the owner's
wake cell. A control wake winning the race leaves the read arm parked. LeanIn
v0.18's stated loser and read-slot contract then governs what happens next
(`LeanIn/Runtime/Net.lean:1055-1086` `race2`, and `:1195-1210` `recv?` *the
abandoned-read caveat*):

* `race2` withdraws no arm and cancels no loser; a parked read loser stays
  parked with its registration live until the connection closes, and a read
  arm that completed mid-race has its bytes consumed and dropped by the
  first-wins claim.
* The connection's native read slot is ticketed. Admitting a fresh read —
  another `recv?` or a new race with a fresh connection read arm — retickets
  the slot to the newer read: bytes, end of stream and socket errors arriving
  from then on are delivered to the newest read, and the earlier parked read
  never completes. Without a newer read the loser remains the current ticket
  and the next bytes complete it and are discarded.

So the live loop **re-issues a fresh `recv?` on the very next iteration after a
wake arm wins**, which retickets the read slot to that fresh read, and the
loop never assumes an abandoned read's bytes are consumed: it only takes bytes
from the outcome of a read that actually won its race. Repeated unwon read
losers accumulate in LeanIn's per-context ticketed overflow pool (4096
entries) until the connection closes, exactly as `race2` states.

**Subscription homes.** A subscription created with
`Episode.subscribeWithHandler` carries its affinity in the subscribe control
item: `.bound` captures the registering computation's recorded owner carrier
(its context and foreign-safe owner-wake route) and creates one capacity-one
wake channel plus one receiving computation on that carrier; `.shared` declares
the subscription stateless and serves it from the episode's fixed pool of
bounded worker mailboxes, created by the owner on the first shared
subscription. The core `Nats.Client.Session` subscription queue is the only
FIFO/drop store: the owner enqueues through the core `Queue.receive` policy,
peeks a subscription's head, offers one wake token by non-blocking `trySend`
into an empty ready channel, and dequeues the head through the core `dequeue`
transition only after the offer is accepted. The wake channel carries no
message or queue: the single in-flight message sits in the home's one-slot
handoff cell between the offer and the receiver's take. At most one delivery is
unacknowledged per bound home; the receiver returns an owner-lane completion
event after its handler returns, and every owner delivery opportunity (after a
feed or a control/return event) re-offers the next head. A home that is not yet
ready, has an unacknowledged delivery, or whose channel is full leaves the
message at the head of the core queue. A shared subscription has no
per-subscription order promise: the owner rotates over ready pool mailboxes and
withholds the head when no worker is ready.

The wire commands and server frames are the NATS client protocol's:
<https://docs.nats.io/reference/reference-protocols/nats-protocol>.

The module is transport-only: it re-hosts `Nats.Client.Session` and
`Nats.Client.Recovery` over the pure core modules and does not import or rewire
`Nats.Transport.LeanIn.Client`'s engine.
-/

namespace Nats.Transport.LeanIn.Dispatch

open Nats

/-! ## Configuration and typed results -/

/-- What a born-pinned dispatch connection needs to reach a server.

`address` is the already-resolved socket address `Runtime.connectPinned` dials.
`credential` and `signer` are the core connection's values for `CONNECT`, and
`carrierTlsEstablished` states the carrier's verified-TLS fact for the session's
greeting check (false for the plaintext pinned TCP carrier this slice dials).
`recovery` is the pure `Nats.Client.Recovery.Config` the retry loop consults.
`readSize` is the maximum bytes one socket read asks for; it is a byte count.
-/
structure Config where
  /-- The resolved address the born-pinned connection dials. -/
  address : Std.Net.SocketAddress
  /-- The dial timeout in milliseconds passed to `Runtime.connectPinned`. -/
  connectTimeoutMs : UInt32 := 10000
  /-- The credential `CONNECT` carries, when there is one. -/
  credential : Option Nats.Connection.Credential := none
  /-- The signer that answers a greeting's nonce. -/
  signer : Nats.Auth.Signer := Nats.Connection.noSigner
  /-- The token the core builds request inboxes from. -/
  inboxId : String := "transport"
  /-- Whether the carrier established verified TLS before the greeting. The
  pinned TCP carrier of this slice is plaintext, so this stays false here. -/
  carrierTlsEstablished : Bool := false
  /-- The reconnect policy the outer retry loop derives from the pure core. -/
  recovery : Nats.Client.Recovery.Config := {}
  /-- The maximum bytes one pinned socket read requests. It is a byte count and
  never a character count. -/
  readSize : UInt64 := 65536

/-- Why a dispatch operation or episode failed.

`connect` is a dial refusal from `Runtime.connectPinned`; `command` is the
session's typed refusal of a caller command; `protocol` is the connection-level
protocol failure (greeting refusal, malformed or fatal server input); the two
ends distinguish a lost carrier (`connectionLost`, carrying its typed cause) from
a clean end (`closed`). -/
inductive Error where
  /-- The born-pinned dial could not be made. -/
  | connect (error : LeanIn.Runtime.Io.ConnectFailure)
  /-- The core session refused the caller's command. -/
  | command (error : Nats.Client.Session.CommandError)
  /-- The connection ended on input the session could not accept. -/
  | protocol (reason : String)
  /-- The carrier was lost with this typed cause. -/
  | connectionLost (error : IO.Error)
  /-- The episode has closed. -/
  | closed

/-- The typed exit causes this slice distinguishes.

`bodyEnded` is the clean close (the pinned body returned normally and the
connection was closed by `connectPinned`); `connectionLost` is the IO-error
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

/-! ## Private control vocabulary and owner state -/

/-- Which carrier runs a subscription's home receiver.

`.bound` creates the home for the registering computation's recorded owner
carrier; an unbound registration falls back to the shared pool. `.shared`
declares the subscription stateless and serves it from the episode's fixed pool
of bounded worker mailboxes; shared subscriptions carry no per-subscription
delivery-order promise. -/
inductive SubscriptionAffinity where
  /-- Serve each delivery on the registering computation's recorded owner carrier. -/
  | bound
  /-- Serve deliveries from the episode's fixed shared worker pool. -/
  | shared
  deriving Repr, BEq, DecidableEq

/-- The handler a delivery subscription runs for each message.

The handler runs on the subscription's home carrier, never on the connection
owner lane. Its returned computation may park; returning acknowledges the
delivery so the owner can offer the subscription's next queued head. -/
abbrev DeliveryHandler := Nats.Msg → LeanIn.Task.Async Unit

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

/-- Where a new subscription's home runs. `bound` carries the registering
computation's context and its recorded foreign-safe owner route; `shared` uses
the episode's fixed worker pool. -/
private inductive Placement where
  | bound (ctx : LeanIn.Task.Ctx)
      (wake : LeanIn.Task.Item → BaseIO LeanIn.Sched.Executor.PinnedAdmission)
  | shared

/-- One item offered to a shared worker mailbox. Shared subscriptions carry no
per-subscription delivery-order promise, and the fixed set of bounded worker
mailboxes is the only concurrency bound. -/
private structure SharedOffer where
  message : Nats.Msg
  handler : DeliveryHandler

/-- A subscription home owned by the episode. A bound record owns its cap-1
offer channel and the readiness/in-flight flags of its single receiver; a shared
record has no per-subscription channel and is served by the shared pool. -/
private structure SubscriptionRecord where
  sid : String
  handler : DeliveryHandler
  affinity : SubscriptionAffinity
  /-- The capacity-one wake channel; it carries a wake token only. -/
  channel : Option (LeanIn.Task.Sync.Channel Unit) := none
  /-- The single in-flight message of a bound home; the owner writes it before
  offering the wake token and the receiver takes it after receiving the token.
  It is one in-flight slot, not a queue: the core subscription queue remains
  the only FIFO/drop store. -/
  slot : Option (Std.Mutex (Option Nats.Msg)) := none
  ready : Bool := false
  inFlight : Bool := false

/-- One bounded mailbox in the stateless shared pool. `ready` means its single
receiver has announced that it is about to park and the mailbox is empty. -/
private structure SharedWorker where
  id : Nat
  /-- The capacity-one wake mailbox; it carries a wake token only. -/
  mailbox : LeanIn.Task.Sync.Channel Unit
  /-- The worker's single in-flight job slot, written by the owner before the
  wake token and taken by the worker after receiving it. -/
  slot : Std.Mutex (Option SharedOffer)
  ready : Bool := false

/-- The fixed pool of bounded shared worker mailboxes owned by one episode. -/
private structure SharedPool where
  workers : List SharedWorker
  rotation : Nat := 0

/-- One control item a caller hands to the owner loop. Each carries the reply
cell its caller waits on; the owner is the only receiver of the control channel
and the only writer of the session. Delivery-home events carry no reply cell:
the home receiver only announces readiness and completion to the owner. -/
private inductive Control where
  | subscribe (subject : String) (queueGroup : Option String) (options : Nats.Options)
      (placement : Placement) (handler : DeliveryHandler)
      (onRegistered : String → IO Unit)
      (cell : LeanIn.Task.Join (Except Error String))
  | unsubscribe (sid : String) (onForgotten : IO Unit)
      (cell : LeanIn.Task.Join (Except Error Unit))
  | publish (subject : String) (replyTo : Option String) (payload : ByteArray)
      (headers : Option Nats.Headers.HeaderBlock)
      (cell : LeanIn.Task.Join (Except Error Unit))
  | flush (cell : LeanIn.Task.Join (Except Error Unit))
  | close (cell : LeanIn.Task.Join (Except Error Unit))
  | host (action : IO Unit) (cell : LeanIn.Task.Join (Except Error Unit))
  | homeReady (sid : String)
  | homeDone (sid : String)
  | sharedReady (workerId : Nat)

/-- One public flush call waiting for the `PONG` that acknowledges its numbered
`PING`. -/
private structure FlushWaiter where
  id : Nat
  cell : LeanIn.Task.Join (Except Error Unit)

/-- The connection configuration of one dispatch episode, plus the bounded
control channel, owner wake slot, readiness cell and terminal cell its public
operations share. -/
private structure Resources where
  /-- The bounded control channel every public operation sends its typed item
  on; the owner loop is its only receiver. -/
  control : LeanIn.Task.Sync.Channel Control
  /-- The one-shot owner wake cell that lets a control arrival win the read
  race without racing a `Channel.recv` receiver. -/
  wake : Std.Mutex (Option (LeanIn.Task.Join Unit))
  /-- Resolved once with the first establishment, or with the terminal start
  failure when the initial establishment never happened. -/
  ready : LeanIn.Task.Join (Except Error Unit)
  /-- Resolved once with the episode's typed exit cause. -/
  closed : LeanIn.Task.Join (Except Error ExitCause)
  /-- The serving route's owner-lane hooks; empty for a plain episode. -/
  hooks : OwnerHooks := {}
  /-- Spawn a shared-pool worker on the connection executor (plain IO; the task
  parks on its mailbox and wakes on its recorded owner lane). -/
  spawnShared : LeanIn.Task.Async Unit → IO Unit := fun _ => pure ()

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
  /-- The fixed shared worker pool, created on the first shared subscription. -/
  sharedPool : Option SharedPool := none

/-- What survives one connection episode in a replacement.

The session state retains its interests and request bookkeeping through
`Nats.Client.Session.onLoss`; `needsReplay` drives the pure core's replay order
on the replacement; `episodeEstablished` lets the retry loop tell a replacement
attempt that failed before establishment from an established loss. The homes and
the shared pool survive a replacement so their receivers and mailboxes stay live
across a reconnect. -/
private structure Retained where
  session : Nats.Client.Session.State
  needsReplay : Bool := false
  episodeEstablished : Bool := false
  subscriptions : List SubscriptionRecord := []
  sharedPool : Option SharedPool := none

/-- The two-arm result of the inner pinned body: a clean end or a terminal
protocol failure are normal body returns (`PinnedBodyExit.done`), while carrier
loss travels on the pinned error channel (`PinnedBodyExit.lost`). -/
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

private instance : Nonempty (LeanIn.Runtime.Pinned StepOutcome) :=
  ⟨LeanIn.Runtime.Pinned.ret (StepOutcome.live witnessEngine)⟩

private instance : Nonempty (Except IO.Error BodyExit) := ⟨Except.ok BodyExit.ended⟩

private instance : Nonempty (LeanIn.Runtime.Pinned (Except IO.Error BodyExit)) :=
  ⟨LeanIn.Runtime.Pinned.ret (Except.ok BodyExit.ended)⟩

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

/-! ## Pinned crossings -/

/-- Run a runtime `Task.Async` on the connection owner's lane and resume there. -/
private def pinnedAsync {α : Type} (a : LeanIn.Task.Async α) : LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.Pinned.awaitShared (LeanIn.Runtime.Shared.ofEAsync
    (show LeanIn.Task.EAsync IO.Error α from LeanIn.Task.EAsync.ofAsync a))

/-- Run a plain `IO` action on the connection owner's lane. -/
private def pinnedIO {α : Type} (act : IO α) : LeanIn.Runtime.Pinned α :=
  pinnedAsync (LeanIn.Task.Async.ofIO act)

/-- Await a one-shot `Join` cell on the connection owner's lane. The waiter's
context is the owner's pinned context, so its continuation is placed back on
the owner lane by `Pinned.awaitShared`. -/
private def pinnedAwaitJoin {α : Type} (cell : LeanIn.Task.Join α) :
    LeanIn.Runtime.Pinned α :=
  pinnedAsync (show LeanIn.Task.Async α from
    ⟨fun k ctx => LeanIn.Task.Join.onReady cell ctx k⟩)

/-- Resolve a `Join` cell from the owner lane, first-writer-wins so an owner
that stopped is never reported a second time. -/
private def pinnedResolve {α : Type} (cell : LeanIn.Task.Join α) (value : α) :
    LeanIn.Runtime.Pinned Unit := do
  let _ ← pinnedAsync (show LeanIn.Task.Async Bool from
    ⟨fun k ctx => do
      let _ ← LeanIn.Task.Join.resolveFirst? cell ctx.resume value
      k true ctx⟩)
  pure ()

/-- Take one queued control item from the bounded channel without parking the
owner. The receiver's route is only a wake fallback for a sender without an
owner, exactly as `Task.Sync.Channel.tryRecv` documents. -/
private def pinnedTryRecv {α : Type} (channel : LeanIn.Task.Sync.Channel α) :
    LeanIn.Runtime.Pinned (LeanIn.Task.Sync.RecvResult α) :=
  pinnedAsync (show LeanIn.Task.Async (LeanIn.Task.Sync.RecvResult α) from
    ⟨fun k ctx => do
      let result ← LeanIn.Task.Sync.Channel.tryRecv channel ctx.resume
      k result ctx⟩)

/-- Wake the owner slot from any computation: take the current one-shot wake
cell and resolve it first-wins. The slot is cleared before resolution, so the
owner installs a fresh cell on its next wait. -/
private def wakeOwnerSlot (wake : Std.Mutex (Option (LeanIn.Task.Join Unit))) :
    LeanIn.Task.Async Unit := do
  let cell? ← LeanIn.Task.Async.ofIO (wake.atomically do
    let current ← get
    set (none : Option (LeanIn.Task.Join Unit))
    pure current)
  match cell? with
  | none => pure ()
  | some cell =>
      let push ← LeanIn.Task.Async.push
      let _ ← LeanIn.Task.Async.ofIO (LeanIn.Task.Join.resolveFirst? cell push ())
      pure ()

/-- Send one owner event from a home receiver or shared worker and wake the
owner loop. Delivery-home events carry no reply cell; a closed control channel
means the episode is ending and the receiver returns `false` to stop. -/
private def sendOwnerEvent (control : LeanIn.Task.Sync.Channel Control)
    (wake : Std.Mutex (Option (LeanIn.Task.Join Unit))) (item : Control) :
    LeanIn.Task.Async Bool := do
  match ← LeanIn.Task.Sync.Channel.send control item with
  | .sent =>
      wakeOwnerSlot wake
      pure true
  | .closed => pure false
  | .full => pure false

/-- The single receiving computation of a bound subscription home. It announces
readiness once, then takes at most one offered message, runs the handler on its
bound carrier, and returns the home to ready after the handler returns. The
acknowledgement is one owner-lane event; the channel carries only the single
in-flight offer, never a queue. -/
private partial def homeReceiverLoop (control : LeanIn.Task.Sync.Channel Control)
    (wake : Std.Mutex (Option (LeanIn.Task.Join Unit))) (sid : String)
    (channel : LeanIn.Task.Sync.Channel Unit) (slot : Std.Mutex (Option Nats.Msg))
    (handler : DeliveryHandler) : LeanIn.Task.Async Unit := do
  match ← LeanIn.Task.Sync.Channel.recv channel with
  | .value () =>
      let offer? ← LeanIn.Task.Async.ofIO (slot.atomically do
        let current ← get
        set (none : Option Nats.Msg)
        pure current)
      match offer? with
      | some message =>
          let _ ← handler message
          let sent ← sendOwnerEvent control wake (.homeDone sid)
          if sent then
            homeReceiverLoop control wake sid channel slot handler
          else pure ()
      | none =>
          let sent ← sendOwnerEvent control wake (.homeDone sid)
          if sent then
            homeReceiverLoop control wake sid channel slot handler
          else pure ()
  | .closed => pure ()
  | .empty => homeReceiverLoop control wake sid channel slot handler

private def homeReceiver (control : LeanIn.Task.Sync.Channel Control)
    (wake : Std.Mutex (Option (LeanIn.Task.Join Unit))) (sid : String)
    (channel : LeanIn.Task.Sync.Channel Unit) (slot : Std.Mutex (Option Nats.Msg))
    (handler : DeliveryHandler) : LeanIn.Task.Async Unit := do
  let sent ← sendOwnerEvent control wake (.homeReady sid)
  if sent then
    homeReceiverLoop control wake sid channel slot handler
  else pure ()

/-- One shared-pool worker: announce readiness, take the single offered job,
run its handler, then announce readiness again. It owns no subscription state;
the handler and message ride the one bounded job in the worker's mailbox. -/
private partial def sharedWorkerLoop (control : LeanIn.Task.Sync.Channel Control)
    (wake : Std.Mutex (Option (LeanIn.Task.Join Unit))) (workerId : Nat)
    (mailbox : LeanIn.Task.Sync.Channel Unit)
    (slot : Std.Mutex (Option SharedOffer)) : LeanIn.Task.Async Unit := do
  let sent ← sendOwnerEvent control wake (.sharedReady workerId)
  if !sent then pure ()
  else
    match ← LeanIn.Task.Sync.Channel.recv mailbox with
    | .value () =>
        let offer? ← LeanIn.Task.Async.ofIO (slot.atomically do
          let current ← get
          set (none : Option SharedOffer)
          pure current)
        match offer? with
        | some offer =>
            let _ ← offer.handler offer.message
            sharedWorkerLoop control wake workerId mailbox slot
        | none =>
            sharedWorkerLoop control wake workerId mailbox slot
    | .closed => pure ()
    | .empty => sharedWorkerLoop control wake workerId mailbox slot

/-- Start one bound home receiver on the registering computation's recorded
owner carrier through its foreign-safe owner-wake route. The child context is
the registering context rebound at the firing lane with a fresh cancellation
token, so its routes and owner identity stay on the carrier that registered the
subscription. -/
private def spawnBoundReceiver (ctx : LeanIn.Task.Ctx)
    (wake : LeanIn.Task.Item → BaseIO LeanIn.Sched.Executor.PinnedAdmission)
    (task : LeanIn.Task.Async Unit) : LeanIn.Runtime.Pinned Bool := do
  let cancel ← pinnedIO (LeanIn.Task.Cancel.new : IO LeanIn.Task.Cancel)
  let item : LeanIn.Task.Item := LeanIn.Task.Item.ofIndexed (some cancel) (fun index =>
    let childCtx : LeanIn.Task.Ctx := { (ctx.rebind index) with cancel := cancel }
    task.step (fun _ _ => pure ()) childCtx)
  match ← pinnedIO (wake item) with
  | .accepted => pure true
  | .refused => pure false

/-- The fixed number of bounded worker mailboxes the shared stateless route
creates when its first shared subscription arrives. -/
private def sharedWorkerCount : Nat := 4

private partial def createSharedWorkers (resources : Resources) (id remaining : Nat)
    (acc : List SharedWorker) : LeanIn.Runtime.Pinned (List SharedWorker) := do
  if remaining == 0 then pure acc.reverse
  else
    let mailbox ← pinnedIO (LeanIn.Task.Sync.Channel.new Unit 1)
    let slot ← pinnedIO (Std.Mutex.new (none : Option SharedOffer))
    let task := sharedWorkerLoop resources.control resources.wake id mailbox slot
    pinnedIO (resources.spawnShared task)
    createSharedWorkers resources (id + 1) (remaining - 1)
      ({ id := id, mailbox := mailbox, slot := slot, ready := false } :: acc)

/-- Create the episode's fixed shared worker pool once, on the first shared
subscription. Every mailbox is bounded at capacity one and owned here; workers
never discover a mailbox, they are handed their own at creation. -/
private def ensureSharedPool (resources : Resources) (engine : Engine) :
    LeanIn.Runtime.Pinned Engine := do
  match engine.sharedPool with
  | some _ => pure engine
  | none =>
      let workers ← createSharedWorkers resources 0 sharedWorkerCount []
      pure { engine with sharedPool := some { workers := workers, rotation := 0 } }

/-- Update one subscription's readiness/in-flight flags in the owner state. -/
private def setSubscriptionFlags (engine : Engine) (sid : String)
    (ready inFlight : Bool) : Engine :=
  { engine with
      subscriptions := engine.subscriptions.map fun record =>
        if record.sid == sid then
          { record with ready := ready, inFlight := inFlight }
        else record }

/-- Update one shared worker's readiness in the owner state. -/
private def setWorkerReady (engine : Engine) (workerId : Nat) (ready : Bool) : Engine :=
  match engine.sharedPool with
  | none => engine
  | some pool =>
      { engine with
          sharedPool := some { pool with
            workers := pool.workers.map fun worker =>
              if worker.id == workerId then { worker with ready := ready } else worker } }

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
offer only when the home channel has room; the core queue remains the store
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

/-- Offer one subscription's head when its home has room. The head is read
without removing it, offered by non-blocking `trySend`, and dequeued from the
core session only after the offer was accepted. When the home is not ready, one
offer is unacknowledged, or the channel is full, the message stays at the head
of the core subscription queue. For a shared subscription a ready pool worker is
selected by rotation; when no worker is ready every bounded mailbox is full, so
the head stays in the core queue. -/
private def offerOne (engine : Engine) (sid : String) :
    LeanIn.Runtime.Pinned (Engine × Bool) := do
  if engine.session.phase != .open then pure (engine, false)
  else
    match engine.subscriptions.find? (fun record => record.sid == sid) with
    | none => pure (engine, false)
    | some record =>
        match record.affinity with
        | .bound =>
            if record.ready && !record.inFlight then
              match record.channel, record.slot, peekHead engine sid with
              | some channel, some slot, some message =>
                  let push ← pinnedAsync
                    (show LeanIn.Task.Async (LeanIn.Task.Item → BaseIO Unit) from
                      LeanIn.Task.Async.push)
                  pinnedIO (slot.atomically do set (some message))
                  match ← pinnedIO
                      (LeanIn.Task.Sync.Channel.trySend channel () push) with
                  | .sent =>
                      let (engine, _) := takeHead engine sid
                      pure (setSubscriptionFlags engine sid false true, true)
                  | .full =>
                      pinnedIO (slot.atomically do set (none : Option Nats.Msg))
                      pure (engine, false)
                  | .closed =>
                      pinnedIO (slot.atomically do set (none : Option Nats.Msg))
                      pure (engine, false)
              | _, _, _ => pure (engine, false)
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
                        let push ← pinnedAsync
                          (show LeanIn.Task.Async (LeanIn.Task.Item → BaseIO Unit) from
                            LeanIn.Task.Async.push)
                        let offer : SharedOffer :=
                          { message := message, handler := record.handler }
                        pinnedIO (worker.slot.atomically do set (some offer))
                        match ← pinnedIO
                            (LeanIn.Task.Sync.Channel.trySend worker.mailbox () push) with
                        | .sent =>
                            let (engine, _) := takeHead engine sid
                            let engine := setWorkerReady engine worker.id false
                            let engine :=
                              match engine.sharedPool with
                              | some current =>
                                  { engine with
                                      sharedPool := some { current with
                                        rotation := (index + 1) % current.workers.length } }
                              | none => engine
                            pure (engine, true)
                        | .full =>
                            pinnedIO (worker.slot.atomically do
                              set (none : Option SharedOffer))
                            pure (engine, false)
                        | .closed =>
                            pinnedIO (worker.slot.atomically do
                              set (none : Option SharedOffer))
                            pure (engine, false)
                | _, _ => pure (engine, false)

/-- Re-offer every subscription's core-queue head at a delivery opportunity.
The loop repeats while any offer was made so a shared subscription can fill
several ready workers in one opportunity; a bound home accepts at most one
offer until its receiver returns the acknowledgement. -/
private partial def offerHeadsInterests (resources : Resources) (engine : Engine)
    (interests : List Nats.Client.Session.Interest) (progress : Bool) :
    LeanIn.Runtime.Pinned Engine := do
  match interests with
  | [] =>
      if progress then
        offerHeadsInterests resources engine engine.session.interests false
      else pure engine
  | interest :: rest =>
      let (engine, offered) ← offerOne engine interest.subscription.sid
      offerHeadsInterests resources engine rest (progress || offered)

private def offerHeads (resources : Resources) (engine : Engine) :
    LeanIn.Runtime.Pinned Engine :=
  offerHeadsInterests resources engine engine.session.interests false

/-- Close a subscription's home channel when its subscription is withdrawn or
the episode ends. Closing wakes the parked receiver; a buffered single in-flight
offer is still taken before the receiver observes the close. -/
private def closeSubscriptionChannel (record : SubscriptionRecord) : IO Unit :=
  match record.channel with
  | some channel => LeanIn.Task.Sync.Channel.close channel
  | none => pure ()

/-- Close every bound home channel and every shared worker mailbox. Idempotent;
used on subscription withdrawal and terminal episode end. -/
private def closeDelivery (subscriptions : List SubscriptionRecord)
    (pool : Option SharedPool) : IO Unit := do
  for record in subscriptions do
    closeSubscriptionChannel record
  match pool with
  | none => pure ()
  | some shared =>
      for worker in shared.workers do
        LeanIn.Task.Sync.Channel.close worker.mailbox

/-- Drop one subscription's home record and close its channel, keeping the
owner-only state advanced in one place. -/
private def dropSubscription (engine : Engine) (sid : String) :
    LeanIn.Runtime.Pinned Engine := do
  match engine.subscriptions.find? (fun record => record.sid == sid) with
  | some record => pinnedIO (closeSubscriptionChannel record)
  | none => pure ()
  pure { engine with
    subscriptions := engine.subscriptions.filter (fun record => record.sid != sid) }

/-- Read one chunk with `PinnedConn.recv?` and keep every outcome as a value.

The stop-raced receive's outer `none` is the owner executor's close, `some
none` is end of stream, `some (some bytes)` is data, and its read failure is
caught here onto the owner's own classified outcome rather than escaping the
race. The race's abandoned-read contract is recorded in the module docstring. -/
private def readOnce (pc : LeanIn.Runtime.PinnedConn) (size : UInt64) :
    LeanIn.Runtime.Pinned ReadOutcome := do
  match ← LeanIn.Runtime.Pinned.handle
      (show LeanIn.Runtime.Pinned (Except IO.Error (Option (Option ByteArray))) from do
        let result ← LeanIn.Runtime.PinnedConn.recv? pc size
        pure (.ok result))
      (fun error => pure (.error error)) with
  | .ok none => pure .stopped
  | .ok (some none) => pure .eof
  | .ok (some (some bytes)) => pure (.data bytes)
  | .error error => pure (.failed error)

/-- Write one buffer whole on the pinned connection, capturing its IO failure.
The protocol's payload lengths are byte counts on the wire; the session's
encode effects are already whole wire buffers. -/
private def sendBytes (pc : LeanIn.Runtime.PinnedConn) (bytes : ByteArray) :
    LeanIn.Runtime.Pinned (Except IO.Error Unit) := do
  match ← LeanIn.Runtime.Pinned.handle
      (show LeanIn.Runtime.Pinned (Except IO.Error Unit) from do
        LeanIn.Runtime.PinnedConn.send pc bytes
        pure (.ok ()))
      (fun error => pure (.error error)) with
  | .ok () => pure (.ok ())
  | .error error => pure (.error error)

/-! ## Owner-loop helpers -/

/-- The text of an IO error, its `userError` message unchanged. -/
private def causeText : IO.Error → String
  | .userError message => message
  | other => toString other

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
private def settleFlushes (engine : Engine) : LeanIn.Runtime.Pinned Engine := do
  let pending := engine.session.connection.pendingFlushes
  let (done, rest) := engine.flushWaiters.partition
    (fun waiter => !(pending.any (fun id => id == waiter.id)))
  for waiter in done do
    let _ ← pinnedResolve waiter.cell (.ok ())
  pure { engine with flushWaiters := rest }

/-- Fail every still-waiting flush caller with the transition's own error. -/
private def failWaiters (engine : Engine) (error : Error) :
    LeanIn.Runtime.Pinned Engine := do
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
private partial def runEffects (pc : LeanIn.Runtime.PinnedConn) (engine : Engine) :
    List Nats.Client.Session.Effect → LeanIn.Runtime.Pinned StepOutcome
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
    | .event _ =>
        -- Recoverable server reports and the queue's slow-consumer/suspended
        -- signals are not exposed by this slice; the owner never parks on an
        -- unread report mailbox while it is the sole socket writer.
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
private def applyFeed (pc : LeanIn.Runtime.PinnedConn) (resources : Resources)
    (engine : Engine) (bytes : ByteArray) : LeanIn.Runtime.Pinned StepOutcome := do
  match Nats.Client.Session.feed engine.session bytes with
  | .error error =>
      pure (.stopped engine (.protocol (connectErrorText error)))
  | .ok outcome =>
      let engine := { engine with session := outcome.state }
      match ← runEffects pc engine outcome.effects with
      | .live engine =>
          let engine ← settleFlushes engine
          let engine ← offerHeads resources engine
          pure (.live engine)
      | .stopped engine stop => pure (.stopped engine stop)

/-- Create one subscription's home in the owner lane. A bound home gets its own
capacity-one offer channel and one receiver started on the registering
computation's recorded owner carrier; a refused or unbound registration falls
back to the shared pool. The shared pool is created once, by the owner, on the
first shared subscription. -/
private def registerHome (resources : Resources) (engine : Engine) (sid : String)
    (handler : DeliveryHandler) (placement : Placement) : LeanIn.Runtime.Pinned Engine := do
  match placement with
  | .bound ctx wake =>
      let channel ← pinnedIO (LeanIn.Task.Sync.Channel.new Unit 1)
      let slot ← pinnedIO (Std.Mutex.new (none : Option Nats.Msg))
      let task := homeReceiver resources.control resources.wake sid channel slot handler
      let accepted ← spawnBoundReceiver ctx wake task
      if accepted then
        let record : SubscriptionRecord :=
          { sid := sid, handler := handler, affinity := .bound
            channel := some channel, slot := some slot, ready := false, inFlight := false }
        pure { engine with subscriptions := record :: engine.subscriptions }
      else
        pinnedIO (LeanIn.Task.Sync.Channel.close channel)
        let engine ← ensureSharedPool resources engine
        let record : SubscriptionRecord :=
          { sid := sid, handler := handler, affinity := .shared, channel := none, slot := none }
        pure { engine with subscriptions := record :: engine.subscriptions }
  | .shared =>
      let engine ← ensureSharedPool resources engine
      let record : SubscriptionRecord :=
        { sid := sid, handler := handler, affinity := .shared, channel := none }
      pure { engine with subscriptions := record :: engine.subscriptions }

/-- Apply one control item to the owner's session, write its effects in order,
and resolve its caller only after those effects have run. The control item's
subject/payload checks happen before anything reaches the wire, through the
session's own typed command refusal. -/
private def applyControl (pc : LeanIn.Runtime.PinnedConn) (resources : Resources)
    (engine : Engine) (control : Control) : LeanIn.Runtime.Pinned StepOutcome := do
  match control with
  | .subscribe subject queueGroup options placement handler onRegistered cell =>
      match Nats.Client.Session.subscribe engine.session subject queueGroup options with
      | .error error =>
          let _ ← pinnedResolve cell (.error (.command error))
          pure (.live engine)
      | .ok (sid, outcome) =>
          let engine := { engine with session := outcome.state }
          match ← runEffects pc engine outcome.effects with
          | .live engine =>
              let engine ← settleFlushes engine
              let engine ← registerHome resources engine sid handler placement
              let _ ← pinnedIO (onRegistered sid)
              let _ ← pinnedResolve cell (.ok sid)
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
              let engine ← dropSubscription engine sid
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
  | .sharedReady workerId =>
      pure (.live (setWorkerReady engine workerId true))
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

/-- Drain every control item already queued in the bounded channel, without
parking the owner. -/
private partial def drainControls (pc : LeanIn.Runtime.PinnedConn)
    (resources : Resources) (engine : Engine) :
    LeanIn.Runtime.Pinned StepOutcome := do
  match ← pinnedTryRecv resources.control with
  | .value item =>
      match ← applyControl pc resources engine item with
      | .live engine => drainControls pc resources engine
      | .stopped engine stop => pure (.stopped engine stop)
  | .empty => pure (.live engine)
  | .closed => pure (.stopped engine .ended)

/-- The replay a replacement connection performs, in the order the pure
`Nats.Client.Recovery.replayPlan` names. Retained subscriptions are written
first; this slice holds no offline publication buffer and fails a lost
connection's flush callers rather than re-arming them, so those two plan steps
are skipped. `Session.replayOnRecovery` emits the current-state `SUB`/`UNSUB`
effects. -/
private partial def replaySteps (pc : LeanIn.Runtime.PinnedConn) (engine : Engine) :
    List Nats.Client.Recovery.ReplayStep → LeanIn.Runtime.Pinned StepOutcome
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
private def replayIfNeeded (pc : LeanIn.Runtime.PinnedConn) (engine : Engine) :
    LeanIn.Runtime.Pinned StepOutcome := do
  if !engine.needsReplay then pure (.live engine)
  else
    let plan := Nats.Client.Recovery.replayPlan false false
    replaySteps pc engine plan

/-- Write the handshake flush `PING` after `CONNECT` (and any replay) and keep
its number, so the owner knows exactly which `PONG` acknowledges it. -/
private def startHandshakeFlush (pc : LeanIn.Runtime.PinnedConn) (engine : Engine) :
    LeanIn.Runtime.Pinned FlushStart := do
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
private def finishStop (retained : IO.Ref Retained) (engine : Engine) (stop : Stop) :
    LeanIn.Runtime.Pinned (Except IO.Error BodyExit) := do
  match stop with
  | .ended =>
      let _ ← pinnedIO engine.hooks.onEnd
      let _ ← pinnedIO (closeDelivery engine.subscriptions engine.sharedPool)
      let _ ← failWaiters engine .closed
      pure (.ok .ended)
  | .protocol reason =>
      let _ ← pinnedIO engine.hooks.onEnd
      let _ ← pinnedIO (closeDelivery engine.subscriptions engine.sharedPool)
      let _ ← failWaiters engine (.protocol reason)
      pure (.ok (.protocol reason))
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
      pure (.error error)

/-- Decide what the handshake walk does next: still read, wait for the flush's
`PONG`, enter the live loop, or stop. -/
private def handshakePrepare (pc : LeanIn.Runtime.PinnedConn)
    (resources : Resources) (retained : IO.Ref Retained) (engine : Engine)
    (flushId? : Option Nat) : LeanIn.Runtime.Pinned HandshakeStep := do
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

/-- The live owner loop: drain queued controls, then race one fresh
`PinnedConn.recv?` read against the owner wake cell. A wake winner leaves the
read arm parked, so the next iteration admits a fresh read that retickets
LeanIn's native read slot; the owner never expects the abandoned read's bytes
to be consumed. A read winner resolves the wake cell so the race's parked wake
arm settles, and applies the bytes in wire order. -/
private partial def liveLoop (pc : LeanIn.Runtime.PinnedConn) (readSize : UInt64)
    (resources : Resources) (retained : IO.Ref Retained) (engine : Engine) :
    LeanIn.Runtime.Pinned (Except IO.Error BodyExit) := do
  let wakeCell ← pinnedIO LeanIn.Task.Join.new
  let _ ← pinnedIO (resources.wake.atomically do
    set (some wakeCell))
  match ← drainControls pc resources engine with
  | .stopped engine stop => finishStop retained engine stop
  | .live engine =>
      let engine ← offerHeads resources engine
      let resolved? ← pinnedIO (LeanIn.Task.Join.value? wakeCell)
      match resolved? with
      | some () =>
          -- A sender woke the owner while controls/offers were being processed;
          -- loop to install a fresh wake cell and drain controls again.
          liveLoop pc readSize resources retained engine
      | none =>
          let race ← LeanIn.Runtime.Pinned.race2
            (readOnce pc readSize) (pinnedAwaitJoin wakeCell)
          match race with
          | .inl readOutcome =>
              -- The wake arm lost and stays parked on its cell; resolve that
              -- cell so the losing arm settles instead of holding the cell.
              let _ ← pinnedResolve wakeCell ()
              match readOutcome with
              | .data bytes =>
                  match ← applyFeed pc resources engine bytes with
                  | .live engine =>
                      liveLoop pc readSize resources retained engine
                  | .stopped engine stop => finishStop retained engine stop
              | .eof =>
                  finishStop retained engine
                    (.lost (.userError "the peer closed the connection"))
              | .stopped =>
                  finishStop retained engine
                    (.lost (.userError "the connection owner's executor closed"))
              | .failed error => finishStop retained engine (.lost error)
          | .inr () =>
              -- A control wake won the race while the read was parked. The
              -- abandoned read stays in flight with its registration live; the
              -- next iteration issues a fresh `recv?` that retickets the read
              -- slot per LeanIn v0.18's abandoned-read rule, and never assumes
              -- the abandoned read's bytes were consumed.
              liveLoop pc readSize resources retained engine

/-- Read the greeting, write `CONNECT`, replay retained interests if this is a
replacement, and wait for the handshake flush's `PONG`. A control item queued
during this phase stays in the bounded control channel until the live loop
drains it; the owner does not park on controls before it is established. -/
private partial def handshakeLoop (pc : LeanIn.Runtime.PinnedConn) (readSize : UInt64)
    (resources : Resources) (retained : IO.Ref Retained) (engine : Engine)
    (flushId? : Option Nat) : LeanIn.Runtime.Pinned (Except IO.Error BodyExit) := do
  let step ← handshakePrepare pc resources retained engine flushId?
  match step with
  | .live engine => liveLoop pc readSize resources retained engine
  | .stopped engine stop => finishStop retained engine stop
  | .read =>
      match ← readOnce pc readSize with
      | .data bytes =>
          match ← applyFeed pc resources engine bytes with
          | .live engine =>
              handshakeLoop pc readSize resources retained engine flushId?
          | .stopped engine stop => finishStop retained engine stop
      | .eof =>
          finishStop retained engine
            (.lost (.userError "the peer closed the connection during the handshake"))
      | .stopped =>
          finishStop retained engine
            (.lost (.userError "the connection owner's executor closed"))
      | .failed error => finishStop retained engine (.lost error)
  | .waitFlush engine id =>
      match ← readOnce pc readSize with
      | .data bytes =>
          match ← applyFeed pc resources engine bytes with
          | .live engine =>
              handshakeLoop pc readSize resources retained engine (some id)
          | .stopped engine stop => finishStop retained engine stop
      | .eof =>
          finishStop retained engine
            (.lost (.userError "the peer closed the connection during the handshake"))
      | .stopped =>
          finishStop retained engine
            (.lost (.userError "the connection owner's executor closed"))
      | .failed error => finishStop retained engine (.lost error)

/-- One pinned body for one connection episode. The body starts from the
retained session state, completes the handshake (with replay when retained
interests exist), then runs the live owner loop. Its return value is the clean
end or protocol failure; an IO failure returns `.error`, which
`Runtime.connectPinned` reports as `PinnedBodyExit.lost` for the retry loop. -/
private def episodeBody (config : Config) (resources : Resources)
    (retained : IO.Ref Retained) (pc : LeanIn.Runtime.PinnedConn) :
    LeanIn.Runtime.Pinned (Except IO.Error BodyExit) := do
  let current ← pinnedIO retained.get
  let _ ← pinnedIO (retained.set { current with episodeEstablished := false })
  let engine : Engine :=
    { session := current.session
      needsReplay := current.needsReplay
      hooks := resources.hooks
      subscriptions := current.subscriptions
      sharedPool := current.sharedPool }
  handshakeLoop pc config.readSize resources retained engine none

/-! ## The outer retry loop consuming `PinnedBodyExit` -/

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
  else LeanIn.Runtime.sleep clock (Std.Time.Millisecond.Offset.ofNat wait)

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
  | .homeReady _ => pure ()
  | .homeDone _ => pure ()
  | .sharedReady _ => pure ()

/-- Drain whatever control items are buffered and fail their callers. -/
private partial def failQueuedControls (resources : Resources) (error : Error) :
    LeanIn.Task.Async Unit := do
  let push ← LeanIn.Task.Async.push
  let result ← LeanIn.Task.Async.ofIO
    (LeanIn.Task.Sync.Channel.tryRecv resources.control push)
  match result with
  | .value control =>
      failControl error control
      failQueuedControls resources error
  | .empty => pure ()
  | .closed => pure ()

/-- Close every subscription home channel and shared mailbox a terminal end
leaves behind, from the retained state. Idempotent with the owner-lane cleanup
`finishStop` already performed for a clean or protocol end. -/
private def closeRetainedDelivery (retained : IO.Ref Retained) : LeanIn.Task.Async Unit := do
  let current ← LeanIn.Task.Async.ofIO retained.get
  LeanIn.Task.Async.ofIO (closeDelivery current.subscriptions current.sharedPool)

/-- Close the control channel and fail every queued control caller: close first
so a later send is refused, then drain any value a racing sender committed
before the close. Every home receiver and shared worker is woken off its
channel here on a terminal end. -/
private def terminateResources (resources : Resources) (retained : IO.Ref Retained)
    (error : Error) : LeanIn.Task.Async Unit := do
  failQueuedControls resources error
  let _ ← LeanIn.Task.Async.ofIO (LeanIn.Task.Sync.Channel.close resources.control)
  failQueuedControls resources error
  closeRetainedDelivery retained

/-- The outer retry loop: call `Runtime.connectPinned` per connection episode
with the same body closure and consume its typed two-outcome exit under the pure
`Nats.Client.Recovery` policy. `done .ended` is the clean end, `done .protocol`
a terminal protocol failure, and `lost cause` an established loss that may be
redialled. An initial dial failure consults `initialFailure`; a failed
replacement attempt consults `attemptFailed`; an established loss consults
`lossDecision`, a drain-in-progress is terminal, and an exhausted budget closes
with the typed connection-lost cause. -/
private partial def retryLoop {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (config : Config) (clock : LeanIn.Runtime.Clock) (resources : Resources)
    (retained : IO.Ref Retained) : LeanIn.Task.Async Unit := do
  let policy := config.recovery
  let body : LeanIn.Runtime.PinnedConn → LeanIn.Runtime.Pinned (Except IO.Error BodyExit) :=
    fun pc => episodeBody config resources retained pc
  let rec loop (initial : Bool) (attempt : Nat) : LeanIn.Task.Async Unit := do
    let outcome : Except LeanIn.Runtime.Io.ConnectFailure (LeanIn.Runtime.PinnedBodyExit BodyExit) ←
      LeanIn.Runtime.connectPinned e config.address config.connectTimeoutMs body
    match outcome with
    | .error failure =>
        if initial then
          match Nats.Client.Recovery.initialFailure policy (connectRetryEligible failure) with
          | .reportFailure =>
              terminateResources resources retained (.connect failure)
              resolveOnce resources.ready (.error (.connect failure))
              resolveOnce resources.closed (.error (.connect failure))
          | .retryInitial =>
              sleepRetry clock policy
              loop false 1
        else
          match Nats.Client.Recovery.attemptFailed policy attempt with
          | .exhausted =>
              terminateResources resources retained (.connect failure)
              resolveOnce resources.ready (.error (.connect failure))
              resolveOnce resources.closed
                (.ok (.connectionLost (connectFailureCause failure)))
          | .retry next =>
              sleepRetry clock policy
              loop false next
    | .ok (.done .ended) =>
        terminateResources resources retained .closed
        resolveOnce resources.ready (.error .closed)
        resolveOnce resources.closed (.ok .bodyEnded)
    | .ok (.done (.protocol reason)) =>
        terminateResources resources retained (.protocol reason)
        resolveOnce resources.ready (.error (.protocol reason))
        resolveOnce resources.closed (.ok (.protocolFailure reason))
    | .ok (.lost cause) =>
        let current ← LeanIn.Task.Async.ofIO retained.get
        if current.episodeEstablished then
          match Nats.Client.Recovery.lossDecision policy
              (current.session.phase == .draining) with
          | .closeDraining =>
              let error := Error.connectionLost (.userError "nats: connection reconnecting")
              terminateResources resources retained error
              resolveOnce resources.closed
                (.ok (.connectionLost (.userError "nats: connection reconnecting")))
          | .closeTerminal =>
              terminateResources resources retained (.connectionLost cause)
              resolveOnce resources.closed (.ok (.connectionLost cause))
          | .closeNoServers =>
              let error := Error.connectionLost
                (.userError "nats: no servers available for connection")
              terminateResources resources retained error
              resolveOnce resources.closed
                (.ok (.connectionLost (.userError "nats: no servers available for connection")))
          | .reconnect =>
              sleepRetry clock policy
              loop false 1
        else if initial then
          match Nats.Client.Recovery.initialFailure policy true with
          | .reportFailure =>
              terminateResources resources retained (.connectionLost cause)
              resolveOnce resources.ready (.error (.connectionLost cause))
              resolveOnce resources.closed (.error (.connectionLost cause))
          | .retryInitial =>
              sleepRetry clock policy
              loop false 1
        else
          match Nats.Client.Recovery.attemptFailed policy attempt with
          | .exhausted =>
              terminateResources resources retained (.connectionLost cause)
              resolveOnce resources.ready (.error (.connectionLost cause))
              resolveOnce resources.closed (.ok (.connectionLost cause))
          | .retry next =>
              sleepRetry clock policy
              loop false next
  loop true 0

/-! ## The public handle -/

private structure EpisodeSpec where
  ty : Type
  ofImpl : Resources → ty
  toImpl : ty → Resources
  control : ty → LeanIn.Task.Sync.Channel Control
  wake : ty → Std.Mutex (Option (LeanIn.Task.Join Unit))
  ready : ty → LeanIn.Task.Join (Except Error Unit)
  closed : ty → LeanIn.Task.Join (Except Error ExitCause)

private def episodeSpecImpl : EpisodeSpec where
  ty := Resources
  ofImpl := id
  toImpl := id
  control := fun resources => resources.control
  wake := fun resources => resources.wake
  ready := fun resources => resources.ready
  closed := fun resources => resources.closed

private opaque episodeSpec : EpisodeSpec := episodeSpecImpl

/-- A service-owned born-pinned dispatch connection. Its representation is the
private spec above: a caller can issue the operations below and observe a typed
result, but cannot reach the owner loop, the session state or the socket. -/
def Episode : Type := (episodeSpec).ty

namespace Episode

private def resources (episode : Episode) : Resources := (episodeSpec).toImpl episode
private def control (episode : Episode) : LeanIn.Task.Sync.Channel Control :=
  (episodeSpec).control episode
private def wake (episode : Episode) : Std.Mutex (Option (LeanIn.Task.Join Unit)) :=
  (episodeSpec).wake episode
private def ready (episode : Episode) : LeanIn.Task.Join (Except Error Unit) :=
  (episodeSpec).ready episode
private def closed (episode : Episode) : LeanIn.Task.Join (Except Error ExitCause) :=
  (episodeSpec).closed episode

end Episode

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

/-- Wake the owner after a control item was enqueued: take the current wake cell
(the slot is one-shot; the owner installs a fresh one each wait) and resolve it
first-wins. A resolved wake cell whose race the read arm won still leaves the
control item in the bounded channel, and the owner drains the channel before it
parks in a fresh read. -/
private def wakeOwner (episode : Episode) : LeanIn.Task.EAsync Error Unit := do
  let cell? ← liftIO ((Episode.wake episode).atomically do
    let current ← get
    set (none : Option (LeanIn.Task.Join Unit))
    return current)
  match cell? with
  | none => pure ()
  | some cell => do
      let push ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.push
      let _ ← liftIO (LeanIn.Task.Join.resolveFirst? cell push ())
      pure ()

/-- Send one control item to the owner and wait for its reply cell. -/
private def submitControl {α : Type} (episode : Episode) (control : Control)
    (cell : LeanIn.Task.Join (Except Error α)) : LeanIn.Task.EAsync Error α := do
  match ← LeanIn.Task.EAsync.ofAsync
      (LeanIn.Task.Sync.Channel.send (Episode.control episode) control) with
  | .sent => pure ()
  | .closed => throw .closed
  | .full =>
      throw (.protocol "dispatch: a blocking control send reported a full channel")
  wakeOwner episode
  match ← awaitCell cell with
  | .ok value => pure value
  | .error error => throw error

/-! ## Starting an episode -/

/-- Start one born-pinned dispatch episode on the supplied executor.

The calling step must fire on a carrier of executor `e`: this is the same
ownership rule `Runtime.connectPinned` verifies, and the background owner and
retry loop it starts run on that executor's carrier lane. The call returns once
the first connection is established — the greeting is applied, `CONNECT` (and
the replacement replay, when this is a retry) is written, and the handshake
flush's matching `PONG` is acknowledged — or once establishment fails terminally
under the core recovery policy. The returned handle stays valid across the
retry loop's replacement connections until the episode ends. -/
def startWithHooks {cap : Nat} (e : LeanIn.Runtime.Executor cap) (config : Config)
    (ownerHooks : OwnerHooks) : LeanIn.Task.EAsync Error Episode := do
  let hooks ← liftIO LeanIn.Runtime.Hooks.new
  let clock := LeanIn.Runtime.Clock.live hooks
  let control ← liftIO (LeanIn.Task.Sync.Channel.new Control 64)
  let wake ← liftIO (Std.Mutex.new (none : Option (LeanIn.Task.Join Unit)))
  let ready ← liftIO (LeanIn.Task.Join.new : IO (LeanIn.Task.Join (Except Error Unit)))
  let closed ← liftIO
    (LeanIn.Task.Join.new : IO (LeanIn.Task.Join (Except Error ExitCause)))
  let initial : Nats.Client.Session.State :=
    { connection :=
        { (Nats.Connection.start config.credential config.signer) with
            carrierTlsEstablished := config.carrierTlsEstablished } }
  let retained ← liftIO (IO.mkRef
    ({ session := initial, needsReplay := false, episodeEstablished := false } : Retained))
  let spawnShared : LeanIn.Task.Async Unit → IO Unit := fun task => do
    let _ ← LeanIn.Runtime.spawnShared e task
    pure ()
  let resources : Resources :=
    { control, wake, ready, closed, hooks := ownerHooks, spawnShared }
  let episode : Episode := (episodeSpec).ofImpl resources
  LeanIn.Task.background
    (show LeanIn.Task.EAsync Error Unit from
      LeanIn.Task.EAsync.ofAsync (retryLoop e config clock resources retained))
  match ← awaitCell ready with
  | .ok () => pure episode
  | .error error => throw error

/-- Start one born-pinned dispatch episode on the supplied executor with the
owner-lane hooks a serving route needs. The public `start` is this with the
empty hooks. -/
def start {cap : Nat} (e : LeanIn.Runtime.Executor cap) (config : Config) :
    LeanIn.Task.EAsync Error Episode :=
  startWithHooks e config {}

namespace Episode

/-- The current step's context. Used to capture the registering computation's
recorded owner route and identity for a bound subscription home. -/
private def currentCtx : LeanIn.Task.Async LeanIn.Task.Ctx :=
  ⟨fun k ctx => k ctx ctx⟩

/-- Resolve a subscription affinity to the owner-created placement. A bound
registration captures the registering step's recorded owner-wake route and
context; an unbound context falls back to the shared pool. -/
private def placementFor (affinity : SubscriptionAffinity) :
    LeanIn.Task.EAsync Error Placement := do
  match affinity with
  | .shared => pure .shared
  | .bound =>
      let ctx ← LeanIn.Task.EAsync.ofAsync currentCtx
      match ctx.ownerWake? with
      | some wake => pure (.bound ctx wake)
      | none => pure .shared

private def subscribeCore (episode : Episode) (subject : String)
    (queueGroup : Option String) (options : Nats.Options)
    (handler : DeliveryHandler) (onRegistered : String → IO Unit)
    (affinity : SubscriptionAffinity) :
    LeanIn.Task.EAsync Error String := do
  let placement ← placementFor affinity
  let cell ← liftIO (LeanIn.Task.Join.new :
    IO (LeanIn.Task.Join (Except Error String)))
  submitControl episode
    (Control.subscribe subject queueGroup options placement handler onRegistered cell) cell

/-- Subscribe to a subject and bind its owner-created delivery home to `handler`.
The returned sid is the session's allocation once the `SUB` is on the wire and
the home exists. `.bound` binds one cap-1 home and its single receiver to the
registering computation's recorded owner carrier; `.shared` declares the
subscription stateless and serves it from the episode's fixed shared worker
pool. A bound home delivers at most one unacknowledged message at a time, in the
core subscription queue's order; its handler runs on the home's carrier, never
on the connection owner lane, and returning acknowledges the delivery. -/
def subscribeWithHandler (episode : Episode) (subject : String)
    (handler : DeliveryHandler)
    (affinity : SubscriptionAffinity := .bound)
    (queueGroup : Option String := none) (options : Nats.Options := {}) :
    LeanIn.Task.EAsync Error String :=
  subscribeCore episode subject queueGroup options handler (fun _ => pure ()) affinity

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

/-- Issue the connection's next numbered flush `PING` and resolve when the
matching `PONG` is acknowledged by the core session (or with the connection's
typed failure when it is lost before the acknowledgement). -/
def flush (episode : Episode) : LeanIn.Task.EAsync Error Unit := do
  let cell ← liftIO (LeanIn.Task.Join.new :
    IO (LeanIn.Task.Join (Except Error Unit)))
  submitControl episode (Control.flush cell) cell

/-- End the episode cleanly. The owner resolves this call's reply, returns from
its pinned body, and `Runtime.connectPinned` closes the connection; the body's
normal return is the clean-close (`PinnedBodyExit.done`) arm the retry loop
reads as `ExitCause.bodyEnded`. -/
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

end Episode

end Nats.Transport.LeanIn.Dispatch
