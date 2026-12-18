import Nats.Client
import Nats.Client.Recovery
import Nats.Connection
import Nats.JetStream.Fetch.Json
import Nats.JetStream.Fetch.Receive
import NatsTransport.LeanIn.Channel
import LeanIn.Runtime.Time
import LeanIn.Task.Sync

/-!
# The LeanIn-built client

The package's public client value. A caller names where to reach a server with
`Nats.Transport.LeanIn.Config`, and `Client.start` opens one
`Nats.Transport.LeanIn.Channel` and drives one `Nats.Client.Session` over it:
the greeting is the session's input,
`CONNECT` is the session's effect, and the client's part is to put that effect on
the wire and to keep the session's state.

**Establishment is complete only when the peer has answered.** `start` reads the
server's `INFO`, feeds it to the session, writes the `CONNECT` the session
produced, and then issues one connection flush: the `PING` goes out after
`CONNECT` on the same socket, and the server answers a `PONG` only after it has
parsed `CONNECT`. So a successful `start` result means the peer has parsed the
handshake, not merely that the bytes were accepted by the socket.

**The greeting is bounded.** A server that accepts a connection and sends no
`INFO` must not hold `start` forever, so the wait for the greeting is raced
against the configuration's connect deadline. The direct-TLS preface is bounded
inside `Channel.connect`, which closes the TCP socket it keeps hidden when that
deadline expires; a plain TCP connection that never greets is closed here when
the same deadline wins. Either way `start` returns a typed failure rather than a
half-open client.

**A failure after the channel is open releases it once.** Every fallible step
that follows the channel's acquisition — the runtime setup, the greeting, the
`CONNECT` and `PING` effects, and the handshake `PONG` — passes through one
release boundary, so a failed `start` closes the channel it opened and reports
the first typed cause. A close that itself fails is reported as the channel's
typed `.transport` cause, which is the actionable fact about the failed release.

**Failure categories stay distinct.** A refused or failed TCP connection is
`ClientError.connect`, a failed direct-TLS establishment — including the
preface's own deadline — is `ClientError.tls`, a greeting the session refuses is
`ClientError.handshake`, a frame the session ends on is `ClientError.protocol`, a
failed read or write after establishment is `ClientError.transport`, and an
expired connect deadline on the plaintext route is
`ClientError.connectTimeout`. The lower layers' typed causes are carried, not
flattened into one message. A write the pinned carrier refuses because the
connection's owning carrier loop is gone — released, or already stopping before
the write could park — reports that transport's typed `.closed` cause, which is
the condition the same handle's close reports; every ordinary `.io` description
and every other transport cause keeps its own type.

**A live client is one owner carrier.** Once the handshake is complete `start`
spawns one carrier task that owns the session and its mailboxes, and one reader.
Every command a caller issues and every read the reader returned is queued to
that owner, which runs one transition at a time: the session's state changes,
its effects then run in order, and only then does the owner take the next
event. A write is therefore written whole before that transition's next effect,
and no second writer can appear between a transition's effects. The caller's
result travels back on a `Task.Join` the owner resolves on its own route, so a
concurrent caller waits for the transition ahead of it instead of interleaving
with it.

**Deliveries go to the mailbox that owns them; reports go to one event
mailbox.** A `deliver` effect names its subscription by sid, and the client
hands the message to exactly that subscription's mailbox, where
`Subscription.next` takes the oldest message — or `none` once the client has
ended. `Subscription.tryNext` reads the same mailbox without waiting: it
reports `.message` for the oldest queued delivery, `.empty` for an open
subscription with nothing queued now, or `.ended`, which stays observable
across repeated reads once the subscription has ended. An `event` effect is
queued on the client's event mailbox, read the same way by `nextEvent`. Both
mailboxes are unbounded FIFO queues whose waiters are LeanIn-task cells, so a
producer is never paused by a slow reader and the client drops no message: the
session's own per-subscription queue bounds and their `slowConsumer`/`suspended`
events stay the only pressure the model applies. Unsubscribing ends that
subscription's mailbox the same way — the sid leaves the delivery routing, a
reader parked in `next` wakes, and the messages already handed over stay
takeable before the end, after which every `tryNext` reports `.ended` — while
the client and its other subscriptions stay live. Closing the client ends both
mailboxes after the session's queued prefix has been handed over, so a reader
drains what is there and then sees the end.

**A request settles on its own handle, once.** `Client.request` asks the session
to begin one instance, which allocates its reply inbox and its handle and emits
that inbox's `SUB` followed by the request's publish. The call registers its
waiter against that handle before the effects run, so the answer on that inbox,
the call's own deadline or a close settles exactly that call — never a sibling
request. The result is the core's `RequestResult`: an answer, or `.timeout`,
`.noResponders` for the broker's status 503, or `.closed` with the close's
cause. The deadline is the core's `Session.onTimeout` input for the handle,
applied by a background timer that hands its transition to the owner; the core
fences a settled instance, so a late answer or a second deadline is a no-op.

**Flush, drain and close are three different ends.** `Client.flush` absorbs a
connection flush into the session, records its numbered id, and completes only
when that id leaves the pending set through its own `PONG`; an expired
`timeoutMs` reports `ClientError.flushTimeout` while the core's id stays pending
until its acknowledgement or the client's end. `Client.drain` enters the
session's `draining` phase, issues its own numbered flush, and returns once every
pending request has settled and that flush is acknowledged — or once the drain
deadline closes the session cleanly — then releases the channel so the peer sees
the connection end. `Client.close` is abrupt: the session settles every pending
request as `.closed none`, hands over the queued prefix, and may withdraw each
pending request's inbox with its `UNSUB`, but sends no drain `PING` and waits for
no further server activity; a close while draining is refused through the
session's typed phase refusal.

**A lost carrier is recovered by policy; a terminal end is latched once,**
**replays, and releases the socket.** An established carrier's read or write
failure is a loss, not an end: the shared `Nats.Client.Recovery` policy decides
whether it is retried, and a retried loss announces its one-based attempt,
waits, dials the retained endpoint, replays the retained subscriptions and then
the publications accepted while offline, and resumes reading. A drain in
progress ends as the typed `reconnecting` close, `allowReconnect := false`
reports the loss, and an exhausted budget reports `.noServers` with the attempt
count. A parser refusal of a malformed frame remainder, a WebSocket
protocol/text/bounds refusal, a greeting that demands a credential none was
supplied for (`.handshake .authRequired`), a command refusal, and a failed
caller effect remain terminal. Other initial establishment/greeting failures are
retry-eligible when `Config.retryOnFailedConnect := true`. Every terminal path
ends the client through one
finalizer: it records the first typed cause, settles pending requests, flushes
and drains, ends the mailboxes, latches the cause for `waitClosedDetailed`
(every concurrent or later call reads the same value), publishes the terminal
lifecycle event, and releases the current channel so the peer observes the
connection's end. A terminal frame fed together with a flush's own `PONG` does
not take that acknowledgement back: the acknowledged call reports `ok` and only
the flushes still pending are failed with the terminal cause. A clean close or
drain latches `none`, and later cleanup never replaces the cause recorded first.
The release happens at most once, and its own typed failure is recorded
separately: the initiating `close` or a clean `drain` returns it, and a later
`close` replays it instead of the phase refusal. Any other public command
attempted after that end is refused with the client's typed `Phase.closed`
refusal before it can write.

The runtime surface is LeanIn-native: the computations are `LeanIn.Task.EAsync`
on typed error channels, the deadlines are `LeanIn.Runtime.Time.withTimeout` and
`LeanIn.Runtime.Time.sleep` over the installed clock, the owner's queue, the command
results and the mailboxes' wakeups are `LeanIn.Task.Sync` values, and no
executor is owned here.
-/

namespace Nats.Transport.LeanIn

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

private def specImpl : Spec where
  ty := SubscriptionImpl
  ofImpl := id
  subject := fun subscription => subscription.subject
  sid := fun subscription => subscription.sid
  mailbox := fun subscription => subscription.mailbox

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

end Subscription

/-- The next message for this subscription, or `none` once the subscription has
been withdrawn by `unsubscribe` or the client has ended. The messages already
handed over stay takeable, in order, before the end; a caller parked here when
the subscription is withdrawn wakes and observes the end. -/
def Subscription.next (subscription : Subscription) :
    LeanIn.Task.EAsync ClientError (Option Nats.Msg) :=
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
    LeanIn.Task.EAsync ClientError Subscription.TryNextResult :=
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
  owner : LeanIn.Task.Sync.Channel OwnerEvent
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
  owner : ty → LeanIn.Task.Sync.Channel OwnerEvent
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
  withFetchClock := fun client clock => { client with fetchClock := clock }

private opaque spec : Spec := specImpl

end Client

/-- A connected client: the one carrier that owns the session and its
mailboxes, the event mailbox its reports land in, the retained configuration and
recovery clock, and the latched terminal result.

Construction is sealed: only `Client.start` makes a value of this type, and its
representation and operations are the private spec above, so a caller holds a
client only after `start` succeeded and can do nothing with it but call the
named operations. -/
def Client : Type := (Client.spec).ty

namespace Client

/-- The queue the owning carrier takes its work from. -/
private def owner (client : Client) : LeanIn.Task.Sync.Channel OwnerEvent :=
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
credential, signer, inbox id and recovery policy a caller-side handle retains.
The dispatch episode derives its own connection settings from it without
touching the client's runtime engine. -/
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

end Client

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
  match ← LeanIn.Task.Sync.Channel.send client.owner event with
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

/-! ## The `Client.start` post-open seam (test-only)

`NATS_LEANIN_CLIENT_START_TEST_MODE` is unset in every ordinary run, so no
injection happens. It exists only so a check can observe that a start which
already opened its channel releases that channel when a later step fails, and
that the typed failure survives the release.

- `fail-after-channel-open` reports the fixed typed protocol failure after
  `Channel.connect` returned and before the runtime setup runs; the start's one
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
private def openChannel (endpoint : Endpoint) (prefaceDeadlineMs : Option Nat) :
    LeanIn.Task.EAsync ClientError Channel := do
  match ← captureAs (Channel.connect endpoint prefaceDeadlineMs) with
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
fresh `Channel.connect` to the retained endpoint, and its greeting is fed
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
      match ← captureOutcome (openChannel config.endpoint prefaceDeadline) with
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
  LeanIn.Task.Async.ofIO (LeanIn.Task.Sync.Channel.close client.owner)
  match ← LeanIn.Task.Sync.Channel.recv client.owner with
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
  match ← LeanIn.Task.Sync.Channel.recv client.owner with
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

The budget starts when this runs, which is after `Channel.connect` has returned,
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
private def completeStart (config : Config) (endpoint : Endpoint)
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
          (liftIO (LeanIn.Task.Sync.Channel.new OwnerEvent 64) :
            LeanIn.Task.EAsync ClientError (LeanIn.Task.Sync.Channel OwnerEvent))
        let eventSlot ←
          (liftIO (Std.Mutex.new (none : Option ReconnectEvent)) :
            LeanIn.Task.EAsync ClientError (Std.Mutex (Option ReconnectEvent)))
        let terminalHooks ←
          (liftIO (Std.Mutex.new ([] : List (IO Unit))) :
            LeanIn.Task.EAsync ClientError (Std.Mutex (List (IO Unit))))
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
              terminalHooks }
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
private def enterInitialRetry (config : Config) (clock : LeanIn.Runtime.Clock)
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
    (liftIO (LeanIn.Task.Sync.Channel.new OwnerEvent 64) :
      LeanIn.Task.EAsync ClientError (LeanIn.Task.Sync.Channel OwnerEvent))
  let eventSlot ←
    (liftIO (Std.Mutex.new (none : Option ReconnectEvent)) :
      LeanIn.Task.EAsync ClientError (Std.Mutex (Option ReconnectEvent)))
  let terminalHooks ←
    (liftIO (Std.Mutex.new ([] : List (IO Unit))) :
      LeanIn.Task.EAsync ClientError (Std.Mutex (List (IO Unit))))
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
        terminalHooks }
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
private def startInternal (config : Config)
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
    | .tls _ _ _ _ => captureAs (openChannel config.endpoint (some deadline))
    | _ => captureAs (openChannel config.endpoint none)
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
      enterInitialRetry config clock recoveryClock error
  | .ok channel =>
    match ← captureAs (completeStart config config.endpoint carrierTlsEstablished channel
        deadline greetingClockOverride recoveryClockOverride) with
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
        enterInitialRetry config clock recoveryClock error

/-- Connect one channel and complete the NATS handshake.

The endpoint is handed to `Channel.connect` unchanged. On the plaintext and
direct-TLS routes the connect deadline is taken as an absolute monotonic instant
before the channel is opened, so the plaintext greeting wait and the direct-TLS
preface bound share one budget; a route whose greeting budget starts after
establishment begins it once `Channel.connect` has returned.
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
def start (config : Config := {})
    (greetingClockOverride : Option LeanIn.Runtime.Clock := none) :
    LeanIn.Task.EAsync ClientError Client :=
  startInternal config greetingClockOverride none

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
            { subject := subject, sid := sid, mailbox := mailbox } : Subscription))
    else
      applyTransition client engine fun base =>
        match
          Nats.Client.Session.subscribe base.session subject queueGroup options with
        | .error error => .error error
        | .ok (sid, outcome) =>
          .ok (((Subscription.spec).ofImpl
                  { subject := subject, sid := sid, mailbox := mailbox } : Subscription),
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
    LeanIn.Task.EAsync ClientError (Option ClientError) :=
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
def nextEvent (client : Client) : LeanIn.Task.EAsync ClientError (Option Nats.Event) :=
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
def startWithFetchClock (config : Config) (fetchClock : LeanIn.Runtime.Clock) :
    LeanIn.Task.EAsync ClientError Client := do
  let client ← start config
  pure ((spec).withFetchClock client fetchClock)

/-- **Test-only:** start a client whose recovery retry waits, jitter samples and
replacement greeting deadlines read `recoveryClock`.

The initial establishment keeps the production live clock for its greeting and
handshake acknowledgement, and every fetch keeps the live fetch clock. Only the
recovery waits and the replacement greeting deadlines read the supplied clock,
so a check can release each retry and each replacement's deadline exactly. It is
not part of the supported end-user API. -/
def startWithRecoveryClock (config : Config) (recoveryClock : RecoveryClock) :
    LeanIn.Task.EAsync ClientError Client :=
  startInternal config none (some recoveryClock)

end Testing

end Client

end Nats.Transport.LeanIn
