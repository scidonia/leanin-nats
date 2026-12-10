/-
  The TCP transport's client: the read loop, the effect executor, the reconnect
  manager, and the commands a caller drives.

  The core is a pure machine.  This module supplies what it deliberately lacks:
  a socket, a thread that reads it, a clock that schedules retries, the
  plaintext greeting deadline and heartbeats, and a place for its effects to
  land.  One client owns one
  `Nats.Client.Session`, at most one `Nats.Transport.TCP.Channel`, and the
  outbound state a recovery keeps: the bounded pending publish writer, the
  retry attempt count, the latest unread lifecycle event and the heartbeat
  generation.

  ## The public handle

  `Client` and `Subscription` are operation records.  The engine, mutexes,
  channels, promises, reader task, clock and reconnect state live in a private
  implementation captured by those operations, so a caller can invoke the
  supported commands but cannot inspect or replace the representation.

  ## Lifecycle

  A lost established connection is not a terminal close.  The read loop, a
  failed write, a stale heartbeat or a malformed inbound remainder records the
  cause, resets only the connection-local state (`Session.onLoss`) and leaves
  the reader to retry.  Each retry waits the configured fixed wait plus a
  carrier-specific jitter sample, dials the configured endpoint with the
  existing per-attempt timeout, answers the fresh `INFO`, replays the current
  subscription table, drains buffered publishes and then writes queued flush
  `PING`s.  Whether a loss or a failed start is retried, which attempt comes
  next, how long a retry waits, and the order a replacement replays retained
  state are `Nats.Client.Recovery`'s decisions; this adapter supplies the
  socket, the jitter sample and the effects those decisions name.  Lifecycle is
  reported separately from message events through
  `nextReconnectEvent?`, which pops at most one latest event; unread events
  coalesce into that slot rather than stalling retries.  Exhaustion is one
  terminal `.closed` with `ClientError.noServers` and the attempt count.

  ## Heartbeat

  After each successful handshake the interval timer starts.  Each firing
  advances the core's missed-PONG count; within the allowance it writes a
  heartbeat `PING`, and past it the connection is stale and enters the same
  recovery path with `ClientError.staleConnection`.  `pingIntervalMs = 0`
  starts no timer and `maxPingsOut = 0` selects the default two.  Connection
  loss stops the timer and the replacement handshake restarts it from its own
  interval.  With a positive `pingIntervalMs`, a replacement's `.reconnected`
  is published only after the new heartbeat timer's first wait has registered.
  With `pingIntervalMs = 0`, no timer is created and the registration
  acknowledgement resolves immediately, so `.reconnected` is published as
  before.  A heartbeat that cannot create or observe its clock wait ends the
  client with a typed `.transport` failure; so does a replacement heartbeat
  whose registration fails or is dropped, and no `.reconnected` is published.

  ## What ends the client

  The core's `closed` effect, a caller's close, retry exhaustion and a heartbeat
  scheduling failure are the terminal paths.  They settle every pending
  request, fail every flush waiter with `nats: connection closed`, close the
  mailboxes and event channel, publish the terminal reconnect event, resolve
  `waitClosedDetailed`'s promise and wake any retry wait.  A caller's `drain`
  while reconnecting closes the client and reports `nats: connection
  reconnecting` rather than pretending the drain completed.
-/
import NatsTransport.Channel
import NatsTransport.CoalescedEventCounter
import NatsTransport.TLS
import Nats.Client
import Nats.Client.Recovery
import Nats.JetStream.Fetch.Json
import Nats.JetStream.Fetch.Receive
import Std.Async.Basic
import Std.Async.Select
import Std.Sync.Channel
import Std.Async.Timer

namespace Nats
namespace Transport
namespace TCP

open Std
open Std.Async

/-- What a client needs to reach a server and how it should recover.

The credential and the signer are the core's own values: this package chooses
the socket, not the authentication.  `inboxId` is the caller-supplied token the
core builds each request's reply inbox from (`INBOX.<inboxId>.<counter>`).
`connectTimeoutMs` bounds the wait for each attempt's greeting — initial or
replacement — so a server that accepts a connection and never speaks cannot
hang an attempt.  The reconnect fields mirror Go v1.56.0's defaults, and the
heartbeat fields its `PingInterval`/`MaxPingsOut` policy. -/
structure Config where
  /-- The host to connect to. -/
  host : String := "127.0.0.1"
  /-- The port to connect to. -/
  port : UInt16 := 4222
  /-- The largest buffer one read asks the socket for. -/
  readSize : Nat := 65536
  /-- The credential `CONNECT` carries, when there is one. -/
  credential : Option Nats.Connection.Credential := none
  /-- The signer that answers the greeting's nonce. -/
  signer : Nats.Auth.Signer := Nats.Connection.noSigner
  /-- The token the core builds request inboxes from. -/
  inboxId : String := "transport"
  /-- How long one connection attempt may wait for the server's `INFO`. -/
  connectTimeoutMs : Nat := 5000
  /-- How to reach the server over TLS.

  `none` is the plaintext carrier.  `some config` selects verified TLS on the
  same socket, after the server's plaintext `INFO`; the caller's `host` is the
  name the certificate must carry, and `config.caFile` adds a private authority
  to the system roots.  There is no setting that skips verification. -/
  tls : Option Nats.Transport.TLS.Config := none
  /-- Whether an established-session loss is retried.  Default true. -/
  allowReconnect : Bool := true
  /-- Whether a retry-eligible initial connection failure is retried instead
  of returned.  Default false: the ordinary `start` blocks through the first
  handshake.  A no-credential `INFO auth_required` refusal is terminal. -/
  retryOnFailedConnect : Bool := false
  /-- The retry budget for one outage.  Negative means unlimited; `0` makes no
  attempt; the default is Go's 60. -/
  maxReconnect : Int := 60
  /-- The fixed wait before each retry, in milliseconds. -/
  reconnectWaitMs : Nat := 2000
  /-- The plaintext jitter bound, in milliseconds; a sample below it is added
  to the fixed wait. -/
  reconnectJitterMs : Nat := 100
  /-- The TLS jitter bound, in milliseconds. -/
  reconnectJitterTlsMs : Nat := 1000
  /-- The reconnect publish threshold in serialized wire bytes.  It is Go's
  pre-append threshold: a command is refused when the pending count is already
  at or above it, and an admitted command is appended whole. -/
  reconnectBufferBytes : Nat := 8 * 1024 * 1024
  /-- The name reported in `CONNECT` as `name`. -/
  clientName : String := ""
  /-- The periodic heartbeat interval in milliseconds; `0` disables heartbeats. -/
  pingIntervalMs : Nat := 120000
  /-- The unanswered-PING allowance; `0` selects the default two. -/
  maxPingsOut : Nat := 2

/-- Why a client operation produced no result.

The cases name distinct repairs.  `handshake` is the core's refusal of the
server's greeting.  `command` is the session's refusal of a caller command.
`subject` is the service's refusal of a subject it cannot route.  `connect` is
the TCP connection itself never appearing.  `tls` is the verified TLS layer's
failure.  `transport` is a client that ended or a connection that was lost under
the operation, with the cause.  `fetchRequest` is a pull request refused before
anything was sent.  The reconnect cases are the pinned Go errors: a stale
heartbeat, the final no-server exhaustion, a drain during reconnect, an
in-flight flush lost to the connection, and the bounded offline writer's
overflow. -/
inductive ClientError where
  /-- The server's greeting asked for something the client cannot supply. -/
  | handshake (error : Nats.Client.Session.ConnectError)
  /-- The session refused the command. -/
  | command (error : Nats.Client.Session.CommandError)
  /-- The service refused a subject the exact-key lookup cannot match. -/
  | subject (subject : String)
  /-- The TCP connection could not be established. -/
  | connect (message : String)
  /-- The verified TLS connection or stream failed. -/
  | tls (error : Nats.Transport.TLS.Error)
  /-- The client ended under the operation, with this cause. -/
  | transport (message : String)
  /-- The pull request was refused before anything was sent. -/
  | fetchRequest (message : String)
  /-- The heartbeat allowance was exceeded. -/
  | staleConnection
  /-- The configured endpoint's retry budget was exhausted. -/
  | noServers
  /-- A drain was asked for while the client was reconnecting. -/
  | reconnecting
  /-- A flush that was in flight when its connection was lost; not re-armed. -/
  | flushConnectionClosed
  /-- The reconnect publish buffer was already at or above its threshold. -/
  | reconnectBufferExceeded
  /-- The subscription handle is no longer live. -/
  | badSubscription
  deriving Repr, BEq, DecidableEq

/-- A `ClientError` in words, using Go's exact public text for the reconnect
cases. -/
def ClientError.message : ClientError → String
  | .handshake .tlsRequired =>
    "the server requires TLS, but TLS is not configured for this client"
  | .handshake .authRequired =>
    "the server requires authentication and no credential was supplied"
  | .handshake (.credential reason) =>
    s!"the credential could not be bound: {reason}"
  | .command error =>
    s!"the session refused the command: {repr error}"
  | .subject key =>
    s!"{key} is not an exact subject key; only exact keys are accepted"
  | .connect message => message
  | .tls error =>
    match error with
    | .connect message => s!"the TLS connection was refused: {message}"
    | .timeout => "the TLS handshake did not complete within its deadline"
    | .io message => s!"the TLS stream failed: {message}"
  | .transport message => message
  | .fetchRequest message => message
  | .staleConnection => "nats: stale connection"
  | .noServers => "nats: no servers available for connection"
  | .reconnecting => "nats: connection reconnecting"
  | .flushConnectionClosed => "nats: connection closed"
  | .reconnectBufferExceeded => "nats: outbound buffer limit exceeded"
  | .badSubscription => "nats: invalid subscription"

instance : ToString ClientError where
  toString := ClientError.message

/-- What happened to a client's connection, as the lifecycle stream reports it.

`.reconnecting` names the one-based attempt that is about to be made and the
failure that triggered it.  `.reconnected` says a replacement handshake and
replay completed.  `.closed` is terminal: `none` for the caller's clean close,
`some cause` for a terminal failure, with the outage's attempt count.  There is
no separate `.exhausted` value; retry exhaustion is `.closed` with
`ClientError.noServers`. -/
inductive ReconnectStatus where
  /-- Retry attempt `attempt` is about to be made, after `cause`. -/
  | reconnecting (attempt : Nat) (cause : ClientError)
  /-- A replacement connection completed its handshake and replay.  With a
  positive `pingIntervalMs` it is reported only after the replacement
  heartbeat's first wait has registered; with `pingIntervalMs = 0` no timer is
  created and the acknowledgement resolves immediately, so it is reported as
  before. -/
  | reconnected
  /-- The client ended, with the terminal cause when there was one. -/
  | closed (cause : Option ClientError) (attempts : Nat)
  deriving Repr, BEq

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
  deriving Repr, BEq

/-- One client subscription: its subject and sid metadata and the operations the
caller uses to take messages.

The mailbox itself is private; `next` blocks, `nextSelector` participates in a
race, and `tryNext` takes an available message without waiting. -/
structure Subscription where
  private mk ::
  /-- The subject this subscription was made on. -/
  subject : String
  /-- The subscription id the session allocated. -/
  sid : String
  /-- Take the next message, or `none` once the client has ended. -/
  nextCore : IO (Option Nats.Msg)
  /-- A selector over the mailbox, for racing a delivery against a deadline. -/
  nextSelectorCore : Selector (Option Nats.Msg)
  /-- Take an already-handed-over message without waiting. -/
  tryNextCore : IO (Option Nats.Msg)
  /-- Set the finite server-delivery limit for this subscription. -/
  autoUnsubscribeCore : Nat → IO (Except ClientError Unit)

/-- The next message for this subscription, or `none` once the client has ended
and the messages already handed over have been taken. -/
def Subscription.next (subscription : Subscription) : IO (Option Nats.Msg) :=
  subscription.nextCore

/-- A selector over this subscription's mailbox.

The selector keeps the message it delivered when the surrounding race goes to
another source, exactly as the channel's own selector does. -/
def Subscription.nextSelector (subscription : Subscription) :
    Selector (Option Nats.Msg) :=
  subscription.nextSelectorCore

/-- Take a message already in this subscription's mailbox, without waiting.
`none` means nothing is available now; the client's end closes the mailbox. -/
def Subscription.tryNext (subscription : Subscription) : IO (Option Nats.Msg) :=
  subscription.tryNextCore

/-- Set the server-side finite delivery limit for this subscription. -/
def Subscription.autoUnsubscribe (subscription : Subscription) (maxMsgs : Nat) :
    IO (Except ClientError Unit) :=
  subscription.autoUnsubscribeCore maxMsgs

/-- One request instance's settlement channel. -/
private structure Waiter where
  handle : Nat
  channel : Std.CloseableChannel.Sync Nats.RequestResult

/-- One flush waiting for its acknowledgement. -/
private structure FlushWaiter where
  id : Nat
  channel : Std.CloseableChannel.Sync (Except ClientError Unit)

/-- One client subscription's mailbox, as the effect executor finds it by sid. -/
private structure Mailbox where
  sid : String
  channel : Std.CloseableChannel.Sync Nats.Msg

/-! ## The test-only clock

`Client.Testing` is the construction seam a check uses to drive fetch deadlines,
retry waits and heartbeat intervals without reading a wall clock.  It is not
part of the supported end-user API: ordinary callers construct clients with
`start`, which stores `FetchClock.system`. -/

namespace Client.Testing

/-- The clock a client reads and waits on for local deadlines, retry waits and
heartbeat intervals.

`nowMs` is a monotonic millisecond reading; `waitUntil target` starts a wait
whose selector is ready once that absolute time is reached; `jitterBelow bound`
samples a reconnect jitter below `bound`.  The default sample is derived from
the monotonic clock so production carries a carrier-specific jitter without a
second scheduling API; a check supplies a scripted sample instead. -/
structure FetchClock where
  /-- The current monotonic time, in milliseconds. -/
  nowMs : IO Nat
  /-- A wait that becomes ready once the absolute time `target` is reached. -/
  waitUntil : Nat → IO (Selector Unit)
  /-- A sample below the bound, for reconnect jitter. -/
  jitterBelow : Nat → IO Nat := fun bound => do
    if bound == 0 then
      return 0
    else
      return (← IO.monoMsNow) % bound

/-- The system clock: `IO.monoMsNow` and a selector that sleeps for the time left
before its deadline.

The timer is created by the wait and stays referenced by the selector it returns
for the whole race, so a wait that loses to a delivery is cancelled with its
timer instead of being left behind. -/
def FetchClock.system : FetchClock :=
  { nowMs := IO.monoMsNow
    waitUntil := fun deadline => Async.block do
      let now ← IO.monoMsNow
      let remaining := if deadline ≤ now then 0 else deadline - now
      let timer ← Sleep.mk (Std.Time.Millisecond.Offset.ofNat remaining)
      return Sleep.selector timer }

/-- A wrapper around the read action of one connection.

The reader hands it the connection's real `Channel.read?` action; the start
seam first offers the greeting the handshake consumed, so an adapter that tracks
the connection sees where the handshake ended.  A check uses it to control how
one connection's bytes are delivered without changing the client's read, parser
or reconnect logic. -/
abbrev ConnectionReadAdapter := IO (Option ByteArray) → IO (Option ByteArray)

/-- A wrapper around the carrier's write action.

The real write is handed in as the wrapper's argument, so a check that wants one
write to fail delegates every other write and fails the one it targets; the
carrier's replacement handshake and buffered replay then still reach the peer.
The write is the effect executor's alone, so a check can control how a carrier
accepts bytes without changing the client's session, read loop or recovery
logic. -/
abbrev WriterAdapter :=
  (Channel → ByteArray → IO Unit) → Channel → ByteArray → IO Unit

end Client.Testing

open Client.Testing

/-- Everything the transport keeps beside the session, under the client's one
mutex.

`channel` is absent while a retry is in progress; `pending` is the bounded
writer's serialized bytes, in submission order; `eventSlot` is the single
latest unread lifecycle event; `lossPending` is a cause the effect executor
observed and the caller must turn into a recovery after releasing the lock. -/
private structure Engine where
  /-- The core session. -/
  session : Nats.Client.Session.State
  /-- The configuration this client was built from. -/
  config : Config
  /-- The current carrier, when one is connected. -/
  channel : Option Channel := none
  /-- The subscriptions' mailboxes, by sid. -/
  mailboxes : List Mailbox := []
  /-- The request instances a caller is waiting on. -/
  requests : List Waiter := []
  /-- The flushes waiting for their acknowledgement. -/
  flushes : List FlushWaiter := []
  /-- Whether the client has ended. -/
  closed : Bool := false
  /-- The typed cause latched at the end; `none` is a clean close. -/
  causeDetailed : Option ClientError := none
  /-- The verified TLS failure that ended the client, when one did. -/
  tlsFailure : Option Nats.Transport.TLS.Error := none
  /-- The token request inboxes are built from. -/
  inboxId : String := "transport"
  /-- How many fetch reply inboxes this client has handed out. -/
  fetchCounter : Nat := 0
  /-- The clock local deadlines, retry waits and heartbeats read. -/
  fetchClock : FetchClock := .system
  /-- Whether the next fetch-inbox withdrawal reports a refusal. -/
  fetchUnsubscribeFailure : Bool := false
  /-- Whether a replacement connection is being attempted. -/
  reconnecting : Bool := false
  /-- The one-based attempt announced for the current outage. -/
  attempt : Nat := 0
  /-- Serialized bytes waiting for a connection, in submission order. -/
  pending : ByteArray := ByteArray.empty
  /-- The single latest unread lifecycle event. -/
  eventSlot : Option ReconnectEvent := none
  /-- The generation of the current heartbeat timer. -/
  heartbeatGeneration : Nat := 0
  /-- A cause the effect executor observed; the reader starts recovery for it. -/
  lossPending : Option ClientError := none

/-- The private implementation captured by the public operation records. -/
private structure Impl where
  /-- The session and everything beside it. -/
  engine : Std.Mutex Engine
  /-- The recoverable message events the session reported. -/
  events : Std.CloseableChannel.Sync Nats.Event
  /-- Closed when the client ends, so waiting timers and retries stop. -/
  stop : Std.CloseableChannel.Sync Unit
  /-- Resolves once the initial handshake is on the wire, or with its refusal. -/
  ready : IO.Promise (Except ClientError Unit)
  /-- Resolves with the typed terminal cause. -/
  done : IO.Promise (Option ClientError)
  /-- The current read/recovery loop task. -/
  reader : IO.Ref (Option (Task (Except IO.Error Unit)))
  /-- The current heartbeat task. -/
  heartbeat : IO.Ref (Option (Task (Except IO.Error Unit)))
  /-- Arm the next fetch-inbox withdrawal's injected refusal. -/
  armFetchFailure : IO Unit
  /-- The carrier write the effect executor uses. -/
  write : Channel → ByteArray → IO Unit

/-- A connected NATS client over the configured TCP endpoint.

The value is an operation record: every supported command is a closure over the
private implementation, and the mutable state stays inside this module. -/
structure Client where
  private mk ::
  publishCore : String → ByteArray → Option Nats.Headers.HeaderBlock →
    IO (Except ClientError Unit)
  publishWithReplyCore : String → String → ByteArray → IO (Except ClientError Unit)
  subscribeCore : String → Nats.Options → IO (Except ClientError Subscription)
  subscribeWithQueueCore : String → String → Nats.Options →
    IO (Except ClientError Subscription)
  unsubscribeCore : Subscription → IO (Except ClientError Unit)
  requestCore : String → ByteArray → Nat → Option Nats.Headers.HeaderBlock →
    IO (Except ClientError Nats.RequestResult)
  fetchCore : String → String → Nats.JetStream.Fetch.FetchRequest → Nat →
    IO (Except ClientError Nats.JetStream.Fetch.Batch)
  flushCore : Nat → IO (Except ClientError Unit)
  drainCore : Nat → IO (Except ClientError Unit)
  closeCore : IO (Except ClientError Unit)
  nextEventCore : IO (Option Nats.Event)
  waitClosedDetailedCore : IO (Option ClientError)
  waitClosedCore : IO (Option String)
  pollClosedDetailedCore : IO (Option (Option ClientError))
  nextReconnectEventCore : IO (Option ReconnectEvent)

/-! ## Transitions and execution -/

/-- Run an action and keep its error as a value. -/
private def attempt (action : IO α) : IO (Except IO.Error α) :=
  try
    return .ok (← action)
  catch error =>
    return .error error

/-- Add one observation to the single latest-event slot, folding the event it
replaces into the coalescing count.

Publishing never waits for a reader: the slot holds at most one event, the
replaced event's count plus one is propagated, and saturation sets the overflow
flag. -/
private def pushEvent (engine : Engine) (status : ReconnectStatus) : Engine :=
  match engine.eventSlot with
  | none => { engine with eventSlot := some { status } }
  | some previous =>
    let counter :=
      ({ count := previous.coalescedEvents, overflow := previous.coalescedOverflow } :
        CoalescedEventCounter).increment
    let event :=
      { status, coalescedEvents := counter.count, coalescedOverflow := counter.overflow }
    { engine with eventSlot := some event }

/-- The typed cause a core close text maps to.  A missed heartbeat is its own
public error; every other cause is a transport close carrying the text. -/
private def typedCause (cause : Option String) : Option ClientError :=
  match cause with
  | none => none
  | some text =>
    if text == Nats.Connection.staleCause then some .staleConnection
    else some (.transport text)

/-- Shut the current carrier down, reporting a shutdown that fails.

The connection is already over and the caller has been told why, so a shutdown
error is reported once and does not replace that reason. -/
private def shutdownChannel (channel : Option Channel) : IO Unit := do
  match channel with
  | none => pure ()
  | some channel =>
    match ← attempt (Channel.close channel) with
    | .ok () => pure ()
    | .error error =>
      IO.eprintln s!"Nats transport: shutting the socket down failed: {error}"

/-- End the engine with this typed cause: settle requests, fail flush waiters,
close mailboxes and the event channel, publish the terminal lifecycle event and
resolve the client's promises.

Only the first end has an effect.  Values already queued in a mailbox stay
receivable; a subscription's `next` returns them and then `none`. -/
private def endEngine (impl : Impl) (engine : Engine) (cause : Option ClientError) :
    IO Engine := do
  if engine.closed then
    return engine
  shutdownChannel engine.channel
  for waiter in engine.requests do
    Std.CloseableChannel.Sync.send waiter.channel
      (.error (.closed (cause.map ClientError.message)))
    Std.CloseableChannel.Sync.close waiter.channel
  let flushFailure : ClientError :=
    match engine.tlsFailure with
    | some failure => .tls failure
    | none => .flushConnectionClosed
  for flush in engine.flushes do
    Std.CloseableChannel.Sync.send flush.channel (.error flushFailure)
    Std.CloseableChannel.Sync.close flush.channel
  for mailbox in engine.mailboxes do
    Std.CloseableChannel.Sync.close mailbox.channel
  Std.CloseableChannel.Sync.close impl.events
  Std.CloseableChannel.Sync.close impl.stop
  let terminalCause :=
    match cause with
    | some error => some error
    | none =>
      match engine.tlsFailure with
      | some failure => some (.tls failure)
      | none => none
  let engine := { engine with closed := true }
  let engine := { engine with causeDetailed := terminalCause }
  let engine := { engine with requests := [] }
  let engine := { engine with flushes := [] }
  let engine := { engine with reconnecting := false }
  let engine := { engine with lossPending := none }
  let engine := pushEvent engine (.closed terminalCause engine.attempt)
  IO.Promise.resolve terminalCause impl.done
  if !(← impl.ready.isResolved) then
    IO.Promise.resolve
      (.error (.transport
        (terminalCause.getD (.transport "the connection ended before the handshake completed")).message))
      impl.ready
  return engine

/-- Answer every flush whose `PONG` consumed its entry, and keep the rest.

The core's ordered purpose queue drops a flush entry when its `PONG` arrives;
only `.flush id` heads produce an acknowledgement, so a flush still in the
projection is still waiting. -/
private def resolveFlushes (engine : Engine) : IO Engine := do
  let pending := engine.session.connection.pendingFlushes
  for flush in engine.flushes do
    if !pending.contains flush.id then
      Std.CloseableChannel.Sync.send flush.channel (.ok ())
  return { engine with flushes := engine.flushes.filter (fun flush => pending.contains flush.id) }

/-- How an effect list stopped being carried out. -/
private inductive EffectStop where
  /-- Every effect was carried out. -/
  | done
  /-- The session or client ended. -/
  | ended
  /-- The carrier was lost; recovery is pending. -/
  | lost

/-- Carry out one session effect list in order, stopping at an end or a loss.

A send goes to the current carrier; a buffered command joins the pending writer;
a delivery goes to its mailbox; a settlement resolves its request; a flush
close fails its waiter; an event goes to the event channel; a close ends the
engine.  A write failure records the typed cause and marks the carrier lost,
which the caller turns into recovery after releasing the lock. -/
private partial def runEffects (impl : Impl) (engine : Engine) :
    List Nats.Client.Session.Effect → IO (Engine × EffectStop)
  | [] => return (engine, .done)
  | effect :: rest =>
    if engine.closed then
      return (engine, .ended)
    else
      match effect with
      | .send bytes => do
        match engine.channel with
        | none =>
          -- A connected-only send cannot appear on the offline path; keeping it
          -- in the bounded writer preserves the session's order without
          -- pretending it reached a dead socket.
          let engine := { engine with pending := engine.pending ++ bytes }
          runEffects impl engine rest
        | some channel =>
          match ← attempt (impl.write channel bytes) with
          | .ok () => runEffects impl engine rest
          | .error error => do
            let recorded ← Channel.recordedTlsFailure channel
            let cause :=
              match recorded with
              | some failure => ClientError.tls failure
              | none => .transport s!"writing to the server failed: {error}"
            let engine :=
              match recorded with
              | some failure => { engine with tlsFailure := some failure }
              | none => engine
            return ({ engine with lossPending := some cause }, .lost)
      | .buffer bytes =>
        runEffects impl { engine with pending := engine.pending ++ bytes } rest
      | .deliver sid msg => do
        match engine.mailboxes.find? (fun mailbox => mailbox.sid == sid) with
        | none =>
          throw (IO.userError
            s!"the session delivered to subscription id {repr sid}, which has no mailbox")
        | some mailbox => do
          Std.CloseableChannel.Sync.send mailbox.channel msg
          runEffects impl engine rest
      | .event event => do
        Std.CloseableChannel.Sync.send impl.events event
        runEffects impl engine rest
      | .settle settlement => do
        match engine.requests.find? (fun waiter => waiter.handle == settlement.handle) with
        | none =>
          throw (IO.userError
            s!"the session settled request handle {settlement.handle}, which nobody waits on")
        | some waiter => do
          Std.CloseableChannel.Sync.send waiter.channel settlement.result
          let remaining := engine.requests.filter
            (fun other => other.handle != settlement.handle)
          runEffects impl { engine with requests := remaining } rest
      | .flushClosed id => do
        match engine.flushes.find? (fun flush => flush.id == id) with
        | none => runEffects impl engine rest
        | some flush => do
          let error :=
            match engine.tlsFailure with
            | some failure => ClientError.tls failure
            | none => .flushConnectionClosed
          Std.CloseableChannel.Sync.send flush.channel (.error error)
          Std.CloseableChannel.Sync.close flush.channel
          runEffects impl
            { engine with flushes := engine.flushes.filter (fun other => other.id != id) }
            rest
      | .reconnect cause =>
        let cause :=
          if cause == Nats.Connection.staleCause then ClientError.staleConnection
          else .transport cause
        return ({ engine with lossPending := some cause }, .lost)
      | .closed cause => do
        let engine ← endEngine impl engine (typedCause cause)
        return (engine, .ended)

/-- Drain one subscription's queue into its mailbox, repeatedly, until empty. -/
private partial def drainSid (impl : Impl) (engine : Engine) (sid : String) : IO Engine := do
  if engine.closed then
    return engine
  let (session, effects) := Nats.Client.Session.dequeueInto engine.session sid
  if effects.isEmpty then
    return engine
  else
    let (engine, stop) ← runEffects impl { engine with session } effects
    match stop with
    | .done => drainSid impl engine sid
    | _ => return engine

/-- Drain every client subscription's queue, in subscription order. -/
private def drainInterests (impl : Impl) (engine : Engine) : IO Engine := do
  let sids := engine.session.interests.map (fun interest => interest.subscription.sid)
  let mut engine := engine
  for sid in sids do
    engine ← drainSid impl engine sid
  return engine

/-- Close the mailbox of a retired protocol SID once its accepted queue prefix
has been drained into that mailbox. -/
private def closeRetiredMailboxes (engine : Engine) : IO Engine := do
  if engine.closed then
    return engine
  let mut engine := engine
  for interest in engine.session.interests do
    if interest.retired && interest.subscription.queue.isEmpty then
      match engine.mailboxes.find? (fun mailbox => mailbox.sid == interest.subscription.sid) with
      | none => pure ()
      | some mailbox =>
        Std.CloseableChannel.Sync.close mailbox.channel
        engine :=
          { engine with
              session :=
                Nats.Client.Session.reclaimRetiredInterest engine.session
                  interest.subscription.sid
              mailboxes := engine.mailboxes.filter
                (fun other => other.sid != interest.subscription.sid) }
  return engine

/-- Finish a transition: run its effects, drain the queues, resolve settled
flushes and report readiness once a handshake has actually been written.

The second component is the cause the effect list itself recorded when it lost
the carrier: the executor's already-derived typed error, which the caller may
report to the command that drove the effects.  The engine keeps that cause in
`lossPending` for recovery either way. -/
private def settleEffectsWithLoss (impl : Impl) (engine : Engine)
    (effects : List Nats.Client.Session.Effect) : IO (Engine × Option ClientError) := do
  let (engine, stop) ← runEffects impl engine effects
  match stop with
  | .ended => return (engine, none)
  | .done =>
    let engine ← drainInterests impl engine
    let engine ← closeRetiredMailboxes engine
    let engine ← resolveFlushes engine
    if engine.session.connection.phase == .connected && !(← impl.ready.isResolved) then
      IO.Promise.resolve (.ok ()) impl.ready
    return (engine, none)
  | .lost =>
    let engine ← drainInterests impl engine
    let engine ← closeRetiredMailboxes engine
    return (engine, engine.lossPending)

/-- Finish a transition, discarding the cause of a loss the effect list
recorded; recovery reads it from the engine's `lossPending`. -/
private def settleEffects (impl : Impl) (engine : Engine)
    (effects : List Nats.Client.Session.Effect) : IO Engine := do
  let (engine, _) ← settleEffectsWithLoss impl engine effects
  return engine

/-! ## Waiting and dialling -/

/-- Race an already-created wait selector against the client's stop; `true`
when the client ended first. -/
private def waitSelectorOrStop (impl : Impl) (wait : Selector Unit) : IO Bool :=
  Async.block do
    let expiring : Selectable Bool :=
      { selector := wait, cont := fun () => pure false }
    let stopping : Selectable Bool :=
      { selector := Std.CloseableChannel.recvSelector impl.stop
        cont := fun _ => pure true }
    Selectable.one #[expiring, stopping]

/-- Wait until an absolute clock time, or return `true` when the client ends. -/
private def waitUntilOrStop (impl : Impl) (clock : FetchClock) (target : Nat) :
    IO Bool := do
  waitSelectorOrStop impl (← clock.waitUntil target)

/-- Dial the configured endpoint and read its plaintext greeting, upgrading the
same socket to verified TLS when configured.

`Channel.connectWithin` bounds the TCP establishment by `connectTimeoutMs`, and
once it succeeds the greeting phase gets its own `connectTimeoutMs` deadline, so
the two stages are bounded separately and a combined attempt can exceed one
timeout.  The plaintext preface reads and waits on the client's clock, so a check
can drive its deadline without a wall clock; the TLS greeting keeps the
monotonic clock.  A failed attempt closes whatever socket it opened.  A greeting
read keeps the raw `INFO` bytes so the caller can feed them to the session only
after the carrier is settled. -/
private def dialect (config : Config) (clock : FetchClock) :
    IO (Except ClientError (Channel × ByteArray)) := do
  let connected ← attempt
    (Channel.connectWithin config.host config.port config.connectTimeoutMs config.readSize)
  let channel ← match connected with
    | .ok channel => pure channel
    | .error error =>
      return .error (.connect s!"connecting to {config.host}:{config.port} failed: {error}")
  match config.tls with
  | none =>
    let now ← clock.nowMs
    let deadline := now + config.connectTimeoutMs
    match ← Channel.readPreface channel clock.nowMs clock.waitUntil deadline
        config.connectTimeoutMs with
    | .error message =>
      let _ ← attempt (Channel.close channel)
      return .error (.transport message)
    | .ok (greeting, tail) =>
      -- The tail is plaintext protocol bytes after INFO; a plaintext carrier
      -- feeds them to the session with the greeting instead of dropping them.
      return .ok (channel, greeting ++ tail)
  | some tlsConfig =>
    let deadline ← Nats.Transport.TLS.deadlineIn config.connectTimeoutMs
    match ← Channel.readGreeting channel deadline config.connectTimeoutMs with
    | .error message =>
      let _ ← attempt (Channel.close channel)
      return .error (.transport message)
    | .ok greeting =>
      let now ← Nats.Transport.TLS.nowMs
      let remaining := if deadline ≤ now then 0 else deadline - now
      match ← Channel.upgradeTls channel config.host remaining tlsConfig with
      | .error error =>
        let _ ← attempt (Channel.close channel)
        return .error (.tls error)
      | .ok () => return .ok (channel, greeting)

/-- The start of the session a client is built around. -/
private def initialSession (config : Config) : Nats.Client.Session.State :=
  { connection :=
      { Nats.Connection.start config.credential config.signer config.clientName with
          carrierTlsEstablished := config.tls.isSome } }

/-! ## The shared recovery policy -/

/-- The shared policy configuration this client's reconnect fields select.

Whether a loss or a failed start is retried, which attempt comes next, how long
a retry waits and the order a replacement replays retained state are
`Nats.Client.Recovery`'s decisions; this structure only carries the caller's
values to them. -/
private def recoveryConfig (config : Config) : Nats.Client.Recovery.Config :=
  { allowReconnect := config.allowReconnect
    retryOnFailedConnect := config.retryOnFailedConnect
    maxReconnect := config.maxReconnect
    reconnectWaitMs := config.reconnectWaitMs
    reconnectJitterMs := config.reconnectJitterMs
    reconnectJitterTlsMs := config.reconnectJitterTlsMs
    reconnectBufferBytes := config.reconnectBufferBytes }

/-- Whether a failed initial attempt is retry-eligible.

A greeting that demands a credential none was supplied for is the one refusal a
retry cannot repair; every other start failure keeps its own retry-eligible
classification.  The shared policy still requires `retryOnFailedConnect` and a
non-empty budget. -/
private def retryEligible : ClientError → Bool
  | .handshake .authRequired => false
  | _ => true

/-! ## Retry accounting -/

/-- Record a failed attempt through the shared policy and either announce the
next one or end with the final `noServers` cause.  Returns whether another
attempt should run.

`attemptsMade` is both the count the policy reads and the attempt a terminal
event reports, so the announced attempt, the budget check and the final attempt
count come from one decision. -/
private def attemptFailed (impl : Impl) (attemptsMade : Nat) (cause : ClientError) :
    IO Bool := do
  impl.engine.atomically do
    let engine ← get
    if engine.closed || !engine.reconnecting then
      return false
    else
      let engine := { engine with attempt := attemptsMade }
      match Nats.Client.Recovery.attemptFailed (recoveryConfig engine.config) attemptsMade with
      | .exhausted =>
        let engine ← endEngine impl engine (some .noServers)
        set engine
        return false
      | .retry attempt =>
        let engine := { engine with attempt }
        let engine := pushEvent engine (.reconnecting attempt cause)
        set engine
        return true

/-! ## Recovery -/

/-- Apply the shared loss decision and prepare the same client for a
replacement at the configured endpoint.

`Nats.Client.Recovery.lossDecision` decides: a drain in progress ends as the
typed reconnecting close, `allowReconnect := false` ends with the loss's own
cause, an empty budget ends as `noServers`, and the remaining case enters
recovery.  The session keeps its interests, request instances and their
deadlines; only the connection-local state resets through `Session.onLoss`.
Each in-flight flush is reported through `flushClosed` and failed with `nats:
connection closed`; it is not re-armed.  The old carrier is shut down, which
wakes the reader so it enters recovery. -/
private def applyLossDecision (impl : Impl) (cause : ClientError) : IO Unit := do
  let oldChannel ← impl.engine.atomically do
    let engine ← get
    if engine.closed || engine.reconnecting then
      return none
    else
      let oldChannel := engine.channel
      let engine :=
        match cause with
        | .tls failure => { engine with tlsFailure := some failure }
        | _ => { engine with tlsFailure := none }
      match Nats.Client.Recovery.lossDecision
          (recoveryConfig engine.config) (engine.session.phase == .draining) with
      | .closeDraining =>
        let engine ← endEngine impl engine (some .reconnecting)
        set engine
        return oldChannel
      | .closeTerminal =>
        let engine ← endEngine impl engine (some cause)
        set engine
        return oldChannel
      | .closeNoServers =>
        let engine ← endEngine impl engine (some .noServers)
        set engine
        return oldChannel
      | .reconnect =>
        let loss := Nats.Client.Session.onLoss engine.session cause.message
        let effects := loss.effects.filter (fun effect =>
          match effect with
          | .reconnect _ => false
          | _ => true)
        let engine := { engine with session := loss.state }
        let engine := { engine with channel := none }
        let engine := { engine with reconnecting := true }
        let engine := { engine with attempt := 1 }
        let engine := { engine with pending := ByteArray.empty }
        let engine := { engine with lossPending := none }
        let engine := pushEvent engine (.reconnecting 1 cause)
        let (engine, _) ← runEffects impl engine effects
        let engine := { engine with tlsFailure := none }
        set engine
        return oldChannel
  shutdownChannel oldChannel

/-- Complete a replacement handshake: feed the fresh greeting, replay the
subscription table, write buffered publishes, then write the queued flush
`PING`s.  A failure at any step is an attempt failure the caller records.

The caller announces `.reconnected` once the replacement heartbeat's first
wait has registered.  With a positive `pingIntervalMs` that means the new timer
exists; with `pingIntervalMs = 0` no timer is created and the acknowledgement
resolves immediately, so `.reconnected` is published as before.  The initial
start publishes no lifecycle event. -/
private def completeHandshake (impl : Impl) (channel : Channel) (greeting : ByteArray) :
    IO (Except ClientError Unit) := do
  let result : Except ClientError Unit ← impl.engine.atomically do
    let engine ← get
    if engine.closed then
      return .error (.transport "the client ended before its replacement handshake")
    else
      let engine :=
        { engine with
            channel := some channel
            session :=
              { engine.session with
                  connection :=
                    { engine.session.connection with
                        carrierTlsEstablished := engine.config.tls.isSome } } }
      match Nats.Client.Session.feed engine.session greeting with
      | .error error => return .error (.handshake error)
      | .ok outcome =>
        let engine ← settleEffects impl { engine with session := outcome.state } outcome.effects
        if engine.closed || engine.lossPending.isSome then
          return .error (engine.causeDetailed.getD (.transport "the greeting ended the connection"))
        else if engine.session.connection.phase != .connected then
          return .error (.transport "the greeting did not complete the handshake")
        else
          let plan := Nats.Client.Recovery.replayPlan
            (!engine.pending.isEmpty)
            (!engine.session.connection.pendingPings.isEmpty)
          let mut engine := engine
          for step in plan do
            match step with
            | .replaySubscriptions =>
              match Nats.Client.Session.replayOnRecovery engine.session with
              | .error reason =>
                return .error (.transport reason)
              | .ok replay =>
                let next ←
                  settleEffects impl { engine with session := replay.state } replay.effects
                engine := next
                if engine.closed || engine.lossPending.isSome then
                  return .error
                    (engine.causeDetailed.getD (.transport "subscription replay failed"))
            | .writePendingPublishes =>
              -- The pending writer is cleared after the write attempt, so a
              -- command the peer may already have received is never replayed.
              match engine.channel with
              | none =>
                return .error (.transport "the replacement connection disappeared")
              | some channel =>
                let bytes := engine.pending
                let outcome ← attempt (Channel.write channel bytes)
                engine := { engine with pending := ByteArray.empty }
                match outcome with
                | .ok () => pure ()
                | .error error =>
                  return .error (.transport s!"writing buffered publishes failed: {error}")
            | .resendQueuedFlushes =>
              let resent := Nats.Client.Session.resendFlushesOnRecovery engine.session
              let next ←
                settleEffects impl { engine with session := resent.state } resent.effects
              engine := next
              if engine.closed || engine.lossPending.isSome then
                return .error
                  (engine.causeDetailed.getD (.transport "queued flush writes failed"))
          -- A sent CONNECT does not prove the replacement was authorized.
          -- Keep the one-retry marker until a later positive server response
          -- can clear it; otherwise a repeatedly refused credential would
          -- retry forever.
          set
            { engine with
                reconnecting := false
                attempt := 0
                tlsFailure := none
                lossPending := none }
          return .ok ()
  match result with
  | .ok () => return .ok ()
  | .error error =>
    -- A failed attempt detaches the carrier it used and shuts it down.  Its
    -- partial connection-local state is reset, while the subscription table,
    -- request trackers, credential and queued offline flushes survive for the
    -- next attempt; pending bytes survive unless the pending write was tried.
    impl.engine.atomically do
      let engine ← get
      if engine.closed then
        set { engine with channel := none }
      else
        set
          { engine with
              channel := none
              lossPending := none
              session :=
                { engine.session with
                    connection :=
                      { engine.session.connection with
                          phase := .awaitingInfo
                          policy := {}
                          buffer := Nats.Wire.Buffer.empty
                          carrierTlsEstablished := false
                          missedPings := 0 } } }
    shutdownChannel (some channel)
    return .error error

/-! ## Heartbeat -/

/-- End the client with a typed transport failure because its heartbeat could
not run.

A heartbeat's clock or wait failure is terminal: it is not a lost session to
retry. -/
private def endHeartbeatFailure (impl : Impl) (message : String) : IO Unit := do
  let cause := ClientError.transport message
  impl.engine.atomically do
    let engine ← get
    let engine ← endEngine impl engine (some cause)
    set engine

/-- Run one interval firing at the absolute `target`, then rearm unless the
client ended, lost its connection or a newer generation replaced this timer.

`registered`, when present, is this generation's first iteration and the
recovery path's acknowledgement: it resolves once the first wait has been
created on the clock, or with the reason it could not be.  Later iterations
need no acknowledgement.  A clock wait that cannot be created ends the client
with a typed transport failure. -/
private partial def heartbeatLoop (impl : Impl) (generation : Nat)
    (registered : Option (IO.Promise (Except ClientError Unit))) : IO Unit := do
  let engine ← impl.engine.atomically do
    let engine ← get
    return engine
  if engine.closed || engine.heartbeatGeneration != generation then
    match registered with
    | some promise =>
      IO.Promise.resolve
        (.error (.transport "the heartbeat timer was replaced before it registered"))
        promise
    | none => pure ()
    return
  let interval := engine.config.pingIntervalMs
  if interval == 0 then
    match registered with
    | some promise => IO.Promise.resolve (.ok ()) promise
    | none => pure ()
    return
  let clock := engine.fetchClock
  let wait ←
    match registered with
    | none =>
      match ← attempt (do
          let now ← clock.nowMs
          clock.waitUntil (now + interval)) with
      | .ok wait => pure wait
      | .error error =>
        endHeartbeatFailure impl s!"creating the heartbeat timer failed: {error}"
        return
    | some promise =>
      match ← attempt (do
          let now ← clock.nowMs
          let wait ← clock.waitUntil (now + interval)
          pure wait) with
      | .ok wait =>
        IO.Promise.resolve (.ok ()) promise
        pure wait
      | .error error =>
        let cause : ClientError :=
          .transport s!"registering the heartbeat timer failed: {error}"
        endHeartbeatFailure impl cause.message
        IO.Promise.resolve (.error cause) promise
        return
  if ← waitSelectorOrStop impl wait then
    return
  let (engine, rearm) ← impl.engine.atomically do
    let engine ← get
    if engine.closed || engine.heartbeatGeneration != generation
        || engine.session.connection.phase != .connected then
      return (engine, false)
    else
      let beating := Nats.Connection.heartbeat engine.session.connection engine.config.maxPingsOut
      let outcome := Nats.Client.Session.absorb engine.session beating none
      let engine ← settleEffects impl { engine with session := outcome.state } outcome.effects
      set engine
      return (engine, engine.lossPending.isNone && !engine.closed)
  if engine.lossPending.isSome then
    let cause := engine.lossPending.getD .staleConnection
    applyLossDecision impl cause
  else if rearm then
    heartbeatLoop impl generation none
  else
    pure ()

/-- The heartbeat task's body: an unexpected failure ends the client loudly
rather than disappearing into an unobserved task. -/
private def heartbeatBody (impl : Impl) (generation : Nat)
    (registered : Option (IO.Promise (Except ClientError Unit))) : IO Unit := do
  match ← attempt (heartbeatLoop impl generation registered) with
  | .ok () => pure ()
  | .error error =>
    let cause : ClientError := .transport s!"the heartbeat loop failed: {error}"
    endHeartbeatFailure impl cause.message
    match registered with
    | some promise =>
      if !(← promise.isResolved) then
        IO.Promise.resolve (.error cause) promise
    | none => pure ()

/-- Start a fresh heartbeat generation after a successful handshake.

Returns the registration acknowledgement for the new generation: it resolves
once the generation's first wait has been created on the clock, or with the
reason it could not be, in which case the client is ended with that typed
transport failure.  A zero interval starts no timer and acknowledges
immediately. -/
private def startHeartbeat (impl : Impl) :
    IO (IO.Promise (Except ClientError Unit)) := do
  let (generation, intervalIsZero) ← impl.engine.atomically do
    let engine ← get
    let generation := engine.heartbeatGeneration + 1
    set { engine with heartbeatGeneration := generation }
    return (generation, engine.config.pingIntervalMs == 0)
  let registered ←
    (IO.Promise.new : IO (IO.Promise (Except ClientError Unit)))
  if intervalIsZero then
    IO.Promise.resolve (.ok ()) registered
    return registered
  let task ← IO.asTask (heartbeatBody impl generation (some registered))
  impl.heartbeat.set (some task)
  return registered

/-! ## The read and recovery loop -/

/-- Read and recover until the client ends.

A lost established connection ends one iteration and the next one sees
`reconnecting`: it waits the retry delay, dials, completes the handshake and
returns to reading.  Retry exhaustion ends the client.  Complete frames before a
malformed remainder are applied and delivered before `applyLossDecision` runs,
which is what preserves a valid prefix across recovery.

`initialRead` wraps the reads of the one initial connection; it is retained
across recursive reads while that connection stays live and dropped on a loss
before recovery, so a replacement connection is always read directly. -/
private partial def readLoop (impl : Impl)
    (initialRead : Option ConnectionReadAdapter) : IO Unit := do
  let engine ← impl.engine.atomically do
    let engine ← get
    return engine
  if engine.closed then
    return
  else if engine.reconnecting then
    let policy := recoveryConfig engine.config
    if Nats.Client.Recovery.budgetExhausted policy 0 then
      impl.engine.atomically do
        let engine ← get
        if !engine.closed then
          let engine ← endEngine impl engine (some .noServers)
          set engine
      return
    let clock := engine.fetchClock
    let jitter ← clock.jitterBelow
      (Nats.Client.Recovery.jitterBound policy engine.config.tls.isSome)
    let now ← clock.nowMs
    if ← waitUntilOrStop impl clock
        (Nats.Client.Recovery.retryDeadline policy now jitter) then
      return
    let engine ← impl.engine.atomically do
      let engine ← get
      return engine
    if engine.closed || !engine.reconnecting then
      readLoop impl none
    else
      match ← dialect engine.config engine.fetchClock with
      | .error error =>
        let more ← attemptFailed impl engine.attempt error
        if more then readLoop impl none else pure ()
      | .ok (channel, greeting) =>
        match ← completeHandshake impl channel greeting with
        | .ok () =>
          let registered ← startHeartbeat impl
          match ← IO.wait registered.result? with
          | some (.ok ()) =>
            impl.engine.atomically do
              let engine ← get
              if !engine.closed && !engine.reconnecting then
                set (pushEvent engine .reconnected)
            readLoop impl none
          | some (.error error) =>
            endHeartbeatFailure impl
              s!"the replacement heartbeat did not register: {error.message}"
          | none =>
            endHeartbeatFailure impl
              "the replacement heartbeat registration was dropped"
        | .error error =>
          let engine ← impl.engine.atomically do
            let engine ← get
            return engine
          if engine.reconnecting && !engine.closed then
            let more ← attemptFailed impl engine.attempt error
            if more then readLoop impl none else pure ()
  else
    match engine.channel with
    | none => pure ()
    | some channel =>
      let rawRead := Channel.read? channel
      let read :=
        match initialRead with
        | none => rawRead
        | some adapter => adapter rawRead
      match ← attempt read with
      | .error error =>
        let recorded ← Channel.recordedTlsFailure channel
        let cause :=
          match recorded with
          | some failure => ClientError.tls failure
          | none => .transport s!"reading from the server failed: {error}"
        applyLossDecision impl cause
        readLoop impl none
      | .ok none =>
        let recorded ← Channel.recordedTlsFailure channel
        let cause :=
          match recorded with
          | some failure => ClientError.tls failure
          | none => .transport "the server closed the connection"
        applyLossDecision impl cause
        readLoop impl none
      | .ok (some bytes) =>
        let (engine, ended) ← impl.engine.atomically do
          let engine ← get
          if engine.closed then
            return (engine, true)
          else
            match Nats.Client.Session.feed engine.session bytes with
            | .error error =>
              let cause := ClientError.handshake error
              let engine ← endEngine impl engine (some cause)
              return (engine, true)
            | .ok outcome =>
              let positive := outcome.effects.any fun effect =>
                match effect with
                | .send _ => true
                | _ => false
              let engine ← settleEffects impl { engine with session := outcome.state }
                outcome.effects
              let engine :=
                if engine.session.authRetried && positive then
                  { engine with session := { engine.session with authRetried := false } }
                else engine
              set engine
              return (engine, engine.closed)
        if engine.lossPending.isSome then
          let cause := engine.lossPending.getD (.transport "the connection was lost")
          applyLossDecision impl cause
          readLoop impl none
        else if ended then
          shutdownChannel engine.channel
        else
          readLoop impl initialRead

/-- The loop's task body: an unexpected failure ends the client loudly rather
than disappearing into an unobserved task. -/
private def readerBody (impl : Impl)
    (initialRead : Option ConnectionReadAdapter) : IO Unit := do
  match ← attempt (readLoop impl initialRead) with
  | .ok () => pure ()
  | .error error =>
    IO.eprintln s!"Nats transport: the read loop failed: {error}"
    let _ ← impl.engine.atomically do
      let engine ← get
      if engine.closed then
        return false
      else
        let engine ← endEngine impl engine (some (.transport s!"the read loop failed: {error}"))
        set engine
        return true

/-- After a command, act on a pending loss or release the carrier of an ended
client. -/
private def finishCommand (impl : Impl) (engine : Engine) : IO Unit := do
  match engine.lossPending with
  | some cause => applyLossDecision impl cause
  | none => if engine.closed then shutdownChannel engine.channel

/-- Map a session refusal to the package's typed error, keeping a TLS cause when
the stream is what failed. -/
private def commandError (engine : Engine)
    (error : Nats.Client.Session.CommandError) : ClientError :=
  match error with
  | .reconnectBufferExceeded => .reconnectBufferExceeded
  | _ =>
    match engine.tlsFailure with
    | some failure => .tls failure
    | none => .command error

/-- The typed result of a command whose effects failed part-way. -/
private def endedError (engine : Engine) : ClientError :=
  match engine.causeDetailed with
  | some cause => cause
  | none =>
    match engine.session.phase with
    | .closed cause => .command (.phase (.closed cause))
    | _ =>
      match engine.tlsFailure with
      | some failure => .tls failure
      | none => .transport "the connection ended before the command was carried out"

/-! ## Commands -/

/-- Publish, taking the offline path when a replacement connection is awaited. -/
private def clientPublish (impl : Impl) (subject : String) (payload : ByteArray)
    (headers : Option Nats.Headers.HeaderBlock) : IO (Except ClientError Unit) := do
  let (result, engine) ← impl.engine.atomically do
    let engine ← get
    if engine.closed then
      return (Except.error (endedError engine), engine)
    else if engine.session.connection.phase == .awaitingInfo then
      match Nats.Client.Session.publishWhileReconnecting engine.session subject none payload
          headers engine.pending.size engine.config.reconnectBufferBytes with
      | .error error => return (Except.error (commandError engine error), engine)
      | .ok outcome =>
        let engine ← settleEffects impl { engine with session := outcome.state } outcome.effects
        set engine
        return (Except.ok (), engine)
    else
      match Nats.Client.Session.publish engine.session subject none payload headers with
      | .error error => return (Except.error (commandError engine error), engine)
      | .ok outcome =>
        let (engine, loss) ←
          settleEffectsWithLoss impl { engine with session := outcome.state } outcome.effects
        set engine
        match loss with
        | some cause =>
          -- The PUB reached the writer and the writer failed, so the peer may or
          -- may not have received it: report the typed cause and leave the
          -- ambiguous write neither enqueued nor replayed.
          return (Except.error cause, engine)
        | none =>
          if engine.closed then
            return (Except.error (endedError engine), engine)
          else
            return (Except.ok (), engine)
  finishCommand impl engine
  return result

/-- Publish with a reply subject, taking the offline path when reconnecting. -/
private def clientPublishWithReply (impl : Impl) (subject : String) (reply : String)
    (payload : ByteArray) : IO (Except ClientError Unit) := do
  let (result, engine) ← impl.engine.atomically do
    let engine ← get
    if engine.closed then
      return (Except.error (endedError engine), engine)
    else if engine.session.connection.phase == .awaitingInfo then
      match Nats.Client.Session.publishWhileReconnecting engine.session subject (some reply)
          payload none engine.pending.size engine.config.reconnectBufferBytes with
      | .error error => return (Except.error (commandError engine error), engine)
      | .ok outcome =>
        let engine ← settleEffects impl { engine with session := outcome.state } outcome.effects
        set engine
        return (Except.ok (), engine)
    else
      match Nats.Client.Session.publish engine.session subject (some reply) payload with
      | .error error => return (Except.error (commandError engine error), engine)
      | .ok outcome =>
        let engine ← settleEffects impl { engine with session := outcome.state } outcome.effects
        set engine
        if engine.closed then
          return (Except.error (endedError engine), engine)
        else
          return (Except.ok (), engine)
  finishCommand impl engine
  return result

/-- Set or retire a subscription's finite server-delivery limit, keeping the
same handle on both the connected and offline paths. -/
private def clientAutoUnsubscribe (impl : Impl) (sid : String) (maxMsgs : Nat) :
    IO (Except ClientError Unit) := do
  let (result, engine) ← impl.engine.atomically do
    let engine ← get
    if engine.closed then
      return (Except.error (endedError engine), engine)
    else
      match Nats.Client.Session.autoUnsubscribe engine.session sid maxMsgs with
      | .error (.subscription _) => return (Except.error .badSubscription, engine)
      | .error error => return (Except.error (commandError engine error), engine)
      | .ok outcome =>
        let engine ← settleEffects impl { engine with session := outcome.state } outcome.effects
        set engine
        if engine.closed then
          return (Except.error (endedError engine), engine)
        else
          return (Except.ok (), engine)
  finishCommand impl engine
  return result

/-- Subscribe, keeping the same public handle on both the connected and offline
paths. -/
private def clientSubscribe (impl : Impl) (subject : String) (queueGroup : Option String)
    (options : Nats.Options) : IO (Except ClientError Subscription) := do
  let mailbox ← Std.CloseableChannel.new (capacity := none)
  let (result, engine) ← impl.engine.atomically do
    let engine ← get
    if engine.closed then
      return (Except.error (endedError engine), engine)
    else
      let attempted :=
        if engine.session.connection.phase == .awaitingInfo then
          Nats.Client.Session.subscribeWhileReconnecting engine.session subject queueGroup options
        else
          Nats.Client.Session.subscribe engine.session subject queueGroup options
      match attempted with
      | .error error => return (Except.error (commandError engine error), engine)
      | .ok (sid, outcome) =>
        let engine :=
          { engine with
              session := outcome.state
              mailboxes := engine.mailboxes ++ [{ sid, channel := mailbox }] }
        let engine ← settleEffects impl engine outcome.effects
        set engine
        if engine.closed then
          return (Except.error (endedError engine), engine)
        else
          let subscription : Subscription :=
            { subject
              sid
              nextCore := Std.CloseableChannel.Sync.recv mailbox
              nextSelectorCore := Std.CloseableChannel.recvSelector mailbox
              tryNextCore := Std.CloseableChannel.tryRecv mailbox
              autoUnsubscribeCore := fun maxMsgs => clientAutoUnsubscribe impl sid maxMsgs }
          return (Except.ok subscription, engine)
  finishCommand impl engine
  return result

/-- Withdraw a subscription, taking the offline path when reconnecting. -/
private def clientUnsubscribe (impl : Impl) (subscription : Subscription) :
    IO (Except ClientError Unit) := do
  let (result, engine) ← impl.engine.atomically do
    let engine ← get
    if engine.closed then
      return (Except.error (endedError engine), engine)
    else
      let attempted :=
        if engine.session.connection.phase == .awaitingInfo then
          Nats.Client.Session.unsubscribeWhileReconnecting engine.session subscription.sid
        else
          Nats.Client.Session.unsubscribe engine.session subscription.sid
      match attempted with
      | .error error => return (Except.error (commandError engine error), engine)
      | .ok outcome =>
        let engine ← settleEffects impl { engine with session := outcome.state } outcome.effects
        set engine
        if engine.closed then
          return (Except.error (endedError engine), engine)
        else
          return (Except.ok (), engine)
  finishCommand impl engine
  return result

/-- Send one request and wait for its answer. -/
private def clientRequest (impl : Impl) (subject : String) (payload : ByteArray)
    (timeoutMs : Nat) (headers : Option Nats.Headers.HeaderBlock) :
    IO (Except ClientError Nats.RequestResult) := do
  let settlement ← Std.CloseableChannel.new (capacity := none)
  let (result, engine) ← impl.engine.atomically do
    let engine ← get
    if engine.closed then
      return (Except.error (endedError engine), engine)
    else
      let attempted :=
        if engine.session.connection.phase == .awaitingInfo then
          Nats.Client.Session.requestWhileReconnecting engine.session engine.inboxId subject
            payload headers engine.pending.size engine.config.reconnectBufferBytes
        else
          match Nats.Client.Session.request engine.session engine.inboxId subject payload headers with
          | .ok (handle, outcome) => .ok (handle, outcome)
          | .error error => .error error
      match attempted with
      | .error error => return (Except.error (commandError engine error), engine)
      | .ok (handle, outcome) =>
        let engine :=
          { engine with
              session := outcome.state
              requests := engine.requests ++ [{ handle, channel := settlement }] }
        let engine ← settleEffects impl engine outcome.effects
        set engine
        if engine.closed then
          return (Except.error (endedError engine), engine)
        else
          return (Except.ok handle, engine)
  finishCommand impl engine
  match result with
  | .error error => return .error error
  | .ok handle =>
    let clock ← impl.engine.atomically do
      let engine ← get
      return engine.fetchClock
    let now ← clock.nowMs
    let _ ← IO.asTask do
      if ← waitUntilOrStop impl clock (now + timeoutMs) then
        return ()
      let _ ← impl.engine.atomically do
        let engine ← get
        if engine.closed then
          return false
        else
          let timed := Nats.Client.Session.onTimeout engine.session handle
          let engine ← settleEffects impl { engine with session := timed.state } timed.effects
          set engine
          return engine.closed
    match ← Std.CloseableChannel.Sync.recv settlement with
    | some result => return .ok result
    | none => return .error (.transport "the request settled without a result")

/-- Ask the server to confirm everything sent so far, taking the offline path
while reconnecting. -/
private def clientFlush (impl : Impl) (timeoutMs : Nat) : IO (Except ClientError Unit) := do
  let answer ← Std.CloseableChannel.new (capacity := none)
  let (result, engine) ← impl.engine.atomically do
    let engine ← get
    if engine.closed then
      return (Except.error (endedError engine), engine)
    else if engine.session.connection.phase == .awaitingInfo then
      match Nats.Client.Session.flushWhileReconnecting engine.session with
      | .error error => return (Except.error (commandError engine error), engine)
      | .ok (id, outcome) =>
        let engine :=
          { engine with
              session := outcome.state
              flushes := engine.flushes ++ [{ id, channel := answer }] }
        let engine ← settleEffects impl engine outcome.effects
        set engine
        return (Except.ok (), engine)
    else
      match Nats.Connection.flush engine.session.connection with
      | .error reason => return (Except.error (commandError engine (.connection reason)), engine)
      | .ok flushed =>
        let id := engine.session.connection.nextFlush
        let outcome := Nats.Client.Session.absorb engine.session flushed none
        let engine :=
          { engine with
              session := outcome.state
              flushes := engine.flushes ++ [{ id, channel := answer }] }
        let engine ← settleEffects impl engine outcome.effects
        set engine
        if engine.closed then
          return (Except.error (endedError engine), engine)
        else
          return (Except.ok (), engine)
  finishCommand impl engine
  match result with
  | .error error => return .error error
  | .ok () =>
    let clock ← impl.engine.atomically do
      let engine ← get
      return engine.fetchClock
    let now ← clock.nowMs
    let _ ← IO.asTask do
      if ← waitUntilOrStop impl clock (now + timeoutMs) then
        return ()
      Std.CloseableChannel.Sync.send answer
        (.error (.transport s!"no PONG arrived within {timeoutMs} ms"))
    match ← Std.CloseableChannel.Sync.recv answer with
    | some (.ok ()) => return .ok ()
    | some (.error error) => return .error error
    | none => return .error (.transport "flush: the client ended before the acknowledgement arrived")

/-- Drain and close.  A drain asked for while reconnecting closes the client and
reports `nats: connection reconnecting` instead of pretending it completed. -/
private def clientDrain (impl : Impl) (timeoutMs : Nat) : IO (Except ClientError Unit) := do
  let reconnecting ← impl.engine.atomically do
    let engine ← get
    if !engine.closed && engine.session.connection.phase == .awaitingInfo then
      let engine ← endEngine impl engine (some .reconnecting)
      set engine
      return true
    else
      return false
  if reconnecting then
    return .error .reconnecting
  let (result, engine) ← impl.engine.atomically do
    let engine ← get
    if engine.closed then
      return (Except.error (endedError engine), engine)
    else
      match Nats.Client.Session.drain engine.session with
      | .error error => return (Except.error (commandError engine error), engine)
      | .ok outcome =>
        let engine ← settleEffects impl { engine with session := outcome.state } outcome.effects
        set engine
        if engine.closed then
          return (Except.error (endedError engine), engine)
        else
          return (Except.ok (), engine)
  finishCommand impl engine
  match result with
  | .error error => return .error error
  | .ok () =>
    let clock ← impl.engine.atomically do
      let engine ← get
      return engine.fetchClock
    let now ← clock.nowMs
    let _ ← IO.asTask do
      if ← waitUntilOrStop impl clock (now + timeoutMs) then
        return ()
      let _ ← impl.engine.atomically do
        let engine ← get
        if engine.closed then
          return false
        else
          let ended := Nats.Client.Session.onDrainDeadline engine.session
          let engine ← settleEffects impl { engine with session := ended.state } ended.effects
          set engine
          return engine.closed
    let _ ← IO.wait impl.done.result?
    let cause ← impl.engine.atomically do
      let engine ← get
      return engine.causeDetailed
    match cause with
    | some .reconnecting => return .error .reconnecting
    | _ => return .ok ()

/-- Close now: settle every pending request and end without waiting. -/
private def clientClose (impl : Impl) : IO (Except ClientError Unit) := do
  let (result, engine) ← impl.engine.atomically do
    let engine ← get
    if engine.closed then
      return (Except.ok (), engine)
    else
      match Nats.Client.Session.close engine.session with
      | .error error => return (Except.error (commandError engine error), engine)
      | .ok outcome =>
        let engine ← settleEffects impl { engine with session := outcome.state } outcome.effects
        set engine
        return (Except.ok (), engine)
  finishCommand impl engine
  return result

/-! ## Fetching a batch -/

/-- What one wait on a fetch's reply inbox produced. -/
private inductive FetchWait where
  | message (msg : Nats.Msg)
  | ended
  | deadline

/-- The typed error a fetch reports when the client ended under it. -/
private def fetchEndedError (impl : Impl) : IO ClientError := do
  impl.engine.atomically do
    let engine ← get
    return endedError engine

/-- Withdraw a fetch's reply inbox, reporting a refusal only while the client is
still open. -/
private def withdrawFetchInbox (impl : Impl) (subscription : Subscription) :
    IO (Except ClientError Unit) := do
  let (armed, ended) ← impl.engine.atomically do
    let engine ← get
    if engine.fetchUnsubscribeFailure then
      set { engine with fetchUnsubscribeFailure := false }
      return (true, engine.closed)
    else
      return (false, engine.closed)
  if armed then
    if ended then
      return .ok ()
    else
      return .error (.command (.subscription "injected-fetch-sid"))
  match ← clientUnsubscribe impl subscription with
  | .ok () => return .ok ()
  | .error error =>
    let ended ← impl.engine.atomically do
      let engine ← get
      return engine.closed
    if ended then return .ok () else return .error error

section Pull

open Nats.JetStream
open Nats.JetStream.Fetch

/-- Finish a fetch at its local deadline: take what is available, then report
the accumulated batch. -/
private partial def drainExpired (subscription : Subscription)
    (state : Fetch.Receive.State) : IO (Except ClientError Fetch.Batch) := do
  if state.finished || !state.hasRoom then
    return .ok state.toBatch
  match ← subscription.tryNext with
  | some message => drainExpired subscription (Fetch.Receive.stepMessage state message)
  | none => return .ok state.toBatch

/-- Receive on a fetch's reply inbox until the batch is complete, the client
ends, or the clock reaches the deadline. -/
private partial def receiveBatch (impl : Impl) (subscription : Subscription)
    (clock : FetchClock) (deadline : Nat) (state : Fetch.Receive.State) :
    IO (Except ClientError Fetch.Batch) := do
  if state.finished || !state.hasRoom then
    return .ok state.toBatch
  else if deadline ≤ (← clock.nowMs) then
    drainExpired subscription state
  else
    let wait ← clock.waitUntil deadline
    let arriving : Selectable FetchWait :=
      { selector := subscription.nextSelector
        cont := fun
          | some message => pure (.message message)
          | none => pure .ended }
    let expiring : Selectable FetchWait :=
      { selector := wait, cont := fun () => pure .deadline }
    match ← Async.block (Selectable.one #[arriving, expiring]) with
    | .message message =>
      receiveBatch impl subscription clock deadline
        (Fetch.Receive.stepMessage state message)
    | .deadline => drainExpired subscription state
    | .ended =>
      if deadline ≤ (← clock.nowMs) then
        drainExpired subscription state
      else
        return .error (← fetchEndedError impl)

/-- Fetch one batch of messages from one pull consumer. -/
private def clientFetch (impl : Impl) (stream consumer : String)
    (request : FetchRequest) (timeoutMs : Nat) :
    IO (Except ClientError Fetch.Batch) := do
  if !Nats.isToken stream then
    return .error (.fetchRequest
      s!"{stream} is not a stream name: a stream name is a single nonempty subject token")
  if !Nats.isToken consumer then
    return .error (.fetchRequest
      s!"{consumer} is not a consumer name: a consumer name is a single nonempty subject token")
  let payload ←
    match FetchRequest.toJson? request with
    | .ok json => pure json.compress.toUTF8
    | .error message => return .error (.fetchRequest message)
  let allocated : Except ClientError String ← impl.engine.atomically do
    let engine ← get
    if engine.closed then
      return .error (endedError engine)
    else
      let counter := engine.fetchCounter
      set { engine with fetchCounter := counter + 1 }
      return .ok s!"FETCH.{engine.inboxId}.{counter}"
  let inbox ←
    match allocated with
    | .ok inbox => pure inbox
    | .error error => return .error error
  match ← clientSubscribe impl inbox none {} with
  | .error error => return .error error
  | .ok subscription =>
    match ← clientPublishWithReply impl
        s!"$JS.API.CONSUMER.MSG.NEXT.{stream}.{consumer}" inbox payload with
    | .error error =>
      let _ ← withdrawFetchInbox impl subscription
      return .error error
    | .ok () =>
      let clock ← impl.engine.atomically do
        let engine ← get
        return engine.fetchClock
      let started ← clock.nowMs
      let result ← receiveBatch impl subscription clock (started + timeoutMs)
        (Fetch.Receive.State.initial request)
      let cleanup ← withdrawFetchInbox impl subscription
      match result with
      | .error error => return .error error
      | .ok batch =>
        match cleanup with
        | .ok () => return .ok batch
        | .error error => return .error error

end Pull

namespace Client.Testing

/-- The private implementation behind `ReconnectOwner`: the wait action for the
client's read/recovery loop. -/
private structure ReconnectOwnerImpl where
  /-- Wait for the read/recovery loop task, discarding its result. -/
  join : IO Unit

/-- The private package that hides `ReconnectOwnerImpl` behind an opaque carrier.

`Carrier` is the public type a token has; `wrap` and `join` are the only ways to
build and consume one.  Because the package value is opaque, neither the
carrier's representation nor its constructor, field or recursors reduce. -/
private structure ReconnectOwnerSpec where
  /-- The public token type. -/
  Carrier : Type
  /-- Build a token from the loop's wait action. -/
  wrap : IO Unit → Carrier
  /-- Run the loop's wait action. -/
  join : Carrier → IO Unit

/-- The opaque package binding `ReconnectOwnerImpl` to its public carrier. -/
private opaque reconnectOwnerSpec : ReconnectOwnerSpec :=
  ⟨ReconnectOwnerImpl, ReconnectOwnerImpl.mk, ReconnectOwnerImpl.join⟩

/-- **Test-only seam.**  An opaque handle to the read/recovery loop task a
client started.

The type is the opaque package's carrier, so the wait action is reachable only
through `joinReconnectOwner`: no case split, projection, recursor, `rfl` or
`unfold` recovers the private representation.  A check obtains a token from
`startWithFetchClockAndReconnectOwner`; ordinary callers never name this type,
and no `Client` value exposes the action. -/
def ReconnectOwner : Type := reconnectOwnerSpec.Carrier

/-- Build the opaque token around the loop's wait action. -/
private def mkReconnectOwner (join : IO Unit) : ReconnectOwner :=
  reconnectOwnerSpec.wrap join

end Client.Testing

/-! ## Construction -/

/-- Build the private implementation, its public operation record and the
test-only owner token for the read/recovery loop.

Every closure captures `impl`, so the public handles expose only supported
operations and the subject/sid metadata a caller may read.  The owner token is
kept apart from `Client` so no public operation record field or projection
hands out the loop wait action.  `write` is the carrier write the effect
executor uses: the ordinary route passes `Channel.write`, and a test seam wraps
it without changing any public operation. -/
private def mkClient (config : Config) (fetchClock : FetchClock)
    (write : Channel → ByteArray → IO Unit) :
    IO (Impl × Client × ReconnectOwner) := do
  let events ← Std.CloseableChannel.new (capacity := none)
  let stop ← Std.CloseableChannel.new (capacity := none)
  let engine ← Std.Mutex.new
    ({ session := initialSession config, config, inboxId := config.inboxId, fetchClock } : Engine)
  let ready ← IO.Promise.new
  let done ← IO.Promise.new
  let reader ← IO.mkRef (none : Option (Task (Except IO.Error Unit)))
  let heartbeat ← IO.mkRef (none : Option (Task (Except IO.Error Unit)))
  let armFetchFailure : IO Unit :=
    engine.atomically do
      let engine ← get
      set { engine with fetchUnsubscribeFailure := true }
  let joinReconnectOwner : IO Unit := do
    match ← reader.get with
    | none => return ()
    | some task =>
      let _ ← IO.wait task
      return ()
  let impl : Impl :=
    { engine, events, stop, ready, done, reader, heartbeat, armFetchFailure, write }
  let client : Client :=
    { publishCore := fun subject payload headers => clientPublish impl subject payload headers
      publishWithReplyCore := fun subject reply payload =>
        clientPublishWithReply impl subject reply payload
      subscribeCore := fun subject options => clientSubscribe impl subject none options
      subscribeWithQueueCore := fun subject group options =>
        clientSubscribe impl subject (some group) options
      unsubscribeCore := fun subscription => clientUnsubscribe impl subscription
      requestCore := fun subject payload timeoutMs headers =>
        clientRequest impl subject payload timeoutMs headers
      fetchCore := fun stream consumer request timeoutMs =>
        clientFetch impl stream consumer request timeoutMs
      flushCore := fun timeoutMs => clientFlush impl timeoutMs
      drainCore := fun timeoutMs => clientDrain impl timeoutMs
      closeCore := clientClose impl
      nextEventCore := Std.CloseableChannel.Sync.recv impl.events
      waitClosedDetailedCore := (do
        let cause ← IO.wait impl.done.result?
        return cause.getD none)
      waitClosedCore := (do
        let cause ← IO.wait impl.done.result?
        return (cause.getD none).map ClientError.message)
      pollClosedDetailedCore := (impl.engine.atomically do
        let engine ← get
        if engine.closed then return some engine.causeDetailed else return none)
      nextReconnectEventCore := (impl.engine.atomically do
        let engine ← get
        match engine.eventSlot with
        | none => return none
        | some event =>
          set { engine with eventSlot := none }
          return some event) }
  let owner : ReconnectOwner := mkReconnectOwner joinReconnectOwner
  return (impl, client, owner)

/-- Start the read/recovery loop, giving the original connection's reads to
`initialRead` while that connection lasts. -/
private def startReader (impl : Impl)
    (initialRead : Option ConnectionReadAdapter := none) : IO Unit := do
  let task ← IO.asTask (readerBody impl initialRead)
  impl.reader.set (some task)

/-- Connect and start a client, beside the private implementation and the
test-only owner token for the read/recovery loop it starts.

This carries the whole construction path; `startInternal` is the ordinary entry
that discards the token.  A supplied `connectionRead` is offered the greeting
the handshake consumed, then passed into the initial reader; it is never
carried into a replacement connection.  `write` is installed as the carrier
write for every connection this client uses; it defaults to `Channel.write`. -/
private def startInternalWithOwner (config : Config) (fetchClock : FetchClock)
    (connectionRead : Option ConnectionReadAdapter := none)
    (write : Channel → ByteArray → IO Unit := Channel.write) :
    IO (Except ClientError (Impl × Client × ReconnectOwner)) := do
  match ← dialect config fetchClock with
  | .error error =>
    match Nats.Client.Recovery.initialFailure (recoveryConfig config) (retryEligible error) with
    | .reportFailure => return .error error
    | .retryInitial =>
      let (impl, client, owner) ← mkClient config fetchClock write
      impl.engine.atomically do
        let engine ← get
        let engine := { engine with reconnecting := true, attempt := 1 }
        set (pushEvent engine (.reconnecting 1 error))
      IO.Promise.resolve (.ok ()) impl.ready
      startReader impl
      return .ok (impl, client, owner)
  | .ok (channel, greeting) =>
    let (impl, client, owner) ← mkClient config fetchClock write
    impl.engine.atomically do
      let engine ← get
      set { engine with channel := some channel }
    match ← completeHandshake impl channel greeting with
    | .ok () =>
      match connectionRead with
      | some adapter =>
        -- The session already consumed the untouched greeting.  Offering it
        -- to the adapter once lets an adapter that tracks the connection's
        -- reads observe where the handshake ended; its output is not used.
        match ← attempt (adapter (pure (some greeting))) with
        | .ok _ => pure ()
        | .error error =>
          let failure : ClientError :=
            .transport s!"priming the initial connection read adapter failed: {error}"
          impl.engine.atomically do
            let engine ← get
            let engine ← endEngine impl engine (some failure)
            set engine
          return .error failure
      | none => pure ()
      let _ ← startHeartbeat impl
      startReader impl connectionRead
      return .ok (impl, client, owner)
    | .error error =>
      -- A retry-eligible refused initial handshake is a connect-init failure:
      -- with the configured retry budget it enters the same retry lifecycle as
      -- a failed initial dial instead of ending the start.  A no-credential
      -- `INFO auth_required` refusal is terminal even when retry is enabled.
      -- The failed carrier was already detached and shut down by
      -- `completeHandshake`, so this path starts no second shutdown and no
      -- heartbeat; a heartbeat starts only after a replacement handshake
      -- succeeds.
      let retrying ← impl.engine.atomically do
        let engine ← get
        if engine.closed then
          return false
        else
          match Nats.Client.Recovery.initialFailure
              (recoveryConfig engine.config) (retryEligible error) with
          | .reportFailure => return false
          | .retryInitial =>
            let engine := { engine with reconnecting := true, attempt := 1 }
            set (pushEvent engine (.reconnecting 1 error))
            return true
      if retrying then
        IO.Promise.resolve (.ok ()) impl.ready
        startReader impl
        return .ok (impl, client, owner)
      else
        impl.engine.atomically do
          let engine ← get
          let engine ← endEngine impl engine (some error)
          set engine
        return .error error

/-- Connect and start a client.

The ordinary route blocks through the first greeting and returns its error; with
`retryOnFailedConnect` the first retry-eligible failure instead produces a
reconnecting client whose first lifecycle event binds attempt one to that
failure.  A no-credential `INFO auth_required` refusal is terminal. -/
private def startInternal (config : Config) (fetchClock : FetchClock)
    (connectionRead : Option ConnectionReadAdapter := none) :
    IO (Except ClientError Client) := do
  match ← startInternalWithOwner config fetchClock connectionRead with
  | .error error => return .error error
  | .ok (_, client, _) => return .ok client

/-- Connect and start a client with the system clock. -/
def start (config : Config) : IO (Except ClientError Client) :=
  startInternal config .system

namespace Client.Testing

/-- **Test-only seam.**  Connect and start a client whose local deadlines, retry
waits and heartbeat intervals read `fetchClock`.

Ordinary callers never call this: `start` stores `FetchClock.system`. -/
def startWithFetchClock (config : Config) (fetchClock : FetchClock) :
    IO (Except ClientError Client) :=
  startInternal config fetchClock

/-- **Test-only seam.**  As `startWithFetchClock`, with the original
connection's reads going through `connectionRead`.

The adapter is offered the greeting the handshake already consumed, then wraps
the same connection's reads while it stays live; a loss drops it before any
replacement read, so reconnect traffic is read directly.  It is not part of the
supported end-user API. -/
def startWithConnectionReadAdapter (config : Config) (fetchClock : FetchClock)
    (connectionRead : Client.Testing.ConnectionReadAdapter) :
    IO (Except ClientError Client) := do
  match ← startInternalWithOwner config fetchClock (some connectionRead) with
  | .error error => return .error error
  | .ok (_, client, _) => return .ok client

/-- **Test-only seam.**  As `startWithFetchClock`, with every carrier write
routed through `write`.

The adapter receives the real `Channel.write` and the bytes of each write, so a
check delegates the writes it lets through and fails the one it targets.  Each
write the effect executor performs goes through it, including a replacement
handshake; only the command that drove the failing effect observes its typed
cause.  It is not part of the supported end-user API. -/
def startWithWriterAdapter (config : Config) (fetchClock : FetchClock)
    (write : WriterAdapter) : IO (Except ClientError Client) := do
  match ← startInternalWithOwner config fetchClock none (write Channel.write) with
  | .error error => return .error error
  | .ok (_, client, _) => return .ok client

/-- **Test-only seam.**  As `startWithFetchClock`, with the next fetch-inbox
withdrawal reporting a refused `UNSUB` once.

The refusal is `ClientError.command (.subscription "injected-fetch-sid")`; it is
not part of the supported end-user API. -/
def startWithFetchClockAndUnsubscribeFailure (config : Config)
    (fetchClock : FetchClock := .system) :
    IO (Except ClientError Client) := do
  match ← startInternalWithOwner config fetchClock with
  | .error error => return .error error
  | .ok (impl, client, _) =>
    impl.armFetchFailure
    return .ok client

/-- **Test-only seam.**  As `startWithFetchClock`, returning, beside the client,
the opaque `ReconnectOwner` handle `joinReconnectOwner` consumes.

The handle is the only view a check has of the read/recovery loop task; it is
not part of the supported end-user API, and no `Client` operation record field
or projection exposes the action. -/
def startWithFetchClockAndReconnectOwner (config : Config)
    (fetchClock : FetchClock) :
    IO (Except ClientError (Client × ReconnectOwner)) := do
  match ← startInternalWithOwner config fetchClock with
  | .error error => return .error error
  | .ok (_, client, owner) => return .ok (client, owner)

/-- **Test-only seam.**  Wait for the client's read/recovery loop task to finish,
discarding its result.

The loop task owns the socket's reads and any armed retry wait, so awaiting it
is the read-only way a check learns that no later dial can start.  This neither
closes, cancels nor otherwise alters the client: a check that closes and
releases the retry wait first observes the loop end, and a client that never
started a loop returns immediately.  The handle comes from
`startWithFetchClockAndReconnectOwner`; ordinary callers never call this, and it
is not part of the supported end-user API. -/
def joinReconnectOwner (owner : ReconnectOwner) : IO Unit :=
  reconnectOwnerSpec.join owner

end Client.Testing

/-! ## Public operations -/

/-- The typed cause this client ended with, once it has ended; `none` for a
clean end.  Waits on the terminal promise. -/
def Client.waitClosedDetailed (client : Client) : IO (Option ClientError) :=
  client.waitClosedDetailedCore

/-- The cause the client ended with, in words; blocks until the client ends. -/
def Client.waitClosed (client : Client) : IO (Option String) :=
  client.waitClosedCore

/-- The next message event the session reported. -/
def Client.nextEvent (client : Client) : IO (Option Nats.Event) :=
  client.nextEventCore

/-- The terminal snapshot, without waiting: `none` while active or reconnecting,
`some none` after a clean close, `some (some cause)` after a failure.

The result is latched by the client before the promise is resolved, so a caller
that polls at an admission point sees a close that has already happened rather
than one an asynchronous watcher has not caught up with. -/
def Client.pollClosedDetailed (client : Client) : IO (Option (Option ClientError)) :=
  client.pollClosedDetailedCore

/-- Pop the latest unread lifecycle event, without waiting.

`none` means no event is queued now — whether the client is active or terminal —
and never means the stream is closed; use `pollClosedDetailed` or
`waitClosedDetailed` for terminal state.  At most one event is held: a new one
replaces an unread event and adds one to its coalescing count. -/
def Client.nextReconnectEvent? (client : Client) : IO (Option ReconnectEvent) :=
  client.nextReconnectEventCore

/-- Publish one message on a subject, optionally carrying a header block. -/
def Client.publish (client : Client) (subject : String) (payload : ByteArray)
    (headers : Option Nats.Headers.HeaderBlock := none) :
    IO (Except ClientError Unit) :=
  client.publishCore subject payload headers

/-- Publish one message on a subject, naming the subject a peer should answer on. -/
def Client.publishWithReply (client : Client) (subject : String) (reply : String)
    (payload : ByteArray) : IO (Except ClientError Unit) :=
  client.publishWithReplyCore subject reply payload

/-- Subscribe to a subject. -/
def Client.subscribe (client : Client) (subject : String)
    (options : Nats.Options := {}) : IO (Except ClientError Subscription) :=
  client.subscribeCore subject options

/-- Subscribe to a subject as one member of a queue group. -/
def Client.subscribeWithQueue (client : Client) (subject : String)
    (queueGroup : String) (options : Nats.Options := {}) :
    IO (Except ClientError Subscription) :=
  client.subscribeWithQueueCore subject queueGroup options

/-- Withdraw a subscription's interest. -/
def Client.unsubscribe (client : Client) (subscription : Subscription) :
    IO (Except ClientError Unit) :=
  client.unsubscribeCore subscription

/-- Send one request and wait for its answer. -/
def Client.request (client : Client) (subject : String) (payload : ByteArray)
    (timeoutMs : Nat := 5000)
    (headers : Option Nats.Headers.HeaderBlock := none) :
    IO (Except ClientError Nats.RequestResult) :=
  client.requestCore subject payload timeoutMs headers

/-- Fetch one batch of messages from one pull consumer. -/
def Client.fetch (client : Client) (stream consumer : String)
    (request : Nats.JetStream.Fetch.FetchRequest) (timeoutMs : Nat := 30000) :
    IO (Except ClientError Nats.JetStream.Fetch.Batch) :=
  client.fetchCore stream consumer request timeoutMs

/-- Ask the server to confirm everything sent so far, and wait for its `PONG`. -/
def Client.flush (client : Client) (timeoutMs : Nat := 5000) :
    IO (Except ClientError Unit) :=
  client.flushCore timeoutMs

/-- Drain and close. -/
def Client.drain (client : Client) (timeoutMs : Nat := 5000) :
    IO (Except ClientError Unit) :=
  client.drainCore timeoutMs

/-- Close now. -/
def Client.close (client : Client) : IO (Except ClientError Unit) :=
  client.closeCore

end TCP
end Transport
end Nats
