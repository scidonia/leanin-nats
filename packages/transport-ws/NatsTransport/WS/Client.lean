/-
  The WebSocket transport's client: the read loop, the effect executor, the
  recovery manager, and the commands a caller drives.

  The core is a pure machine.  This module supplies what it deliberately lacks:
  a WebSocket session, a thread that reads it, a clock that schedules retries,
  the greeting deadline, and a place for its effects to land.  One `Client`
  owns one `Nats.Client.Session`, at most one
  `Nats.Transport.WS.Channel`, and the outbound state a recovery keeps: the
  bounded pending publish writer, the retry attempt count, the latest unread
  lifecycle event, and the retained endpoint configuration a replacement dials.
  Its state is guarded by one mutex, and every state change runs the session's
  transition and then carries out that transition's effects in the session's own
  order, while the mutex is still held.  That is what makes the wire order the
  effect order: no second writer can slip bytes between two effects of one
  transition.

  ## The read loop

  The loop takes one WebSocket binary message at a time and hands its payload to
  `Nats.Client.Session.feed`, which executes what the feed produced.  `feed`
  keeps a NATS frame that arrived in two messages in the connection's buffer, so
  a message boundary is not a frame boundary.  The greeting is a frame like any
  other: the core parses the server's `INFO` and emits `CONNECT`, so the
  handshake is the core's, and this module's part is to write the `CONNECT` the
  core produced.  A greeting the core refuses (TLS, missing credentials) is the
  start's typed reason; a greeting its carrier never delivers is bounded by
  `connectTimeoutMs` on the client's recovery clock.

  After a transition the loop drains every client subscription's queue into that
  subscription's mailbox.  The core queues a delivery and hands it to the caller
  only on a dequeue, so the loop performs the dequeue the caller would otherwise
  have to be told about; the queue's bounds therefore apply to what one message
  enqueues, and the mailbox holds what has left the queue.

  ## Recovery

  A lost established connection is not a terminal close.  The read loop, or a
  failed write, records the cause, resets only the connection-local state
  (`Session.onLoss`), and leaves the reader to retry.  A WebSocket protocol or
  text refusal is not a lost connection: the client ends with the carrier's
  text, as it did before recovery, because the layer has said the connection
  cannot continue.  Each retry waits the
  configured fixed wait plus a carrier-specific jitter sample, dials the retained
  endpoint with the existing per-attempt timeout, answers the fresh `INFO`,
  replays the retained subscription table, writes the publications the caller
  made while offline, then re-arms the flushes it queued.  The decisions — whether
  to retry, which attempt comes next, the wait, the bounded writer's admission,
  and the replay order — are `Nats.Client.Recovery`'s, the same policy the TCP
  client follows; this module performs the dialling, timing, I/O and settlement.

  Lifecycle is reported separately from message events through
  `nextReconnectEvent?`, which pops at most one latest event; unread events
  coalesce into that slot rather than stalling retries.  Exhaustion is one
  terminal `.closed` with `ClientError.noServers` and the attempt count.  A
  caller's `drain` while reconnecting closes the client and reports `nats:
  connection reconnecting` rather than pretending the drain completed.  With
  `allowReconnect := false` an established loss ends the client with its own
  cause, as the carrier did before recovery existed.

  ## What ends the client

  The core's `closed` effect ends it, with the core's cause.  A session that
  closes ends it with the peer's close, a retry budget that runs out ends it
  with `.noServers`, and a read or write that fails enters recovery.  A verified
  TLS stream's failure that is not retried ends it with that typed TLS error, so
  a caller can tell a refused peer, a handshake deadline and a truncated stream
  apart from a WebSocket-layer close.  In every case the mailboxes and the event
  channel are closed (their already-queued values stay receivable), every pending
  request settles as `closed` with that cause, every waiting flush is answered,
  the terminal lifecycle event is published, and the WebSocket session is
  closed.  A caller sees the end as `none` from a subscription's next once the
  mailbox drains, as the `closed` settlement of a pending request, and as the
  cause `Client.waitClosed` or `Client.waitClosedDetailed` reports.  A mailbox
  and the event channel are closed, not emptied: the values already queued in
  them stay receivable.
-/
import NatsTransport.WS.Channel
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
namespace WS

open Std
open Std.Async

/-- The carrier's scheme.

`ws` is the plaintext WebSocket upgrade; `wss` is the same upgrade over a TLS
connection whose peer certificate chain and host name are verified first.  The
default is plaintext so an existing caller keeps its behaviour, and there is no
scheme that completes the upgrade over TLS without verifying the peer. -/
inductive Scheme where
  /-- Plaintext `ws://`. -/
  | ws
  /-- Verified `wss://`. -/
  | wss
  deriving Repr, BEq, DecidableEq, Inhabited

/-- What a client needs to reach a server and how it should recover.

The credential and the signer are the core's own values: this package chooses
the session, not the authentication.  `inboxId` is the caller-supplied token the
core builds each request's reply inbox from (`INBOX.<inboxId>.<counter>`), and
`connectTimeoutMs` bounds name resolution, the TCP connection, the TLS
handshake, the WebSocket upgrade, and the wait for the server's `INFO` on each
attempt — initial or replacement — so a listener that accepts a connection and
never speaks does not hang one.  The scheme names the carrier, and the port is
the listener's own: `ws` keeps the historical default of `80`, while a `wss`
caller names the port its TLS listener or TLS-terminating ingress uses.  The
port is never inferred from the scheme, so `wss` with the default port is a
caller's explicit mistake rather than a silent rewrite.

The reconnect fields mirror the TCP client's, which are Go v1.56.0's defaults.
`allowReconnect` defaults true, so an established loss is retried;
`retryOnFailedConnect` defaults false, so an ordinary `start` reports a failed
first attempt; `maxReconnect` is Go's 60, with a negative value unlimited and
`0` an empty budget; and `reconnectBufferBytes` bounds the publications held
while offline as serialized wire bytes. -/
structure Config where
  /-- The host to connect to. -/
  host : String := "127.0.0.1"
  /-- The carrier's scheme: plaintext `ws` or verified `wss`. -/
  scheme : Scheme := .ws
  /-- The WebSocket listener's port. -/
  port : UInt16 := 80
  /-- A PEM certificate-authority bundle added to the system roots for `wss`.
  `none` trusts the system roots alone.  It is unused over `ws`, whose upgrade is
  plaintext and whose TLS is whatever an ingress in front of the listener
  terminates. -/
  caFile : Option System.FilePath := none
  /-- The request target of the upgrade.  A NATS WebSocket listener answers
  its root path. -/
  path : String := "/"
  /-- The credential `CONNECT` carries, when there is one. -/
  credential : Option Nats.Connection.Credential := none
  /-- The signer that answers the greeting's nonce. -/
  signer : Nats.Auth.Signer := Nats.Connection.noSigner
  /-- The token the core builds request inboxes from. -/
  inboxId : String := "transport"
  /-- The bound on resolution, TCP connect, the TLS handshake, the upgrade and
  the `INFO` wait of one attempt. -/
  connectTimeoutMs : Nat := 5000
  /-- Whether an established-session loss is retried.  Default true. -/
  allowReconnect : Bool := true
  /-- Whether a retry-eligible initial connection failure is retried instead
  of returned.  Default false: an ordinary `start` reports the failure after one
  attempt.  A greeting that demands a credential none was supplied for is
  terminal either way. -/
  retryOnFailedConnect : Bool := false
  /-- The retry budget for one outage.  Negative means unlimited; `0` makes no
  attempt; the default is Go's 60. -/
  maxReconnect : Int := 60
  /-- The fixed wait before each retry, in milliseconds. -/
  reconnectWaitMs : Nat := 2000
  /-- The plaintext jitter bound, in milliseconds; a sample below it is added
  to the fixed wait. -/
  reconnectJitterMs : Nat := 100
  /-- The `wss` jitter bound, in milliseconds; a verified TLS replacement's
  handshake may legitimately take longer than a plaintext one. -/
  reconnectJitterTlsMs : Nat := 1000
  /-- The reconnect publish threshold in serialized wire bytes.  It is Go's
  pre-append threshold: a command is refused when the pending count is already
  at or above it, and an admitted command is appended whole. -/
  reconnectBufferBytes : Nat := 8 * 1024 * 1024

/-- Why a client operation produced no result.

The cases name distinct repairs.  `handshake` is the core's refusal of the
server's greeting — a TLS demand this connection's carrier cannot meet, or a
credential it was not given.  `command` is the session's refusal of a caller
command, a subject or a phase.  `subject` is the service's refusal of a subject
it cannot route — not an exact key — raised before it is subscribed.  `connect`
is a TCP connection or WebSocket upgrade that never completed — a listener that
is not up yet is worth retrying.  `tls` is the verified TLS layer's own failure:
a refused certificate chain or host name, a handshake that ran out its deadline,
or the stream over an established session failing; it keeps the TLS layer's
typed category, so a caller distinguishes a refused peer from a truncated
stream.  `transport` is a client that ended under the operation: a failed read
or write, a malformed frame, a peer's close, or a wait that ran out; it carries
the cause, which is the string a caller had to match against the server's own
report.  `fetchRequest` is a pull request refused before anything was sent — a
stream or consumer name that is not a single subject token, or a request the
encoder will not write — carrying the refusal's own message.  The reconnect
cases are the TCP client's public text: the exhausted retry budget, a drain
asked for while reconnecting, a flush lost to the connection, and the bounded
offline writer's overflow. -/
inductive ClientError where
  /-- The server's greeting asked for something the client cannot supply. -/
  | handshake (error : Nats.Client.Session.ConnectError)
  /-- The session refused the command. -/
  | command (error : Nats.Client.Session.CommandError)
  /-- The service refused a subject the exact-key lookup cannot match. -/
  | subject (subject : String)
  /-- The WebSocket upgrade could not be completed. -/
  | connect (message : String)
  /-- The verified TLS connection or stream failed. -/
  | tls (error : TLS.Error)
  /-- The client ended under the operation, with this cause. -/
  | transport (message : String)
  /-- The pull request was refused before anything was sent. -/
  | fetchRequest (message : String)
  /-- The configured retry budget was exhausted. -/
  | noServers
  /-- A drain was asked for while the client was reconnecting. -/
  | reconnecting
  /-- A flush that was in flight when its connection was lost; not re-armed. -/
  | flushConnectionClosed
  /-- The reconnect publish buffer was already at or above its threshold. -/
  | reconnectBufferExceeded
  deriving Repr, BEq, DecidableEq

/-- A `ClientError` in words, naming the repair where there is one. -/
def ClientError.message : ClientError → String
  | .handshake .tlsRequired =>
    "the server requires TLS, but this connection's carrier is not a verified TLS connection"
  | .handshake .authRequired =>
    "the server requires authentication and no credential was supplied"
  | .handshake (.credential reason) =>
    s!"the credential could not be bound: {reason}"
  | .command error =>
    s!"the session refused the command: {repr error}"
  | .subject key =>
    s!"{key} is not an exact subject key; only exact keys are accepted"
  | .connect message => message
  | .tls error => Nats.Transport.WS.TLS.errorMessage error
  | .transport message => message
  | .fetchRequest message => message
  | .noServers => "nats: no servers available for connection"
  | .reconnecting => "nats: connection reconnecting"
  | .flushConnectionClosed => "nats: connection closed"
  | .reconnectBufferExceeded => "nats: outbound buffer limit exceeded"

instance : ToString ClientError where
  toString := ClientError.message

/-- What happened to a client's connection, as the lifecycle stream reports it.

`.reconnecting` names the one-based attempt that is about to be made and the
failure that triggered it.  `.reconnected` says a replacement handshake and
replay completed.  `.closed` is terminal: `none` for the caller's clean close,
`some cause` for a terminal failure, with the outage's attempt count.  Retry
exhaustion is `.closed` with `ClientError.noServers`. -/
inductive ReconnectStatus where
  /-- Retry attempt `attempt` is about to be made, after `cause`. -/
  | reconnecting (attempt : Nat) (cause : ClientError)
  /-- A replacement connection completed its handshake and replay. -/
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

/-- Why the client ended: a verified TLS stream's own failure, kept typed so a
caller sees its category, a typed client error such as the exhausted retry
budget, or any other cause's text. -/
private inductive End where
  /-- The end's cause, in words. -/
  | text (message : String)
  /-- The verified TLS stream failed. -/
  | tls (error : TLS.Error)
  /-- The end's typed client cause. -/
  | client (error : ClientError)

/-- The end's cause in words. -/
private def End.message : End → String
  | .text message => message
  | .tls error => Nats.Transport.WS.TLS.errorMessage error
  | .client error => error.message

/-- The end's cause as the caller's typed error. -/
private def End.toClientError : End → ClientError
  | .text message => .transport message
  | .tls error => .tls error
  | .client error => error

/-- One client subscription: the subject it was made on, the sid the session
allocated, and the mailbox the transport hands its messages to.

The channel is closed when the client ends, so `next` returns `none` once the
messages already handed over are taken. -/
structure Subscription where
  private mk ::
  /-- The subject this subscription was made on. -/
  subject : String
  /-- The subscription id the session allocated. -/
  sid : String
  /-- The messages the transport has handed to this subscription. -/
  mailbox : Std.CloseableChannel.Sync Nats.Msg

/-- The next message for this subscription, or `none` once the client has ended
and the messages already handed over have been taken.

One caller consumes a subscription's mailbox; two concurrent callers would
split its messages. -/
def Subscription.next (subscription : Subscription) : IO (Option Nats.Msg) :=
  Std.CloseableChannel.Sync.recv subscription.mailbox

/-- One client subscription's mailbox as the effect executor finds it by sid:
the sid the session allocated and the channel the transport hands messages to.

The channel is closed when the client ends, so a subscription's `next` returns
`none` once the messages already handed over are taken. -/
private structure Mailbox where
  /-- The subscription id the session allocated. -/
  sid : String
  /-- The messages the transport has handed to this subscription. -/
  channel : Std.CloseableChannel.Sync Nats.Msg

/-- One request instance's settlement channel: the handle the core allocated and
the channel its one outcome arrives on. -/
private structure Waiter where
  /-- The request handle the core allocated. -/
  handle : Nat
  /-- The channel the settlement arrives on. -/
  channel : Std.CloseableChannel.Sync Nats.RequestResult

/-- One flush waiting for its acknowledgement: the flush number the core
allocated and the channel its answer arrives on.  The answer is `none` when the
`PONG` arrived and `some cause` when the wait ended another way. -/
private structure FlushWaiter where
  id : Nat
  channel : Std.CloseableChannel.Sync (Option End)

/-! ## The test-only clocks

`Client.Testing` is the construction seam a check uses to drive a fetch's local
deadline and a recovery's retry wait and greeting deadline without reading a
wall clock.  It is not part of the supported end-user API: ordinary callers
construct clients with `start`, which stores the system clocks. -/

namespace Client.Testing

/-- The clock a fetch's local deadline is read and waited on.

`nowMs` is a monotonic reading in milliseconds, and `waitUntil target` starts a
wait whose selector is ready once that absolute time is reached, so the receive
loop can race it against its inbox.  This type is test-facing: a client holds
`FetchClock.system` unless a check supplies another through
`Client.Testing.startWithFetchClock`.  The wait is a `Selector` rather than a
`Selectable` because `Selectable` carries its result type and so lives above
`Type`, which `IO` cannot return. -/
structure FetchClock where
  /-- The current monotonic time, in milliseconds. -/
  nowMs : IO Nat
  /-- A wait that becomes ready once the absolute time `target` has been
  reached. -/
  waitUntil : Nat → IO (Selector Unit)

/-- The system clock: `IO.monoMsNow`, and a wait that sleeps for the time left
before its deadline.

The timer is created by the wait and stays referenced by the selector it
returns for the whole race, so a wait that loses to a delivery is cancelled
with its timer instead of being left behind. -/
def FetchClock.system : FetchClock :=
  { nowMs := IO.monoMsNow
    waitUntil := fun deadline => Async.block do
      let now ← IO.monoMsNow
      let remaining := if deadline ≤ now then 0 else deadline - now
      let timer ← Sleep.mk (Std.Time.Millisecond.Offset.ofNat remaining)
      return Sleep.selector timer }

/-- The clock a recovery's retry wait, jitter sample and greeting deadline read
and wait on.

`nowMs` and `waitUntil` are the monotonic time and the absolute deadline wait,
and `jitterBelow bound` samples the reconnect jitter, which the default derives
from the monotonic clock so production carries a carrier-specific sample without
a second scheduling API.  This type is test-facing and separate from
`FetchClock`: a client holds `RecoveryClock.system` unless a check supplies
another through `Client.Testing.startWithRecoveryClock`, so a check can release
each retry wait and greeting deadline exactly.  It is not part of the supported
end-user API. -/
structure RecoveryClock where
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

/-- The system recovery clock: `IO.monoMsNow` and a selector that sleeps for the
time left before its deadline. -/
def RecoveryClock.system : RecoveryClock :=
  { nowMs := IO.monoMsNow
    waitUntil := fun deadline => Async.block do
      let now ← IO.monoMsNow
      let remaining := if deadline ≤ now then 0 else deadline - now
      let timer ← Sleep.mk (Std.Time.Millisecond.Offset.ofNat remaining)
      return Sleep.selector timer }

end Client.Testing

open Client.Testing

/-- Everything the transport keeps beside the session, guarded by the client's
one mutex.

`session` is the core's state and `config` is the retained endpoint and recovery
configuration a replacement dials.  `channel` is absent while a retry is in
progress; `pending` is the bounded writer's serialized bytes, in submission
order; `eventSlot` is the single latest unread lifecycle event; `lossPending` is
a cause the effect executor observed and the caller must turn into a recovery
after releasing the lock; `attempt` is the one-based retry attempt announced for
the current outage, and therefore the count of attempts made. -/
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
  /-- The cause the client ended with, when it ended with one. -/
  cause : Option End := none
  /-- The token request inboxes are built from. -/
  inboxId : String := "transport"
  /-- How many fetch reply inboxes this client has handed out; each fetch takes
  the next number under the client's mutex, so concurrent fetches answer on
  distinct `FETCH.<inboxId>.<counter>` inboxes. -/
  fetchCounter : Nat := 0
  /-- The clock a fetch's local deadline is read on.  `FetchClock.system` is the
  ordinary value; only a check supplies another, through
  `Client.Testing.startWithFetchClock`. -/
  fetchClock : FetchClock := .system
  /-- The clock a recovery's retry wait and greeting deadline are read on.
  `RecoveryClock.system` is the ordinary value; only a check supplies another,
  through `Client.Testing.startWithRecoveryClock`. -/
  recoveryClock : RecoveryClock := .system
  /-- Whether the next fetch-inbox withdrawal reports a refusal instead of
  withdrawing the inbox.  Only
  `Client.Testing.startWithFetchClockAndUnsubscribeFailure` arms it, and that
  withdrawal consumes it, so the refusal is injected once. -/
  fetchUnsubscribeFailure : Bool := false
  /-- Whether a replacement connection is being attempted. -/
  reconnecting : Bool := false
  /-- The one-based attempt announced for the current outage. -/
  attempt : Nat := 0
  /-- Serialized bytes waiting for a connection, in submission order. -/
  pending : ByteArray := ByteArray.empty
  /-- The single latest unread lifecycle event. -/
  eventSlot : Option ReconnectEvent := none
  /-- A cause the effect executor observed; the reader starts recovery for it. -/
  lossPending : Option ClientError := none

/-- A connected NATS client over one WebSocket session.

The value is shared by its callers; every command and every read serializes on
one mutex, so a `Client` may be used from several threads.  The subscription and
event mailboxes are outside that mutex and are read without it. -/
structure Client where
  private mk ::
  /-- The session and everything beside it. -/
  engine : Std.Mutex Engine
  /-- The recoverable events the session reported. -/
  events : Std.CloseableChannel.Sync Nats.Event
  /-- Closed when the client ends, so waiting timers and the recovery loop stop. -/
  stop : Std.CloseableChannel.Sync Unit
  /-- Resolves with the typed cause the client ended with. -/
  done : IO.Promise (Option ClientError)
  /-- The read loop, once it has been started. -/
  reader : IO.Ref (Option (Task (Except IO.Error Unit)))
  /-- The first close failure the channel reported, once shutdown ran.  It is
  a typed client error so a background shutdown's failure is not lost. -/
  closeFailure : IO.Ref (Option ClientError)
  /-- Resolves once the channel's single shutdown attempt has completed. -/
  closeSettled : IO.Promise Unit
  /-- Serializes the one channel shutdown, so its failure is recorded once. -/
  closeLock : Std.Mutex Unit

/-! ## Turning an exception into a value at the transport boundary -/

/-- Run an action and keep its error as a value.

The transport decides what a failed read or write means for the session, so it
reads the failure rather than letting the exception unwind past the state it
has to end.  The error itself is kept whole: nothing here re-invents its
text. -/
private def attempt (action : IO α) : IO (Except IO.Error α) :=
  try
    return .ok (← action)
  catch error =>
    return .error error

/-- Add one observation to the single latest-event slot, folding the event it
replaces into the coalescing count.

Publishing never waits for a reader: the slot holds at most one event, the
replaced event's count plus one is propagated, and saturation keeps the maximum
with the overflow flag set instead of wrapping. -/
private def pushEvent (engine : Engine) (status : ReconnectStatus) : Engine :=
  match engine.eventSlot with
  | none => { engine with eventSlot := some { status } }
  | some previous =>
    let count := previous.coalescedEvents
    let (count, overflow) :=
      if count == 0xFFFFFFFFFFFFFFFF then
        (count, true)
      else
        (count + 1, previous.coalescedOverflow)
    { engine with
        eventSlot := some { status, coalescedEvents := count, coalescedOverflow := overflow } }

/-- Sleep for a number of milliseconds, or return early when the client ends.

The wait is a race between the timer and the client's stop signal, so a
deadline that is no longer meaningful — the client ended before it elapsed —
does not keep a task, and therefore the process, alive after the close. -/
private def sleepOrClosed (client : Client) (milliseconds : Nat) : IO Bool :=
  Async.block do
    let timer ← Sleep.mk (Std.Time.Millisecond.Offset.ofNat milliseconds)
    let expiring : Selectable Bool :=
      { selector := Sleep.selector timer
        cont := fun () => pure false }
    let stopping : Selectable Bool :=
      { selector := Std.CloseableChannel.recvSelector client.stop
        cont := fun _ => pure true }
    Selectable.one #[expiring, stopping]

/-- Race an already-created wait selector against the client's stop; `true`
when the client ended first. -/
private def waitSelectorOrStop (client : Client) (wait : Selector Unit) : IO Bool :=
  Async.block do
    let expiring : Selectable Bool :=
      { selector := wait
        cont := fun () => pure false }
    let stopping : Selectable Bool :=
      { selector := Std.CloseableChannel.recvSelector client.stop
        cont := fun _ => pure true }
    Selectable.one #[expiring, stopping]

/-- Wait until an absolute clock time, or return `true` when the client ends. -/
private def waitUntilOrStop (client : Client) (clock : RecoveryClock) (target : Nat) :
    IO Bool := do
  waitSelectorOrStop client (← clock.waitUntil target)

/-! ## Ending -/

/-- End the engine with this cause: settle every waiting request as `closed`,
answer every waiting flush, close every mailbox and the event channel, publish
the terminal lifecycle event, and resolve the client's own promise.

Only the first end has an effect, so a caller's close racing the read loop's
failure ends the client once, with the cause that came first.  The values
already queued in a mailbox stay receivable after it is closed; a subscription's
`next` returns them and then `none`. -/
private def endEngine (client : Client) (engine : Engine) (cause : Option End) :
    IO Engine := do
  if engine.closed then
    return engine
  for waiter in engine.requests do
    Std.CloseableChannel.Sync.send waiter.channel (.error (.closed (cause.map End.message)))
    Std.CloseableChannel.Sync.close waiter.channel
  for flush in engine.flushes do
    Std.CloseableChannel.Sync.send flush.channel
      (some (cause.getD (.text "the connection ended before the flush was acknowledged")))
    Std.CloseableChannel.Sync.close flush.channel
  for mailbox in engine.mailboxes do
    Std.CloseableChannel.Sync.close mailbox.channel
  Std.CloseableChannel.Sync.close client.events
  Std.CloseableChannel.Sync.close client.stop
  let terminalCause := cause.map End.toClientError
  let engine :=
    { engine with
        closed := true
        cause
        requests := []
        flushes := []
        reconnecting := false
        lossPending := none }
  let engine := pushEvent engine (.closed terminalCause engine.attempt)
  IO.Promise.resolve terminalCause client.done
  return engine

/-- The result of a command whose effects failed part-way: the client ended, so
the command's bytes may not have reached the server. -/
private def endedError (engine : Engine) : ClientError :=
  End.toClientError
    (engine.cause.getD (.text "the connection ended before the command was carried out"))

/-- The refusal a command reports when the session already closed: the session's
own closed-phase command error, exactly as it refuses any other phase that
forbids the command.  An engine ended outside a session transition — a read or
write failure — has no closed phase to report, so that end's cause is used
instead. -/
private def closedCommandError (engine : Engine) : ClientError :=
  match engine.session.phase with
  | .closed cause => .command (.phase (.closed cause))
  | _ => endedError engine

/-- A typed channel close failure as the client's own error.  Close failures
use the existing `.transport` category, carrying the channel's own text (which
names the carrier cause); a primary end cause stays the caller's main error. -/
private def closeClientError (failure : ChannelFailure) : ClientError :=
  .transport (ChannelFailure.message failure)

/-- Append a background close failure to an existing primary failure, without
replacing it.  Only a primary `.transport` carries free text to append to; a
typed primary (a greeting refusal, a command refusal, a TLS failure) is left
as it is. -/
private def addCloseNote (primary close : ClientError) : ClientError :=
  match primary with
  | .transport message =>
      .transport
        s!"{message}; the WebSocket carrier's close also failed: {ClientError.message close}"
  | other => other

/-- Close the current WebSocket session after the engine ended, recording the
channel's typed failure instead of losing it in a background task.

The shutdown runs once.  Every end path calls this, so `waitClosedDetailed` can
wait for `closeSettled` and report a close failure that happened after the
engine's own end cause was decided.  A client that ended while reconnecting has
no current channel, so its shutdown completes with no failure. -/
private def shutdownChannel (client : Client) : IO Unit := do
  client.closeLock.atomically fun _ => do
    if ← client.closeSettled.isResolved then
      return ()
    let channel ← client.engine.atomically do
      return (← get).channel
    match channel with
    | none => pure ()
    | some channel =>
      let outcome ← Channel.closeDetailed channel
      match outcome with
      | .ok () => pure ()
      | .error failure => client.closeFailure.set (some (closeClientError failure))
    IO.Promise.resolve () client.closeSettled

/-- Close a carrier that belonged to one failed recovery attempt.

The client is still live, so this cannot be the client's own shutdown: a failure
is reported to the process log rather than replacing the attempt's cause.  A
channel that was already closed reports its settled outcome again. -/
private def shutdownAttemptChannel (channel : Channel) : IO Unit := do
  match ← attempt (Channel.closeDetailed channel) with
  | .ok (.ok ()) => pure ()
  | .ok (.error failure) =>
      IO.eprintln s!"Nats transport: shutting the WebSocket carrier down failed: \
        {ChannelFailure.message failure}"
  | .error error =>
      IO.eprintln s!"Nats transport: shutting the WebSocket carrier down failed: {error}"

/-! ## Resolving what a transition completed -/

/-- Answer every flush whose `PONG` the session has recorded, and keep the ones
still waiting.

The session drops a flush from `pendingFlushes` when its `PONG` arrives, in the
order the flushes were issued, so a flush whose number is gone is acknowledged.
A flush is answered exactly once: its waiter is removed here. -/
private def resolveFlushes (engine : Engine) : IO Engine := do
  let pending := engine.session.connection.pendingFlushes
  for flush in engine.flushes do
    if !pending.contains flush.id then
      Std.CloseableChannel.Sync.send flush.channel none
  return { engine with flushes := engine.flushes.filter (fun flush => pending.contains flush.id) }

/-! ## The effect executor -/

/-- How one effect list stopped: it ran to the end, it ended the client, or it
lost the connection. -/
private inductive Stop where
  /-- Every effect was carried out. -/
  | done
  /-- The session ended the client. -/
  | ended
  /-- The connection was lost; `lossPending` names the cause. -/
  | lost

/-- Carry out one session effect list in order, updating the engine as effects
report their outcome.

A delivery goes to the mailbox its sid names; a settlement resolves the request
waiting on that handle; an event goes to the client's event channel; a send is
one binary WebSocket message; a buffer is retained for the replacement
connection's replay; a close ends the engine.  A failed write records the loss
and stops the list, because a transport that cannot write cannot honestly
continue the transition it was carrying out: the caller learns the cause through
the loss and the client turns it into recovery.  A write the verified TLS stream
refused keeps that typed TLS failure, and a WebSocket protocol refusal ends the
client with the carrier's text instead of entering recovery.

A delivery for a sid no mailbox names, a settlement for a handle nobody waits
on, or a send with no connection is an inconsistency between this module's
bookkeeping and the session's; it throws, because carrying on would hide a
delivery or a settlement the caller is owed. -/
private partial def runEffects (client : Client) (engine : Engine) :
    List Nats.Client.Session.Effect → IO (Engine × Stop)
  | [] => return (engine, .done)
  | effect :: rest =>
    if engine.closed then
      return (engine, .ended)
    else
      match effect with
      | .send bytes => do
        match engine.channel with
        | none =>
          throw (IO.userError
            "the session asked to write to a server, but the client has no connection")
        | some channel =>
          match ← attempt (Channel.writeDetailed channel bytes) with
          | .ok (.ok ()) => runEffects client engine rest
          | .ok (.error (.tls error)) =>
            return ({ engine with lossPending := some (.tls error) }, .lost)
          | .ok (.error (.protocol message)) =>
            -- A WebSocket protocol refusal is not a lost connection: the client
            -- ends with the carrier's text, as it did before recovery.
            let engine ← endEngine client engine (some (.text message))
            return (engine, .ended)
          | .ok (.error (.transport message)) =>
            return ({ engine with lossPending := some (.transport message) }, .lost)
          | .error error =>
            return ({ engine with
                        lossPending := some (.transport s!"writing to the server failed: {error}") },
                    .lost)
      | .buffer bytes =>
        runEffects client { engine with pending := engine.pending ++ bytes } rest
      | .deliver sid msg => do
        match engine.mailboxes.find? (fun mailbox => mailbox.sid == sid) with
        | none =>
          throw (IO.userError
            s!"the session delivered to subscription id {repr sid}, which has no mailbox")
        | some mailbox => do
          Std.CloseableChannel.Sync.send mailbox.channel msg
          runEffects client engine rest
      | .event event => do
        Std.CloseableChannel.Sync.send client.events event
        runEffects client engine rest
      | .settle settlement => do
        match engine.requests.find? (fun waiter => waiter.handle == settlement.handle) with
        | none =>
          throw (IO.userError
            s!"the session settled request handle {settlement.handle}, which nobody waits on")
        | some waiter => do
          Std.CloseableChannel.Sync.send waiter.channel settlement.result
          let remaining := engine.requests.filter
            (fun other => other.handle != settlement.handle)
          runEffects client { engine with requests := remaining } rest
      | .flushClosed id => do
        match engine.flushes.find? (fun flush => flush.id == id) with
        | none => runEffects client engine rest
        | some flush => do
          Std.CloseableChannel.Sync.send flush.channel (some (.client .flushConnectionClosed))
          Std.CloseableChannel.Sync.close flush.channel
          runEffects client
            { engine with flushes := engine.flushes.filter (fun other => other.id != id) }
            rest
      | .reconnect cause =>
        return ({ engine with lossPending := some (.transport cause) }, .lost)
      | .closed cause => do
        let engine ← endEngine client engine (cause.map End.text)
        return (engine, .ended)

/-- Drain one subscription's queue into its mailbox, repeatedly, until the queue
is empty.

The session hands a queued message over only on a dequeue, so this is the
caller's dequeue performed as soon as a read has filled the queue.  A terminal
end or a lost connection during the hand-over stops the drain, since nothing
more may be delivered. -/
private partial def drainSid (client : Client) (engine : Engine) (sid : String) : IO Engine := do
  if engine.closed then
    return engine
  let (session, effects) := Nats.Client.Session.dequeueInto engine.session sid
  if effects.isEmpty then
    return engine
  else
    let (engine, stop) ← runEffects client { engine with session } effects
    match stop with
    | .done => drainSid client engine sid
    | _ => return engine

/-- Drain every client subscription's queue, in subscription order. -/
private def drainInterests (client : Client) (engine : Engine) : IO Engine := do
  let sids := engine.session.interests.map (fun interest => interest.subscription.sid)
  let mut engine := engine
  for sid in sids do
    engine ← drainSid client engine sid
  return engine

/-- Finish a transition: run its effects, drain the queues, resolve settled
flushes, and keep a loss the effect list recorded for the caller to recover
from.

A transition that lost the carrier returns that cause; the client turns it into
recovery after releasing the lock.  A transition that ended the client carries
no loss: the end is terminal. -/
private def settleEffectsWithLoss (client : Client) (engine : Engine)
    (effects : List Nats.Client.Session.Effect) : IO (Engine × Option ClientError) := do
  let (engine, stop) ← runEffects client engine effects
  match stop with
  | .ended => return (engine, none)
  | .done =>
    let engine ← drainInterests client engine
    let engine ← resolveFlushes engine
    return (engine, none)
  | .lost =>
    let engine ← drainInterests client engine
    return (engine, engine.lossPending)

/-- Finish a transition, discarding the cause of a loss the effect list recorded;
the caller reads it from the engine's `lossPending`. -/
private def settleEffects (client : Client) (engine : Engine)
    (effects : List Nats.Client.Session.Effect) : IO Engine := do
  return (← settleEffectsWithLoss client engine effects).1

/-! ## The shared recovery policy -/

/-- The shared policy configuration this client's reconnect fields select.

Every retry, wait, buffered-writer and replay decision is `Nats.Client.Recovery`'s;
this structure only carries the caller's values to it. -/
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
retry cannot repair; every other start failure — a listener that is not up, a
refused upgrade, a refused certificate, or a greeting this carrier's TLS state
cannot answer — is retry-eligible.  The policy still requires
`retryOnFailedConnect` and a non-empty budget. -/
private def retryEligible : ClientError → Bool
  | .handshake .authRequired => false
  | _ => true

/-! ## Dialling and the bounded greeting -/

/-- Dial the retained endpoint and complete the WebSocket upgrade.

The URI is rebuilt from the immutable configuration, so the endpoint a client
was started with is the endpoint every replacement reaches.  A verified TLS
refusal stays typed; an upgrade refusal, an unparseable target and a TCP
failure keep their own connection cause. -/
private def dial (config : Config) : IO (Except ClientError Channel) := do
  let scheme :=
    match config.scheme with
    | .ws => "ws"
    | .wss => "wss"
  let target := s!"{scheme}://{config.host}:{config.port}{config.path}"
  let some uri := Std.Http.URI.parse? target
    | return .error (.connect s!"{repr target} is not a parseable {scheme}:// URI")
  let options : Options :=
    { connectTimeoutMs := config.connectTimeoutMs
      handshakeTimeoutMs := config.connectTimeoutMs }
  let connected ← attempt (Channel.connectDetailed uri options { caFile := config.caFile })
  match connected with
  | .ok (.ok channel) => return .ok channel
  | .ok (.error (.tls error)) => return .error (.tls error)
  | .ok (.error (.upgrade error)) =>
    return .error (.connect s!"the WebSocket upgrade at {target} failed: {error}")
  | .error error =>
    return .error (.connect s!"connecting to {target} failed: {error}")

/-- One race of a read against an absolute deadline. -/
private inductive BoundedRead where
  /-- The read returned its outcome. -/
  | arrived (outcome : Except IO.Error (Except ChannelFailure (Option ByteArray)))
  /-- The deadline elapsed first. -/
  | expired

/-- Read one WebSocket message, bounded by an absolute clock time.

`none` means the deadline elapsed.  The wait is the client's recovery clock, so
a check can release a withheld greeting's deadline exactly.  When the deadline
wins, this closes the attempt's channel to release the parked read — the
carrier's only way to wake one — and awaits the read task, so no read is left in
flight for the next attempt.  A message that arrives as the deadline is reached
is discarded with the attempt it belonged to. -/
private def readWithin (channel : Channel) (clock : RecoveryClock) (deadline : Nat) :
    IO (Option (Except ChannelFailure (Option ByteArray))) := do
  if deadline ≤ (← clock.nowMs) then
    return none
  let cell ← Std.CloseableChannel.new (capacity := some 1)
  let readTask ← IO.asTask do
    let outcome ← attempt (Channel.readDetailed? channel)
    Std.CloseableChannel.Sync.send cell outcome
    Std.CloseableChannel.Sync.close cell
  let wait ← clock.waitUntil deadline
  let raced ← Async.block do
    let arriving : Selectable BoundedRead :=
      { selector := Std.CloseableChannel.recvSelector cell
        cont := fun
          | some outcome => pure (.arrived outcome)
          | none => pure .expired }
    let expiring : Selectable BoundedRead :=
      { selector := wait
        cont := fun () => pure .expired }
    Selectable.one #[arriving, expiring]
  match raced with
  | .arrived (.ok outcome) => return some outcome
  | .arrived (.error error) =>
    return some (.error (.transport s!"reading the greeting failed: {error}"))
  | .expired =>
    let _ ← Channel.closeDetailed channel
    let _ ← attempt (IO.wait readTask)
    return none

/-! ## Replay -/

/-- Replay the replacement connection's state in the shared policy's order.

The caller holds the client's mutex, so no command can slip a write between two
replay steps.  The plan is `Nats.Client.Recovery.replayPlan`'s: retained
subscriptions first, then the publications buffered while offline, then the
flushes the caller queued while reconnecting.  A step with nothing to send is
absent from the plan. -/
private def replayOnReplacement (client : Client) (engine : Engine) :
    IO (Engine × Option ClientError) := do
  let plan := Nats.Client.Recovery.replayPlan
    (!engine.pending.isEmpty)
    (!engine.session.connection.pendingPings.isEmpty)
  let mut engine := engine
  for step in plan do
    match step with
    | .replaySubscriptions =>
      match Nats.Client.Session.replayOnRecovery engine.session with
      | .error reason =>
        return (engine, some (.transport s!"replaying subscriptions failed: {reason}"))
      | .ok replay =>
        let (next, loss) ←
          settleEffectsWithLoss client { engine with session := replay.state } replay.effects
        engine := next
        match loss with
        | some cause => return (engine, some cause)
        | none =>
          if engine.closed then
            return (engine, some (endedError engine))
    | .writePendingPublishes =>
      let bytes := engine.pending
      match engine.channel with
      | none =>
        return (engine, some (.transport
          "the replacement connection disappeared before its buffered publications were written"))
      | some channel =>
        let outcome ← attempt (Channel.writeDetailed channel bytes)
        -- The writer is cleared after the attempt, so a publication the peer may
        -- already have received is never replayed a second time.
        engine := { engine with pending := ByteArray.empty }
        match outcome with
        | .ok (.ok ()) => pure ()
        | .ok (.error (.tls error)) => return (engine, some (.tls error))
        | .ok (.error (.protocol message)) =>
          -- A WebSocket protocol refusal is terminal, not a loss to retry.
          let ended ← endEngine client engine (some (.text message))
          return (ended, some (.transport message))
        | .ok (.error (.transport message)) =>
          return (engine, some (.transport s!"writing buffered publications failed: {message}"))
        | .error error =>
          return (engine, some (.transport s!"writing buffered publications failed: {error}"))
    | .resendQueuedFlushes =>
      let resent := Nats.Client.Session.resendFlushesOnRecovery engine.session
      let (next, loss) ←
        settleEffectsWithLoss client { engine with session := resent.state } resent.effects
      engine := next
      match loss with
      | some cause => return (engine, some cause)
      | none =>
        if engine.closed then
          return (engine, some (endedError engine))
  return (engine, none)

/-- Feed a replacement connection's bytes until the greeting completes, then
replay the retained state on it.

Each message is fed under the client's mutex, so the `CONNECT` the greeting
produces is written before any replay byte.  Once the session reports the
connection established, the replay runs in the same locked transition, so no
caller command can write between the handshake and the replay.  `replacement`
selects whether the completion publishes `.reconnected`; the initial start does
not, since nothing was reconnected.

A greeting that never completes is bounded by `deadline` on the recovery clock
and reported with the configured bound.  A refusal keeps its typed cause; a
verified TLS failure keeps its TLS category. -/
private partial def completeHandshake (client : Client) (channel : Channel)
    (clock : RecoveryClock) (deadline budgetMs : Nat) (replacement : Bool) :
    IO (Except ClientError Unit) := do
  match ← readWithin channel clock deadline with
  | none =>
    return .error (.transport s!"the server did not send its INFO within {budgetMs} ms")
  | some (.error (.tls error)) => return .error (.tls error)
  | some (.error (.protocol message)) =>
    -- A text frame, a message past the carrier's bounds, or another protocol
    -- refusal cannot continue into a NATS stream: the client ends with the
    -- carrier's text instead of treating the attempt as a lost connection.
    client.engine.atomically do
      let engine ← get
      if !engine.closed then
        let engine ← endEngine client engine (some (.text message))
        set engine
    return .error (.transport message)
  | some (.error (.transport message)) => return .error (.transport message)
  | some (.ok none) =>
    return .error (.transport "the server closed the connection before sending its INFO")
  | some (.ok (some bytes)) =>
    let outcome : Except ClientError Bool ← client.engine.atomically do
      let engine ← get
      if engine.closed then
        return .error (endedError engine)
      else
        match Nats.Client.Session.feed engine.session bytes with
        | .error error =>
          return .error (.handshake error)
        | .ok feedOutcome =>
          let (engine, loss) ←
            settleEffectsWithLoss client { engine with session := feedOutcome.state }
              feedOutcome.effects
          match loss with
          | some cause =>
            set engine
            return .error cause
          | none =>
            if engine.closed then
              set engine
              return .error (endedError engine)
            else if engine.session.connection.phase != .connected then
              set engine
              return .ok false
            else
              let (engine, failure) ← replayOnReplacement client engine
              match failure with
              | some cause =>
                set engine
                return .error cause
              | none =>
                let engine :=
                  { engine with reconnecting := false, attempt := 0, lossPending := none }
                let engine := if replacement then pushEvent engine .reconnected else engine
                set engine
                return .ok true
    match outcome with
    | .ok true => return .ok ()
    | .ok false => completeHandshake client channel clock deadline budgetMs replacement
    | .error error => return .error error

/-! ## Recovery -/

/-- Record a retry attempt's failure: announce the next attempt, or end the
client when the shared policy reports the budget exhausted.

A negative budget never exhausts; a finite one ends as `noServers` with the
number of attempts made, which is the attempt the client last announced. -/
private def attemptFailed (client : Client) (cause : ClientError) : IO Unit := do
  client.engine.atomically do
    let engine ← get
    if engine.closed || !engine.reconnecting then
      return ()
    else
      match Nats.Client.Recovery.attemptFailed (recoveryConfig engine.config) engine.attempt with
      | .retry attempt =>
        let engine := { engine with attempt }
        set (pushEvent engine (.reconnecting attempt cause))
      | .exhausted =>
        let engine ← endEngine client engine (some (.client .noServers))
        set engine

/-- Attach a freshly dialled carrier to the engine, unless the client ended
while the dial was in flight.

The replacement greeting's TLS fact is set here, so the core answers a `wss`
server's TLS demand and declares TLS in `CONNECT`. -/
private def attachChannel (client : Client) (channel : Channel) : IO Bool := do
  client.engine.atomically do
    let engine ← get
    if engine.closed || !engine.reconnecting then
      return false
    else
      set
        { engine with
            channel := some channel
            session :=
              { engine.session with
                  connection :=
                    { engine.session.connection with
                        carrierTlsEstablished := engine.config.scheme == Scheme.wss } } }
      return true

/-- Detach a failed attempt's carrier and reset only the connection-local state.

The retained subscription table, request instances and queued offline flushes
survive for the next attempt; the phase returns to awaiting the greeting, and
the replacement's INFO-derived policy and frame buffer are cleared.  This is
deliberately not `Session.onLoss`, which would fail the flushes the caller
queued for this replacement. -/
private def detachAttempt (client : Client) : IO Unit := do
  client.engine.atomically do
    let engine ← get
    if engine.closed then
      return ()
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

/-- Record an established loss and prepare the same client for a replacement.

The shared policy decides: a drain in progress ends as the typed reconnecting
close, `allowReconnect := false` ends with the loss's own cause, an empty budget
ends as `noServers`, and the remaining case enters recovery.  `Session.onLoss`
keeps the interests, request instances and their deadlines, resets only the
connection-local state, and reports each in-flight flush as lost; the `.reconnect`
effect it adds is this module's own decision, so it is filtered out.  The old
carrier is returned to be shut down after the lock is released. -/
private def handleLoss (client : Client) (cause : ClientError) : IO Unit := do
  let lostChannel ← client.engine.atomically do
    let engine ← get
    if engine.closed || engine.reconnecting then
      return none
    else
      let policy := recoveryConfig engine.config
      match Nats.Client.Recovery.lossDecision policy (engine.session.phase == .draining) with
      | .closeDraining =>
        let engine ← endEngine client engine (some (.client .reconnecting))
        set engine
        return none
      | .closeTerminal =>
        let engine ← endEngine client engine (some (.client cause))
        set engine
        return none
      | .closeNoServers =>
        let engine ← endEngine client engine (some (.client .noServers))
        set engine
        return none
      | .reconnect =>
        let oldChannel := engine.channel
        let loss := Nats.Client.Session.onLoss engine.session cause.message
        let effects := loss.effects.filter (fun effect =>
          match effect with
          | .reconnect _ => false
          | _ => true)
        let engine :=
          { engine with
              session := loss.state
              channel := none
              reconnecting := true
              attempt := 1
              pending := ByteArray.empty
              lossPending := none }
        let engine := pushEvent engine (.reconnecting 1 cause)
        let (engine, _) ← runEffects client engine effects
        set engine
        return oldChannel
  match lostChannel with
  | some channel => shutdownAttemptChannel channel
  | none =>
    let closed ← client.engine.atomically do
      return (← get).closed
    if closed then shutdownChannel client

/-- One recovery attempt: wait the policy's delay, dial the retained endpoint,
and complete the replacement handshake and replay.

A failed attempt is recorded through the shared policy, which either announces
and continues the next attempt or ends the client as `noServers`.  Waiting on the
client's recovery clock is interrupted by the client's end, so a close does not
wait out a retry delay. -/
private def recoverOnce (client : Client) : IO Unit := do
  let engine ← client.engine.atomically do
    return (← get)
  if engine.closed || !engine.reconnecting then
    return ()
  else
    let policy := recoveryConfig engine.config
    let clock := engine.recoveryClock
    let tls := engine.config.scheme == .wss
    let jitter ← clock.jitterBelow (Nats.Client.Recovery.jitterBound policy tls)
    let now ← clock.nowMs
    let target := Nats.Client.Recovery.retryDeadline policy now jitter
    if ← waitUntilOrStop client clock target then
      return ()
    else
      let engine ← client.engine.atomically do
        return (← get)
      if engine.closed || !engine.reconnecting then
        return ()
      else
        match ← dial engine.config with
        | .error cause => attemptFailed client cause
        | .ok channel =>
          if ← attachChannel client channel then
            let deadline := (← clock.nowMs) + engine.config.connectTimeoutMs
            match ← completeHandshake client channel clock deadline
                engine.config.connectTimeoutMs true with
            | .ok () => pure ()
            | .error cause =>
              detachAttempt client
              shutdownAttemptChannel channel
              attemptFailed client cause
          else
            shutdownAttemptChannel channel

/-! ## The read loop -/

/-- Read and recover until the client ends.

A lost established connection ends one iteration and the next one sees
`reconnecting`: it waits the policy's retry delay, dials, completes the greeting
and replay, and returns to reading.  Retry exhaustion ends the client.  Complete
frames before a malformed remainder are applied and delivered before recovery
runs, which is what preserves a valid prefix across recovery. -/
private partial def readLoop (client : Client) : IO Unit := do
  let engine ← client.engine.atomically do
    return (← get)
  if engine.closed then
    shutdownChannel client
    return ()
  else if engine.reconnecting then
    recoverOnce client
    readLoop client
  else
    match engine.channel with
    | none =>
      let _ ← client.engine.atomically do
        let engine ← get
        if engine.closed then
          return ()
        else
          let engine ← endEngine client engine
            (some (.text "the client has no connection to read"))
          set engine
      readLoop client
    | some channel =>
      match ← attempt (Channel.readDetailed? channel) with
      | .error error =>
        handleLoss client (.transport s!"reading from the server failed: {error}")
        readLoop client
      | .ok (.error (.tls error)) =>
        handleLoss client (.tls error)
        readLoop client
      | .ok (.error (.protocol message)) =>
        -- A WebSocket protocol or text refusal is the connection's terminal
        -- condition, not a transport loss: end with the carrier's text.
        let _ ← client.engine.atomically do
          let engine ← get
          if engine.closed then
            return ()
          else
            let engine ← endEngine client engine (some (.text message))
            set engine
        readLoop client
      | .ok (.error (.transport message)) =>
        handleLoss client (.transport message)
        readLoop client
      | .ok (.ok none) =>
        handleLoss client (.transport "the server closed the connection")
        readLoop client
      | .ok (.ok (some bytes)) =>
        let loss ← client.engine.atomically do
          let engine ← get
          if engine.closed then
            return none
          else
            match Nats.Client.Session.feed engine.session bytes with
            | .error error =>
              let engine ← endEngine client engine (some (.client (.handshake error)))
              set engine
              return none
            | .ok outcome =>
              let (engine, loss) ←
                settleEffectsWithLoss client { engine with session := outcome.state }
                  outcome.effects
              set engine
              return loss
        match loss with
        | some cause => handleLoss client cause
        | none => pure ()
        readLoop client

/-- The read loop as a task body: an unexpected failure ends the client loudly
instead of disappearing into an unobserved task. -/
private def readerBody (client : Client) : IO Unit := do
  match ← attempt (readLoop client) with
  | .ok () => pure ()
  | .error error =>
    IO.eprintln s!"Nats transport: the read loop failed: {error}"
    let _ ← client.engine.atomically do
      let engine ← get
      if engine.closed then
        return false
      else
        let engine ← endEngine client engine
          (some (.text s!"the read loop failed: {error}"))
        set engine
        return true
    shutdownChannel client

/-! ## Ending from a caller's side -/

/-- After a transition that ended the engine, release the WebSocket session.

A caller's transition ended the session, so the read loop is still waiting on a
message; closing the session wakes it to notice the end. -/
private def finishEnded (client : Client) (ended : Bool) : IO Unit := do
  if ended then shutdownChannel client

/-- Map a session refusal to the package's typed error, keeping the bounded
offline writer's own case apart. -/
private def commandError (error : Nats.Client.Session.CommandError) : ClientError :=
  match error with
  | .reconnectBufferExceeded => .reconnectBufferExceeded
  | _ => .command error

/-- After a command, act on a pending loss or release the carrier of an ended
client. -/
private def finishCommand (client : Client) (engine : Engine) : IO Unit := do
  match engine.lossPending with
  | some cause => handleLoss client cause
  | none => if engine.closed then shutdownChannel client

/-! ## Running a connected or offline command -/

/-- The offline writer's threshold for one admitted command.

The shared policy has already admitted the command, so the session is told its
writer has room for exactly this one whole command.  The bound itself is the
policy's, not a second rule here. -/
private def admittedWriter (pendingBytes : Nat) : Nat × Nat :=
  (pendingBytes, pendingBytes + 1)

/-! ## Starting -/

/-- Build the client around a session, the retained configuration, and the
carrier of the first attempt, if one connected. -/
private def mkClient (config : Config) (fetchClock : FetchClock)
    (recoveryClock : RecoveryClock) (channel : Option Channel) : IO Client := do
  let events ← Std.CloseableChannel.new (capacity := none)
  let stop ← Std.CloseableChannel.new (capacity := none)
  let session : Nats.Client.Session.State :=
    { connection :=
        { Nats.Connection.start config.credential config.signer with
            carrierTlsEstablished := config.scheme == .wss } }
  let engine ← Std.Mutex.new
    ({ session
       config
       channel
       inboxId := config.inboxId
       fetchClock
       recoveryClock } : Engine)
  let done ← IO.Promise.new
  let reader ← IO.mkRef (none : Option (Task (Except IO.Error Unit)))
  let closeFailure ← IO.mkRef (none : Option ClientError)
  let closeSettled ← IO.Promise.new
  let closeLock ← Std.Mutex.new ()
  return { engine, events, stop, done, reader, closeFailure, closeSettled, closeLock }

/-- Start the read/recovery loop. -/
private def startReader (client : Client) : IO Unit := do
  let task ← IO.asTask (readerBody client)
  client.reader.set (some task)

/-- Enter the retry lifecycle for a retry-eligible initial failure, reporting
attempt one with that failure as its cause. -/
private def enterInitialRetry (client : Client) (error : ClientError) : IO Unit := do
  client.engine.atomically do
    let engine ← get
    let engine := { engine with reconnecting := true, attempt := 1 }
    set (pushEvent engine (.reconnecting 1 error))

/-- The construction both public constructors share: the initial attempt's
dial and greeting, the recovery entry for a retry-eligible failure, and the
read/recovery loop's start. -/
private def startInternal (config : Config) (fetchClock : FetchClock)
    (recoveryClock : RecoveryClock) : IO (Except ClientError Client) := do
  match ← dial config with
  | .error error =>
    match Nats.Client.Recovery.initialFailure (recoveryConfig config) (retryEligible error) with
    | .reportFailure => return .error error
    | .retryInitial =>
      let client ← mkClient config fetchClock recoveryClock none
      enterInitialRetry client error
      startReader client
      return .ok client
  | .ok channel =>
    let client ← mkClient config fetchClock recoveryClock (some channel)
    let deadline := (← recoveryClock.nowMs) + config.connectTimeoutMs
    match ← completeHandshake client channel recoveryClock deadline
        config.connectTimeoutMs false with
    | .ok () =>
      startReader client
      return .ok client
    | .error error =>
      -- A greeting that ended the client with a terminal cause is not a
      -- retry-eligible attempt failure: its cause, not a fresh attempt, is the
      -- start's answer.
      if ← client.engine.atomically do return (← get).closed then
        shutdownChannel client
        return .error error
      else
        match Nats.Client.Recovery.initialFailure (recoveryConfig config) (retryEligible error) with
        | .reportFailure =>
          client.engine.atomically do
            let engine ← get
            if !engine.closed then
              let engine ← endEngine client engine (some (.client error))
              set engine
          shutdownChannel client
          return .error error
        | .retryInitial =>
          detachAttempt client
          shutdownAttemptChannel channel
          enterInitialRetry client error
          startReader client
          return .ok client

/-- Connect and start a client.

The initial attempt dials the configured carrier, completes the WebSocket
upgrade, then reads the server's `INFO` under `connectTimeoutMs`, writes the
`CONNECT` the core produced, and starts the read loop — so `start` returns only
after the handshake is on the wire, and a caller's first publish is not racing
it.  A `wss` connection verifies the peer's certificate chain and host name
before the upgrade is sent; a refusal is returned as `ClientError.tls` with its
shared category.  A retry-eligible failure is returned after one attempt by
default; with `retryOnFailedConnect` the client is returned live, reports
attempt one, and retries to a successful initial session.  A greeting that
demands a credential none was supplied for stays terminal either way. -/
def start (config : Config) : IO (Except ClientError Client) :=
  startInternal config .system .system

namespace Client.Testing

/-- **Test-only seam.**  Connect and start a client whose `fetch` reads
`fetchClock` for its local deadline.

Ordinary callers never call this: `start` stores `FetchClock.system`, and this
constructor exists so a check can drive a fetch's deadline deterministically
instead of waiting on a wall clock.  Recovery keeps `RecoveryClock.system`;
`startWithRecoveryClock` supplies the recovery clock.  It is not part of the
supported end-user API. -/
def startWithFetchClock (config : Config) (fetchClock : FetchClock) :
    IO (Except ClientError Client) :=
  startInternal config fetchClock .system

/-- **Test-only seam.**  Connect and start a client whose recovery retry waits,
jitter samples and greeting deadlines read `recoveryClock`.

Ordinary callers never call this: `start` stores `RecoveryClock.system`, and
this constructor exists so a check can release each retry wait and greeting
deadline exactly instead of waiting on a host clock.  Fetches keep
`FetchClock.system`.  It is not part of the supported end-user API. -/
def startWithRecoveryClock (config : Config) (recoveryClock : RecoveryClock) :
    IO (Except ClientError Client) :=
  startInternal config .system recoveryClock

/-- **Test-only seam.**  Connect and start a client whose `fetch` reads
`fetchClock` for its local deadline, and whose next fetch-inbox withdrawal
reports a refused `UNSUB`.

The refusal is exactly
`ClientError.command (.subscription "injected-fetch-sid")`, injected once for
the next fetch-inbox withdrawal only, so a check can observe that a successful
fetch does not hide a cleanup failure while the client stays open.  The
withdrawal that reports it sends no `UNSUB`, and a later fetch on the same
client withdraws its inbox normally.  Like `startWithFetchClock`, this is not
part of the supported end-user API. -/
def startWithFetchClockAndUnsubscribeFailure (config : Config)
    (fetchClock : FetchClock := .system) :
    IO (Except ClientError Client) := do
  match ← startInternal config fetchClock .system with
  | .error error => return .error error
  | .ok client =>
    client.engine.atomically do
      let engine ← get
      set { engine with fetchUnsubscribeFailure := true }
    return .ok client

end Client.Testing

/-! ## Commands -/

/-- Publish one message on a subject, optionally carrying a header block.

The session's own checks apply: an invalid subject, a payload or complete body
past the server's announced limit, or a phase that forbids publishing is its
typed refusal.  A transport failure during the write ends the client and is
reported as the session's failure.

While a replacement connection is awaited the command goes through the shared
policy's bounded writer: a publication that does not fit is refused with
`reconnectBufferExceeded`, and an admitted one is retained whole for the
replacement's replay.  Supplying a header block sends `HPUB` and requires the
server to have announced header support; the default sends `PUB` as before. -/
def Client.publish (client : Client) (subject : String) (payload : ByteArray)
    (headers : Option Nats.Headers.HeaderBlock := none) :
    IO (Except ClientError Unit) := do
  let (result, engine) ← client.engine.atomically do
    let engine ← get
    if engine.closed then
      return (Except.error (closedCommandError engine), engine)
    else
      let attempted : Except ClientError Nats.Client.Session.Outcome :=
        if engine.session.connection.phase == .awaitingInfo then
          match Nats.Client.Recovery.pendingDecision (recoveryConfig engine.config)
              engine.pending.size with
          | .refuse => .error .reconnectBufferExceeded
          | .admit =>
            let (pendingBytes, threshold) := admittedWriter engine.pending.size
            match Nats.Client.Session.publishWhileReconnecting engine.session subject none
                payload headers pendingBytes threshold with
            | .error error => .error (commandError error)
            | .ok outcome => .ok outcome
        else
          match Nats.Client.Session.publish engine.session subject none payload headers with
          | .error error => .error (commandError error)
          | .ok outcome => .ok outcome
      match attempted with
      | .error error => return (Except.error error, engine)
      | .ok outcome =>
        let (engine, loss) ←
          settleEffectsWithLoss client { engine with session := outcome.state } outcome.effects
        set engine
        match loss with
        | some cause => return (Except.error cause, engine)
        | none =>
          if engine.closed then
            return (Except.error (endedError engine), engine)
          else
            return (Except.ok (), engine)
  finishCommand client engine
  return result

/-- Publish one message on a subject, naming the subject a peer should answer on.

The reply subject is carried in the `PUB` frame beside the message's own
subject, and the session validates it with the same publish-subject rule: a
malformed reply is the session's typed refusal, raised before any state is
consulted, exactly like a malformed publish subject.  The payload limit and the
phase checks are the ordinary publish's, and the offline path uses the same
bounded writer.  A transport failure during the write enters recovery; the
settlement the command waits on is the answer's, not the write's. -/
def Client.publishWithReply (client : Client) (subject : String) (reply : String)
    (payload : ByteArray) : IO (Except ClientError Unit) := do
  let (result, engine) ← client.engine.atomically do
    let engine ← get
    if engine.closed then
      return (Except.error (closedCommandError engine), engine)
    else
      let attempted : Except ClientError Nats.Client.Session.Outcome :=
        if engine.session.connection.phase == .awaitingInfo then
          match Nats.Client.Recovery.pendingDecision (recoveryConfig engine.config)
              engine.pending.size with
          | .refuse => .error .reconnectBufferExceeded
          | .admit =>
            let (pendingBytes, threshold) := admittedWriter engine.pending.size
            match Nats.Client.Session.publishWhileReconnecting engine.session subject
                (some reply) payload none pendingBytes threshold with
            | .error error => .error (commandError error)
            | .ok outcome => .ok outcome
        else
          match Nats.Client.Session.publish engine.session subject (some reply) payload with
          | .error error => .error (commandError error)
          | .ok outcome => .ok outcome
      match attempted with
      | .error error => return (Except.error error, engine)
      | .ok outcome =>
        let engine ← settleEffects client { engine with session := outcome.state } outcome.effects
        set engine
        if engine.closed then
          return (Except.error (endedError engine), engine)
        else
          return (Except.ok (), engine)
  finishCommand client engine
  return result

/-- Subscribe to a subject, returning the subscription whose `next` hands over
its messages.

The session allocates the sid (`s<n>`), so no caller input can collide with a
request's inbox subscription, and the queue bounds in `options` apply to each
read's arrivals.  While a replacement connection is awaited the interest is
recorded for the replay without writing to the lost socket, so the replacement
subscribes it before any buffered publication. -/
def Client.subscribe (client : Client) (subject : String)
    (options : Nats.Options := {}) : IO (Except ClientError Subscription) := do
  let mailbox ← Std.CloseableChannel.new (capacity := none)
  let (result, engine) ← client.engine.atomically do
    let engine ← get
    if engine.closed then
      return (Except.error (closedCommandError engine), engine)
    else
      let attempted :=
        if engine.session.connection.phase == .awaitingInfo then
          Nats.Client.Session.subscribeWhileReconnecting engine.session subject none options
        else
          Nats.Client.Session.subscribe engine.session subject none options
      match attempted with
      | .error error => return (Except.error (commandError error), engine)
      | .ok (sid, outcome) =>
        let engine :=
          { engine with
              session := outcome.state
              mailboxes := engine.mailboxes ++ [{ sid, channel := mailbox }] }
        let engine ← settleEffects client engine outcome.effects
        set engine
        if engine.closed then
          return (Except.error (endedError engine), engine)
        else
          return (Except.ok { subject, sid, mailbox }, engine)
  finishCommand client engine
  return result

/-- Withdraw a subscription's interest.

The session refuses a sid it does not know.  A delivery the server had already
sent for the sid can still be in flight; the session treats it as the
connection's protocol violation, which is the core's rule and not this
package's.  While a replacement connection is awaited the interest is removed
from the replay table without writing to the lost socket. -/
def Client.unsubscribe (client : Client) (subscription : Subscription) :
    IO (Except ClientError Unit) := do
  let (result, engine) ← client.engine.atomically do
    let engine ← get
    if engine.closed then
      return (Except.error (closedCommandError engine), engine)
    else
      let attempted :=
        if engine.session.connection.phase == .awaitingInfo then
          Nats.Client.Session.unsubscribeWhileReconnecting engine.session subscription.sid
        else
          Nats.Client.Session.unsubscribe engine.session subscription.sid
      match attempted with
      | .error error => return (Except.error (commandError error), engine)
      | .ok outcome =>
        let engine ← settleEffects client engine outcome.effects
        set engine
        if engine.closed then
          return (Except.error (endedError engine), engine)
        else
          return (Except.ok (), engine)
  finishCommand client engine
  return result

/-! ## Pulling a batch -/

/-- What one wait on a fetch's reply inbox produced: a message, the client's
end, or the local deadline. -/
private inductive FetchWait where
  /-- The fetch inbox handed over a message. -/
  | message (msg : Nats.Msg)
  /-- The client ended, closing the inbox with nothing left in it. -/
  | ended
  /-- The local deadline elapsed. -/
  | deadline

/-- The typed error a fetch reports when the client ended under it. -/
private def fetchEndedError (client : Client) : IO ClientError := do
  client.engine.atomically do
    let engine ← get
    return endedError engine

/-- Withdraw a fetch's reply inbox, reporting a withdrawal that failed while the
client was still open.

Every path a fetch takes withdraws the inbox.  A client that has already ended
refuses the withdrawal by phase, and that end is the fetch's own result or its
own cause, so it is not reported a second time; any other refusal is returned
for the caller to read.  A client built through
`Client.Testing.startWithFetchClockAndUnsubscribeFailure` carries one armed
refusal: this withdrawal consumes it and reports it while the client is open,
without sending an `UNSUB`, which is what a refused withdrawal is. -/
private def withdrawFetchInbox (client : Client) (subscription : Subscription) :
    IO (Except ClientError Unit) := do
  let (armed, ended) ← client.engine.atomically do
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
  match ← Client.unsubscribe client subscription with
  | .ok () => return .ok ()
  | .error error =>
    let ended ← client.engine.atomically do
      let engine ← get
      return engine.closed
    if ended then
      return .ok ()
    else
      return .error error

section Pull

open Nats.JetStream
open Nats.JetStream.Fetch

/-- Finish a fetch at its local deadline: take a delivery the transport has
already handed to the mailbox, and report the batch accumulated so far once the
mailbox holds none.

The mailbox is read without waiting, so a message that is already available is
never dropped by the deadline, and its `status` stays `none` because the
deadline is this client's rather than the server's. -/
private partial def drainExpired (subscription : Subscription)
    (state : Fetch.Receive.State) : IO (Except ClientError Fetch.Batch) := do
  if state.finished || !state.hasRoom then
    return .ok state.toBatch
  match ← Std.CloseableChannel.tryRecv subscription.mailbox with
  | some message => drainExpired subscription (Fetch.Receive.stepMessage state message)
  | none => return .ok state.toBatch

/-- Receive on a fetch's reply inbox until the batch is complete.

The state machine's own decisions end the loop: a terminal status or the
requested count returns the batch it holds.  Otherwise the inbox is raced
against `clock`'s wait for the absolute `deadline`, and each message is fed to
`Fetch.Receive.stepMessage`.  The wait is armed only while time remains, so a
clock whose time has already reached the deadline is not asked to wait again.

A client that ends closes the inbox and is the one case that returns an error —
unless the deadline is due at the same moment, which wins, because a deadline
ready together with the end is the pinned result.  If the wait wins, a delivery
the transport has already handed to the mailbox is still taken first, and only
then does the accumulated batch come back. -/
private partial def receiveBatch (client : Client) (subscription : Subscription)
    (clock : FetchClock) (deadline : Nat) (state : Fetch.Receive.State) :
    IO (Except ClientError Fetch.Batch) := do
  if state.finished || !state.hasRoom then
    return .ok state.toBatch
  else if deadline ≤ (← clock.nowMs) then
    drainExpired subscription state
  else
    let wait ← clock.waitUntil deadline
    let arriving : Selectable FetchWait :=
      { selector := Std.CloseableChannel.recvSelector subscription.mailbox
        cont := fun
          | some message => pure (.message message)
          | none => pure .ended }
    let expiring : Selectable FetchWait :=
      { selector := wait
        cont := fun () => pure .deadline }
    match ← Async.block (Selectable.one #[arriving, expiring]) with
    | .message message =>
      receiveBatch client subscription clock deadline
        (Fetch.Receive.stepMessage state message)
    | .deadline => drainExpired subscription state
    | .ended =>
      if deadline ≤ (← clock.nowMs) then
        drainExpired subscription state
      else
        return .error (← fetchEndedError client)

/-- Fetch one batch of messages from one pull consumer.

The request is published on
`$JS.API.CONSUMER.MSG.NEXT.<stream>.<consumer>` with a reply inbox from this
client's fetch namespace: `FETCH.<inboxId>.<counter>`, where the counter is
handed out under the client's own mutex.  It is a namespace of its own, so a
fetch's inbox never collides with the request tracker's
`INBOX.<inboxId>.<counter>`, and concurrent fetches on one client answer on
distinct inboxes.  The inbox is subscribed before the request is published, so
no reply can arrive before the subscription exists.

Only a request this client can honestly send is sent.  A stream or consumer
name that is not a single subject token is refused with
`ClientError.fetchRequest`, and so is a request that
`Nats.JetStream.Fetch.FetchRequest.toJson?` will not write — a batch below
one, for instance.  Neither refusal publishes anything.

Replies are classified by `Nats.JetStream.Fetch.classify` and counted by
`Nats.JetStream.Fetch.Receive.stepMessage`: an ordinary delivery fills the
batch in arrival order, an idle heartbeat changes nothing, and a terminal
status (404 no messages, 408 request timeout, 409 consumer deleted, or an
unrecognized one) ends the batch and is reported as the batch's own `status`.
The call stops at the requested count, at a terminal status, when the client
ends, or when `timeoutMs` elapses.

`timeoutMs` is this client's local deadline, not the server's `expires`.  It is
measured on the client's own clock from the moment the request was published: a
client normally holds the system clock, and only a client built for a check
holds another (see `Client.Testing.startWithFetchClock`).
When the deadline elapses with part of the batch in hand, the call returns
`Except.ok` with the deliveries already received and no status, so the deadline
never discards them, and `Batch.messages.length` against `FetchRequest.batch`
tells the caller how far the batch got.  A server's 408 is that status,
reported separately when it arrives before the deadline.

The call returns `Except.error` in two cases: a client that ends under it, with
the end's typed cause, and a fetch inbox this open client refuses to withdraw,
which is that refusal itself rather than the batch it would have reported.  A
deadline that is due at the same moment as the end wins and returns the batch
instead, and an earlier publish or receive failure stays the error the call
returns even when its cleanup also fails.  A withdrawal refused after the
client ended is benign, because that end has already released the subscription.

The inbox is withdrawn on every completion, refusal and deadline path.  This is
a one-shot batch primitive: it does not reuse `Client.request`'s
single-settlement tracker, and a caller that wants another batch calls `fetch`
again once the current batch has been processed. -/
def Client.fetch (client : Client) (stream consumer : String)
    (request : FetchRequest) (timeoutMs : Nat := 30000) :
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
  let allocated : Except ClientError String ← client.engine.atomically do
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
  match ← Client.subscribe client inbox with
  | .error error => return .error error
  | .ok subscription =>
    match ← Client.publishWithReply client
        s!"$JS.API.CONSUMER.MSG.NEXT.{stream}.{consumer}" inbox payload with
    | .error error =>
      let _ ← withdrawFetchInbox client subscription
      return .error error
    | .ok () =>
      -- The deadline is measured on the client's own clock, and starts once
      -- the request is on the wire, so the wait bounds the receive rather
      -- than the publication.
      let clock ← client.engine.atomically do
        let engine ← get
        return engine.fetchClock
      let started ← clock.nowMs
      let result ← receiveBatch client subscription clock (started + timeoutMs)
        (Fetch.Receive.State.initial request)
      -- An earlier publish or receive failure stays the error the call
      -- returns; when the receive succeeded, a withdrawal this client refused
      -- is the failure the caller reads instead of the batch.
      let cleanup ← withdrawFetchInbox client subscription
      match result with
      | .error error => return .error error
      | .ok batch =>
        match cleanup with
        | .ok () => return .ok batch
        | .error error => return .error error

end Pull

/-- Send one request and wait for its answer: the core's request/reply, with the
transport supplying the deadline the core reads as an input.

The answer is the settled `RequestResult`: a message, or `noResponders`,
`timeout`, or `closed` with the cause.  The command's own refusal — an invalid
subject or a phase that forbids publishing — is the outer error, because no
request instance was begun.  `timeoutMs` is reported to the core as its timeout
input, so the instance settles with `timeout` and its inbox is withdrawn exactly
as a caller's timer would have done it.

While a replacement connection is awaited the inbox becomes a replay-table entry
and the request's `PUB` joins the same bounded offline writer as an ordinary
publication, so the replacement subscribes the inbox before it writes the
request.  A supplied header block travels with the request's own `HPUB`, and the
server must have announced header support; the generated inbox remains the reply
subject either way, so the matching answer settles the same instance. -/
def Client.request (client : Client) (subject : String) (payload : ByteArray)
    (timeoutMs : Nat := 5000)
    (headers : Option Nats.Headers.HeaderBlock := none) :
    IO (Except ClientError Nats.RequestResult) := do
  let settlement ← Std.CloseableChannel.new (capacity := none)
  let (result, engine) ← client.engine.atomically do
    let engine ← get
    if engine.closed then
      return (Except.error (closedCommandError engine), engine)
    else
      let attempted : Except ClientError (Nat × Nats.Client.Session.Outcome) :=
        if engine.session.connection.phase == .awaitingInfo then
          match Nats.Client.Recovery.pendingDecision (recoveryConfig engine.config)
              engine.pending.size with
          | .refuse => .error .reconnectBufferExceeded
          | .admit =>
            let (pendingBytes, threshold) := admittedWriter engine.pending.size
            match Nats.Client.Session.requestWhileReconnecting engine.session engine.inboxId
                subject payload headers pendingBytes threshold with
            | .error error => .error (commandError error)
            | .ok started => .ok started
        else
          match Nats.Client.Session.request engine.session engine.inboxId subject payload
              headers with
          | .error error => .error (commandError error)
          | .ok started => .ok started
      match attempted with
      | .error error => return (Except.error error, engine)
      | .ok (handle, outcome) =>
        let engine :=
          { engine with
              session := outcome.state
              requests := engine.requests ++ [{ handle, channel := settlement }] }
        let engine ← settleEffects client engine outcome.effects
        set engine
        if engine.closed then
          return (Except.error (endedError engine), engine)
        else
          return (Except.ok handle, engine)
  finishCommand client engine
  match result with
  | .error error => return .error error
  | .ok handle =>
    -- The deadline is the core's input, so it settles the instance through the
    -- same transition a caller's own timer would use.
    let _ ← IO.asTask do
      if ← sleepOrClosed client timeoutMs then
        return ()
      let _ ← client.engine.atomically do
        let engine ← get
        if engine.closed then
          return false
        else
          let timed := Nats.Client.Session.onTimeout engine.session handle
          let engine ← settleEffects client { engine with session := timed.state } timed.effects
          set engine
          return engine.closed
    match ← Std.CloseableChannel.Sync.recv settlement with
    | some result => return .ok result
    | none => return .error (.transport "the request settled without a result")

/-- Ask the server to confirm everything sent so far, and wait for its `PONG`.

The core's flush is a numbered `PING` whose `PONG` settles it; this command
reads the session's pending flush numbers after every transition, so the wait
ends on the acknowledgement itself rather than on a guess about the wire.  A
server that stops answering ends the wait at `timeoutMs` with a transport
failure, and the flush stays in the session until the connection ends.

While a replacement connection is awaited the flush takes its number now and
records it in the ordered purpose queue: its `PING` is written only after the
replacement handshake, which the replay's last step performs, and each then
settles through the ordinary `PONG` path.  A flush that was in flight when the
connection was lost is answered with `nats: connection closed` and is not
re-armed. -/
def Client.flush (client : Client) (timeoutMs : Nat := 5000) :
    IO (Except ClientError Unit) := do
  let answer ← Std.CloseableChannel.new (capacity := none)
  let (result, engine) ← client.engine.atomically do
    let engine ← get
    if engine.closed then
      return (Except.error (closedCommandError engine), engine)
    else
      let attempted : Except ClientError (Option Nat × Nats.Client.Session.Outcome) :=
        if engine.session.connection.phase == .awaitingInfo then
          match Nats.Client.Session.flushWhileReconnecting engine.session with
          | .error error => .error (commandError error)
          | .ok (id, outcome) => .ok (some id, outcome)
        else
          match Nats.Connection.flush engine.session.connection with
          | .error reason => .error (commandError (.connection reason))
          | .ok flushed => .ok (none, Nats.Client.Session.absorb engine.session flushed none)
      match attempted with
      | .error error => return (Except.error error, engine)
      | .ok (offlineId, outcome) =>
        let id := offlineId.getD engine.session.connection.nextFlush
        let engine :=
          { engine with
              session := outcome.state
              flushes := engine.flushes ++ [{ id, channel := answer }] }
        let engine ← settleEffects client engine outcome.effects
        set engine
        if engine.closed then
          return (Except.error (endedError engine), engine)
        else
          return (Except.ok (), engine)
  finishCommand client engine
  match result with
  | .error error => return .error error
  | .ok () =>
    let _ ← IO.asTask do
      if ← sleepOrClosed client timeoutMs then
        return ()
      Std.CloseableChannel.Sync.send answer
        (some (.text s!"no PONG arrived within {timeoutMs} ms"))
    match ← Std.CloseableChannel.Sync.recv answer with
    | some none => return .ok ()
    | some (some (.text message)) => return .error (.transport s!"flush: {message}")
    | some (some (.tls error)) => return .error (.tls error)
    | some (some (.client error)) => return .error error
    | none => return .error (.transport "flush: the client ended before the acknowledgement arrived")

/-- Drain and close: stop accepting new commands, hand over what is queued, and
end cleanly once the flush the drain issues is acknowledged and every request
has settled.

`timeoutMs` is the drain deadline: when it elapses the session closes anyway, so
a server that stops answering cannot hold the close forever.  The command
returns once the client has ended; `waitClosed` reports the end's cause, `none`
for the clean completion the acknowledged drain produces.

A drain asked for while a replacement connection is awaited closes the client
and reports `nats: connection reconnecting` instead of pretending the drain
completed, and a loss during the drain is the same typed end. -/
def Client.drain (client : Client) (timeoutMs : Nat := 5000) :
    IO (Except ClientError Unit) := do
  let reconnecting ← client.engine.atomically do
    let engine ← get
    if !engine.closed && engine.session.connection.phase == .awaitingInfo then
      let engine ← endEngine client engine (some (.client .reconnecting))
      set engine
      return true
    else
      return false
  if reconnecting then
    shutdownChannel client
    return .error .reconnecting
  let (result, engine) ← client.engine.atomically do
    let engine ← get
    if engine.closed then
      return (Except.error (closedCommandError engine), engine)
    else
      match Nats.Client.Session.drain engine.session with
      | .error error => return (Except.error (commandError error), engine)
      | .ok outcome =>
        let engine ← settleEffects client { engine with session := outcome.state } outcome.effects
        set engine
        if engine.closed then
          return (Except.error (endedError engine), engine)
        else
          return (Except.ok (), engine)
  finishCommand client engine
  match result with
  | .error error => return .error error
  | .ok () =>
    if !(← client.engine.atomically do return (← get).closed) then
      let _ ← IO.asTask do
        if ← sleepOrClosed client timeoutMs then
          return ()
        let _ ← client.engine.atomically do
          let engine ← get
          if engine.closed then
            return false
          else
            let ended := Nats.Client.Session.onDrainDeadline engine.session
            let engine ← settleEffects client { engine with session := ended.state } ended.effects
            set engine
            return engine.closed
    let _ ← IO.wait client.done.result?
    let cause ← client.engine.atomically do
      let engine ← get
      return engine.cause.map End.toClientError
    let closed ← client.engine.atomically do
      let engine ← get
      return engine.closed
    finishEnded client closed
    match cause with
    | some .reconnecting => return .error .reconnecting
    | _ => return .ok ()

/-- Close now: settle every pending request, hand over the queued messages, and
end without waiting for anything.

The core's close is immediate; values already handed to a mailbox stay
receivable after it.  The WebSocket carrier's close runs before this returns:
its typed failure is this call's error when the session close succeeded, and is
appended to a primary `.transport` session error rather than replacing it.  A
primary cause the session ended with — a retry exhaustion racing this close, for
example — is this call's error as well, with the close failure appended to its
text rather than replacing it; `.ok` is reported only when the session ended
cleanly and the carrier close succeeded. -/
def Client.close (client : Client) : IO (Except ClientError Unit) := do
  let (result, engine) ← client.engine.atomically do
    let engine ← get
    match Nats.Client.Session.close engine.session with
    | .error error => return (Except.error (commandError error), engine)
    | .ok outcome =>
      let engine ← settleEffects client { engine with session := outcome.state } outcome.effects
      set engine
      return (Except.ok (), engine)
  finishCommand client engine
  -- A client that had already ended was shut down by whatever ended it; await
  -- that shutdown so this call cannot miss its recorded failure.
  if (← client.engine.atomically do return (← get).closed) then
    let _ ← IO.wait client.closeSettled.result?
  let close ← client.closeFailure.get
  -- The close transition itself can succeed while the session was already
  -- ended by another path (a racing read-loop failure, say).  That end cause is
  -- the primary failure, and the carrier's close failure is appended to it, not
  -- allowed to replace it.
  let primary ← client.engine.atomically do
    let engine ← get
    return engine.cause.map End.toClientError
  match result with
  | .error error =>
      -- The core refuses to close a session another path already ended; that
      -- end's cause is the primary failure, so report it (with the carrier's
      -- close failure appended) instead of the phase refusal that names it.
      match primary with
      | some cause =>
          match close with
          | some failure => return .error (addCloseNote cause failure)
          | none => return .error cause
      | none =>
          match close with
          | some failure => return .error (addCloseNote error failure)
          | none => return .error error
  | .ok () =>
      match primary with
      | some cause =>
          match close with
          | some failure => return .error (addCloseNote cause failure)
          | none => return .error cause
      | none =>
          match close with
          | some failure => return .error failure
          | none => return .ok ()

/-- The next recoverable event the session reported: a server `-ERR` it could
continue past, a drop at a subscription's bound, or a message held outside a
full queue.

One caller consumes the event channel; a `none` means the client has ended. -/
def Client.nextEvent (client : Client) : IO (Option Nats.Event) :=
  Std.CloseableChannel.Sync.recv client.events

/-- Pop the latest unread lifecycle event, without waiting.

`none` means no event is queued now — whether the client is active or terminal —
and never means the stream is closed; use `waitClosedDetailed` for terminal
state.  At most one event is held: a new one replaces an unread event and adds
one to its coalescing count.  The values are `.reconnecting attempt cause` when
a retry is announced, `.reconnected` once a replacement handshake and replay
completed, and `.closed cause attempts` when the client ended. -/
def Client.nextReconnectEvent? (client : Client) : IO (Option ReconnectEvent) :=
  client.engine.atomically do
    let engine ← get
    match engine.eventSlot with
    | none => return none
    | some event =>
      set { engine with eventSlot := none }
      return some event

/-- The typed cause the client ended with, once it has ended; `none` for a
clean end.  A verified TLS stream's failure is `ClientError.tls` with its own
category, so a caller can tell a refused peer, a handshake deadline and a
truncated stream apart from a WebSocket-layer close; an exhausted retry budget
is `ClientError.noServers`.

The channel's shutdown is awaited here, so a close that failed in the background
after the engine ended is reported: as the answer when the end was clean, and
appended to a primary `.transport` cause (never replacing it) when there was
one. -/
def Client.waitClosedDetailed (client : Client) : IO (Option ClientError) := do
  let cause ← IO.wait client.done.result?
  -- The channel's shutdown is part of how the client ends, so its typed result
  -- is awaited here rather than being lost to a background task.  An existing
  -- primary cause stays the answer; a clean end is superseded by a failed close.
  let _ ← IO.wait client.closeSettled.result?
  let close ← client.closeFailure.get
  match cause.getD none with
  | some primary =>
      match close with
      | some failure => return (some (addCloseNote primary failure))
      | none => return (some primary)
  | none => return close

/-- The cause the client ended with, once it has ended; `none` for a clean end.
Blocks until the client ends. -/
def Client.waitClosed (client : Client) : IO (Option String) := do
  let cause ← client.waitClosedDetailed
  return cause.map ClientError.message

end WS
end Transport
end Nats
