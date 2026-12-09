/-
  The WebSocket transport's client: the read loop, the effect executor, and the
  commands a caller drives.

  The core is a pure machine.  This module supplies what it deliberately lacks:
  a WebSocket session, a thread that reads it, and a place for its effects to
  land.  One `Client` owns one `Nats.Transport.WS.Channel` and one
  `Nats.Client.Session`.  Its state is guarded by one mutex, and every state
  change runs the session's transition and then carries out that transition's
  effects in the session's own order, while the mutex is still held.  That is
  what makes the wire order the effect order: no second writer can slip bytes
  between two effects of one transition.

  ## The read loop

  The loop takes one WebSocket binary message at a time and hands its payload to
  `Nats.Client.Session.feed`, which executes what the feed produced.  `feed`
  keeps a NATS frame that arrived in two messages in the connection's buffer, so
  a message boundary is not a frame boundary.  The greeting is a frame like any
  other: the core parses the server's `INFO` and emits `CONNECT`, so the
  handshake is the core's, and this module's part is to write the `CONNECT` the
  core produced before it reports the client as ready.  A greeting the core
  refuses (TLS, missing credentials) ends the start with the core's typed
  reason.

  After a transition the loop drains every client subscription's queue into that
  subscription's mailbox.  The core queues a delivery and hands it to the caller
  only on a dequeue, so the loop performs the dequeue the caller would otherwise
  have to be told about; the queue's bounds therefore apply to what one message
  enqueues, and the mailbox holds what has left the queue.

  ## What ends the client

  The core's `closed` effect ends it, with the core's cause.  A session that
  closes ends it with the peer's close, and a read or write that fails ends it
  with the failure's own cause.  A verified TLS stream's failure ends it with
  that typed TLS error, so a caller can tell a refused peer, a handshake
  deadline and a truncated stream apart from a WebSocket-layer close.  In every
  case the mailboxes and the event channel are closed (their already-queued
  values stay receivable), every pending request settles as `closed` with that
  cause, every waiting flush is answered, and the WebSocket session is closed.
  A caller sees the end as `none` from a subscription's next once the mailbox
  drains, as the `closed` settlement of a pending request, and as the cause
  `Client.waitClosed` or `Client.waitClosedDetailed` reports.  A mailbox and the
  event channel are closed, not emptied: the values already queued in them stay
  receivable.
-/
import NatsTransport.WS.Channel
import Nats.Client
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

/-- What a client needs to reach a server.

The credential and the signer are the core's own values: this package chooses
the session, not the authentication.  `inboxId` is the caller-supplied token the
core builds each request's reply inbox from (`INBOX.<inboxId>.<counter>`), and
`connectTimeoutMs` bounds name resolution, the TCP connection, the TLS
handshake, the WebSocket upgrade, and the wait for the server's `INFO`, so a
listener that accepts a connection and never speaks does not hang the start.

The scheme names the carrier, and the port is the listener's own: `ws` keeps
the historical default of `80`, while a `wss` caller names the port its TLS
listener or TLS-terminating ingress uses.  The port is never inferred from the
scheme, so `wss` with the default port is a caller's explicit mistake rather
than a silent rewrite. -/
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
  /-- The bound on resolution, TCP connect, the TLS handshake, the upgrade and the `INFO` wait. -/
  connectTimeoutMs : Nat := 5000

/-- Why a client operation produced no result.

The seven cases name seven repairs.  `handshake` is the core's refusal of the
server's greeting — a TLS demand this connection's carrier cannot meet, or a
credential it was not given.  `command` is the session's refusal of a caller
command, a subject or a phase.  `subject` is the service's refusal of a subject
it cannot route — not an exact key — raised before it is subscribed.  `connect`
is a TCP connection or WebSocket upgrade that never completed — a listener that
is not up yet is worth retrying.  `tls` is the verified TLS layer's own failure: a refused
certificate chain or host name, a handshake that ran out its deadline, or the
stream over an established session failing; it keeps the TLS layer's typed
category, so a caller distinguishes a refused peer from a truncated stream.
`transport` is a client that ended under the operation: a failed read or write,
a malformed frame, a peer's close, or a wait that ran out; it carries the
cause, which is the string a caller had to match against the server's own
report.  `fetchRequest` is a pull request refused before anything was sent — a
stream or consumer name that is not a single subject token, or a request the
encoder will not write — carrying the refusal's own message. -/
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

instance : ToString ClientError where
  toString := ClientError.message

/-- Why the client ended: a verified TLS stream's own failure, kept typed so a
caller sees its category, or any other cause's text. -/
private inductive End where
  /-- The end's cause, in words. -/
  | text (message : String)
  /-- The verified TLS stream failed. -/
  | tls (error : TLS.Error)

/-- The end's cause in words. -/
private def End.message : End → String
  | .text message => message
  | .tls error => Nats.Transport.WS.TLS.errorMessage error

/-- The end's cause as the caller's typed error. -/
private def End.toClientError : End → ClientError
  | .text message => .transport message
  | .tls error => .tls error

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

/-! ## The test-only fetch clock

`Client.Testing` is the construction seam a check uses to drive a fetch's local
deadline without reading a wall clock.  It is not part of the supported
end-user API: ordinary callers construct clients with `start`, which stores
`FetchClock.system`. -/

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

end Client.Testing

open Client.Testing

/-- Everything the transport keeps beside the session, guarded by the client's
one mutex.

`session` is the core's state.  `mailboxes` are the subscriptions the session's
deliveries land in.  `requests` are the request instances a caller is waiting
on and `flushes` the flushes waiting for a `PONG`.  `closed` and `cause` record
the end, so a command that arrives afterwards is refused with the end's own
reason rather than a generic one. -/
private structure Engine where
  /-- The core session. -/
  session : Nats.Client.Session.State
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
  `Client.Testing.startWithFetchClock` or
  `Client.Testing.startWithFetchClockAndUnsubscribeFailure`. -/
  fetchClock : FetchClock := .system
  /-- Whether the next fetch-inbox withdrawal reports a refusal instead of
  withdrawing the inbox.  Only
  `Client.Testing.startWithFetchClockAndUnsubscribeFailure` arms it, and that
  withdrawal consumes it, so the refusal is injected once. -/
  fetchUnsubscribeFailure : Bool := false

/-- A connected NATS client over one WebSocket session.

The value is shared by its callers; every command and every read serializes on
one mutex, so a `Client` may be used from several threads.  The subscription and
event mailboxes are outside that mutex and are read without it. -/
structure Client where
  private mk ::
  /-- The WebSocket session. -/
  channel : Channel
  /-- The session and everything beside it. -/
  engine : Std.Mutex Engine
  /-- The recoverable events the session reported. -/
  events : Std.CloseableChannel.Sync Nats.Event
  /-- Closed when the client ends, so waiting timers and the read loop stop. -/
  stop : Std.CloseableChannel.Sync Unit
  /-- Resolves once the handshake is on the wire, or with the reason it was not. -/
  ready : IO.Promise (Except ClientError Unit)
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

/-! ## Ending -/

/-- End the engine with this cause: settle every waiting request as `closed`,
answer every waiting flush, close every mailbox and the event channel, and
resolve the client's own promises.

Only the first end has an effect, so a caller's close racing the read loop's
failure ends the client once, with the cause that came first.  The values
already queued in a mailbox stay receivable after it is closed; a subscription's
`next` returns them and then `none`. -/
private partial def endEngine (client : Client) (engine : Engine) (cause : Option End) :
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
  IO.Promise.resolve (cause.map End.toClientError) client.done
  if !(← client.ready.isResolved) then
    let reason := cause.getD (.text "the connection ended before the handshake completed")
    IO.Promise.resolve (.error (End.toClientError reason)) client.ready
  return { engine with closed := true, cause, requests := [], flushes := [] }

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

/-- Close the WebSocket session after the engine ended, recording the channel's
typed failure instead of losing it in a background task.

The shutdown runs once.  Every end path calls this, so `waitClosedDetailed` can
wait for `closeSettled` and report a close failure that happened after the
engine's own end cause was decided. -/
private def shutdownChannel (client : Client) : IO Unit := do
  client.closeLock.atomically fun _ => do
    if ← client.closeSettled.isResolved then
      return ()
    let outcome ← Channel.closeDetailed client.channel
    match outcome with
    | .ok () => pure ()
    | .error failure => client.closeFailure.set (some (closeClientError failure))
    IO.Promise.resolve () client.closeSettled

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

/-- Carry out one session effect list in order, updating the engine as effects
report their outcome.  Returns the engine and whether it ended.

A delivery goes to the mailbox its sid names; a settlement resolves the request
waiting on that handle; an event goes to the client's event channel; a send is
one binary WebSocket message; a close ends the engine.  A failed write ends the
engine with its cause and stops the list, because a transport that cannot write
cannot honestly continue the transition it was carrying out: the caller learns
the cause through the engine's end rather than through a partially applied
effect list.  A write the verified TLS stream refused ends it with that typed
TLS failure, not with a plain transport message.

A delivery for a sid no mailbox names, or a settlement for a handle nobody
waits on, is an inconsistency between this module's bookkeeping and the
session's; it throws, because carrying on would hide a delivery or a settlement
the caller is owed. -/
private partial def runEffects (client : Client) (engine : Engine) :
    List Nats.Client.Session.Effect → IO (Engine × Bool)
  | [] => return (engine, engine.closed)
  | effect :: rest =>
    if engine.closed then
      return (engine, true)
    else
      match effect with
      | .send bytes => do
        match ← attempt (Channel.writeDetailed client.channel bytes) with
        | .ok (.ok ()) => runEffects client engine rest
        | .ok (.error (.tls error)) => do
          let engine ← endEngine client engine (some (.tls error))
          return (engine, true)
        | .ok (.error (.transport message)) => do
          let engine ← endEngine client engine (some (.text message))
          return (engine, true)
        | .error error => do
          let cause := s!"writing to the server failed: {error}"
          let engine ← endEngine client engine (some (.text cause))
          return (engine, true)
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
      -- This client does not implement reconnect.  A publication the core
      -- wanted buffered for a replacement connection therefore ends the client
      -- through the ordinary terminal path rather than being dropped, and a
      -- flush the lost connection held is settled with its typed failure
      -- instead of being left for the terminal sweep.
      | .buffer _ => do
        let engine ← endEngine client engine
          (some (.text "the client does not reconnect, so a publication cannot be buffered"))
        return (engine, true)
      | .flushClosed id => do
        match engine.flushes.find? (fun flush => flush.id == id) with
        | none => runEffects client engine rest
        | some flush => do
          Std.CloseableChannel.Sync.send flush.channel (some (.text "nats: connection closed"))
          Std.CloseableChannel.Sync.close flush.channel
          runEffects client
            { engine with flushes := engine.flushes.filter (fun other => other.id != id) }
            rest
      | .reconnect cause => do
        let engine ← endEngine client engine (some (.text cause))
        return (engine, true)
      | .closed cause => do
        let engine ← endEngine client engine (cause.map End.text)
        return (engine, true)

/-- Drain one subscription's queue into its mailbox, repeatedly, until the queue
is empty.

The session hands a queued message over only on a dequeue, so this is the
caller's dequeue performed as soon as a read has filled the queue.  A fatal end
during the hand-over stops the drain, since nothing more may be delivered. -/
private partial def drainSid (client : Client) (engine : Engine) (sid : String) : IO Engine := do
  if engine.closed then
    return engine
  let (session, effects) := Nats.Client.Session.dequeueInto engine.session sid
  if effects.isEmpty then
    return engine
  else
    let (engine, ended) ← runEffects client { engine with session } effects
    if ended then return engine else drainSid client engine sid

/-- Drain every client subscription's queue, in subscription order. -/
private def drainInterests (client : Client) (engine : Engine) : IO Engine := do
  let sids := engine.session.interests.map (fun interest => interest.subscription.sid)
  let mut engine := engine
  for sid in sids do
    engine ← drainSid client engine sid
  return engine

/-- Finish a transition: run its effects, drain the queues, and mark what it
completed.

The readiness promise resolves after the handshake's `CONNECT` has been written,
not before: a caller that starts publishing as soon as `start` returns has a
connection the server has already been told about. -/
private def settleEffects (client : Client) (engine : Engine)
    (effects : List Nats.Client.Session.Effect) : IO Engine := do
  let (engine, ended) ← runEffects client engine effects
  if ended then
    return engine
  let engine ← drainInterests client engine
  let engine ← resolveFlushes engine
  if engine.session.connection.phase == .connected && !(← client.ready.isResolved) then
    IO.Promise.resolve (.ok ()) client.ready
  return engine

/-! ## The read loop -/

/-- Take messages from the WebSocket session until the client ends.

A binary message's payload goes to `Nats.Client.Session.feed`; whatever the feed
produced is carried out before the next message.  A text frame, a failed read,
and a greeting the core refused all end the client, and a peer's close ends it
with the peer's close as the cause.  A session that ended because its verified
TLS stream failed ends it with that typed TLS error, while a WebSocket-layer
failure stays a transport cause. -/
partial def readLoop (client : Client) : IO Unit := do
  match ← attempt (Channel.readDetailed? client.channel) with
  | .error error =>
    let ended ← client.engine.atomically do
      let engine ← get
      if engine.closed then
        return false
      else
        let engine ← endEngine client engine
          (some (.text s!"reading from the server failed: {error}"))
        set engine
        return true
    if ended then shutdownChannel client
    return
  | .ok (.error (.tls error)) =>
    let ended ← client.engine.atomically do
      let engine ← get
      if engine.closed then
        return false
      else
        let engine ← endEngine client engine (some (.tls error))
        set engine
        return true
    if ended then shutdownChannel client
    return
  | .ok (.error (.transport message)) =>
    let _ ← client.engine.atomically do
      let engine ← get
      if engine.closed then
        return false
      else
        let engine ← endEngine client engine (some (.text message))
        set engine
        return true
    shutdownChannel client
    return
  | .ok (.ok none) =>
    let _ ← client.engine.atomically do
      let engine ← get
      if engine.closed then
        return false
      else
        let engine ← endEngine client engine (some (.text "the server closed the connection"))
        set engine
        return true
    shutdownChannel client
    return
  | .ok (.ok (some bytes)) =>
    let ended ← client.engine.atomically do
      let engine ← get
      if engine.closed then
        return false
      else
        match Nats.Client.Session.feed engine.session bytes with
        | .error error =>
          IO.Promise.resolve (.error (.handshake error)) client.ready
          let engine ← endEngine client engine
            (some (.text (ClientError.message (.handshake error))))
          set engine
          return true
        | .ok outcome =>
          let engine ← settleEffects client { engine with session := outcome.state } outcome.effects
          set engine
          return engine.closed
    if ended then
      shutdownChannel client
      return
    else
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

/-- The result of a command whose effects failed part-way: the client ended, so
the command's bytes may not have reached the server. -/
private def endedError (engine : Engine) : ClientError :=
  End.toClientError
    (engine.cause.getD (.text "the connection ended before the command was carried out"))

/-! ## Starting -/

/-- The construction both public constructors share: the carrier's upgrade,
the read loop's start, the greeting's handshake, and the clock a fetch reads. -/
private def startInternal (config : Config) (fetchClock : FetchClock) :
    IO (Except ClientError Client) := do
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
  let channel ← match connected with
    | .ok (.ok channel) => pure channel
    | .ok (.error (.tls error)) => return .error (.tls error)
    | .ok (.error (.upgrade error)) =>
      return .error (.connect s!"the WebSocket upgrade at {target} failed: {error}")
    | .error error =>
      return .error (.connect s!"connecting to {target} failed: {error}")
  let events ← Std.CloseableChannel.new (capacity := none)
  let stop ← Std.CloseableChannel.new (capacity := none)
  -- The state learns this fact only after the connection has completed, and only
  -- a `wss` connection reaches here with TLS verified by the carrier.
  let carrierTlsEstablished :=
    match config.scheme with
    | .ws => false
    | .wss => true
  let session : Nats.Client.Session.State :=
    { connection :=
        { Nats.Connection.start config.credential config.signer with
            carrierTlsEstablished } }
  let engine ← Std.Mutex.new
    ({ session, inboxId := config.inboxId, fetchClock } : Engine)
  let ready ← IO.Promise.new
  let done ← IO.Promise.new
  let reader ← IO.mkRef (none : Option (Task (Except IO.Error Unit)))
  let closeFailure ← IO.mkRef (none : Option ClientError)
  let closeSettled ← IO.Promise.new
  let closeLock ← Std.Mutex.new ()
  let client : Client :=
    { channel, engine, events, stop, ready, done, reader,
      closeFailure, closeSettled, closeLock }
  let task ← IO.asTask (readerBody client)
  reader.set (some task)
  -- A server that accepts the upgrade and then says nothing is ended here
  -- rather than waited on forever.
  let _ ← IO.asTask do
    if ← sleepOrClosed client config.connectTimeoutMs then
      return ()
    if ← client.ready.isResolved then
      return ()
    else
      let _ ← client.engine.atomically do
        let engine ← get
        if engine.closed || engine.session.connection.phase == .connected then
          return false
        else
          let cause :=
            s!"the server did not send its INFO within {config.connectTimeoutMs} ms"
          IO.Promise.resolve (.error (.transport cause)) client.ready
          let engine ← endEngine client engine (some (.text cause))
          set engine
          return true
  match ← IO.wait client.ready.result? with
  | some (.ok ()) => return .ok client
  | some (.error error) => do
    shutdownChannel client
    return .error error
  | none => do
    shutdownChannel client
    return .error (.transport "the readiness promise was dropped")

/-- Connect and start a client.

The carrier is chosen by the config's scheme.  `ws` is the plaintext WebSocket
upgrade, exactly as before.  `wss` completes the TLS handshake first, verifying
the peer's certificate chain and the configured host name, and only then runs
the same upgrade over the verified stream; a refused certificate is reported
with the check that refused it, never skipped.  The port is the caller's, so
neither scheme infers one from the other.

The WebSocket upgrade completes first, then the read loop starts, then the
greeting's handshake completes; `start` returns only after the core has written
`CONNECT`, so a caller's first publish is not racing the handshake.  The
transport records the carrier's TLS fact on the connection state it starts, so
the core knows a server `INFO` announcing `tls_required:true` is answerable and
that `CONNECT` must declare TLS.  A TLS failure — a refused certificate chain
or host name, a handshake that ran out its deadline, or the stream over an
established session failing — is returned as `ClientError.tls` with its shared
category; an upgrade the listener refuses, a greeting the client cannot answer,
and a server that never greets keep their own causes. -/
def start (config : Config) : IO (Except ClientError Client) :=
  startInternal config .system

namespace Client.Testing

/-- **Test-only seam.**  Connect and start a client whose `fetch` reads
`fetchClock` for its local deadline.

Ordinary callers never call this: `start` stores `FetchClock.system`, and this
constructor exists so a check can drive a fetch's deadline deterministically
instead of waiting on a wall clock.  It is not part of the supported end-user
API. -/
def startWithFetchClock (config : Config) (fetchClock : FetchClock) :
    IO (Except ClientError Client) :=
  startInternal config fetchClock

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
  match ← startInternal config fetchClock with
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

Supplying a header block sends `HPUB` and requires the server to have announced
header support; the default sends `PUB` as before.  Replies come from
`Client.request`, so a publication here carries no reply subject. -/
def Client.publish (client : Client) (subject : String) (payload : ByteArray)
    (headers : Option Nats.Headers.HeaderBlock := none) :
    IO (Except ClientError Unit) := do
  let (result, ended) ← client.engine.atomically do
    let engine ← get
    match Nats.Client.Session.publish engine.session subject none payload headers with
    | .error error => return (Except.error (.command error), false)
    | .ok outcome =>
      let engine ← settleEffects client { engine with session := outcome.state } outcome.effects
      set engine
      if engine.closed then
        return (Except.error (endedError engine), true)
      else
        return (Except.ok (), false)
  finishEnded client ended
  return result

/-- Publish one message on a subject, naming the subject a peer should answer on.

The reply subject is carried in the `PUB` frame beside the message's own
subject, and the session validates it with the same publish-subject rule: a
malformed reply is the session's typed refusal, raised before any state is
consulted, exactly like a malformed publish subject.  The payload limit and the
phase checks are the ordinary publish's.  A transport failure during the write
ends the client and is reported as the session's failure. -/
def Client.publishWithReply (client : Client) (subject : String) (reply : String)
    (payload : ByteArray) : IO (Except ClientError Unit) := do
  let (result, ended) ← client.engine.atomically do
    let engine ← get
    match Nats.Client.Session.publish engine.session subject (some reply) payload with
    | .error error => return (Except.error (.command error), false)
    | .ok outcome =>
      let engine ← settleEffects client { engine with session := outcome.state } outcome.effects
      set engine
      if engine.closed then
        return (Except.error (endedError engine), true)
      else
        return (Except.ok (), false)
  finishEnded client ended
  return result

/-- Subscribe to a subject, returning the subscription whose `next` hands over
its messages.

The session allocates the sid (`s<n>`), so no caller input can collide with a
request's inbox subscription, and the queue bounds in `options` apply to each
read's arrivals. -/
def Client.subscribe (client : Client) (subject : String)
    (options : Nats.Options := {}) : IO (Except ClientError Subscription) := do
  let mailbox ← Std.CloseableChannel.new (capacity := none)
  let (result, ended) ← client.engine.atomically do
    let engine ← get
    match Nats.Client.Session.subscribe engine.session subject none options with
    | .error error => return (Except.error (.command error), false)
    | .ok (sid, outcome) =>
      let engine :=
        { engine with
            session := outcome.state
            mailboxes := engine.mailboxes ++ [{ sid, channel := mailbox }] }
      let engine ← settleEffects client engine outcome.effects
      set engine
      if engine.closed then
        return (Except.error (endedError engine), true)
      else
        return (Except.ok { subject, sid, mailbox }, false)
  finishEnded client ended
  return result

/-- Withdraw a subscription's interest.

The session refuses a sid it does not know.  A delivery the server had already
sent for the sid can still be in flight; the session treats it as the
connection's protocol violation, which is the core's rule and not this
package's. -/
def Client.unsubscribe (client : Client) (subscription : Subscription) :
    IO (Except ClientError Unit) := do
  let (result, ended) ← client.engine.atomically do
    let engine ← get
    match Nats.Client.Session.unsubscribe engine.session subscription.sid with
    | .error error => return (Except.error (.command error), false)
    | .ok outcome =>
      let engine ← settleEffects client { engine with session := outcome.state } outcome.effects
      set engine
      if engine.closed then
        return (Except.error (endedError engine), true)
      else
        return (Except.ok (), false)
  finishEnded client ended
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
holds another (see `Client.Testing.startWithFetchClock` and
`Client.Testing.startWithFetchClockAndUnsubscribeFailure`).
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

A supplied header block travels with the request's own `HPUB`, and the server
must have announced header support; the generated inbox remains the reply
subject either way, so the matching answer settles the same instance. -/
def Client.request (client : Client) (subject : String) (payload : ByteArray)
    (timeoutMs : Nat := 5000)
    (headers : Option Nats.Headers.HeaderBlock := none) :
    IO (Except ClientError Nats.RequestResult) := do
  let settlement ← Std.CloseableChannel.new (capacity := none)
  let (result, ended) ← client.engine.atomically do
    let engine ← get
    match Nats.Client.Session.request engine.session engine.inboxId subject payload headers with
    | .error error => return (Except.error (.command error), false)
    | .ok (handle, outcome) =>
      let engine :=
        { engine with
            session := outcome.state
            requests := engine.requests ++ [{ handle, channel := settlement }] }
      let engine ← settleEffects client engine outcome.effects
      set engine
      if engine.closed then
        return (Except.error (endedError engine), true)
      else
        return (Except.ok handle, false)
  finishEnded client ended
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
failure, and the flush stays in the session until the connection ends. -/
def Client.flush (client : Client) (timeoutMs : Nat := 5000) :
    IO (Except ClientError Unit) := do
  let answer ← Std.CloseableChannel.new (capacity := none)
  let (result, ended) ← client.engine.atomically do
    let engine ← get
    match Nats.Connection.flush engine.session.connection with
    | .error reason => return (Except.error (.command (.connection reason)), false)
    | .ok flushed =>
      let id := engine.session.connection.nextFlush
      let outcome := Nats.Client.Session.absorb engine.session flushed none
      let engine :=
        { engine with
            session := outcome.state
            flushes := engine.flushes ++ [{ id, channel := answer }] }
      let engine ← settleEffects client engine outcome.effects
      set engine
      if engine.closed then
        return (Except.error (endedError engine), true)
      else
        return (Except.ok (), false)
  finishEnded client ended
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
    | none => return .error (.transport "flush: the client ended before the acknowledgement arrived")

/-- Drain and close: stop accepting new commands, hand over what is queued, and
end cleanly once the flush the drain issues is acknowledged and every request
has settled.

`timeoutMs` is the drain deadline: when it elapses the session closes anyway, so
a server that stops answering cannot hold the close forever.  The command
returns once the client has ended; `waitClosed` reports the end's cause, `none`
for the clean completion the acknowledged drain produces. -/
def Client.drain (client : Client) (timeoutMs : Nat := 5000) :
    IO (Except ClientError Unit) := do
  let (result, ended) ← client.engine.atomically do
    let engine ← get
    match Nats.Client.Session.drain engine.session with
    | .error error => return (Except.error (.command error), false)
    | .ok outcome =>
      let engine ← settleEffects client { engine with session := outcome.state } outcome.effects
      set engine
      if engine.closed then
        return (Except.error (endedError engine), true)
      else
        return (Except.ok (), false)
  finishEnded client ended
  match result with
  | .error error => return .error error
  | .ok () =>
    if !ended then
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
    let closed ← client.engine.atomically do
      let engine ← get
      return engine.closed
    finishEnded client closed
    return .ok ()

/-- Close now: settle every pending request, hand over the queued messages, and
end without waiting for anything.

The core's close is immediate; values already handed to a mailbox stay
receivable after it.  The WebSocket carrier's close runs before this returns:
its typed failure is this call's error when the session close succeeded, and is
appended to a primary `.transport` session error rather than replacing it.  A
primary cause the session ended with — a read loop's failure racing this close,
for example — is this call's error as well, with the close failure appended to
its text rather than replacing it; `.ok` is reported only when the session
ended cleanly and the carrier close succeeded. -/
def Client.close (client : Client) : IO (Except ClientError Unit) := do
  let (result, ended) ← client.engine.atomically do
    let engine ← get
    match Nats.Client.Session.close engine.session with
    | .error error => return (Except.error (.command error), false)
    | .ok outcome =>
      let engine ← settleEffects client { engine with session := outcome.state } outcome.effects
      set engine
      if engine.closed then
        return (Except.ok (), true)
      else
        return (Except.ok (), false)
  finishEnded client ended
  -- A client that had already ended was shut down by whatever ended it; await
  -- that shutdown so this call cannot miss its recorded failure.
  if ended || (← client.engine.atomically do return (← get).closed) then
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

/-- The typed cause the client ended with, once it has ended; `none` for a
clean end.  A verified TLS stream's failure is `ClientError.tls` with its own
category, so a caller can tell a refused peer, a handshake deadline and a
truncated stream apart from a WebSocket-layer close.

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
