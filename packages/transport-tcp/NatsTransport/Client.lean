/-
  The TCP transport's client: the read loop, the effect executor, and the
  commands a caller drives.

  The core is a pure machine.  This module supplies what it deliberately lacks:
  a socket, a thread that reads it, and a place for its effects to land.  One
  `Client` owns one `Nats.Transport.TCP.Channel` and one `Nats.Client.Session`.
  Its state is guarded by one mutex, and every state change runs the session's
  transition and then carries out that transition's effects in the session's own
  order, while the mutex is still held.  That is what makes the wire order the
  effect order: no second writer can slip bytes between two effects of one
  transition.

  ## The read loop

  The loop reads the socket, hands the bytes to `Nats.Client.Session.feed`, and
  executes what the feed produced.  `feed` keeps a frame that arrived in two
  reads in the connection's buffer, so a read boundary never becomes a frame
  boundary.  The greeting is a frame like any other: the core parses the server's
  `INFO` and emits `CONNECT`, so the handshake is the core's, and this module's
  part is to write the `CONNECT` the core produced before it reports the client
  as ready.  A greeting the core refuses (TLS, missing credentials) ends the
  start with the core's typed reason.

  After a transition the loop drains every client subscription's queue into that
  subscription's mailbox.  The core queues a delivery and hands it to the caller
  only on a dequeue, so the loop performs the dequeue the caller would otherwise
  have to be told about; the queue's bounds therefore apply to what one read
  enqueues, and the mailbox holds what has left the queue.

  ## What ends the client

  The core's `closed` effect ends it, with the core's cause.  A read that reaches
  end of stream ends it with the peer's close, and a read or write that fails
  ends it with the socket's error.  In every case the mailboxes and the event
  channel are closed (their already-queued values stay receivable), every pending
  request settles as `closed` with that cause, every waiting flush is answered,
  and the socket is shut down.  A caller sees the end as `none` from
  `Subscription.next` once the mailbox drains, as the `closed` settlement of a
  pending request, and as the typed cause `Client.waitClosedDetailed` reports —
  `Client.waitClosed` gives the same cause in words.
-/
import NatsTransport.Channel
import NatsTransportTls.TLS
import Nats.Client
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

/-- What a client needs to reach a server.

The credential and the signer are the core's own values: this package chooses
the socket, not the authentication.  `inboxId` is the caller-supplied token the
core builds each request's reply inbox from (`INBOX.<inboxId>.<counter>`), and
`connectTimeoutMs` bounds the wait for the server's greeting so a server that
accepts a connection and never speaks does not hang the start. -/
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
  /-- How long to wait for the server's `INFO` before giving up. -/
  connectTimeoutMs : Nat := 5000
  /-- How to reach the server over TLS.

  `none` is the plaintext carrier.  `some config` selects verified TLS on the
  same socket, after the server's plaintext `INFO`; the caller's `host` is the
  name the certificate must carry, and `config.caFile` adds a private authority
  to the system roots.  There is no setting that skips verification. -/
  tls : Option Nats.Transport.TLS.Config := none

/-- Why a client operation produced no result.

The seven cases name seven repairs.  `handshake` is the core's refusal of the
server's greeting — a server that requires TLS when this client is not
configured for it, or a credential this client was not given.  `command` is
the session's refusal of a caller command, a subject or a
phase.  `subject` is the service's refusal of a subject it cannot route — not
an exact key — raised before it is subscribed.  `connect` is the TCP connection
itself never appearing — a server that is not listening yet is worth retrying.
`tls` is the verified TLS layer's own failure, carrying the shared error's
category so a caller distinguishes a refused certificate, a handshake deadline
and a TLS stream failure.  `transport` is a client that ended under the
operation: a failed read or write, a malformed frame, a peer's close, or a wait
that ran out; it carries the cause, which is the string a caller had to match
against the server's own report.  `fetchRequest` is a pull request refused
before anything was sent — a stream or consumer name that is not a single
subject token, or a request the encoder will not write — carrying the
refusal's own message. -/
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
  deriving Repr, BEq, DecidableEq

/-- A `ClientError` in words, naming the repair where there is one. -/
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

instance : ToString ClientError where
  toString := ClientError.message

/-- One client subscription's mailbox: the sid the session allocated, the
subject it was made on, and the channel the transport hands messages to.

The channel is closed when the client ends, so `Subscription.next` returns
`none` once the messages already handed over are taken. -/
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

/-- One request instance's settlement channel: the handle the core allocated and
the channel its one outcome arrives on. -/
private structure Waiter where
  handle : Nat
  channel : Std.CloseableChannel.Sync Nats.RequestResult

/-- One flush waiting for its acknowledgement: the flush number the core
allocated and the channel its answer arrives on.  The answer is `none` when the
`PONG` arrived and `some cause` when the wait ended another way. -/
private structure FlushWaiter where
  id : Nat
  channel : Std.CloseableChannel.Sync (Option String)

/-- One client subscription's mailbox as the effect executor finds it by sid. -/
private structure Mailbox where
  sid : String
  channel : Std.CloseableChannel.Sync Nats.Msg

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
  cause : Option String := none
  /-- The verified TLS failure that ended the client, when one did.  It is
  what a command reports as `ClientError.tls` instead of a plain transport
  cause, and what the done promise carries as the end's typed cause. -/
  tlsFailure : Option Nats.Transport.TLS.Error := none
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

/-- A connected NATS client over one TCP socket.

The value is shared by its callers; every command and every read serializes on
one mutex, so a `Client` may be used from several threads.  The subscription and
event mailboxes are outside that mutex and are read without it. -/
structure Client where
  private mk ::
  /-- The socket. -/
  channel : Channel
  /-- The session and everything beside it. -/
  engine : Std.Mutex Engine
  /-- The recoverable events the session reported. -/
  events : Std.CloseableChannel.Sync Nats.Event
  /-- Closed when the client ends, so waiting timers and the read loop stop. -/
  stop : Std.CloseableChannel.Sync Unit
  /-- Resolves once the handshake is on the wire, or with the reason it was not. -/
  ready : IO.Promise (Except ClientError Unit)
  /-- Resolves with the typed cause the client ended with: `ClientError.tls`
  for a recorded TLS failure, `ClientError.transport` for any other non-clean
  end, and `none` for a clean close. -/
  done : IO.Promise (Option ClientError)
  /-- The read loop, once it has been started. -/
  reader : IO.Ref (Option (Task (Except IO.Error Unit)))

/-! ## Turning an exception into a value at the transport boundary -/

/-- Run an action and keep its error as a value.

The transport decides what a socket failure means for the session, so it reads
the failure rather than letting the exception unwind past the state it has to
end.  The error itself is kept whole: nothing here re-invents its text. -/
private def attempt (action : IO α) : IO (Except IO.Error α) :=
  try
    return .ok (← action)
  catch error =>
    return .error error

/-- Sleep for a number of milliseconds, or return early when the client ends.

The wait is a race between the timer and the client's stop signal, so a
deadline that is no longer meaningful — the client ended before it elapsed —
does not keep a task, and therefore the process, alive after the close.  The
result is `true` when the client ended first. -/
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
resolve the client's own promises — the done promise with the end's typed
cause.

Only the first end has an effect, so a caller's close racing the read loop's
failure ends the client once, with the cause that came first.  The values
already queued in a mailbox stay receivable after it is closed; a subscription's
`next` returns them and then `none`. -/
private partial def endEngine (client : Client) (engine : Engine) (cause : Option String) :
    IO Engine := do
  if engine.closed then
    return engine
  for waiter in engine.requests do
    Std.CloseableChannel.Sync.send waiter.channel (.error (.closed cause))
    Std.CloseableChannel.Sync.close waiter.channel
  for flush in engine.flushes do
    Std.CloseableChannel.Sync.send flush.channel
      (some (cause.getD "the connection ended before the flush was acknowledged"))
    Std.CloseableChannel.Sync.close flush.channel
  for mailbox in engine.mailboxes do
    Std.CloseableChannel.Sync.close mailbox.channel
  Std.CloseableChannel.Sync.close client.events
  Std.CloseableChannel.Sync.close client.stop
  -- The end's cause keeps its type: a recorded TLS failure is what the done
  -- promise carries, so a passive termination reads as `.tls`, not as a
  -- transport close with a TLS-looking message.
  let typed : Option ClientError :=
    match engine.tlsFailure with
    | some failure => some (.tls failure)
    | none => cause.map (fun message => .transport message)
  IO.Promise.resolve typed client.done
  if !(← client.ready.isResolved) then
    IO.Promise.resolve (.error (.transport
      (cause.getD "the connection ended before the handshake completed"))) client.ready
  return { engine with closed := true, cause, requests := [], flushes := [] }

/-- Shut the socket down after the engine ended, reporting a shutdown that
fails.

The shutdown is cleanup: the connection is already over and the caller has been
told why, so a shutdown error is reported once and does not replace that
reason. -/
private def shutdownChannel (client : Client) : IO Unit := do
  match ← attempt (Channel.close client.channel) with
  | .ok () => pure ()
  | .error error =>
    IO.eprintln s!"Nats transport: shutting the socket down failed: {error}"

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
waiting on that handle; an event goes to the client's event channel; a close
ends the engine.  A failed write ends the engine with the socket's error and
stops the list, because a transport that cannot write cannot honestly continue
the transition it was carrying out: the caller learns the cause through the
engine's end rather than through a partially applied effect list.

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
        match ← attempt (Channel.write client.channel bytes) with
        | .ok () => runEffects client engine rest
        | .error error => do
          let recorded ← Channel.recordedTlsFailure client.channel
          let engine :=
            match recorded with
            | some failure => { engine with tlsFailure := some failure }
            | none => engine
          let cause :=
            match recorded with
            | some failure => ClientError.message (.tls failure)
            | none => s!"writing to the server failed: {error}"
          let engine ← endEngine client engine (some cause)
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
      | .closed cause => do
        let engine ← endEngine client engine cause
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

/-- Read the socket until the client ends.

A read's bytes go to `Nats.Client.Session.feed`; whatever the feed produced is
carried out before the next read.  End of stream, a failed read, and a greeting
the core refused all end the client, and the first two close the socket without
asking the peer to shut down again.  A verified TLS stream that failed is
recorded as the shared error category, so the client's end and every command
that observes it report `ClientError.tls` rather than a bare close. -/
partial def readLoop (client : Client) : IO Unit := do
  match ← attempt (Channel.read? client.channel) with
  | .error error =>
    let recorded ← Channel.recordedTlsFailure client.channel
    let ended ← client.engine.atomically do
      let engine ← get
      if engine.closed then
        return false
      else
        let engine :=
          match recorded with
          | some failure => { engine with tlsFailure := some failure }
          | none => engine
        let cause :=
          match recorded with
          | some failure => ClientError.message (.tls failure)
          | none => s!"reading from the server failed: {error}"
        let engine ← endEngine client engine (some cause)
        set engine
        return true
    if ended then shutdownChannel client
    return
  | .ok none =>
    let recorded ← Channel.recordedTlsFailure client.channel
    let _ ← client.engine.atomically do
      let engine ← get
      if engine.closed then
        return false
      else
        let engine :=
          match recorded with
          | some failure => { engine with tlsFailure := some failure }
          | none => engine
        let cause :=
          match recorded with
          | some failure => ClientError.message (.tls failure)
          | none => "the server closed the connection"
        let engine ← endEngine client engine (some cause)
        set engine
        return true
    return
  | .ok (some bytes) =>
    let ended ← client.engine.atomically do
      let engine ← get
      if engine.closed then
        return false
      else
        match Nats.Client.Session.feed engine.session bytes with
        | .error error =>
          IO.Promise.resolve (.error (.handshake error)) client.ready
          let engine ← endEngine client engine (some (ClientError.message (.handshake error)))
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
        let engine ← endEngine client engine (some s!"the read loop failed: {error}")
        set engine
        return true

/-! ## Ending from a caller's side -/

/-- After a transition that ended the engine, release the socket.

A caller's transition ended the session, so the read loop is still blocked on
the socket; shutting it down is what wakes the loop to notice the end. -/
private def finishEnded (client : Client) (ended : Bool) : IO Unit := do
  if ended then shutdownChannel client

/-- The result of a command whose effects failed part-way: the client ended, so
the command's bytes may not have reached the server.  A verified TLS stream
failure keeps its own category; every other end reports the transport cause. -/
private def endedError (engine : Engine) : ClientError :=
  match engine.tlsFailure with
  | some failure => .tls failure
  | none => .transport (engine.cause.getD "the connection ended before the command was carried out")

/-- A command refused by an ended client keeps the typed TLS failure that ended
it; every other refusal keeps the session's own command case.  This is what
lets a caller that issues a command after an abrupt TLS termination read the
same `.tls` category as one that was waiting when the stream failed. -/
private def commandError (engine : Engine)
    (error : Nats.Client.Session.CommandError) : ClientError :=
  match engine.tlsFailure with
  | some failure => .tls failure
  | none => .command error

/-! ## Starting -/

/-- Build a client around an already-connected channel and its starting
session.  The read loop is started by the caller, so a TLS start can write its
first `CONNECT` before any read loop competes for the socket. -/
private def mkClient (config : Config) (channel : Channel)
    (session : Nats.Client.Session.State) (fetchClock : FetchClock) : IO Client := do
  let events ← Std.CloseableChannel.new (capacity := none)
  let stop ← Std.CloseableChannel.new (capacity := none)
  let engine ← Std.Mutex.new
    ({ session, inboxId := config.inboxId, fetchClock } : Engine)
  let ready ← IO.Promise.new
  let done ← IO.Promise.new
  let reader ← IO.mkRef (none : Option (Task (Except IO.Error Unit)))
  return { channel, engine, events, stop, ready, done, reader }

/-- Read the server's plaintext `INFO`, upgrade the same socket to verified
TLS, and answer that greeting over the verified stream before the read loop
starts.

The whole startup shares one `connectTimeoutMs` deadline: the greeting's bound
and the handshake's remaining time both come from it.  The core is initialized
with the carrier's TLS fact set, so its `CONNECT` declares `tls_required:true`;
nothing is written before the peer is verified, and no failure path retries in
plaintext or sends a protocol byte. -/
private def startTls (config : Config) (channel : Channel)
    (tlsConfig : Nats.Transport.TLS.Config) (fetchClock : FetchClock) :
    IO (Except ClientError Client) := do
  let deadline ← Nats.Transport.TLS.deadlineIn config.connectTimeoutMs
  match ← Channel.readGreeting channel deadline config.connectTimeoutMs with
  | .error message =>
    match ← attempt (Channel.close channel) with
    | .ok () => pure ()
    | .error error =>
      IO.eprintln s!"Nats transport: shutting the socket down failed: {error}"
    return .error (.transport message)
  | .ok greeting =>
    let now ← Nats.Transport.TLS.nowMs
    let remaining := if deadline ≤ now then 0 else deadline - now
    match ← Channel.upgradeTls channel config.host remaining tlsConfig with
    | .error error => return .error (.tls error)
    | .ok upgraded =>
      let session : Nats.Client.Session.State :=
        { connection :=
            { Nats.Connection.start config.credential config.signer with
                carrierTlsEstablished := true } }
      let client ← mkClient config upgraded session fetchClock
      -- The saved greeting is fed before the read loop starts, so the CONNECT
      -- it produces is the first byte the verified stream carries.
      let (boot, ended) ← client.engine.atomically do
        let engine ← get
        match Nats.Client.Session.feed engine.session greeting with
        | .error error =>
          return (Except.error (.handshake error), true)
        | .ok outcome =>
          let engine ←
            settleEffects client { engine with session := outcome.state } outcome.effects
          set engine
          if engine.closed then
            return (Except.error (endedError engine), true)
          else if engine.session.connection.phase != .connected then
            return (Except.error
              (.transport "the greeting did not complete the handshake"), true)
          else
            return (Except.ok (), false)
      if ended then
        shutdownChannel client
        match boot with
        | .error error => return .error error
        | .ok () =>
          return .error (.transport "the client ended before its handshake completed")
      let task ← IO.asTask (readerBody client)
      client.reader.set (some task)
      match ← IO.wait client.ready.result? with
      | some (.ok ()) => return .ok client
      | some (.error error) => do
        shutdownChannel client
        return .error error
      | none => do
        shutdownChannel client
        return .error (.transport "the readiness promise was dropped")

/-- The construction both public constructors share: the socket, the read
loop's start, the greeting's handshake, and the clock a fetch reads. -/
private def startInternal (config : Config) (fetchClock : FetchClock) :
    IO (Except ClientError Client) := do
  let connected ← attempt (Channel.connect config.host config.port config.readSize)
  let channel ← match connected with
    | .ok channel => pure channel
    | .error error =>
      return .error (.connect
        s!"connecting to {config.host}:{config.port} failed: {error}")
  match config.tls with
  | some tlsConfig => startTls config channel tlsConfig fetchClock
  | none =>
    let client ← mkClient config channel
      { connection := Nats.Connection.start config.credential config.signer }
      fetchClock
    let task ← IO.asTask (readerBody client)
    client.reader.set (some task)
    -- A server that accepts the connection and then says nothing is ended here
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
            let engine ← endEngine client engine (some cause)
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

The socket connects first, then the read loop starts, then the greeting's
handshake completes; `start` returns only after the core has written `CONNECT`,
so a caller's first publish is not racing the handshake.  A greeting the client
cannot answer, a socket that fails, and a server that never greets are the three
ways this returns an error, each with its own text.

With `tls` configured the order is different on the same socket: the plaintext
`INFO` is read and bounded first, the socket is upgraded and verified, the
saved greeting is fed to a session whose carrier fact says TLS, and only then
does the ordinary read loop start.  A failed greeting, tail, handshake or
stream ends the start with its own diagnostic; there is no plaintext fallback. -/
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
reported as the socket's error.

Supplying a header block sends `HPUB` and requires the server to have announced
header support; the default sends `PUB` as before.  Replies come from
`Client.request`, so a publication here carries no reply subject. -/
def Client.publish (client : Client) (subject : String) (payload : ByteArray)
    (headers : Option Nats.Headers.HeaderBlock := none) :
    IO (Except ClientError Unit) := do
  let (result, ended) ← client.engine.atomically do
    let engine ← get
    match Nats.Client.Session.publish engine.session subject none payload headers with
    | .error error => return (Except.error (commandError engine error), false)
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
ends the client and is reported as the socket's error. -/
def Client.publishWithReply (client : Client) (subject : String) (reply : String)
    (payload : ByteArray) : IO (Except ClientError Unit) := do
  let (result, ended) ← client.engine.atomically do
    let engine ← get
    match Nats.Client.Session.publish engine.session subject (some reply) payload with
    | .error error => return (Except.error (commandError engine error), false)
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
    | .error error => return (Except.error (commandError engine error), false)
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

/-- Subscribe to a subject as one member of a queue group, returning the
subscription whose `next` hands over its messages.

The client passes the group through the core subscription path, which emits it
between the subject and the sid in the `SUB`; that is what separates this route
from the subject-only one.  How a real server distributes a
subject's messages among a group's members is not observed here: what this
route establishes is the command it emits.  The core checks the group beside
the subject: it must be a single nonempty token, and a group it refuses is the
session's typed refusal, raised before a sid is allocated.  The sid, the
mailbox and the returned handle are the subject-only route's: the session
allocates the sid (`s<n>`), the queue bounds in `options` apply to each read's
arrivals, and `Client.unsubscribe` withdraws the interest by the same handle. -/
def Client.subscribeWithQueue (client : Client) (subject : String)
    (queueGroup : String) (options : Nats.Options := {}) :
    IO (Except ClientError Subscription) := do
  let mailbox ← Std.CloseableChannel.new (capacity := none)
  let (result, ended) ← client.engine.atomically do
    let engine ← get
    match Nats.Client.Session.subscribe engine.session subject (some queueGroup) options with
    | .error error => return (Except.error (commandError engine error), false)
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
    | .error error => return (Except.error (commandError engine error), false)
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
    | .error error => return (Except.error (commandError engine error), false)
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
server that stops answering ends the wait at `timeoutMs` with a socket error,
and the flush stays in the session until the connection ends. -/
def Client.flush (client : Client) (timeoutMs : Nat := 5000) :
    IO (Except ClientError Unit) := do
  let answer ← Std.CloseableChannel.new (capacity := none)
  let (result, ended) ← client.engine.atomically do
    let engine ← get
    match Nats.Connection.flush engine.session.connection with
    | .error reason => return (Except.error (commandError engine (.connection reason)), false)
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
        (some s!"no PONG arrived within {timeoutMs} ms")
    match ← Std.CloseableChannel.Sync.recv answer with
    | some none => return .ok ()
    | some (some cause) => do
      let tlsFailure ← client.engine.atomically do
        let engine ← get
        return engine.tlsFailure
      match tlsFailure with
      | some failure => return .error (.tls failure)
      | none => return .error (.transport s!"flush: {cause}")
    | none => return .error (.transport "flush: the client ended before the acknowledgement arrived")

/-- Drain and close: stop accepting new commands, hand over what is queued, and
end cleanly once the flush the drain issues is acknowledged and every request
has settled.

`timeoutMs` is the drain deadline: when it elapses the session closes anyway, so
a server that stops answering cannot hold the close forever.  The command
returns once the client has ended. -/
def Client.drain (client : Client) (timeoutMs : Nat := 5000) :
    IO (Except ClientError Unit) := do
  let (result, ended) ← client.engine.atomically do
    let engine ← get
    match Nats.Client.Session.drain engine.session with
    | .error error => return (Except.error (commandError engine error), false)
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

The core's close is immediate; a caller that wants the queued messages delivered
through a flush uses `drain` instead. -/
def Client.close (client : Client) : IO (Except ClientError Unit) := do
  let (result, ended) ← client.engine.atomically do
    let engine ← get
    match Nats.Client.Session.close engine.session with
    | .error error => return (Except.error (commandError engine error), false)
    | .ok outcome =>
      let engine ← settleEffects client { engine with session := outcome.state } outcome.effects
      set engine
      if engine.closed then
        return (Except.ok (), true)
      else
        return (Except.ok (), false)
  finishEnded client ended
  return result

/-- The next recoverable event the session reported: a server `-ERR` it could
continue past, a drop at a subscription's bound, or a message held outside a
full queue.

One caller consumes the event channel; a `none` means the client has ended. -/
def Client.nextEvent (client : Client) : IO (Option Nats.Event) :=
  Std.CloseableChannel.Sync.recv client.events

/-- The typed cause the client ended with, once it has ended; `none` for a
clean end.  A verified TLS stream's failure is `ClientError.tls` with its own
category, so a caller can tell a refused certificate, a handshake deadline and
a truncated stream apart from a NATS transport close. -/
def Client.waitClosedDetailed (client : Client) : IO (Option ClientError) := do
  let cause ← IO.wait client.done.result?
  return cause.getD none

/-- The cause the client ended with, in words; `none` for a clean end.
Blocks until the client ends. -/
def Client.waitClosed (client : Client) : IO (Option String) := do
  let cause ← client.waitClosedDetailed
  return cause.map ClientError.message

end TCP
end Transport
end Nats
