import Nats.Client
import Nats.Client.Session
import Nats.JetStream.Fetch.Json
import Nats.JetStream.Fetch.Receive
import NatsTransport.LeanIn.Channel
import NatsTransport.LeanIn.WebSocket
import NatsTransport.LeanIn.Dispatch
import LeanIn.Runtime.Time

/-!
# The LeanIn-built client

The package's public client value. A caller names where to reach a server with
`Nats.Transport.LeanIn.Config`; `Client.startOn` starts the calling worker's one
born-pinned connection through the worker connection engine and returns the
public client handle over it.

**Start takes the worker's executor.** `Client.startOn {cap} (e : Executor cap)`
runs on the worker lane that calls it, through `Runtime.connectPinned` on that
executor. Every public operation that submits a command or reads a subscription
or pull mailbox checks that it runs on the worker lane that owns the handle: an
unbound context fails with `ClientError.workerUnbound`, and a handle used from
another worker is refused with `ClientError.wrongWorker`. A worker with a live
connection refuses a second start with `ClientError.connectionExists`. The
lane-free observations `Client.config`, `Subscription.subject`/`sid`,
`Client.onTerminal` and `Client.nextReconnectEvent?` read only immutable
configuration, stored ids or the terminal/event slots and require no worker lane.

**The engine owns the live connection.** The session state, mailboxes, pending
request/reply and flush waiters, fetch counter, recoverable events, reconnect
state, drain, terminal latch and offline publish buffer live in the worker
connection engine in `NatsTransport.LeanIn.Dispatch`. This module keeps the
public vocabulary and forwards every operation, translating its typed results.

**Public behavior is unchanged.** Establishment completes only when the peer has
answered the handshake `PING` with `PONG`; a lost carrier is recovered through
the shared `Nats.Client.Recovery` policy on the same worker; requests settle once
on their handles, flushes complete only on their numbered `PONG`, drain and close
keep their published semantics; `Subscription` wraps the engine's handle.
-/

namespace Nats.Transport.LeanIn

/-- What a client needs to reach a server.

The endpoint is the channel's own `Endpoint`, so host, port, read size and the
direct-TLS trust configuration are stated once and in the layer that uses them;
this module adds no URL parser and no second copy of those fields. The
credential and the signer are the core connection's values, and `inboxId` is the
token the core builds request inboxes from. `connectTimeoutMs` bounds the wait
for the server's greeting, so a listener that accepts and never speaks does not
hang `startOn`. -/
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
  returned. Default false: an ordinary start reports the failure after one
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
by the configuration values that produced them. `workerUnbound` and
`wrongWorker` refuse a call without a worker-lane identity or on a handle owned
by another worker; `connectionExists` refuses a second start on a worker that
already has a live connection. `cleanupFailed` wraps the primary failure when
cleanup after a setup error also failed, carrying the primary error and the
cleanup failures. -/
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
`startOn` may be given and from the fetch clock, so a check controls exactly the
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

/-! ## Mapping the worker engine's typed values -/

private def mapEngineError : WorkerEngine.ClientError → ClientError
  | .unsupportedScheme scheme => .unsupportedScheme scheme
  | .connect error => .connect error
  | .connectTimeout timeoutMs => .connectTimeout timeoutMs
  | .tls error => .tls error
  | .handshake error => .handshake error
  | .command error => .command error
  | .transport error => .transport error
  | .protocol reason => .protocol reason
  | .peerClosed => .peerClosed
  | .flushTimeout timeoutMs => .flushTimeout timeoutMs
  | .fetchRequest message => .fetchRequest message
  | .noServers => .noServers
  | .reconnecting => .reconnecting
  | .flushConnectionClosed => .flushConnectionClosed
  | .reconnectBufferExceeded => .reconnectBufferExceeded
  | .workerUnbound => .workerUnbound
  | .wrongWorker => .wrongWorker
  | .connectionExists => .connectionExists
  | .cleanupFailed primary failures =>
    .cleanupFailed (mapEngineError primary) failures

private def liftEngine {α : Type}
    (computation : LeanIn.Task.EAsync WorkerEngine.ClientError α) :
    LeanIn.Task.EAsync ClientError α :=
  ⟨fun k ctx => computation.step (fun result ctx' => match result with
    | .ok value => k (.ok value) ctx'
    | .error error => k (.error (mapEngineError error)) ctx') ctx⟩

private def toEngineConfig (config : Config) : WorkerEngine.Config :=
  { endpoint := config.endpoint
    credential := config.credential
    signer := config.signer
    inboxId := config.inboxId
    connectTimeoutMs := config.connectTimeoutMs
    allowReconnect := config.allowReconnect
    retryOnFailedConnect := config.retryOnFailedConnect
    maxReconnect := config.maxReconnect
    reconnectWaitMs := config.reconnectWaitMs
    reconnectJitterMs := config.reconnectJitterMs
    reconnectJitterTlsMs := config.reconnectJitterTlsMs
    reconnectBufferBytes := config.reconnectBufferBytes }

private def toEngineRecoveryClock (clock : Client.Testing.RecoveryClock) :
    WorkerEngine.Client.Testing.RecoveryClock :=
  { nowMs := clock.nowMs
    sleep := clock.sleep
    jitterBelow := clock.jitterBelow }

private def mapReconnectStatus : WorkerEngine.ReconnectStatus → ReconnectStatus
  | .reconnecting attempt cause => .reconnecting attempt (mapEngineError cause)
  | .reconnected => .reconnected
  | .closed cause attempts => .closed (cause.map mapEngineError) attempts

private def mapReconnectEvent (event : WorkerEngine.ReconnectEvent) : ReconnectEvent :=
  { status := mapReconnectStatus event.status
    coalescedEvents := event.coalescedEvents
    coalescedOverflow := event.coalescedOverflow }

/-! ## Subscription handle -/

private structure SubscriptionImpl where
  core : WorkerEngine.Subscription

private structure SubscriptionSpec where
  ty : Type
  ofImpl : SubscriptionImpl → ty
  toImpl : ty → SubscriptionImpl

private def subscriptionSpecImpl : SubscriptionSpec where
  ty := SubscriptionImpl
  ofImpl := id
  toImpl := id

private opaque subscriptionSpec : SubscriptionSpec := subscriptionSpecImpl

/-- One client subscription over the worker connection's subscription handle.
Construction is sealed: only `Client.subscribe` makes a value of this type, and
a caller can read the subject and sid and take the next delivery. -/
def Subscription : Type := (subscriptionSpec).ty

namespace Subscription

private def toCore (subscription : Subscription) : WorkerEngine.Subscription :=
  ((subscriptionSpec).toImpl subscription).core

/-- The subject this subscription was made on. -/
def subject (subscription : Subscription) : String :=
  WorkerEngine.Subscription.subject (toCore subscription)

/-- The subscription id the session allocated. -/
def sid (subscription : Subscription) : String :=
  WorkerEngine.Subscription.sid (toCore subscription)

/-- The next message for this subscription, or `none` once the subscription has
been withdrawn by `unsubscribe` or the client has ended. The messages already
handed over stay takeable, in order, before the end; a caller parked here when
the subscription is withdrawn wakes and observes the end. -/
def next (subscription : Subscription) :
    LeanIn.Task.EAsync ClientError (Option Nats.Msg) :=
  liftEngine (WorkerEngine.Subscription.next (toCore subscription))

/-- What a nonblocking subscription read found. -/
inductive TryNextResult where
  /-- The oldest queued delivery. -/
  | message (message : Nats.Msg)
  /-- The subscription has ended and holds no further delivery. -/
  | ended
  /-- The subscription is open but holds no delivery now. -/
  | empty

/-- The next delivery this subscription has already been handed, if any,
without waiting. -/
def tryNext (subscription : Subscription) :
    LeanIn.Task.EAsync ClientError TryNextResult :=
  liftEngine do
    match ← WorkerEngine.Subscription.tryNext (toCore subscription) with
    | .message message => pure (.message message)
    | .ended => pure .ended
    | .empty => pure .empty

end Subscription

/-! ## Client handle -/

private structure ClientImpl where
  core : WorkerEngine.Client
  config : Config

private structure ClientSpec where
  ty : Type
  ofImpl : ClientImpl → ty
  toImpl : ty → ClientImpl

private def clientSpecImpl : ClientSpec where
  ty := ClientImpl
  ofImpl := id
  toImpl := id

private opaque clientSpec : ClientSpec := clientSpecImpl

/-- A connected client: the public handle over the worker connection engine.
Construction is sealed: only `Client.startOn` (and its test-only clock seams)
makes a value of this type. -/
def Client : Type := (clientSpec).ty

namespace Client

private def wrap (core : WorkerEngine.Client) (config : Config) : Client :=
  (clientSpec).ofImpl { core, config }

private def core (client : Client) : WorkerEngine.Client :=
  ((clientSpec).toImpl client).core

/-- The configuration this client was built from, read-only. -/
def config (client : Client) : Config :=
  ((clientSpec).toImpl client).config

/-- Connect one worker connection and complete the NATS handshake.

The calling step must run on a worker lane of the supplied executor. The call
returns once the first connection is established — the greeting is applied,
`CONNECT` is written, and the handshake flush's matching `PONG` is
acknowledged — or once establishment fails terminally under the core recovery
policy. A retry-eligible initial failure with `retryOnFailedConnect` returns a
live client whose replacement attempts run on the same worker connection. -/
def startOn {cap : Nat} (e : LeanIn.Runtime.Executor cap) (config : Config := {})
    (greetingClockOverride : Option LeanIn.Runtime.Clock := none) :
    LeanIn.Task.EAsync ClientError Client := do
  let core ← liftEngine (WorkerEngine.Client.startOn e (toEngineConfig config)
    greetingClockOverride)
  pure (wrap core config)

/-- Close the client abruptly. -/
def close (client : Client) : LeanIn.Task.EAsync ClientError Unit :=
  liftEngine (WorkerEngine.Client.close client.core)

/-- Request one answer on a subject. -/
def request (client : Client) (subject : String) (payload : ByteArray)
    (timeoutMs : Nat := 5000)
    (headers : Option Nats.Headers.HeaderBlock := none) :
    LeanIn.Task.EAsync ClientError Nats.RequestResult :=
  liftEngine (WorkerEngine.Client.request client.core subject payload timeoutMs headers)

/-- Ask the server to confirm everything sent so far and wait for the matching
`PONG`. -/
def flush (client : Client) (timeoutMs : Nat := 5000) :
    LeanIn.Task.EAsync ClientError Unit :=
  liftEngine (WorkerEngine.Client.flush client.core timeoutMs)

/-- Drain and close, ending cleanly once the session's own conditions are met. -/
def drain (client : Client) (timeoutMs : Nat := 5000) :
    LeanIn.Task.EAsync ClientError Unit :=
  liftEngine (WorkerEngine.Client.drain client.core timeoutMs)

/-- Publish one message on a subject, optionally carrying a header block. -/
def publish (client : Client) (subject : String) (payload : ByteArray)
    (headers : Option Nats.Headers.HeaderBlock := none) :
    LeanIn.Task.EAsync ClientError Unit :=
  liftEngine (WorkerEngine.Client.publish client.core subject payload headers)

/-- Subscribe to a subject, returning the subscription whose `next` hands over
its messages. -/
def subscribe (client : Client) (subject : String) (options : Nats.Options := {})
    (queueGroup : Option String := none) :
    LeanIn.Task.EAsync ClientError Subscription := do
  let core ← liftEngine
    (WorkerEngine.Client.subscribe client.core subject options queueGroup)
  pure ((subscriptionSpec).ofImpl { core })

/-- Withdraw a subscription's interest. -/
def unsubscribe (client : Client) (subscription : Subscription) :
    LeanIn.Task.EAsync ClientError Unit :=
  liftEngine (WorkerEngine.Client.unsubscribe client.core
    (Subscription.toCore subscription))

/-- Wait for the client's terminal end and report its typed cause. -/
def waitClosedDetailed (client : Client) :
    LeanIn.Task.EAsync ClientError (Option ClientError) :=
  liftEngine do
    let cause ← WorkerEngine.Client.waitClosedDetailed client.core
    pure (cause.map mapEngineError)

/-- Register a callback to run once the client's terminal result is latched,
or immediately if it is already latched. Observation only; it changes no
delivery behaviour. -/
def onTerminal (client : Client) (hook : IO Unit) : IO Unit :=
  WorkerEngine.Client.onTerminal client.core hook

/-- The next recoverable event the session reported, or `none` once the client
has ended and the events already handed over have been taken. -/
def nextEvent (client : Client) : LeanIn.Task.EAsync ClientError (Option Nats.Event) :=
  liftEngine (WorkerEngine.Client.nextEvent client.core)

/-- Pop the latest unread lifecycle event, without waiting. -/
def nextReconnectEvent? (client : Client) : IO (Option ReconnectEvent) := do
  match ← WorkerEngine.Client.nextReconnectEvent? client.core with
  | none => pure none
  | some event => pure (some (mapReconnectEvent event))

/-- Fetch one batch of messages from one pull consumer. -/
def fetch (client : Client) (stream consumer : String)
    (request : Nats.JetStream.Fetch.FetchRequest) (timeoutMs : Nat := 30000) :
    LeanIn.Task.EAsync ClientError Nats.JetStream.Fetch.Batch :=
  liftEngine (WorkerEngine.Client.fetch client.core stream consumer request timeoutMs)

/-- Verify that the calling step runs on the worker lane that owns this client,
refusing an unbound context with `workerUnbound` and another worker with
`wrongWorker`. -/
def verifyWorker (client : Client) : LeanIn.Task.EAsync ClientError Unit :=
  liftEngine (WorkerEngine.Client.verifyLane client.core)

/-- Register a durable handler on the calling worker's connection: subscribe
the subject on the client's session and run `callback` on the connection's
worker, one message at a time in subscription order. The returned registration
can be withdrawn with `unregisterHandler`. -/
def registerHandler (client : Client) (subject : String)
    (callback : WorkerEngine.HandlerCallback)
    (queueGroup : Option String := none) (options : Nats.Options := {}) :
    LeanIn.Task.EAsync ClientError WorkerEngine.HandlerRegistration :=
  liftEngine (WorkerEngine.Client.registerHandler client.core subject callback
    queueGroup options)

/-- Withdraw a durable handler registration from the client's connection. -/
def unregisterHandler (client : Client)
    (registration : WorkerEngine.HandlerRegistration) :
    LeanIn.Task.EAsync ClientError Unit :=
  liftEngine (WorkerEngine.Client.unregisterHandler client.core registration)

/-! **Test-only seam.** Nothing here is part of the production client surface:
`startOn` installs the live clock as the fetch clock, and a caller of the
production API never observes this namespace. -/
namespace Testing

/-- **Test-only:** start a client whose fetch deadline runs on the supplied
clock. -/
def startWithFetchClock {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (config : Config) (fetchClock : LeanIn.Runtime.Clock) :
    LeanIn.Task.EAsync ClientError Client := do
  let core ← liftEngine
    (WorkerEngine.Client.Testing.startWithFetchClock e (toEngineConfig config) fetchClock)
  pure (wrap core config)

/-- **Test-only:** start a client whose recovery retry waits, jitter samples and
replacement greeting deadlines read `recoveryClock`. -/
def startWithRecoveryClock {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (config : Config) (recoveryClock : RecoveryClock) :
    LeanIn.Task.EAsync ClientError Client := do
  let core ← liftEngine
    (WorkerEngine.Client.Testing.startWithRecoveryClock e (toEngineConfig config)
      (toEngineRecoveryClock recoveryClock))
  pure (wrap core config)

end Testing

end Client

end Nats.Transport.LeanIn
