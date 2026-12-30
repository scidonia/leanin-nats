import Nats.Client
import Nats.Client.Session
import Nats.JetStream.ApiPrefix
import Nats.JetStream.Fetch.Json
import Nats.JetStream.Fetch.Receive
import NatsTransport.LeanIn.Channel
import NatsTransport.LeanIn.WebSocket
import NatsTransport.LeanIn.Dispatch
import LeanIn.Runtime.Time

/-!
# The LeanIn worker connection

The package's public connection owner. A caller names where to reach a server
with `Nats.Transport.LeanIn.Connection.Config`; `Connection.startOn` starts the
calling worker's one connection through the worker connection engine and
returns the public connection handle over it. `tcp://` and `tls://` episodes
run through `Runtime.connectPinned` over its `PinnedConn` machines, while
`ws://` and `wss://` episodes run as non-`PinnedConn` compiled
`wsConnectionBody`/`wsConnectionReader` owner and reader machines spawned on
the worker lane with a pinned `WebSocketLeanin` dial. `Connection.client`
creates a short-lived `Client` handle over that connection.

**Start takes the worker's executor.** `Connection.startOn {cap}
(e : Executor cap)` runs on the worker lane that calls it and establishes the
episode on that executor: `tcp://`/`tls://` through `Runtime.connectPinned`,
`ws://`/`wss://` through the pinned `WebSocketLeanin` dial on the spawned
owner/reader machines. Every public connection operation that
runs on a worker checks the calling lane: an unbound context fails with
`ConnectionError.workerUnbound`, and a connection handle used from another
worker is refused with `ConnectionError.wrongWorker`. A worker with a live
connection refuses a second start with `ConnectionError.connectionExists`. The
lane-free observations `Connection.config`, `Connection.onTerminal`,
`Connection.nextReconnectEvent?`, `Connection.tlsFacts?`,
`Connection.serverPool` and `Connection.currentEndpoint?` read only immutable
configuration, stored ids or the terminal/event/facts/route slots and require no
worker lane.

**The engine owns the live connection.** The session state, mailboxes, pending
request/reply and flush waiters, fetch counter, recoverable events, reconnect
state, drain, terminal latch and offline publish buffer live in the worker
connection engine in `NatsTransport.LeanIn.Dispatch`. This module keeps the
public vocabulary and forwards every operation, translating its typed results.

**Program registry.** Every live connection started through `startOn` or the
testing starts is tracked in a private process-wide registry until its terminal
result latches. `Connection.closeAll` and `Connection.drainAll` snapshot the
live entries, schedule each connection's close or drain on the executor and
worker lane that owns it, await every scheduled task, ignore refusals that mean
the connection had already ended, and report the first other failure.

**Public behavior is unchanged.** Establishment completes only when the peer has
answered the handshake `PING` with `PONG`; a lost carrier is recovered through
the shared `Nats.Client.Recovery` policy on the same worker; requests settle once
on their handles, flushes complete only on their numbered `PONG`, drain and close
keep their published semantics.
-/

namespace Nats.Transport.LeanIn

/-- Why a connection, client handle, service handle or JetStream operation
produced no result.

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
cleanup failures. `handleClosed` refuses an operation on a closed client or
service handle whose connection remains open. -/
inductive ConnectionError where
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
  | cleanupFailed (primary : ConnectionError) (failures : String)
  /-- The handle has been closed; its connection remains open. -/
  | handleClosed

/-- A `ConnectionError` in words, naming the layer and the repair where there is
one. -/
def ConnectionError.message : ConnectionError → String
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
    s!"{ConnectionError.message primary}; cleanup also failed: {failures}"
  | .handleClosed =>
    "the handle is closed; its connection remains open"

instance : ToString ConnectionError where
  toString := ConnectionError.message

namespace ConnectionError

/-- Map the worker connection engine's internal typed failure onto the public
connection error vocabulary. -/
def fromWorkerEngine : WorkerEngine.ClientError → ConnectionError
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
    .cleanupFailed (fromWorkerEngine primary) failures

end ConnectionError

/-- What happened to a connection's carrier, as the lifecycle stream reports it.

`.reconnecting` names the one-based attempt that is about to be made and the
failure that triggered it. `.reconnected` says a replacement handshake and
replay completed. `.closed` is terminal: `none` for the caller's clean close,
`some cause` for a terminal failure, with the outage's attempt count. Retry
exhaustion is `.closed` with `ConnectionError.noServers`. -/
inductive ReconnectStatus where
  /-- Retry attempt `attempt` is about to be made, after `cause`. -/
  | reconnecting (attempt : Nat) (cause : ConnectionError)
  /-- A replacement connection completed its handshake and replay. -/
  | reconnected
  /-- The connection ended, with the terminal cause when there was one. -/
  | closed (cause : Option ConnectionError) (attempts : Nat)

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

/-! ## Connection handle -/

namespace Connection

/-- What a connection needs to reach a server.

The endpoint is the channel's own `Endpoint`, so host, port, read size and the
direct-TLS trust configuration are stated once and in the layer that uses them;
this module adds no URL parser and no second copy of those fields. `seeds` adds
further seed routes after `endpoint`, deduplicated by host:port. The
credential and the signer are the core connection's values, and `inboxId` is the
token the core builds request inboxes from. `connectTimeoutMs` bounds the wait
for the server's greeting, so a listener that accepts and never speaks does not
hang `startOn`. -/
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

end Connection

private structure ConnectionImpl where
  core : WorkerEngine.Client
  config : Connection.Config
  registryId : Nat

private structure ConnectionSpec where
  ty : Type
  ofImpl : ConnectionImpl → ty
  toImpl : ty → ConnectionImpl

private def connectionSpecImpl : ConnectionSpec where
  ty := ConnectionImpl
  ofImpl := id
  toImpl := id

private opaque connectionSpec : ConnectionSpec := connectionSpecImpl

/-- A worker-bound connection: the public handle over the worker connection
engine, owned by the worker whose executor started it. Construction is sealed:
only `Connection.startOn` (and its test-only clock seams) makes a value of this
type. -/
def Connection : Type := (connectionSpec).ty

namespace Connection

private def impl (connection : Connection) : ConnectionImpl :=
  (connectionSpec).toImpl connection

private def wrap (core : WorkerEngine.Client) (config : Config)
    (registryId : Nat) : Connection :=
  (connectionSpec).ofImpl { core, config, registryId }

private def core (connection : Connection) : WorkerEngine.Client :=
  (impl connection).core

private def registryId (connection : Connection) : Nat :=
  (impl connection).registryId

private def liftIO {ε : Type} {α : Type} (act : IO α) :
    LeanIn.Task.EAsync ε α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO act)

private def liftEngine {α : Type}
    (computation : LeanIn.Task.EAsync WorkerEngine.ClientError α) :
    LeanIn.Task.EAsync ConnectionError α :=
  ⟨fun k ctx => computation.step (fun result ctx' => match result with
    | .ok value => k (.ok value) ctx'
    | .error error =>
      k (.error (ConnectionError.fromWorkerEngine error)) ctx') ctx⟩

private def toEngineConfig (config : Config) : WorkerEngine.Config :=
  { endpoint := config.endpoint
    seeds := config.seeds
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


private def mapReconnectStatus :
    WorkerEngine.ReconnectStatus → ReconnectStatus
  | .reconnecting attempt cause =>
    .reconnecting attempt (ConnectionError.fromWorkerEngine cause)
  | .reconnected => .reconnected
  | .closed cause attempts =>
    .closed (cause.map ConnectionError.fromWorkerEngine) attempts

private def mapReconnectEvent (event : WorkerEngine.ReconnectEvent) : ReconnectEvent :=
  { status := mapReconnectStatus event.status
    coalescedEvents := event.coalescedEvents
    coalescedOverflow := event.coalescedOverflow }

/-- The configuration this connection was built from, read-only. -/
def config (connection : Connection) : Config := (impl connection).config

/-- The known server endpoints in selection order, read-only and lane-free (no
worker-lane check, like `tlsFacts?` and `nextReconnectEvent?`).

The order is the latest advertised `INFO.connect_urls` addresses first and the
configured seeds appended as fallback, deduplicated by host:port. An advertised
`host:port` resolves to an `Endpoint` derived from the advertising route's
scheme, TLS configuration, target and read size; an address matching a
configured seed keeps the configured seed `Endpoint` shape. The value is
initialized from the configured seeds (`endpoint :: seeds`) and is retained
after a carrier loss and after the terminal end. -/
def serverPool (connection : Connection) : IO (List Endpoint) :=
  WorkerEngine.Client.serverPool (core connection)

/-- The attached carrier's endpoint, read-only and lane-free (no worker-lane
check, like `tlsFacts?` and `nextReconnectEvent?`).

`some` after the initial establishment and after a replacement carrier attaches;
`none` before attach, while reconnecting between carriers, after a failed
attempt, and after the terminal end. -/
def currentEndpoint? (connection : Connection) : IO (Option Endpoint) :=
  WorkerEngine.Client.currentEndpoint? (core connection)

/-- Verify that the calling step runs on the worker lane that owns this
connection, refusing an unbound context with `workerUnbound` and another
worker with `wrongWorker`. -/
def verifyWorker (connection : Connection) :
    LeanIn.Task.EAsync ConnectionError Unit :=
  liftEngine (WorkerEngine.Client.verifyLane (core connection))

/-- Close the connection abruptly. -/
def close (connection : Connection) :
    LeanIn.Task.EAsync ConnectionError Unit :=
  liftEngine (WorkerEngine.Client.close (core connection))

/-- Drain and close, ending cleanly once the session's own conditions are met. -/
def drain (connection : Connection) (timeoutMs : Nat := 5000) :
    LeanIn.Task.EAsync ConnectionError Unit :=
  liftEngine (WorkerEngine.Client.drain (core connection) timeoutMs)

/-- Ask the server to confirm everything sent so far and wait for the matching
`PONG`. -/
def flush (connection : Connection) (timeoutMs : Nat := 5000) :
    LeanIn.Task.EAsync ConnectionError Unit :=
  liftEngine (WorkerEngine.Client.flush (core connection) timeoutMs)

/-- Wait for the connection's terminal end and report its typed cause. -/
def waitClosedDetailed (connection : Connection) :
    LeanIn.Task.EAsync ConnectionError (Option ConnectionError) := do
  let cause ← liftEngine (WorkerEngine.Client.waitClosedDetailed (core connection))
  pure (cause.map ConnectionError.fromWorkerEngine)

/-- Register a callback to run once the connection's terminal result is
latched, or immediately if it is already latched. Observation only; it changes
no delivery behaviour. -/
def onTerminal (connection : Connection) (hook : IO Unit) : IO Unit :=
  WorkerEngine.Client.onTerminal (core connection) hook

/-- The next recoverable event the session reported, or `none` once the
connection has ended and the events already handed over have been taken. -/
def nextEvent (connection : Connection) :
    LeanIn.Task.EAsync ConnectionError (Option Nats.Event) :=
  liftEngine (WorkerEngine.Client.nextEvent (core connection))

/-- The negotiated TLS facts of the carrier currently attached to this
connection, read-only and lane-free. `some { serverName, verified := true }`
after a verified `tls://` or `wss://` carrier is attached — naming the
endpoint's effective server name — and `none` for `tcp://` and `ws://`, while
no TLS carrier is attached (including during recovery), and after the
connection reached its terminal end. A reconnect replaces the value with the
replacement carrier's facts. `verified = true` is derived from the endpoint's
effective server name and mandatory-verification `sc_tls` handshake completion,
not an independently observed flag: `sc_tls` v0.9.0 exposes no verified query
(sc-tls-lean #27). -/
def tlsFacts? (connection : Connection) : IO (Option Tls.Facts) :=
  WorkerEngine.Client.tlsFacts? (core connection)

/-- Pop the latest unread lifecycle event, without waiting. -/
def nextReconnectEvent? (connection : Connection) :
    IO (Option ReconnectEvent) := do
  match ← WorkerEngine.Client.nextReconnectEvent? (core connection) with
  | none => pure none
  | some event => pure (some (mapReconnectEvent event))

/-! ## Test-only recovery clock -/

namespace Testing

/-- **Test-only:** the clock a recovery's retry wait, jitter sample and greeting
deadline read and wait on.

`nowMs` is a monotonic reading in milliseconds, `sleep` waits a duration on the
supplied clock, and `jitterBelow bound` samples the reconnect jitter. Ordinary
connections hold the live clock's value; only a check supplies another, through
`Connection.Testing.startWithRecoveryClock`. It is separate from the greeting
clock `startOn` may be given and from the fetch clock, so a check controls
exactly the recovery waits. It is not part of the supported end-user API. -/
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

end Testing

/-! ## Program registry -/

/-- One live connection in the process registry: its id and the two scheduling
closures that run a close or drain computation on the executor and worker lane
that owns it. -/
private structure RegistryEntry where
  id : Nat
  scheduleClose : IO (LeanIn.Task.Task (Except ConnectionError Unit))
  scheduleDrain : Nat → IO (LeanIn.Task.Task (Except ConnectionError Unit))

private initialize registry : Std.Mutex (List RegistryEntry) ← Std.Mutex.new []
private initialize registryNextId : Std.Mutex Nat ← Std.Mutex.new 1

private def nextRegistryId : IO Nat :=
  registryNextId.atomically do
    let next ← get
    set (next + 1)
    pure next

/-- Schedule one close or drain computation on `worker` of `e`, returning the
handle whose cell receives the computation's typed result. The item is pushed
onto the worker's pinned lane and the fired step builds the computation's
context under that worker's identity, so the connection operation's lane check
observes the owning lane. -/
private def scheduleOn {cap : Nat} (e : LeanIn.Runtime.Executor cap) (worker : Nat)
    (computation : LeanIn.Task.Async (Except ConnectionError Unit)) :
    IO (LeanIn.Task.Task (Except ConnectionError Unit)) := do
  let cell ← LeanIn.Task.Join.new
  let cancel ← LeanIn.Task.Cancel.new
  LeanIn.Sched.Executor.pushPinnedRaw e worker
    (LeanIn.Task.Item.ofIndexed (some cancel) (fun index =>
      LeanIn.Runtime.fired cancel e computation
        (fun value ctx => LeanIn.Task.Join.resolveFirst cell ctx.resumeShared value)
        index))
  pure ⟨cell, cancel⟩

/-- The normalized worker index of the lane that started `e`'s connection. -/
private def currentWorkerFor {cap : Nat} (e : LeanIn.Runtime.Executor cap) :
    LeanIn.Task.EAsync ConnectionError Nat := do
  let lane? ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.currentOwnerLane?
  match lane? with
  | none => throw .workerUnbound
  | some (token, worker) =>
    if !(LeanIn.Sched.Executor.OwnerToken.same
        (LeanIn.Sched.Executor.ownerToken e) token) then
      throw .wrongWorker
    else
      pure worker

/-- Wrap a started engine connection, register it in the program registry and
remove it when its terminal result latches. -/
private def registerStarted {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (config : Config) (core : WorkerEngine.Client) :
    LeanIn.Task.EAsync ConnectionError Connection := do
  let worker ← currentWorkerFor e
  let id ← liftIO nextRegistryId
  let connection := wrap core config id
  let entry : RegistryEntry :=
    { id := id
      scheduleClose := scheduleOn e worker (close connection)
      scheduleDrain := fun timeoutMs =>
        scheduleOn e worker (drain connection timeoutMs) }
  liftIO (registry.atomically do
    let entries ← get
    set (entries ++ [entry]))
  let hook : IO Unit := registry.atomically do
    let entries ← get
    set (entries.filter (fun entry => entry.id != id))
  let _ ← liftIO (WorkerEngine.Client.onTerminal core hook)
  pure connection

/-- Connect one worker connection and complete the NATS handshake.

The calling step must run on a worker lane of the supplied executor. The call
returns once the first connection is established — the greeting is applied,
`CONNECT` is written, and the handshake flush's matching `PONG` is
acknowledged — or once establishment fails terminally under the core recovery
policy. A retry-eligible initial failure with `retryOnFailedConnect` returns a
live connection whose replacement attempts run on the same worker connection.
The live connection is registered in the program registry until it ends. -/
def startOn {cap : Nat} (e : LeanIn.Runtime.Executor cap) (config : Config := {})
    (greetingClockOverride : Option LeanIn.Runtime.Clock := none) :
    LeanIn.Task.EAsync ConnectionError Connection := do
  let core ← liftEngine (WorkerEngine.Client.startOn e (toEngineConfig config)
    greetingClockOverride)
  registerStarted e config core

namespace Testing

/- **Test-only seam.** Nothing here is part of the production connection
surface: `startOn` installs the live clock as the fetch clock, and a caller of
the production API never observes this namespace. -/

/-- **Test-only:** start a connection whose fetch deadline runs on the supplied
clock. -/
def startWithFetchClock {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (config : Config) (fetchClock : LeanIn.Runtime.Clock) :
    LeanIn.Task.EAsync ConnectionError Connection := do
  let core ← liftEngine
    (WorkerEngine.Client.Testing.startWithFetchClock e (toEngineConfig config)
      fetchClock)
  registerStarted e config core

private def toEngineRecoveryClock (clock : RecoveryClock) :
    WorkerEngine.Client.Testing.RecoveryClock :=
  { nowMs := clock.nowMs
    sleep := clock.sleep
    jitterBelow := clock.jitterBelow }

/-- **Test-only:** start a connection whose recovery retry waits, jitter
samples and replacement greeting deadlines read `recoveryClock`. -/
def startWithRecoveryClock {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (config : Config) (recoveryClock : RecoveryClock) :
    LeanIn.Task.EAsync ConnectionError Connection := do
  let core ← liftEngine
    (WorkerEngine.Client.Testing.startWithRecoveryClock e (toEngineConfig config)
      (toEngineRecoveryClock recoveryClock))
  registerStarted e config core

end Testing

/-- A connection error that only reports the connection having already ended:
the engine's `Phase.closed` refusal, or a lane table that now selects another
connection because this one released its lane. -/
private def alreadyEnded : ConnectionError → Bool
  | .command (.phase (.closed _)) => true
  | .wrongWorker => true
  | _ => false

/-- Run `select` for every entry currently in the program registry, schedule
all of them before awaiting any, await every task, ignore already-ended
refusals and return the first other failure. -/
private def runRegistry
    (select : RegistryEntry →
      IO (LeanIn.Task.Task (Except ConnectionError Unit))) :
    LeanIn.Task.EAsync ConnectionError Unit := do
  let entries ← liftIO (registry.atomically do return (← get))
  let tasks ← liftIO (entries.mapM select)
  let mut first : Option ConnectionError := none
  for task in tasks do
    let outcome ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.await task)
    match outcome with
    | .ok () => pure ()
    | .error error =>
      if !alreadyEnded error && first.isNone then
        first := some error
      pure ()
  match first with
  | some error => throw error
  | none => pure ()

/-- Close every live connection in the program registry abruptly.

Each entry's close runs on the executor and worker lane that owns it. Every
entry is attempted, already-ended connections are ignored, and the first other
failure is returned after all scheduled closes have been awaited. An empty
registry succeeds. -/
def closeAll : LeanIn.Task.EAsync ConnectionError Unit :=
  runRegistry (fun entry => entry.scheduleClose)

/-- Drain every live connection in the program registry.

Each entry's drain runs on the executor and worker lane that owns it with the
supplied timeout. Every entry is attempted, already-ended connections are
ignored, and the first other failure is returned after all scheduled drains
have been awaited. An empty registry succeeds. -/
def drainAll (timeoutMs : Nat := 5000) :
    LeanIn.Task.EAsync ConnectionError Unit :=
  runRegistry (fun entry => entry.scheduleDrain timeoutMs)

/-! ## Transport-internal operation bridge -/

namespace Internal

/- **Transport-internal bridge:** operations over a connection's worker
engine for the package's `Client` and `Service` modules. Callers outside the
transport package should use the public connection lifecycle and the client or
service handle operations instead; this namespace exposes no connection state
beyond forwarding one worker-engine operation with the public error mapping. -/

/-- Publish one message on a subject through this connection's engine. -/
def publish (connection : Connection) (subject : String) (payload : ByteArray)
    (headers : Option Nats.Headers.HeaderBlock := none) :
    LeanIn.Task.EAsync ConnectionError Unit :=
  liftEngine (WorkerEngine.Client.publish (core connection) subject payload headers)

/-- Request one answer on a subject through this connection's engine. -/
def request (connection : Connection) (subject : String) (payload : ByteArray)
    (timeoutMs : Nat := 5000)
    (headers : Option Nats.Headers.HeaderBlock := none) :
    LeanIn.Task.EAsync ConnectionError Nats.RequestResult :=
  liftEngine (WorkerEngine.Client.request (core connection) subject payload
    timeoutMs headers)

/-- Subscribe to a subject through this connection's engine. -/
def subscribe (connection : Connection) (subject : String)
    (options : Nats.Options := {}) (queueGroup : Option String := none) :
    LeanIn.Task.EAsync ConnectionError WorkerEngine.Subscription :=
  liftEngine (WorkerEngine.Client.subscribe (core connection) subject options
    queueGroup)

/-- Withdraw one subscription through this connection's engine. -/
def unsubscribe (connection : Connection)
    (subscription : WorkerEngine.Subscription) :
    LeanIn.Task.EAsync ConnectionError Unit :=
  liftEngine (WorkerEngine.Client.unsubscribe (core connection) subscription)

/-- Fetch one batch of messages from one pull consumer through this connection's
engine, addressing the request under `apiPrefix` (`$JS.API` by default). -/
def fetch (connection : Connection) (stream consumer : String)
    (request : Nats.JetStream.Fetch.FetchRequest) (timeoutMs : Nat := 30000)
    (apiPrefix : Nats.JetStream.ApiPrefix := .default) :
    LeanIn.Task.EAsync ConnectionError Nats.JetStream.Fetch.Batch :=
  liftEngine (WorkerEngine.Client.fetch (core connection) stream consumer request
    timeoutMs apiPrefix)

/-- Publish one request on a subject with a reply inbox and collect every reply
delivered to that inbox for up to `timeoutMs`, stopping at the first
empty-payload reply when `stopOnEmpty` is set. -/
def collect (connection : Connection) (subject : String) (payload : ByteArray)
    (timeoutMs : Nat := 5000) (stopOnEmpty : Bool := false) :
    LeanIn.Task.EAsync ConnectionError (Array Nats.Msg) :=
  liftEngine (WorkerEngine.Client.collect (core connection) subject payload
    timeoutMs stopOnEmpty)

/-- Register one durable handler through this connection's engine. -/
def registerHandler (connection : Connection) (subject : String)
    (handler : WorkerEngine.HandlerCallback)
    (queueGroup : Option String := none) (options : Nats.Options := {}) :
    LeanIn.Task.EAsync ConnectionError WorkerEngine.HandlerRegistration :=
  liftEngine (WorkerEngine.Client.registerHandler (core connection) subject handler
    queueGroup options)

/-- Withdraw one durable handler registration through this connection's engine. -/
def unregisterHandler (connection : Connection)
    (registration : WorkerEngine.HandlerRegistration) :
    LeanIn.Task.EAsync ConnectionError Unit :=
  liftEngine (WorkerEngine.Client.unregisterHandler (core connection) registration)

/-- The next message for one subscription through the public error mapping. -/
def subscriptionNext (subscription : WorkerEngine.Subscription) :
    LeanIn.Task.EAsync ConnectionError (Option Nats.Msg) :=
  liftEngine (WorkerEngine.Subscription.next subscription)

/-- A nonblocking read of one subscription through the public error mapping. -/
def subscriptionTryNext (subscription : WorkerEngine.Subscription) :
    LeanIn.Task.EAsync ConnectionError WorkerEngine.Subscription.TryNextResult :=
  liftEngine (WorkerEngine.Subscription.tryNext subscription)

end Internal

end Connection

end Nats.Transport.LeanIn
