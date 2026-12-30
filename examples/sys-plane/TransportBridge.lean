/-
  The LeanIn transport bridge for this example.

  The example's entry points and contract drivers are plain `IO`; the transport
  is `Nats.Transport.LeanIn` and its operations are `LeanIn.Task.EAsync` on a
  LeanIn carrier loop.  Each client owns its own executor loop and carrier loop
  on a dedicated thread, so concurrent clients have distinct worker identities
  and connections, and exposes an `IO` client facade whose operations start
  their computation on that client's runtime and wait for its typed result.
  Every operation crosses the bridge; the loop is never driven from a calling
  thread, and no callback blocks a carrier.

  A started facade holds the worker's `Connection` (created by
  `Connection.startOn`) and a short-lived `Client` handle over it (created by
  `Connection.client` from the bridge configuration).  Client operations
  request, collect, subscribe and unsubscribe through the handle; flush and
  close operate on the connection.  The facade types keep their existing names
  so the example's own code is unchanged; `ClientError` names the transport's
  shared `ConnectionError`.  The module is private to this example and is
  compiled into its executables.
-/
import NatsTransport.LeanIn.Connection
import NatsTransport.LeanIn.Client
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Leaf
import LeanIn.Runtime.Time
import LeanIn.Task.Error
import LeanIn.Task.Sync
import Std.Sync.Mutex

namespace TransportBridge

open LeanIn

/-- The LeanIn transport's typed failure. -/
abbrev ClientError := Nats.Transport.LeanIn.ConnectionError

/-- The error's own rendered diagnostic. -/
def ClientError.message (error : ClientError) : String :=
  Nats.Transport.LeanIn.ConnectionError.message error

/-- A printable rendering of the client's typed failure. -/
instance : Repr ClientError where
  reprPrec error _ := repr error.message

/-- Equality by the error's own rendered diagnostic. -/
instance : BEq ClientError where
  beq left right := left.message == right.message

/-- The connection configuration the example code supplies. -/
structure Config where
  /-- The host to connect to. -/
  host : String := "127.0.0.1"
  /-- The port to connect to. -/
  port : UInt16 := 4222
  /-- The credential `CONNECT` carries, when there is one. -/
  credential : Option Nats.Connection.Credential := none
  /-- The signer that answers the greeting's nonce. -/
  signer : Nats.Auth.Signer := Nats.Connection.noSigner
  /-- The token the core builds request inboxes from. -/
  inboxId : String := "sys-plane"
  /-- How long one connection attempt may wait for the greeting. -/
  connectTimeoutMs : Nat := 5000
  /-- Whether an established-session loss is retried. -/
  allowReconnect : Bool := true

/-- Translate the example configuration onto the LeanIn connection's own. -/
def Config.toLeanIn (config : Config) :
    Nats.Transport.LeanIn.Connection.Config :=
  { endpoint := .tcp config.host config.port
    credential := config.credential
    signer := config.signer
    inboxId := config.inboxId
    connectTimeoutMs := config.connectTimeoutMs
    allowReconnect := config.allowReconnect }

/-! ## The client runtimes -/

/-- A client runtime handle; one executor per client gives the client a
distinct worker identity and therefore its own connection. -/
abbrev RuntimeHandle := LeanIn.Runtime.Handle LeanIn.Task.Item 1024

/-- The keep-alive promise the runtime's root waits on; stored so it is not
collected while the client lives. -/
private abbrev KeepPromise := IO.Promise (Except IO.Error Unit)

/-- One client runtime's handle, its keep-alive promise and its driver task. -/
private structure RuntimeState where
  handle : RuntimeHandle
  keep : KeepPromise
  thread : _root_.Task (Except IO.Error Unit)

/-- Every runtime this process has created, so shutdown can stop them all. -/
private initialize bridgeCell : Std.Mutex (List RuntimeState) ← Std.Mutex.new []

/-- Start a dedicated executor loop and carrier loop for one client on its own
thread, and register it for shutdown. -/
private def newRuntime : IO RuntimeHandle := do
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let handle : RuntimeHandle := LeanIn.Runtime.handle executor
  let hooks ← LeanIn.Runtime.Hooks.new
  let keep ← (IO.Promise.new (α := Except IO.Error Unit) : IO KeepPromise)
  let thread ← IO.asTask
    (do
      match ← LeanIn.Runtime.run executor
          (LeanIn.Runtime.Leaf.awaitPromiseE hooks keep) with
      | .ok () => pure ()
      | .error error =>
        throw (IO.userError s!"the transport runtime ended: {error}"))
    _root_.Task.Priority.dedicated
  let state : RuntimeState := { handle := handle, keep := keep, thread := thread }
  bridgeCell.atomically do
    let current ← get
    set (current ++ [state])
  pure handle

/-- Stop every client runtime after one example action and join its driver. -/
private def shutdownBridge : IO Unit := do
  let states ← bridgeCell.atomically do
    let current ← get
    set ([] : List RuntimeState)
    pure current
  for state in states do
    IO.Promise.resolve (.ok ()) state.keep
  let mut failure : Option IO.Error := none
  for state in states do
    match ← IO.wait state.thread with
    | .ok () => pure ()
    | .error error =>
      if failure.isNone then
        failure := some (IO.userError s!"the transport runtime failed during shutdown: {error}")
  match failure with
  | none => pure ()
  | some error => throw error

/-- Run one example action with the client runtimes and stop them afterwards. -/
def runMain {α : Type} (action : IO α) : IO α := do
  let result ← try action finally shutdownBridge
  pure result

/-- Start one computation on the supplied client runtime and return its handle. -/
private def spawnAsync (runtime : RuntimeHandle) {α : Type} (computation : LeanIn.Task.Async α) :
    IO (LeanIn.Task.Task α) := do
  let task ← runtime.spawn .normal computation
  LeanIn.Runtime.npUvWheelWake
  return task

/-- Wait on an already-started computation from a non-carrier thread. -/
private def awaitAsync (runtime : RuntimeHandle) {α : Type} (handle : LeanIn.Task.Task α) : IO α := do
  let cell ← Std.Mutex.new (none : Option α)
  let ready ← Std.Condvar.new
  let waiter ← LeanIn.Task.Cancel.new
  let ctx : LeanIn.Task.Ctx :=
    LeanIn.Task.Ctx.unbound waiter (LeanIn.Runtime.sharedPush runtime.e)
  LeanIn.Task.Join.onReady handle.cell ctx fun result _ => do
    cell.atomically do set (some result)
    ready.notifyAll
  cell.atomicallyOnce ready
    (pred := do
      let pending : Option α ← get
      return pending.isSome)
    (k := do
      let pending : Option α ← get
      match pending with
      | some result => pure result
      | none =>
        throw (IO.userError "the transport bridge woke with no result"))

/-- Run one computation on the supplied client runtime and return its result. -/
private def runAsync (runtime : RuntimeHandle) {α : Type}
    (computation : LeanIn.Task.Async α) : IO α := do
  awaitAsync runtime (← spawnAsync runtime computation)

/-- Run one client computation on the supplied runtime and return its typed result. -/
private def runClient (runtime : RuntimeHandle) {α : Type}
    (computation : LeanIn.Task.EAsync ClientError α) :
    IO (Except ClientError α) :=
  runAsync runtime computation

/-! ## The client and subscription facade -/

/-- One client subscription, bound to the runtime of the client that made it. -/
structure Subscription where
  inner : Nats.Transport.LeanIn.Subscription
  runtime : RuntimeHandle

/-- One client over the LeanIn carrier: the worker's connection and a short-lived
client handle over it, with its own runtime. -/
structure Client where
  connection : Nats.Transport.LeanIn.Connection
  inner : Nats.Transport.LeanIn.Client
  runtime : RuntimeHandle

/-- Connect to the configured endpoint on a new client runtime, create a client
handle over the connection from the bridge configuration, and return the facade,
or its refusal. -/
def start (config : Config) : IO (Except ClientError Client) := do
  let handle ← newRuntime
  match ← runClient handle
      (Nats.Transport.LeanIn.Connection.startOn handle.e config.toLeanIn) with
  | .error error => pure (.error error)
  | .ok connection => do
    match ← runClient handle (Nats.Transport.LeanIn.Connection.client connection) with
    | .error error => do
      let _ ← runClient handle
        (Nats.Transport.LeanIn.Connection.close connection)
      pure (.error error)
    | .ok inner => pure (.ok { connection, inner, runtime := handle })

namespace Client

/-- Send one request and wait for its answer. -/
def request (client : Client) (subject : String) (payload : ByteArray)
    (timeoutMs : Nat := 5000)
    (headers : Option Nats.Headers.HeaderBlock := none) :
    IO (Except ClientError Nats.RequestResult) :=
  runClient client.runtime
    (Nats.Transport.LeanIn.Client.request client.inner subject payload
      (some timeoutMs) headers)

/-- Publish one request with a reply inbox and collect every reply delivered to
that inbox for up to `timeoutMs`, stopping at the first empty-payload reply when
`stopOnEmpty` is set. -/
def collect (client : Client) (subject : String) (payload : ByteArray)
    (timeoutMs : Nat := 5000) (stopOnEmpty : Bool := false) :
    IO (Except ClientError (Array Nats.Msg)) :=
  runClient client.runtime
    (Nats.Transport.LeanIn.Client.collect client.inner subject payload
      timeoutMs stopOnEmpty)

/-- Subscribe to a subject. -/
def subscribe (client : Client) (subject : String) (options : Nats.Options := {}) :
    IO (Except ClientError Subscription) := do
  match ← runClient client.runtime
      (Nats.Transport.LeanIn.Client.subscribe client.inner subject (some options)) with
  | .ok inner => pure (.ok { inner, runtime := client.runtime })
  | .error error => pure (.error error)

/-- Withdraw a subscription's interest. -/
def unsubscribe (client : Client) (subscription : Subscription) :
    IO (Except ClientError Unit) :=
  runClient client.runtime
    (Nats.Transport.LeanIn.Client.unsubscribe client.inner subscription.inner)

/-- Ask the server to confirm everything sent so far. -/
def flush (client : Client) (timeoutMs : Nat := 5000) :
    IO (Except ClientError Unit) :=
  runClient client.runtime
    (Nats.Transport.LeanIn.Connection.flush client.connection timeoutMs)

/-- Close now. -/
def close (client : Client) : IO (Except ClientError Unit) :=
  runClient client.runtime
    (Nats.Transport.LeanIn.Connection.close client.connection)

end Client

end TransportBridge
