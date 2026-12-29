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
  `Connection.client` with default settings).  Client operations publish,
  request, subscribe, unsubscribe and fetch through the handle; flush, drain,
  close and the terminal wait operate on the connection.  The facade types keep
  their existing names so the examples' own code is unchanged; `ClientError`
  names the transport's shared `ConnectionError`.  The module is private to
  this example and is compiled into its executables.
-/
import NatsTransport.LeanIn.Connection
import NatsTransport.LeanIn.Client
import NatsTransport.LeanIn.Service
import NatsTransport.LeanIn.JetStream
import Nats.Service.Session
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Leaf
import LeanIn.Runtime.Blocking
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
  inboxId : String := "transport"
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

/-- Await one computation directly on the supplied item push route. -/
private def awaitOperation {α : Type} (push : LeanIn.Task.Item → BaseIO Unit)
    (computation : LeanIn.Task.Async α) (resume : α → IO Unit) : IO Unit := do
  let cancel ← LeanIn.Task.Cancel.new
  computation.step (fun value _ => resume value) (LeanIn.Task.Ctx.unbound cancel push)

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

namespace Subscription

/-- Take the next message, or `none` once the subscription has ended. -/
def next (subscription : Subscription) : IO (Option Nats.Msg) := do
  match ← runClient subscription.runtime
      (Nats.Transport.LeanIn.Subscription.next subscription.inner) with
  | .ok message => pure message
  | .error error =>
    throw (IO.userError s!"the subscription read failed: {error.message}")

/-- Take an already-delivered message without waiting, or `none` when none is
queued or the subscription has ended. -/
def tryNext (subscription : Subscription) : IO (Option Nats.Msg) := do
  match ← runClient subscription.runtime
      (Nats.Transport.LeanIn.Subscription.tryNext subscription.inner) with
  | .ok (.message message) => pure (some message)
  | .ok .empty => pure none
  | .ok .ended => pure none
  | .error error =>
    throw (IO.userError s!"the subscription read failed: {error.message}")

end Subscription

/-- One client over the LeanIn carrier: the worker's connection and a short-lived
client handle over it, with its own runtime. -/
structure Client where
  connection : Nats.Transport.LeanIn.Connection
  inner : Nats.Transport.LeanIn.Client
  terminal : Std.Mutex (Option (Option ClientError))
  runtime : RuntimeHandle

/-- Watch the connection's terminal cause and latch it for the nonblocking
poll. -/
private def watchTerminal (client : Client) : IO Unit := do
  let watch : LeanIn.Task.EAsync ClientError Unit := do
    let cause ← Nats.Transport.LeanIn.Connection.waitClosedDetailed client.connection
    LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO
      (client.terminal.atomically do set (some cause)))
  let _ ← spawnAsync client.runtime watch
  pure ()

/-- Connect to the configured endpoint on a new client runtime, create the
default client handle over the connection, and return the facade, or its
refusal. -/
def start (config : Config) : IO (Except ClientError Client) := do
  let handle ← newRuntime
  match ← runClient handle
      (Nats.Transport.LeanIn.Connection.startOn handle.e config.toLeanIn) with
  | .error error => pure (.error error)
  | .ok connection => do
    match ← runClient handle
        (Nats.Transport.LeanIn.Connection.client connection {}) with
    | .error error => do
      let _ ← runClient handle
        (Nats.Transport.LeanIn.Connection.close connection)
      pure (.error error)
    | .ok inner => do
      let terminal ← Std.Mutex.new (none : Option (Option ClientError))
      let client := { connection, inner, terminal, runtime := handle }
      watchTerminal client
      pure (.ok client)

namespace Client

/-- Send one request and wait for its answer. -/
def request (client : Client) (subject : String) (payload : ByteArray)
    (timeoutMs : Nat := 5000)
    (headers : Option Nats.Headers.HeaderBlock := none) :
    IO (Except ClientError Nats.RequestResult) :=
  runClient client.runtime
    (Nats.Transport.LeanIn.Client.request client.inner subject payload
      (some timeoutMs) headers)

/-- Publish one message on a subject. -/
def publish (client : Client) (subject : String) (payload : ByteArray)
    (headers : Option Nats.Headers.HeaderBlock := none) :
    IO (Except ClientError Unit) :=
  runClient client.runtime
    (Nats.Transport.LeanIn.Client.publish client.inner subject payload headers)

/-- Subscribe to a subject. -/
def subscribe (client : Client) (subject : String) (options : Nats.Options := {}) :
    IO (Except ClientError Subscription) := do
  match ← runClient client.runtime
      (Nats.Transport.LeanIn.Client.subscribe client.inner subject (some options)) with
  | .ok inner => pure (.ok { inner, runtime := client.runtime })
  | .error error => pure (.error error)

/-- Subscribe as one member of a queue group. -/
def subscribeWithQueue (client : Client) (subject : String) (queueGroup : String)
    (options : Nats.Options := {}) :
    IO (Except ClientError Subscription) := do
  match ← runClient client.runtime
      (Nats.Transport.LeanIn.Client.subscribe client.inner subject
        (some options) (some queueGroup)) with
  | .ok inner => pure (.ok { inner, runtime := client.runtime })
  | .error error => pure (.error error)

/-- Withdraw a subscription's interest. -/
def unsubscribe (client : Client) (subscription : Subscription) :
    IO (Except ClientError Unit) :=
  runClient client.runtime
    (Nats.Transport.LeanIn.Client.unsubscribe client.inner subscription.inner)

/-- Fetch one batch of messages from one pull consumer. -/
def fetch (client : Client) (stream consumer : String)
    (request : Nats.JetStream.Fetch.FetchRequest) (timeoutMs : Nat := 30000) :
    IO (Except ClientError Nats.JetStream.Fetch.Batch) :=
  runClient client.runtime (Nats.Transport.LeanIn.Client.fetch client.inner stream consumer
    request timeoutMs)

/-- Ask the server to confirm everything sent so far. -/
def flush (client : Client) (timeoutMs : Nat := 5000) :
    IO (Except ClientError Unit) :=
  runClient client.runtime
    (Nats.Transport.LeanIn.Connection.flush client.connection timeoutMs)

/-- Drain and close. -/
def drain (client : Client) (timeoutMs : Nat := 5000) :
    IO (Except ClientError Unit) :=
  runClient client.runtime
    (Nats.Transport.LeanIn.Connection.drain client.connection timeoutMs)

/-- Close now. -/
def close (client : Client) : IO (Except ClientError Unit) :=
  runClient client.runtime
    (Nats.Transport.LeanIn.Connection.close client.connection)

/-- Wait for the connection to end and return its cause in words. -/
def waitClosed (client : Client) : IO (Option String) := do
  match ← runClient client.runtime
      (Nats.Transport.LeanIn.Connection.waitClosedDetailed client.connection) with
  | .ok cause => pure (cause.map ClientError.message)
  | .error error =>
    throw (IO.userError s!"waiting for the client's end failed: {error.message}")

/-- Read the terminal snapshot the connection's end watcher maintains, without
waiting. -/
def pollClosedDetailed (client : Client) : IO (Option (Option ClientError)) :=
  client.terminal.atomically do return (← get)

end Client

/-! ## The service facade -/

namespace Service

/-- One core handler as a machine whose `respond` runs on a blocking-pool
thread, so a handler that waits does not occupy a carrier step. -/
private def blockingMachine (pool : Runtime.BlockingPool) (hooks : Runtime.Hooks)
    (handler : Nats.Service.Handler) :
    Nats.Transport.LeanIn.Service.MachineHandler Unit :=
  { handler := handler
    run := fun _ push () payload headers accepted completion => do
      let job : LeanIn.Task.EAsync IO.Error
          (Nats.Service.Answer handler.contract payload) :=
        Runtime.spawnBlockingE pool hooks
          (handler.respond payload headers accepted)
      awaitOperation push job fun result =>
        match result with
        | .ok answer => completion.done answer
        | .error error => completion.fail error }

/-- The distinct subjects in first-appearance order. -/
private def uniqueSubjects (subjects : List String) : List String :=
  subjects.foldl (fun seen subject =>
    if seen.contains subject then seen else seen ++ [subject]) []

/-- A running service responder, bound to the runtime of its client.

The responder owns every route it started: a default no-queue service has one
plain route over its subjects, while a configured queue group has a plain
discovery route and a grouped endpoint route. -/
structure Responder where
  /-- Every route this responder started, in start order. -/
  inners : List Nats.Transport.LeanIn.Service.Responder
  pool : Runtime.BlockingPool
  runtime : RuntimeHandle

/-- Start serving a core service over a client with an explicit discovery and
endpoint subject split and a configured queue group.

When `queueGroup` is `none`, every subject is served on one plain route with no
queue group, matching `start`.  When it is `some group`, the discovery subjects
are served on a plain route, so every instance answers discovery even when a
group is configured, and the endpoint subjects are served on a route joined to
`group`.  Both routes use one service handle on the client's connection.  Every
started route is kept in the returned `Responder` for `Responder.drain`. -/
def startConfigured (client : Client) (service : Nats.Service.Service)
    (discoverySubjects : List String) (endpointSubjects : List String)
    (queueGroup : Option String) :
    IO (Except ClientError Responder) := do
  let hooks ← Runtime.Hooks.new
  let pool ← Runtime.BlockingPool.new 8
  let bundlesFor (subjects : List String) :=
    subjects.filterMap fun subject =>
      (service.handlerFor subject).map fun handler =>
        blockingMachine pool hooks handler
  match ← runClient client.runtime
      (Nats.Transport.LeanIn.Connection.service client.connection {}) with
  | .error error => do
    Runtime.BlockingPool.shutdown pool
    pure (.error error)
  | .ok serviceHandle =>
    match queueGroup with
    | none =>
      let subjects := uniqueSubjects (discoverySubjects ++ endpointSubjects)
      match ← runClient client.runtime
          (Nats.Transport.LeanIn.Service.startMachine serviceHandle ()
            (bundlesFor subjects) subjects) with
      | .ok inner => pure (.ok { inners := [inner], pool, runtime := client.runtime })
      | .error error => do
        Runtime.BlockingPool.shutdown pool
        pure (.error error)
    | some group =>
      let discovery := uniqueSubjects discoverySubjects
      let endpoints := uniqueSubjects endpointSubjects
      match ← runClient client.runtime
          (Nats.Transport.LeanIn.Service.startMachine serviceHandle ()
            (bundlesFor discovery) discovery) with
      | .error error => do
        Runtime.BlockingPool.shutdown pool
        pure (.error error)
      | .ok plain =>
        match ← runClient client.runtime
            (Nats.Transport.LeanIn.Service.startMachineQueueGroup serviceHandle ()
              (bundlesFor endpoints) endpoints group) with
        | .ok grouped =>
          pure (.ok { inners := [plain, grouped], pool, runtime := client.runtime })
        | .error error => do
          let _ ← runClient client.runtime
            (Nats.Transport.LeanIn.Service.Responder.drain plain)
          Runtime.BlockingPool.shutdown pool
          pure (.error error)

/-- Start serving a core service over a client on one plain route with no queue
group.  The core handlers are bound to the machine route and each `respond`
runs on a blocking-pool thread; the pool is wide enough for several handlers to
be in flight at once, so one held handler does not starve another subject's
answer.  For a configured queue group and the discovery/endpoint split, use
`startConfigured`. -/
def start (client : Client) (service : Nats.Service.Service) (subjects : List String) :
    IO (Except ClientError Responder) :=
  startConfigured client service subjects [] none

namespace Responder

/-- Stop admitting requests on every route and wait for accepted work, then
release the handler pool.  Every route is drained; when one fails, the first
failure is returned after the remaining routes have also been drained. -/
def drain (responder : Responder) : IO (Except ClientError Unit) := do
  let mut firstFailure : Option ClientError := none
  for inner in responder.inners do
    match ← runClient responder.runtime
        (Nats.Transport.LeanIn.Service.Responder.drain inner) with
    | .ok () => pure ()
    | .error error =>
      if firstFailure.isNone then
        firstFailure := some error
  Runtime.BlockingPool.shutdown responder.pool
  match firstFailure with
  | none => pure (.ok ())
  | some error => pure (.error error)

/-- The next fault a serving route reported, or `none` once the queue ended.
For the single-route responder `start` creates, this reads that route's fault
queue.  A split responder has one fault queue per route and this reads the
first route's queue, the plain discovery route. -/
def nextFault (responder : Responder) : IO (Option String) := do
  match responder.inners with
  | inner :: _ =>
    runAsync responder.runtime
      (Nats.Transport.LeanIn.Service.Responder.nextFault inner)
  | [] => pure none

end Responder

end Service

/-! ## The JetStream submit facade -/

namespace JetStream

/-- Submit one message and wait for the stream acknowledgement and the
application result on the supplied inbox. -/
def submit (client : Client)
    (submission : Nats.JetStream.Submit.Submission)
    (applicationInbox : String) (timeoutMs : Nat := 5000) :
    IO (Except String Nats.JetStream.Submit.SubmitResult) := do
  match ← runClient client.runtime (Nats.Transport.LeanIn.JetStream.submit client.inner
      submission applicationInbox timeoutMs) with
  | .ok result => pure result
  | .error error => pure (.error error.message)

end JetStream

end TransportBridge
