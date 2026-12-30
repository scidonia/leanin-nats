import Nats.Client
import Nats.Client.Session
import Nats.Headers.Builder
import Nats.JetStream.ApiPrefix
import Nats.JetStream.Fetch.Json
import Nats.JetStream.Fetch.Receive
import NatsTransport.LeanIn.Connection
import NatsTransport.LeanIn.Dispatch

/-!
# The LeanIn client handle

A cheap, short-lived, worker-bound handle over a worker's `Connection`.
`Connection.client` creates one on the connection's worker lane with the
handle's immutable defaults; `Client.close` releases only this handle's own
subscriptions, durable registrations and in-flight callers while the worker's
connection keeps serving.

**Worker-bound at creation and on every use.** `Connection.client` checks the
calling worker lane and refuses an unbound context with
`ConnectionError.workerUnbound` and another worker with
`ConnectionError.wrongWorker`; it allocates only handle state and issues no
network or engine command. Every handle operation verifies the calling lane
against the connection first and then checks the handle's open state: a closed
handle refuses with `ConnectionError.handleClosed`.

**Defaults are per handle.** Each handle carries its own `Config`:
`defaultHeaders` is merged over each publish/request header block by exact key
bytes (`Nats.Headers.mergeHeaders`), so a call entry wins and surviving defaults
keep their declared order with duplicates preserved; `defaultRequestTimeoutMs`
is used when a request passes no timeout; `defaultSubscriptionOptions` is used
when subscribe or registerHandler passes no options; `subjectPrefix` is
applied to application subjects (`publish`, `request`, `subscribe`,
`registerHandler`) as `prefix ++ "." ++ subject` when nonempty; and `apiPrefix`
is the JetStream API root that protocol requests address (`$JS.API` by default,
or a domain/custom prefix from `Nats.JetStream.ApiPrefix`). Fetch requests
derive their `CONSUMER.MSG.NEXT` subject from `apiPrefix`; the application
`subjectPrefix` never applies to JetStream protocol subjects.

**Close isolation.** `Client.close` (owning lane only) marks the handle closed,
resolves its close latch, withdraws each subscription and durable registration
the handle tracked, and settles every in-flight operation with
`ConnectionError.handleClosed` through a first-wins race. A withdrawal that is
refused for any reason other than the connection having ended is reported and
the resource stays tracked on the closed handle so a later close on the owning
lane retries it; a resource that races a close is likewise retained and
reported if its withdrawal fails. It never closes or drains the connection; a
second close on the owning lane succeeds once nothing remains tracked, and a
wrong-worker close is refused before any state changes. Subscription readers
still drain deliveries already handed over and then observe the end.

**The engine owns the live connection.** The session state, mailboxes, pending
request/reply and flush waiters, fetch counter, recoverable events, reconnect
state, drain and terminal latch live in the worker connection engine in
`NatsTransport.LeanIn.Dispatch`. Flush is a connection-level operation
(`Connection.flush`), not a handle operation.
-/

namespace Nats.Transport.LeanIn

namespace Client

/-- The per-handle defaults layered over every call on a client handle.

Defaults are immutable per handle; two handles over one connection keep
independent defaults and independent close state. -/
structure Config where
  /-- Header defaults merged under each call's header block by exact key bytes. -/
  defaultHeaders : Nats.Headers.HeaderBlock := {}
  /-- The request deadline used when `Client.request` passes no timeout. -/
  defaultRequestTimeoutMs : Nat := 5000
  /-- The subscription options used when `Client.subscribe` or
  `Client.registerHandler` passes no options. -/
  defaultSubscriptionOptions : Nats.Options := {}
  /-- Optional subject prefix for application subjects: a nonempty prefix `p`
  turns `s` into `p ++ "." ++ s`. -/
  subjectPrefix : Option String := none
  /-- The JetStream API root that protocol requests such as `fetch` address:
  `$JS.API` by default, or a domain/custom prefix from
  `Nats.JetStream.ApiPrefix`. Distinct from `subjectPrefix`, which applies only
  to application subjects. -/
  apiPrefix : Nats.JetStream.ApiPrefix := .default

end Client

private def liftIO {ε : Type} {α : Type} (act : IO α) :
    LeanIn.Task.EAsync ε α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO act)

/-- Re-expose an `EAsync` computation's failure as its `Except` value inside the
same error channel. -/
private def capture {ε : Type} {α : Type}
    (computation : LeanIn.Task.EAsync ε α) :
    LeanIn.Task.EAsync ε (Except ε α) :=
  ⟨fun k ctx => computation.step (fun result ctx' => k (.ok result) ctx') ctx⟩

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

/-- The effective subject this subscription was made on, with any handle
subject prefix already applied. -/
def subject (subscription : Subscription) : String :=
  WorkerEngine.Subscription.subject (toCore subscription)

/-- The subscription id the session allocated. -/
def sid (subscription : Subscription) : String :=
  WorkerEngine.Subscription.sid (toCore subscription)

/-- The next message for this subscription, or `none` once the subscription has
been withdrawn by `unsubscribe` or the handle has been closed or its connection
has ended. The messages already handed over stay takeable, in order, before the
end; a caller parked here when the subscription is withdrawn wakes and observes
the end. -/
def next (subscription : Subscription) :
    LeanIn.Task.EAsync ConnectionError (Option Nats.Msg) :=
  Connection.Internal.subscriptionNext (toCore subscription)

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
    LeanIn.Task.EAsync ConnectionError TryNextResult := do
  match ← Connection.Internal.subscriptionTryNext (toCore subscription) with
  | .message message => pure (.message message)
  | .ended => pure .ended
  | .empty => pure .empty

end Subscription

/-! ## Client handle state -/

private structure HandleState where
  /-- Latched once the handle has been closed. -/
  closed : Bool := false
  /-- The subscriptions this handle has made and not yet withdrawn. -/
  subscriptions : List WorkerEngine.Subscription := []
  /-- The durable registrations this handle has made and not yet withdrawn. -/
  registrations : List WorkerEngine.HandlerRegistration := []

private structure ClientImpl where
  connection : Connection
  config : Client.Config
  state : Std.Mutex HandleState
  closeCell : LeanIn.Task.Join Unit
  closeToken : LeanIn.Task.Cancel

private structure ClientSpec where
  ty : Type
  ofImpl : ClientImpl → ty
  toImpl : ty → ClientImpl

private def clientSpecImpl : ClientSpec where
  ty := ClientImpl
  ofImpl := id
  toImpl := id

private opaque clientSpec : ClientSpec := clientSpecImpl

/-- A client handle: the public worker-bound handle over a connection with
per-handle defaults and its own close state. Construction is sealed: only
`Connection.client` makes a value of this type. -/
def Client : Type := (clientSpec).ty

namespace Client

private def wrap (connection : Connection) (config : Config)
    (state : Std.Mutex HandleState) (closeCell : LeanIn.Task.Join Unit)
    (closeToken : LeanIn.Task.Cancel) : Client :=
  (clientSpec).ofImpl { connection, config, state, closeCell, closeToken }

private def impl (client : Client) : ClientImpl :=
  (clientSpec).toImpl client

private def connectionOf (client : Client) : Connection :=
  (impl client).connection

private def configOf (client : Client) : Config :=
  (impl client).config

private def stateOf (client : Client) : Std.Mutex HandleState :=
  (impl client).state

private def closeCellOf (client : Client) : LeanIn.Task.Join Unit :=
  (impl client).closeCell

private def closeTokenOf (client : Client) : LeanIn.Task.Cancel :=
  (impl client).closeToken

/-- The configuration this client handle was built from, read-only. -/
def config (client : Client) : Config := configOf client

/-- The connection this client handle belongs to. -/
def connection (client : Client) : Connection := connectionOf client

private def prefixSubject (prefix? : Option String) (subject : String) : String :=
  match prefix? with
  | some p =>
    if p.isEmpty then subject else p ++ "." ++ subject
  | none => subject

private def withDefaultHeaders (config : Config)
    (headers : Option Nats.Headers.HeaderBlock) :
    Option Nats.Headers.HeaderBlock :=
  Nats.Headers.mergeHeaders (some config.defaultHeaders) headers

/-- A connection error that only reports the connection having already ended,
so a handle withdrawal can ignore it: the engine's `Phase.closed` refusal or a
terminal transport/protocol/peer end. -/
private def connectionEnded : ConnectionError → Bool
  | .command (.phase (.closed _)) => true
  | .transport _ => true
  | .tls _ => true
  | .peerClosed => true
  | .protocol _ => true
  | .handleClosed => true
  | _ => false

/-- Verify the calling worker lane against the handle's connection and refuse a
closed handle. -/
private def ensureOpen (client : Client) :
    LeanIn.Task.EAsync ConnectionError Unit := do
  Connection.verifyWorker (connectionOf client)
  let closed ← liftIO (stateOf client |>.atomically do
    let st ← get
    return st.closed)
  if closed then throw .handleClosed else pure ()

/-- Run one handle operation raced against the handle's close latch. The first
of the operation and the close latch to resolve wins; if close wins, the
operation task is cancelled and the caller observes `handleClosed`. -/
private def raceClose {α : Type} (client : Client)
    (computation : LeanIn.Task.Async (Except ConnectionError α)) :
    LeanIn.Task.Async (Except ConnectionError α) := do
  match ← LeanIn.Task.Async.ofIO (LeanIn.Task.Join.value? (closeCellOf client)) with
  | some () => pure (.error ConnectionError.handleClosed)
  | none =>
    let opTask ← LeanIn.Task.Async.spawn computation
    let closeTask : LeanIn.Task.Task Unit :=
      { cell := closeCellOf client, token := closeTokenOf client }
    let closedTask ← LeanIn.Task.Async.spawn
      (show LeanIn.Task.Async (Except ConnectionError α) from do
        let _ ← LeanIn.Task.Async.await closeTask
        pure (.error ConnectionError.handleClosed))
    match ← LeanIn.Task.select opTask [closedTask] with
    | (0, result) =>
      let push ← LeanIn.Task.Async.push
      LeanIn.Task.Async.ofIO (LeanIn.Task.Task.cancel closedTask push
        (.error ConnectionError.handleClosed))
      pure result
    | (_, _) =>
      let push ← LeanIn.Task.Async.push
      LeanIn.Task.Async.ofIO (LeanIn.Task.Task.cancel opTask push
        (.error ConnectionError.handleClosed))
      pure (.error ConnectionError.handleClosed)

/-- Keep a subscription on this handle's tracked list, whether the handle is
open or already closed, so a later close retries its withdrawal. -/
private def retainSubscription (client : Client)
    (subscription : WorkerEngine.Subscription) : IO Unit :=
  stateOf client |>.atomically do
    let st ← get
    set { st with subscriptions := subscription :: st.subscriptions }

/-- Keep a durable registration on this handle's tracked list, whether the
handle is open or already closed, so a later close retries its withdrawal. -/
private def retainRegistration (client : Client)
    (registration : WorkerEngine.HandlerRegistration) : IO Unit :=
  stateOf client |>.atomically do
    let st ← get
    set { st with registrations := registration :: st.registrations }

/-- Withdraw every tracked subscription whose sid has not yet been attempted
in this close, retaining each one whose withdrawal fails for a non-ended
connection and recording its error. Repeats while a concurrent operation adds
a newly tracked subscription. -/
private partial def closeSubscriptions (client : Client)
    (attempted : List String) (first : Option ConnectionError) :
    LeanIn.Task.EAsync ConnectionError (Option ConnectionError) := do
  let batch ← liftIO (stateOf client |>.atomically do
    let st ← get
    let fresh := st.subscriptions.filter fun entry =>
      !attempted.contains (WorkerEngine.Subscription.sid entry)
    if fresh.isEmpty then
      return []
    else
      let freshSids := fresh.map WorkerEngine.Subscription.sid
      set { st with subscriptions :=
            st.subscriptions.filter fun entry =>
              !freshSids.contains (WorkerEngine.Subscription.sid entry) }
      return fresh)
  match batch with
  | [] => pure first
  | subscriptions =>
    let mut attempted' := attempted
    let mut first' := first
    for subscription in subscriptions do
      attempted' := WorkerEngine.Subscription.sid subscription :: attempted'
      match ← capture
          (Connection.Internal.unsubscribe (connectionOf client) subscription) with
      | .ok () => pure ()
      | .error error =>
        if connectionEnded error then
          pure ()
        else do
          if first'.isNone then first' := some error
          liftIO (retainSubscription client subscription)
    closeSubscriptions client attempted' first'

/-- Withdraw every tracked durable registration whose sid has not yet been
attempted in this close, retaining each one whose withdrawal fails for a
non-ended connection and recording its error. Repeats while a concurrent
operation adds a newly tracked registration. -/
private partial def closeRegistrations (client : Client)
    (attempted : List String) (first : Option ConnectionError) :
    LeanIn.Task.EAsync ConnectionError (Option ConnectionError) := do
  let batch ← liftIO (stateOf client |>.atomically do
    let st ← get
    let fresh := st.registrations.filter fun entry =>
      !attempted.contains (WorkerEngine.HandlerRegistration.sid entry)
    if fresh.isEmpty then
      return []
    else
      let freshSids := fresh.map WorkerEngine.HandlerRegistration.sid
      set { st with registrations :=
            st.registrations.filter fun entry =>
              !freshSids.contains (WorkerEngine.HandlerRegistration.sid entry) }
      return fresh)
  match batch with
  | [] => pure first
  | registrations =>
    let mut attempted' := attempted
    let mut first' := first
    for registration in registrations do
      attempted' := WorkerEngine.HandlerRegistration.sid registration :: attempted'
      match ← capture
          (Connection.Internal.unregisterHandler (connectionOf client)
            registration) with
      | .ok () => pure ()
      | .error error =>
        if connectionEnded error then
          pure ()
        else do
          if first'.isNone then first' := some error
          liftIO (retainRegistration client registration)
    closeRegistrations client attempted' first'

/-- Close this client handle.

Runs on the owning worker lane. Marks the handle closed, resolves its close
latch so every in-flight operation settles with `handleClosed`, withdraws each
subscription and durable registration this handle tracked, and never closes or
drains the connection. Withdrawal refusals that only mean the connection had
already ended are ignored; any other refusal is recorded and its resource stays
tracked on the closed handle, so a later close on the owning lane retries it
and reports a refusal that persists. Resources a concurrent operation tracks
after closure are withdrawn in the same close or remain tracked for a later
one. A close on the owning lane succeeds once nothing remains tracked. -/
def close (client : Client) : LeanIn.Task.EAsync ConnectionError Unit := do
  Connection.verifyWorker (connectionOf client)
  let snapshot ← liftIO (stateOf client |>.atomically do
    let st ← get
    if st.closed then
      if st.subscriptions.isEmpty && st.registrations.isEmpty then
        return none
      else
        let subscriptions := st.subscriptions
        let registrations := st.registrations
        set { st with subscriptions := [], registrations := [] }
        return some (false, subscriptions, registrations)
    else
      let subscriptions := st.subscriptions
      let registrations := st.registrations
      set { st with closed := true, subscriptions := [], registrations := [] }
      return some (true, subscriptions, registrations))
  match snapshot with
  | none => pure ()
  | some (wasOpen, subscriptions, registrations) => do
    if wasOpen then
      let push ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.push :
        LeanIn.Task.Async (LeanIn.Task.Item → BaseIO Unit))
      liftIO (LeanIn.Task.Join.resolveFirst (closeCellOf client) push ())
    let mut firstError : Option ConnectionError := none
    for subscription in subscriptions do
      match ← capture
          (Connection.Internal.unsubscribe (connectionOf client) subscription) with
      | .ok () => pure ()
      | .error error =>
        if connectionEnded error then
          pure ()
        else do
          if firstError.isNone then firstError := some error
          liftIO (retainSubscription client subscription)
    for registration in registrations do
      match ← capture
          (Connection.Internal.unregisterHandler (connectionOf client)
            registration) with
      | .ok () => pure ()
      | .error error =>
        if connectionEnded error then
          pure ()
        else do
          if firstError.isNone then firstError := some error
          liftIO (retainRegistration client registration)
    let first ← closeSubscriptions client
      (subscriptions.map WorkerEngine.Subscription.sid) firstError
    let first ← closeRegistrations client
      (registrations.map WorkerEngine.HandlerRegistration.sid) first
    match first with
    | some error => throw error
    | none => pure ()

/-- Publish one message on a subject, optionally carrying a header block. The
handle's subject prefix is applied and its default headers are merged under the
call's header block by exact key bytes. -/
def publish (client : Client) (subject : String) (payload : ByteArray)
    (headers : Option Nats.Headers.HeaderBlock := none) :
    LeanIn.Task.EAsync ConnectionError Unit := do
  ensureOpen client
  let effectiveSubject := prefixSubject (configOf client).subjectPrefix subject
  let effectiveHeaders := withDefaultHeaders (configOf client) headers
  raceClose client
    (Connection.Internal.publish (connectionOf client) effectiveSubject payload
      effectiveHeaders)

/-- Request one answer on a subject.

A passing `timeoutMs` of `none` uses the handle's `defaultRequestTimeoutMs`;
`some n` overrides it. The handle's subject prefix is applied and its default
headers are merged under the call's header block by exact key bytes. -/
def request (client : Client) (subject : String) (payload : ByteArray)
    (timeoutMs : Option Nat := none)
    (headers : Option Nats.Headers.HeaderBlock := none) :
    LeanIn.Task.EAsync ConnectionError Nats.RequestResult := do
  ensureOpen client
  let config := configOf client
  let effectiveTimeout := timeoutMs.getD config.defaultRequestTimeoutMs
  let effectiveSubject := prefixSubject config.subjectPrefix subject
  let effectiveHeaders := withDefaultHeaders config headers
  raceClose client
    (Connection.Internal.request (connectionOf client) effectiveSubject payload
      effectiveTimeout effectiveHeaders)

/-- Subscribe to a subject, returning the subscription whose `next` hands over
its messages.

A passing `options` of `none` uses the handle's `defaultSubscriptionOptions`;
`some options` overrides it. The handle's subject prefix is applied to the
subject. The created subscription is tracked by this handle so `Client.close`
withdraws it. -/
def subscribe (client : Client) (subject : String)
    (options : Option Nats.Options := none)
    (queueGroup : Option String := none) :
    LeanIn.Task.EAsync ConnectionError Subscription := do
  ensureOpen client
  let config := configOf client
  let effectiveOptions := options.getD config.defaultSubscriptionOptions
  let effectiveSubject := prefixSubject config.subjectPrefix subject
  let core ← raceClose client
    (Connection.Internal.subscribe (connectionOf client) effectiveSubject
      effectiveOptions queueGroup)
  let tracked ← liftIO (stateOf client |>.atomically do
    let st ← get
    if st.closed then
      return false
    else
      set { st with subscriptions := core :: st.subscriptions }
      return true)
  if tracked then
    pure ((subscriptionSpec).ofImpl { core })
  else
    match ← capture
        (Connection.Internal.unsubscribe (connectionOf client) core) with
    | .ok () => throw .handleClosed
    | .error error =>
      if connectionEnded error then
        throw .handleClosed
      else do
        liftIO (retainSubscription client core)
        throw (.cleanupFailed .handleClosed error.message)

/-- Withdraw a subscription's interest. A successful withdrawal removes the
subscription from this handle's tracked list. -/
def unsubscribe (client : Client) (subscription : Subscription) :
    LeanIn.Task.EAsync ConnectionError Unit := do
  ensureOpen client
  let core := Subscription.toCore subscription
  let sid := WorkerEngine.Subscription.sid core
  raceClose client (show LeanIn.Task.EAsync ConnectionError Unit from do
    Connection.Internal.unsubscribe (connectionOf client) core
    liftIO (stateOf client |>.atomically do
      let st ← get
      set { st with
              subscriptions := st.subscriptions.filter
                (fun entry => WorkerEngine.Subscription.sid entry != sid) })
    pure ())

/-- Fetch one batch of messages from one pull consumer. The stream and consumer
names are single subject tokens; the request subject derives from this handle's
JetStream `apiPrefix` (`$JS.API` by default), and the application `subjectPrefix`
never applies to it. -/
def fetch (client : Client) (stream consumer : String)
    (request : Nats.JetStream.Fetch.FetchRequest) (timeoutMs : Nat := 30000) :
    LeanIn.Task.EAsync ConnectionError Nats.JetStream.Fetch.Batch := do
  ensureOpen client
  raceClose client
    (Connection.Internal.fetch (connectionOf client) stream consumer request timeoutMs
      (configOf client).apiPrefix)

/-- Publish one request on a subject with a reply inbox and collect every reply
delivered to that inbox for up to `timeoutMs`, stopping at the first
empty-payload reply when `stopOnEmpty` is set.

The handle's subject prefix is applied to `subject`; the generated reply inbox
is this client's `COLLECT` namespace and is never prefixed. -/
def collect (client : Client) (subject : String) (payload : ByteArray)
    (timeoutMs : Nat := 5000) (stopOnEmpty : Bool := false) :
    LeanIn.Task.EAsync ConnectionError (Array Nats.Msg) := do
  ensureOpen client
  let effectiveSubject := prefixSubject (configOf client).subjectPrefix subject
  raceClose client
    (Connection.Internal.collect (connectionOf client) effectiveSubject payload
      timeoutMs stopOnEmpty)

/-- Register a durable handler on the calling worker's connection: subscribe
the subject on the connection's session and run `handler` on the connection's
worker, one message at a time in subscription order. The returned registration
can be withdrawn with `unregisterHandler` and is tracked by this handle so
`Client.close` withdraws it.

A passing `options` of `none` uses the handle's `defaultSubscriptionOptions`;
`some options` overrides it. The handle's subject prefix is applied to the
subject. -/
def registerHandler (client : Client) (subject : String)
    (handler : WorkerEngine.HandlerCallback)
    (queueGroup : Option String := none)
    (options : Option Nats.Options := none) :
    LeanIn.Task.EAsync ConnectionError WorkerEngine.HandlerRegistration := do
  ensureOpen client
  let config := configOf client
  let effectiveOptions := options.getD config.defaultSubscriptionOptions
  let effectiveSubject := prefixSubject config.subjectPrefix subject
  let registration ← raceClose client
    (Connection.Internal.registerHandler (connectionOf client) effectiveSubject
      handler queueGroup effectiveOptions)
  let tracked ← liftIO (stateOf client |>.atomically do
    let st ← get
    if st.closed then
      return false
    else
      set { st with registrations := registration :: st.registrations }
      return true)
  if tracked then
    pure registration
  else
    match ← capture
        (Connection.Internal.unregisterHandler (connectionOf client)
          registration) with
    | .ok () => throw .handleClosed
    | .error error =>
      if connectionEnded error then
        throw .handleClosed
      else do
        liftIO (retainRegistration client registration)
        throw (.cleanupFailed .handleClosed error.message)

/-- Withdraw a durable handler registration from the connection. A successful
withdrawal removes the registration from this handle's tracked list. -/
def unregisterHandler (client : Client)
    (registration : WorkerEngine.HandlerRegistration) :
    LeanIn.Task.EAsync ConnectionError Unit := do
  ensureOpen client
  let sid := WorkerEngine.HandlerRegistration.sid registration
  raceClose client (show LeanIn.Task.EAsync ConnectionError Unit from do
    Connection.Internal.unregisterHandler (connectionOf client) registration
    liftIO (stateOf client |>.atomically do
      let st ← get
      set { st with
              registrations := st.registrations.filter
                (fun entry => WorkerEngine.HandlerRegistration.sid entry != sid) })
    pure ())

private def create (connection : Connection) (config : Config) :
    LeanIn.Task.EAsync ConnectionError Client := do
  Connection.verifyWorker connection
  let state ← liftIO (Std.Mutex.new ({} : HandleState))
  let closeCell ← liftIO (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let closeToken ← liftIO (LeanIn.Task.Cancel.new : IO LeanIn.Task.Cancel)
  pure (wrap connection config state closeCell closeToken)

end Client

namespace Connection

/-- Create a short-lived client handle over this connection with the supplied
per-handle defaults.

The calling step must run on the connection's worker lane: an unbound context
is refused with `workerUnbound`, and a call from another worker with
`wrongWorker`. The call allocates only handle state and issues no network or
engine command. -/
def client (connection : Connection) (config : Client.Config := {}) :
    LeanIn.Task.EAsync ConnectionError Client :=
  Client.create connection config

end Connection

end Nats.Transport.LeanIn
