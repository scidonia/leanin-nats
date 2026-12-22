import LeanIn.Async.Machine
import LeanIn.Task.Basic
import LeanIn.Task.Error
import LeanIn.Runtime.Clock
import Nats.Service.Session
import NatsTransport.LeanIn.Client
import Http.Value

/-!
# The service request handler over the core model

The responder session is the core's: `Nats.Service.Session.step` admits a
request and records the exact `Pending` entry it scheduled, and
`Nats.Service.Session.completeWith` consumes that entry with the handler's
`Nats.Service.Answer`. This module supplies the handler values the responder
runs, without a second model: the responder dispatches the core's own `Pending`,
the handler answers it with the core handler's `respond` or `respondWithPublish`,
and the result is a `Reply` that carries that same `Pending` together with the
`Answer` whose type is built from the entry's own contract and payload.

`Reply.answer`'s type depends on `Reply.pending`, so a value of `Reply` cannot
pair an answer with an entry it was not computed for. That is what lets the
responder publish through `Session.completeWith` alone: the completion is the
session's own transition, and the `Answer` proof it consumes is the one the core
handler produced for the same entry.

**The compiled-machine route.** A machine is bound to the exact core
`Nats.Service.Handler` it answers for, and its `Completion` is typed at that
handler's contract: `Completion (Nats.Service.Answer handler.contract payload)`.
The application's `relates` proof is therefore written at its own concrete
contract rather than at an opaque one, and the machine never calls the core
`respond`. Admission pairs the scheduled `Pending` with the bundle the session
used and the equality `Pending.handler = bundle.handler`; the adapter rewrites
the machine's typed answer along that equality, so the `Reply` it returns is the
exact accepted entry and an answer that stands in that entry's contract. The
session's own `completeWith` transition is still the only answer transition.
-/

namespace Nats.Transport.LeanIn.Service

/-- One handler's result: the exact accepted `Pending` entry and the typed
`Answer` computed for it.

The answer's contract and payload are read from `pending`, so the two fields
cannot disagree about which request the response belongs to. -/
structure Reply where
  /-- The core entry this answer completes. -/
  pending : Nats.Service.Pending
  /-- The answer for exactly that entry, carrying the contract relation its
  handler promised and the acceptance proof the session minted. -/
  answer : Nats.Service.Answer pending.handler.contract pending.payload

/-- What the responder dispatches: the accepted core entry itself, so the
handler closes over the exact `Pending` the session recorded. -/
abbrev Request := Nats.Service.Pending

/-- Run the core handler's `respond` action for one accepted entry and pair the
answer with that same entry. -/
def ioHandler (accepted : Request) : IO Reply := do
  let answer ← accepted.handler.respond accepted.payload accepted.headers accepted.accepted
  pure { pending := accepted, answer := answer }

/-- Typed failure of a supplied HTTP carrier pool's exchange. -/
inductive HttpExchangeError where
  /-- No HTTP carrier pool was supplied, or the supplied pool refuses every
  exchange. -/
  | unavailable
  /-- The exchange failed below the HTTP message layer. -/
  | transport (detail : String)
  /-- The exchange reached a peer but the HTTP message was not acceptable. -/
  | protocol (detail : String)

/-- A supplied HTTP carrier seam: one `sc-http-lean` request exchange on the
application's own HTTP carrier, returning the parsed response or a typed
failure. The operation must be awaitable on the handler's capability push and
must not block its calling carrier. -/
structure HttpPool where
  /-- Send one `sc-http-lean` request and return the parsed response or a
  typed `HttpExchangeError`. -/
  send : Http.Request → LeanIn.Task.EAsync HttpExchangeError Http.Response

/-- The default pool: an application that supplies no HTTP carrier reaches a
typed `HttpExchangeError.unavailable` refusal rather than a silent result. -/
def HttpPool.unavailable : HttpPool :=
  { send := fun _ => LeanIn.Task.EAsync.fail .unavailable }

/-- The capability environment an application supplies in a machine's `Env`.

`Capability` travels in the machine's `Env` rather than beside the responder's
own inject, so the public `Machine` and `MachineHandler` parameter shapes stay
as they are. Its contents are opaque: an application obtains one from
`Service.capability` and uses the public accessors and operations rather than
constructing a value or reading its captured worker-lane context. -/
private structure CapabilityImpl where
  /-- Handler-local push: continuations of awaited capability operations resume
  on the handler's worker lane. -/
  push : LeanIn.Task.Item → BaseIO Unit
  /-- Worker-bound NATS client handle: the service's `Service.client` handle. -/
  client : Client
  /-- Application-supplied HTTP carrier pool. -/
  http : HttpPool
  /-- Application-supplied clock for handler-side waits and timers. -/
  clock : LeanIn.Runtime.Clock
  /-- The calling worker-lane context captured when the capability was bound. -/
  lane : Option LeanIn.Task.Ctx

private structure CapabilitySpec where
  ty : Type
  ofImpl : CapabilityImpl → ty
  toImpl : ty → CapabilityImpl

private def capabilitySpecImpl : CapabilitySpec where
  ty := CapabilityImpl
  ofImpl := id
  toImpl := id

private opaque capabilitySpec : CapabilitySpec := capabilitySpecImpl

/-- A capability environment captured on the calling worker lane: its contents
are opaque, with read-only accessors and awaitable operations. Construction is
sealed: applications build one through `Service.capability` (or the binding
primitive `Capability.bind`). -/
def Capability : Type := (capabilitySpec).ty

namespace Capability

private def wrap (push : LeanIn.Task.Item → BaseIO Unit) (client : Client)
    (http : HttpPool) (clock : LeanIn.Runtime.Clock)
    (lane : Option LeanIn.Task.Ctx) : Capability :=
  (capabilitySpec).ofImpl { push, client, http, clock, lane }

private def impl (capability : Capability) : CapabilityImpl :=
  (capabilitySpec).toImpl capability

/-- Bind a capability to the calling step's context. The captured context is
the worker-lane identity that `Client.ensureOpen` and the connection's worker
check read; `Service.capability` also verifies the handle before binding. -/
def bind (push : LeanIn.Task.Item → BaseIO Unit) (client : Client)
    (http : HttpPool) (clock : LeanIn.Runtime.Clock) :
    LeanIn.Task.Async Capability :=
  ⟨fun k ctx => k (wrap push client http clock (some ctx)) ctx⟩

/-- Handler-local push: continuations of awaited capability operations resume
on the handler's worker lane. -/
def push (capability : Capability) : LeanIn.Task.Item → BaseIO Unit :=
  (impl capability).push

/-- Worker-bound NATS client handle: the capability's `Service.client` handle. -/
def client (capability : Capability) : Client :=
  (impl capability).client

/-- Application-supplied HTTP carrier pool. -/
def http (capability : Capability) : HttpPool :=
  (impl capability).http

/-- Application-supplied clock for handler-side waits and timers. -/
def clock (capability : Capability) : LeanIn.Runtime.Clock :=
  (impl capability).clock

/-- Step `op` under a fresh context derived from the captured worker-lane
context: the owner-lane identity is restored, cancellation is a fresh token and
per-step local state starts empty. Without a captured lane, deliver the typed
unbound result `onUnbound` instead of stepping `op`. -/
private def stepWith {α : Type} (capability : Capability) (onUnbound : α)
    (op : LeanIn.Task.Async α) : LeanIn.Task.Async α :=
  ⟨fun k callerCtx => do
    match (impl capability).lane with
    | some lane =>
      let cancel ← LeanIn.Task.Cancel.new
      op.step k { lane with cancel := cancel, «local» := {} }
    | none => k onUnbound callerCtx⟩

/-- Publish one message on the handler's worker-bound client handle.

The returned computation is awaited by the handler through
`LeanIn.Async.awaitOp cap.push`: the publication is stepped under the
capability's captured worker-lane context, is written on the worker's
connection before the await resumes, and a local submit refusal is returned to
the handler as a typed `ConnectionError` value. A capability without a captured
lane returns `ConnectionError.workerUnbound`. -/
def publish (cap : Capability) (subject : String) (payload : ByteArray)
    (headers : Option Nats.Headers.HeaderBlock := none) :
    LeanIn.Task.Async (Except ConnectionError Unit) :=
  stepWith cap (.error .workerUnbound)
    (Nats.Transport.LeanIn.Client.publish (Capability.client cap) subject payload headers)

/-- Request one answer on the handler's worker-bound client handle.

The returned computation is awaited by the handler through
`LeanIn.Async.awaitOp cap.push` and is stepped under the capability's captured
worker-lane context; a handle refusal or request timeout arrives as a typed
`ConnectionError` value and the connection keeps serving. A capability without
a captured lane returns `ConnectionError.workerUnbound`. -/
def request (cap : Capability) (subject : String) (payload : ByteArray)
    (timeoutMs : Option Nat := none)
    (headers : Option Nats.Headers.HeaderBlock := none) :
    LeanIn.Task.Async (Except ConnectionError Nats.RequestResult) :=
  stepWith cap (.error .workerUnbound)
    (Nats.Transport.LeanIn.Client.request (Capability.client cap) subject payload
      timeoutMs headers)

/-- Send one HTTP request through the supplied `HttpPool`.

The returned computation is awaited by the handler through
`LeanIn.Async.awaitOp cap.push` and is stepped under the capability's captured
worker-lane context; the response or a typed `HttpExchangeError` arrives as a
value the handler can match and use in its answer. A capability without a
captured lane returns `HttpExchangeError.unavailable`. -/
def httpSend (cap : Capability) (request : Http.Request) :
    LeanIn.Task.Async (Except HttpExchangeError Http.Response) :=
  stepWith cap (.error .unavailable) ((Capability.http cap).send request)

/-- Observe the capability's captured worker lane through the public
`LeanIn.Task.Async.currentOwnerLane?` probe stepped under that lane, or `none`
without a captured lane. -/
def currentOwnerLane? (cap : Capability) :
    LeanIn.Task.Async (Option (LeanIn.Sched.Executor.OwnerToken × Nat)) :=
  stepWith cap none LeanIn.Task.Async.currentOwnerLane?

end Capability

/-- A compiled machine's runner, bound to one core handler's contract.

`Env` is the machine's own environment — a clock, a gate, counters, and any
application-supplied `Capability` — supplied by the application when the
responder is started. The final `Completion` is typed at `handler.contract`, so
the answer the machine returns carries that contract's `relates` proof. The
acceptance proof is the one the session minted for the payload; it is forwarded
so the machine can rely on the payload having been accepted. -/
abbrev Machine (Env : Type) (handler : Nats.Service.Handler) :=
  (Unit) → (push : LeanIn.Task.Item → BaseIO Unit) → Env →
  (payload : Nats.Wire.Bytes) →
  (headers : Option Nats.Headers.HeaderBlock) →
  (accepted : handler.contract.accepts payload = true) →
  LeanIn.Async.Completion (Nats.Service.Answer handler.contract payload) → IO Unit

/-- A compiled machine together with the exact core handler whose contract types
its answer. The pair is the unit the responder is built from: the session routes
requests to `handler`, and the machine's completion is the typed answer for that
same handler. -/
structure MachineHandler (Env : Type) where
  /-- The core handler this machine answers for. -/
  handler : Nats.Service.Handler
  /-- The generated `async def run`, bound to that handler's contract. -/
  run : Machine Env handler

/-- One admitted entry for the machine route: the core's scheduled `Pending`,
the bundle whose handler the session used, and the equality between them.

`handler_eq` is a real equality established while the entry was admitted, not a
cast between unrelated contracts. The machine produces its answer at
`bundle.handler.contract`; the equality rewrites it to the entry's own contract,
so the `Reply` carries the exact accepted entry and an answer proven for it. -/
structure MachineRequest (Env : Type) where
  /-- The entry `Session.step` scheduled. -/
  pending : Nats.Service.Pending
  /-- The bundle whose handler the session admitted the entry for. -/
  bundle : MachineHandler Env
  /-- The scheduled entry's handler is that bundle's handler. -/
  handler_eq : pending.handler = bundle.handler

/-- The machine route's execution adapter.

The machine's `run` receives the exact payload, inbound header block and
acceptance proof of the admitted entry, and a completion typed at the bundle's
contract. When the machine returns its typed answer, the boundary pairs that
same `Pending` with the answer rewritten along `handler_eq`; the responder then
completes the entry with `Session.completeWith`. The core handler's `respond` is
not called. -/
def machineHandler {Env : Type} (env : Env) (request : MachineRequest Env)
    (push : LeanIn.Task.Item → BaseIO Unit) (done : LeanIn.Async.Completion Reply) : IO Unit :=
  let completion :
      LeanIn.Async.Completion
        (Nats.Service.Answer request.bundle.handler.contract request.pending.payload) :=
    { done := fun answer =>
        done.done
          { pending := request.pending
            answer := request.handler_eq.symm ▸ answer }
      fail := done.fail }
  request.bundle.run () push env request.pending.payload request.pending.headers
    (request.handler_eq ▸ request.pending.accepted) completion

end Nats.Transport.LeanIn.Service
