import LeanIn.Async.Service
import Nats.Service.Session

/-!
# The service request handler over the core model

The responder session is the core's: `Nats.Service.Session.step` admits a
request and records the exact `Pending` entry it scheduled, and
`Nats.Service.Session.completeWith` consumes that entry with the handler's
`Nats.Service.Answer`. This module supplies the handler the LeanIn service shell
runs, without a second model: the shell dispatches the core's own `Pending`, the
handler answers it with the core handler's `respond`, and the shell's result is
a `Reply` that carries that same `Pending` together with the `Answer` whose type
is built from the entry's own contract and payload.

`Reply.answer`'s type depends on `Reply.pending`, so a value of `Reply` cannot
pair an answer with an entry it was not computed for. That is what lets the
responder publish through `Session.completeWith` alone: the completion is the
session's own transition, and the `Answer` proof it consumes is the one the core
handler produced for the same entry.

`Handler.io` is the compatibility bridge: the core handler's `respond` is an
`IO` action, and the bridge runs it as the body of one executor step. It
publishes through the same shell path as any other handler and is counted and
waited for the same way.

**The compiled-machine route.** A machine is bound to the exact core
`Nats.Service.Handler` it answers for, and its `Completion` is typed at that
handler's contract: `Completion (Nats.Service.Answer handler.contract payload)`.
The application's `relates` proof is therefore written at its own concrete
contract rather than at an opaque one, and the machine never calls the core
`respond`. Admission pairs the scheduled `Pending` with the bundle the session
used and the equality `Pending.handler = bundle.handler`; the adapter rewrites
the machine's typed answer along that equality, so the `Reply` it returns is the
exact accepted entry and an answer that stands in that entry's contract. The
shell's own `completeWith` transition is still the only answer transition.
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

/-- What the shell dispatches: the accepted core entry itself, so the handler
closes over the exact `Pending` the session recorded. -/
abbrev Request := Nats.Service.Pending

/-- A shell handler that runs the core handler's `respond` action.

`Handler.io` runs the body as one executor step, so the core `respond` action is
not interrupted by cancellation and the shell counts it and waits for it like
any other handler. A thrown `IO.Error` reaches the shell's handler-failure
channel through the bridge, and a returned `Answer` is paired with the same
`Pending` the entry names. -/
def ioHandler : LeanIn.Async.Service.Handler Request Reply :=
  LeanIn.Async.Service.Handler.io fun accepted => do
    let pending := accepted.payload.payload
    let answer ← pending.handler.respond pending.payload pending.headers pending.accepted
    pure { pending := pending, answer := answer }

/-- A structural push value an application may supply in a machine's `Env`.

A machine's `push` parameter is the service shell's *shared* route: the shell
uses that same value for acceptance, publication, and cancellation, whose
completions may arrive on a thread that owns no carrier queue.

`Capability.push` has that same type and travels in the machine's `Env` rather
than beside the shell's `push`, so the public `Machine` and `MachineHandler`
parameter shapes stay as they are and the shell's cross-thread routes keep
their own value. The machine route forwards the environment unchanged and
reads no field of it, so this is a place to put a push value and nothing more:
whether a value placed here keeps a handler's continuation on its own carrier
is unverified. -/
structure Capability where
  /-- A push value the application supplies in the machine's `Env`; the
  machine route itself reads no field of it. -/
  push : LeanIn.Task.Item → BaseIO Unit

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

/-- The machine route's shell handler.

The machine's `run` receives the exact payload, inbound header block and
acceptance proof of the admitted entry, and a completion typed at the bundle's
contract. When the machine returns its typed answer, the boundary pairs that
same `Pending` with the answer rewritten along `handler_eq`; the shell then
completes the entry with `Session.completeWith`. The core handler's `respond` is
not called. -/
def machineHandler {Env : Type} (env : Env) :
    LeanIn.Async.Service.Handler (MachineRequest Env) Reply :=
  LeanIn.Async.Service.Handler.machine fun push accepted done =>
    let request := accepted.payload.payload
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
