import LeanIn.Async.Service
import LeanIn.Runtime.Io
import NatsTransport.LeanIn.Handler

/-!
# The compiled machine handler fixture

This module declares the external `async def` machine the machine-handler
selector serves. The machine is bound to `coreHandler`, so its completion is
typed at that handler's own contract: the returned `Nats.Service.Answer` carries
the `relates` proof at the concrete contract this module defines. The core
handler's `respond` is the `IO` route's proof of the same relation; the machine
never calls it.

The machine crosses two controlled suspension points. Its first suspension is a
timer on the supplied harness clock: the timer is armed with `timerDelay`, and
it fires only when the driver advances that clock. Its second is a pending
operation: it awaits `controls.gate`, whose cell the driver resolves when it
wants the machine to answer. The gate wait registers its continuation on the
still-unresolved cell and then signals `controls.gateReached`, so the driver
knows the suspension is registered rather than guessing with a delay. The timer
stays pending in the harness clock and the gate's cell stays unresolved until
the driver acts, so the driver observes the public request unanswered at each
held point without polling the machine.

The answer is this request's own bytes plus `answerSuffix` and the `answerHeaders`
block, so the driver can bind the published response to this request's payload
and to the `Answer` relation rather than to a constant.
-/

namespace NatsTransportLeanInTest.MachineHandler

/-- The exact subject the machine answers. -/
def subject : String := "transport.leanin.service.c13"

/-- The caller's request payload. -/
def requestPayload : ByteArray := "transport-leanin machine request".toUTF8

/-- The suffix the machine appends, so the answer is this request's own bytes. -/
def answerSuffix : ByteArray := " | machine".toUTF8

/-- The answer this request must receive. -/
def expectedAnswer : ByteArray := requestPayload ++ answerSuffix

/-- The response header block the machine's answer carries. -/
def answerHeaders : Nats.Headers.HeaderBlock :=
  { status := none,
    fields := [(Nats.Wire.viewOfString "X-Leanin-Machine",
                Nats.Wire.viewOfString "answered")] }

/-- The machine's contract: it takes every payload, and its response is exactly
the answer's block with the payload plus `answerSuffix`. -/
def answerContract : Nats.Service.Contract where
  accepts := fun _ => true
  relates := fun request headers response =>
    headers = some answerHeaders ∧ response = request ++ answerSuffix

/-- The core handler the machine is bound to. The machine route uses only the
handler's contract and identity; its `respond` is the same relation's `IO`
route and is not called by the machine. -/
def coreHandler : Nats.Service.Handler where
  subject := subject
  contract := answerContract
  respond := fun payload _ _ =>
    pure ⟨{ headers := some answerHeaders, bytes := payload ++ answerSuffix }, ⟨rfl, rfl⟩⟩

/-- The timer suspension's delay. The harness clock fires it only on `advance`,
so the driver controls when the machine leaves that suspension. -/
def timerDelay : Std.Time.Millisecond.Offset := 1000

/-- The machine's controls.

`clock` is the harness clock the timer suspension is armed on: the timer is
pending in that clock until the driver advances it. `gate` is the pending
operation the machine awaits; its cell stays unresolved until the driver
resolves it. `gateReached` is signalled when the machine's continuation on that
still-unresolved cell is registered, so the driver observes the held gate
without a fixed delay. All are driver-controlled, so the driver observes the
public request unanswered while each is held. -/
structure Controls where
  /-- The harness clock the timer suspension is armed on. -/
  clock : LeanIn.Runtime.Clock
  /-- The pending operation the machine awaits. -/
  gate : LeanIn.Task.Task Unit
  /-- Signalled once the machine's continuation is registered on `gate`. -/
  gateReached : LeanIn.Task.Task Unit

/-- The pending-operation suspension: register the machine's continuation on
the still-unresolved gate cell, then signal `reached` so the driver can observe
that the wait exists. The registration and the signal are one step, so the
driver's confirmation cannot precede the machine actually parking on the gate. -/
private def awaitGate (gate reached : LeanIn.Task.Task Unit) : LeanIn.Task.Async Unit :=
  ⟨fun k ctx => do
    LeanIn.Task.Join.onReady gate.cell ctx k
    LeanIn.Task.Join.resolve reached.cell ctx.resumeShared ()⟩

/-- The compiled machine: it crosses a timer suspension and a pending-operation
suspension, then returns the proof-carrying answer for the accepted payload. -/
async def machine (u : Unit) (push : LeanIn.Task.Item → BaseIO Unit) (controls : Controls)
    (payload : Nats.Wire.Bytes) (_headers : Option Nats.Headers.HeaderBlock)
    (_accepted : answerContract.accepts payload = true) :
    Nats.Service.Answer answerContract payload := do
  let _slept : Unit := await (LeanIn.Runtime.Io.sleepRaw controls.clock.schedule timerDelay)
  let _gate : Unit :=
    await (LeanIn.Async.awaitOp push (awaitGate controls.gate controls.gateReached))
  return ⟨{ headers := some answerHeaders, bytes := payload ++ answerSuffix }, ⟨rfl, rfl⟩⟩

/-- The bundle the responder serves: the machine together with the exact core
handler whose contract types its answer. The environment is supplied when the
responder is started, so the bundle itself is environment-independent. -/
def bundle : Nats.Transport.LeanIn.Service.MachineHandler Controls :=
  { handler := coreHandler, run := machine.run }

end NatsTransportLeanInTest.MachineHandler
