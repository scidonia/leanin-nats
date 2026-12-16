import LeanIn.Task.Sync
import Nats.Msg
import NatsTransport.LeanIn.Dispatch

/-!
# Dispatch handler fixtures for the H-A contract

Reusable test-owned pieces for the parked-handler contract on the public
dispatch delivery surface: a test-controlled parked downstream that a handler
parks on until the driver releases it, and a delivery recorder that appends each
delivered `Nats.Msg` under a test-owned mutex.

The fixture speaks only the public `Nats.Transport.LeanIn.Dispatch` types and
`Task.Async` operations; it holds no dispatch or session state.
-/

namespace NatsTransportLeanInTest.DispatchPeers

open LeanIn
open Nats
open Nats.Transport.LeanIn.Dispatch

/-- The calling OS thread's id, read from Lean's thread-id primitive. -/
def currentThreadId : IO Nat := do
  return (← IO.getTID).toNat

/-- A test-owned recorder of the OS thread ids that ran handler delivery steps.
Each `record` appends the calling thread's id under the test-owned mutex. -/
structure ThreadLog where
  mutex : Std.Mutex (List Nat)

/-- Create an empty thread-id recorder. -/
def ThreadLog.new : IO ThreadLog := do
  let mutex ← Std.Mutex.new ([] : List Nat)
  return { mutex := mutex }

/-- Append the calling thread's id to the recorded list. -/
def ThreadLog.record (log : ThreadLog) : IO Unit := do
  let tid ← currentThreadId
  log.mutex.atomically do
    set ((← get) ++ [tid])

/-- Read the recorded thread ids in recording order. -/
def ThreadLog.recorded (log : ThreadLog) : IO (List Nat) :=
  log.mutex.atomically do return (← get)

/-- A test-controlled downstream gate. `entered` resolves when a handler reaches
the gate; `release` frees the parked handler when the driver resolves it. -/
structure ParkGate where
  /-- Resolved by the handler as it enters the parked downstream. -/
  entered : Task.Join Unit
  /-- Resolved by the driver to release the parked handler. -/
  release : Task.Join Unit

/-- Create an armed parked downstream. -/
def ParkGate.new : IO ParkGate := do
  let entered ← (Task.Join.new : IO (Task.Join Unit))
  let release ← (Task.Join.new : IO (Task.Join Unit))
  return { entered, release }

/-- Park the calling handler computation: announce entry on `entered`, then
park on `release` until the driver resolves it. The park raises no owner lane
wait; it suspends only the handler computation. -/
def ParkGate.park (gate : ParkGate) : Task.Async Unit := do
  let push ← Task.Async.push
  let _ ← Task.Async.ofIO (Task.Join.resolveFirst? gate.entered push ())
  show Task.Async Unit from
    ⟨fun k ctx => Task.Join.onReady gate.release ctx k⟩

/-- Release the parked handler from a runtime computation. -/
def ParkGate.releaseFromTask (gate : ParkGate) : Task.Async Unit := do
  let push ← Task.Async.push
  let _ ← Task.Async.ofIO (Task.Join.resolveFirst? gate.release push ())
  pure ()

/-- A test-controlled blocking gate. `entered` resolves when a handler reaches
the gate (through the supplied route `push`); `release` sets the flag the
handler busy-waits on until the driver sets it. -/
structure SpinGate where
  /-- Resolved by the handler as it enters the blocking work. -/
  entered : Task.Join Unit
  /-- Set by the driver to release the busy-waiting handler. -/
  released : Std.Mutex Bool

/-- Create an armed blocking gate. -/
def SpinGate.new : IO SpinGate := do
  let entered ← (Task.Join.new : IO (Task.Join Unit))
  let released ← Std.Mutex.new false
  return { entered, released }

/-- Set the gate's release flag. -/
def SpinGate.release (gate : SpinGate) : IO Unit :=
  gate.released.atomically do set true

/-- Read the gate's release flag. -/
def SpinGate.isReleased (gate : SpinGate) : IO Bool :=
  gate.released.atomically do return (← get)

/-- Release the blocking handler from a runtime computation. -/
def SpinGate.releaseFromTask (gate : SpinGate) : Task.Async Unit :=
  show Task.Async Unit from Task.Async.ofIO (SpinGate.release gate)

/-- The gate's synchronous busy-wait: spin on the release flag without parking
the computation or yielding the carrier. -/
private partial def SpinGate.spinLoop (gate : SpinGate) : IO Unit := do
  if ← SpinGate.isReleased gate then pure ()
  else SpinGate.spinLoop gate

/-- Resolve `entered` through the supplied route `push` and then perform the
gate's blocking busy-wait until the driver sets the release flag. This is the
mock's synchronous blocking work. -/
def SpinGate.spin (gate : SpinGate) (push : LeanIn.Task.Item → BaseIO Unit) :
    Task.Async Unit := do
  let _ ← Task.Async.ofIO (Task.Join.resolveFirst? gate.entered push ())
  Task.Async.ofIO (SpinGate.spinLoop gate)

/-- A recording delivery handler: appends every delivered `Nats.Msg` to the
test-owned log and acknowledges the delivery. The message log is test-owned
state, not dispatch state. -/
def recordingHandler (log : Std.Mutex (List Nats.Msg)) : DeliveryHandler :=
  fun message =>
    show Task.Async Unit from
      Task.Async.ofIO (log.atomically do
        modify (fun entries => entries ++ [message]))

/-- A recording handler that also resolves `reached` once the log length
reaches `count`. The long-lived log and the count waiter belong to the test. -/
def recordingHandlerReaching (log : Std.Mutex (List Nats.Msg)) (count : Nat)
    (reached : Task.Join Unit) : DeliveryHandler :=
  fun message => do
    let hit : Bool ← Task.Async.ofIO (log.atomically do
      let entries ← get
      let next := entries ++ [message]
      set next
      pure (next.length >= count))
    if hit == true then
      let push ← Task.Async.push
      let _ ← Task.Async.ofIO (Task.Join.resolveFirst? reached push ())
      pure ()
    else pure ()

/-- A recording handler that resolves `reached` through the supplied route
`push` once the log length reaches `count`. The long-lived log and the count
waiter belong to the test. -/
def recordingHandlerReachingPush (log : Std.Mutex (List Nats.Msg)) (count : Nat)
    (reached : Task.Join Unit) (push : LeanIn.Task.Item → BaseIO Unit) :
    DeliveryHandler :=
  fun message => do
    let hit : Bool ← Task.Async.ofIO (log.atomically do
      let entries ← get
      let next := entries ++ [message]
      set next
      return (next.length >= count))
    if hit == true then
      let _ ← Task.Async.ofIO (Task.Join.resolveFirst? reached push ())
      pure ()
    else pure ()

/-- Read the recorded messages in delivery order. -/
def recordedMessages (log : Std.Mutex (List Nats.Msg)) : IO (List Nats.Msg) :=
  log.atomically do return (← get)

/-- Read the recorded payloads in delivery order. -/
def recordedPayloads (log : Std.Mutex (List Nats.Msg)) : IO (List ByteArray) :=
  log.atomically do return (← get).map (fun message => message.payload.toByteArray)

/-- A recording queue-group delivery handler: appends each delivered message's
payload text to the member's test-owned log in delivery order, advances the
shared combined delivery count, and resolves `complete` once that count reaches
`target`. The log, count and completion cell belong to the test. -/
def recordingGroupHandler (log : Std.Mutex (List String))
    (total : Std.Mutex Nat) (target : Nat) (complete : IO.Promise Unit) :
    DeliveryHandler :=
  fun message =>
    show Task.Async Unit from do
      let payload := (String.fromUTF8? message.payload.toByteArray).getD ""
      let reached : Bool ← Task.Async.ofIO do
        log.atomically do
          let entries ← get
          set (entries ++ [payload])
        total.atomically do
          let current ← get
          let next := current + 1
          set next
          pure (next >= target)
      if reached then
        Task.Async.ofIO (IO.Promise.resolve () complete)
      else pure ()

/-- Read one member's recorded payload texts in delivery order. -/
def recordedPayloadTexts (log : Std.Mutex (List String)) : IO (List String) :=
  log.atomically do return (← get)

end NatsTransportLeanInTest.DispatchPeers
