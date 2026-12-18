import LeanIn.Task.Sync

/-!
# The service's in-process test gate

`NatsTransport.S3Gate` is internal test support, not a supported or documented
interface; its consumers are the production `Service.lean`, `Dispatch.lean` and
the contract drivers. It exists only for test fixtures: the `drainGateBody`
publication gate, the HP4 publication/fault gate, and the one-shot worker
cleanup-failure fixture used by Dispatch cleanup paths.

Two boundaries inside the service's owner return-batch path are held by those
fixtures: one before a real publication write in the batch computation, one
inside the publication-fault callback task after the fault is queued and before
the fault fence is left. Both are driven across threads, so the signal is an
in-process `Task.Sync` cell rather than an environment variable. The batch
computation parks on the publication gate while the owner event loop keeps
draining controls and return items; the fault callback runs on its own task so
it cannot block the owner loop either.

Separately, a one-shot worker cleanup-failure fixture stores a fixed failure
message and an `IO.Promise Unit` release promise. A Dispatch bound-worker
shutdown task consumes it after a successful `shutdownAndWait`, waits on the
promise on its dedicated background thread, then raises the armed `IO.Error` to
exercise the retained cleanup-fault observation path without a real blocked
handler. An ordinary run has nothing armed and sees `none`.

A test fixture arms one `Gate` and keeps that handle; `startWith` consumes the
registered handle once, and every service entry point routes through it (the
drain fixture via `startMachine`). A gate carries four zero-permit semaphores: the
publication pair signals entry and parks the publication computation until
release, and the fault pair signals entry from the dedicated reporting task and
is polled until release. An ordinary run arms nothing, so the service paths
pass straight through.
-/

namespace NatsTransport

/-- One armed publication/fault gate.

The driver holds this value and the service consumes the same one from the
one-shot registry, so both sides of each boundary share these semaphores. -/
structure Gate where
  /-- Released once by the owner return-batch computation before its real
  publication write; that computation then parks on `publicationRelease`. -/
  publicationEntered : LeanIn.Task.Sync.Semaphore
  /-- The owner batch parks on this cell until the driver releases it. -/
  publicationRelease : LeanIn.Task.Sync.Semaphore
  /-- Released once by the dedicated fault task after the fault was queued. -/
  faultEntered : LeanIn.Task.Sync.Semaphore
  /-- The fault task polls this cell until the driver releases it. -/
  faultRelease : LeanIn.Task.Sync.Semaphore

/-- The one gate a service start can consume, if the driver armed one. -/
private initialize gateRegistry : Std.Mutex (Option Gate) ← Std.Mutex.new none

/-- Four zero-permit cells: a release supplies the one permit a waiter takes. -/
private def newGate : IO Gate := do
  let publicationEntered ← LeanIn.Task.Sync.Semaphore.new 0
  let publicationRelease ← LeanIn.Task.Sync.Semaphore.new 0
  let faultEntered ← LeanIn.Task.Sync.Semaphore.new 0
  let faultRelease ← LeanIn.Task.Sync.Semaphore.new 0
  return { publicationEntered, publicationRelease, faultEntered, faultRelease }

/-- Create and register one gate, returning the handle the driver keeps.

A second arm while a gate is still registered is refused: the registry holds at
most one gate, and the service's one `take` consumes it. -/
def arm : IO Gate := do
  let gate ← newGate
  let registered ← gateRegistry.atomically do
    let current ← get
    match current with
    | some _ => return false
    | none => do
      set (some gate)
      return true
  if registered then
    return gate
  else
    throw (IO.userError "NatsTransport.S3Gate: a gate is already armed")

/-- Consume the armed gate, if any, leaving the registry empty.

Called once by `startWith`; every service entry point routes through it, and an
ordinary run finds `none` and installs no test behavior. -/
def take : IO (Option Gate) :=
  gateRegistry.atomically do
    let current ← get
    set (none : Option Gate)
    return current

/-- The one-shot worker cleanup failure a Dispatch shutdown path can consume,
if the driver armed one. -/
private initialize workerCleanupFailureRegistry :
    Std.Mutex (Option (String × IO.Promise Unit)) ← Std.Mutex.new none

/-- Arm one controlled bound-worker cleanup failure and return the promise the
driver resolves to release the waiting shutdown task. A second arm while one is
still registered is refused. The seam is consumed once and ordinary runs see
none. -/
def armWorkerCleanupFailure (message : String) : IO (IO.Promise Unit) := do
  let release ← (IO.Promise.new : IO (IO.Promise Unit))
  let registered ← workerCleanupFailureRegistry.atomically do
    let current ← get
    match current with
    | some _ => return false
    | none => do
        set (some (message, release) : Option (String × IO.Promise Unit))
        return true
  if registered then
    return release
  else
    throw (IO.userError
      "NatsTransport.S3Gate: a worker cleanup failure is already armed")

/-- Consume the armed worker cleanup failure, if any, leaving the registry
empty. The Dispatch shutdown task waits on the returned release promise before
raising the armed failure. -/
def takeWorkerCleanupFailure? : IO (Option (String × IO.Promise Unit)) :=
  workerCleanupFailureRegistry.atomically do
    let current ← get
    set (none : Option (String × IO.Promise Unit))
    return current

end NatsTransport
