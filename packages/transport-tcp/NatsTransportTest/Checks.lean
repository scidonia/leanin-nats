/-
  The check harness the transport's broker checks share.

  A check is a named property that either holds or states what it observed
  instead.  The harness prints one line per check and keeps a count, so a run's
  transcript says which property failed and why; the executable's exit status is
  the same answer for a script.  Nothing here reaches into the transport: a
  check drives the public API and the broker.
-/
import NatsTransport.Client
import NatsTransportTest.Broker
import Std.Async.Timer

namespace Nats.Transport.TCP.Test

open Std
open Std.Async

/-- The checks run so far: the names that failed, in order, and how many ran. -/
structure Checks where
  /-- The names of the failed checks, in the order they failed. -/
  failed : IO.Ref (Array String)
  /-- The number of checks that ran. -/
  ran : IO.Ref Nat
  /-- The clients the checks started and have not closed yet.  A check that
  fails part-way still leaves its client registered here, so the harness closes
  it and the run can end instead of leaving a read loop on the socket. -/
  openClients : IO.Ref (Array Client)

/-- A fresh harness. -/
def Checks.new : IO Checks := do
  return { failed := ← IO.mkRef #[], ran := ← IO.mkRef 0, openClients := ← IO.mkRef #[] }

/-- Record a client so the harness closes it when the check is over. -/
def Checks.register (checks : Checks) (client : Client) : IO Unit :=
  checks.openClients.modify (·.push client)

/-- Close every client the checks left open.  A client that already ended is
refused by the session, which is the expected answer here. -/
def Checks.closeAll (checks : Checks) : IO Unit := do
  let clients ← checks.openClients.get
  checks.openClients.set #[]
  for client in clients do
    let _ ← client.close
    pure ()

/-- Run an action, keeping an exception as its message.

A check that cannot run at all — a client that cannot start — is a failure of
the property it was checking, with the reason, rather than an abort of the run. -/
def tryIO (action : IO α) : IO (Except String α) :=
  try
    return .ok (← action)
  catch error =>
    return .error error.toString

/-- Sleep for a number of milliseconds without blocking the runtime's thread. -/
def sleepMillis (milliseconds : Nat) : IO Unit :=
  Async.block do
    let sleep ← Sleep.mk (Std.Time.Millisecond.Offset.ofNat milliseconds)
    Sleep.wait sleep

/-- Record one check: a detail is the failure's explanation, so a passing check
carries none. -/
def Checks.record (checks : Checks) (name : String) (detail : Option String) : IO Unit := do
  checks.ran.modify (· + 1)
  match detail with
  | none => IO.println s!"PASS  {name}"
  | some text => do
    checks.failed.modify (·.push name)
    IO.println s!"FAIL  {name}"
    for line in text.splitOn "\n" do
      IO.println s!"      {line}"
  (← IO.getStdout).flush

/-- Run one check, reporting either that its property holds or the detail it
returned, and close whatever the check left open. -/
def Checks.check (checks : Checks) (name : String) (action : IO (Except String Unit)) :
    IO Unit := do
  match ← tryIO action with
  | .ok (.ok ()) => checks.record name none
  | .ok (.error detail) => checks.record name (some detail)
  | .error failure => checks.record name (some s!"the check could not run: {failure}")
  checks.closeAll

/-- Report the run's totals and return the process's exit status. -/
def Checks.finish (checks : Checks) : IO UInt32 := do
  let ran ← checks.ran.get
  let failed ← checks.failed.get
  IO.println ""
  if failed.isEmpty then
    IO.println s!"{ran} checks passed"
    return 0
  else
    IO.println s!"{failed.size} of {ran} checks failed: {String.intercalate ", " failed.toList}"
    return 1

/-! ## Expectations -/

/-- `what` holds when `condition` is true. -/
def truth (what : String) (condition : Bool) : Except String Unit :=
  if condition then .ok () else .error what

/-- The textual value `what` equals `expected`. -/
def equalText (what expected actual : String) : Except String Unit :=
  if expected == actual then
    .ok ()
  else
    .error s!"{what}: expected {repr expected}, got {repr actual}"

/-- The session refused the command with a phase error. -/
def refusedByPhase (result : Except ClientError α) : Except String Unit :=
  match result with
  | .error (.command (.phase _)) => .ok ()
  | .error error => .error s!"expected the session to refuse the command with its phase, got: {error}"
  | .ok _ => .error "expected the session to refuse the command, but it accepted it"

/-! ## Driving the client -/

/-- Start a client on the broker's port, retrying while the server is still
coming up.

The broker's ports file names the port as soon as it is bound, but the listener
may need a moment to accept; a refused connect is retried for about a second and
then reported, so a broker that never accepts fails the check with its own
message rather than hanging it. -/
partial def startClient (checks : Checks) (port : UInt16) (remaining : Nat := 100) :
    IO Client := do
  match ← start { host := "127.0.0.1", port, inboxId := "transport" } with
  | .ok client => do
    checks.register client
    return client
  | .error (.connect message) =>
    if remaining > 0 then
      sleepMillis 20
      startClient checks port (remaining - 1)
    else
      throw (IO.userError s!"the client could not start: {message}")
  | .error error =>
    throw (IO.userError s!"the client could not start: {error}")

/-- Wait at most `milliseconds` for a subscription's next message.

The wait races the mailbox against the deadline, so the branch that loses is
cancelled rather than left behind: a message cancels the timer, and a deadline
withdraws the mailbox wait.  `none` means the deadline elapsed or the client
ended before a message arrived; a check that needs to tell those apart looks at
the client's end, and the ones here report the deadline either way because a
message it was expecting never came. -/
def nextWithin (subscription : Subscription) (milliseconds : Nat) :
    IO (Option Nats.Msg) :=
  Async.block do
    let timer ← Sleep.mk (Std.Time.Millisecond.Offset.ofNat milliseconds)
    let arriving : Selectable (Option Nats.Msg) :=
      { selector := Std.CloseableChannel.recvSelector subscription.mailbox
        cont := fun message => pure message }
    let expiring : Selectable (Option Nats.Msg) :=
      { selector := Sleep.selector timer
        cont := fun () => pure none }
    Selectable.one #[arriving, expiring]

/-- A message's payload in words, or its byte count when it is not UTF-8. -/
def payloadText (msg : Nats.Msg) : String :=
  (Nats.Wire.viewText? msg.payload).getD s!"<{msg.payload.size} non-text bytes>"

/-- A message's subject in words, or its byte count when it is not UTF-8. -/
def subjectText (msg : Nats.Msg) : String :=
  (Nats.Wire.viewText? msg.subject).getD s!"<{msg.subject.size} non-text bytes>"

/-- A request outcome in words, for a failure's explanation. -/
def describeRequest (result : Except ClientError Nats.RequestResult) : String :=
  match result with
  | .error error => s!"the request was refused: {error}"
  | .ok (.ok msg) => s!"answered {repr (payloadText msg)} on {repr (subjectText msg)}"
  | .ok (.error error) => s!"settled with {repr error}"

end Nats.Transport.TCP.Test
