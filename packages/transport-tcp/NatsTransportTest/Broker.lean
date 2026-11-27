/-
  A broker for the transport's checks.

  The checks drive a real `nats-server`, so this module starts one for the
  duration of a check run: a child process, a port the server chose itself, and
  the process's own ports file as the way to learn that port.  Asking the
  server for `-p -1` (a free port) and reading the port it reported is what
  makes the run independent of whatever else is listening on the machine,
  rather than a guess at a port that is usually free.

  `--ports_file_dir` names a directory the server writes `nats-server_<pid>.ports`
  into; the file's JSON carries the client URL.  A server that fails to start
  never writes it, so the wait also watches the child, and the run's failure
  says which of the two happened.
-/
import Std.Async.Timer
import Std.Sync.Mutex

namespace Nats.Transport.TCP.Test

open Std
open Std.Async

/-- A broker child process, its port, and the way to stop it. -/
structure Broker where
  /-- The client port the server bound. -/
  port : UInt16
  /-- Stop the server and reap the child. -/
  stop : IO Unit

/-- Whether a character is an ASCII digit. -/
private def isDigit (char : Char) : Bool :=
  decide ('0' ≤ char ∧ char ≤ '9')

/-- The client port from a ports file's JSON.

The file lists every interface the server bound; the first `nats://127.0.0.1:`
URL is the loopback client URL, and the digits after it are the port.  Reading
that URL rather than a log line keeps the parse to the one field the check
needs. -/
def portOf (ports : String) : Option UInt16 :=
  let marker := "nats://127.0.0.1:"
  match ports.splitOn marker with
  | _ :: after :: _ =>
    let digits := after.toList.takeWhile isDigit
    match (String.ofList digits).toNat? with
    | some port => some port.toUInt16
    | none => none
  | _ => none

/-- Sleep for a number of milliseconds without blocking the runtime's thread. -/
private def sleepMillis (milliseconds : Nat) : IO Unit :=
  Async.block do
    let sleep ← Sleep.mk (Std.Time.Millisecond.Offset.ofNat milliseconds)
    Sleep.wait sleep

/-- Wait for the server's ports file, then read the port from it.

The server writes the file once it has bound its listeners, so its appearance
is the earliest moment the port is known.  A child that has already exited is
reported as a failed start rather than waited on for the whole deadline. -/
partial def waitForPort {cfg : IO.Process.StdioConfig} (directory : System.FilePath)
    (child : IO.Process.Child cfg) (remaining : Nat) : IO UInt16 := do
  if remaining == 0 then
    throw (IO.userError
      "nats-server did not write a ports file within the deadline; \
       is it installed and able to listen on 127.0.0.1?")
  else
    let entries ← directory.readDir
    match entries.find? (fun entry => entry.fileName.endsWith ".ports") with
    | some entry =>
      let ports ← IO.FS.readFile (IO.FS.DirEntry.path entry)
      match portOf ports with
      | some port => return port
      | none =>
        throw (IO.userError s!"nats-server wrote a ports file with no loopback URL: {ports}")
    | none =>
      match ← child.tryWait with
      | some code =>
        throw (IO.userError s!"nats-server exited with status {code} before writing its ports file")
      | none =>
        sleepMillis 20
        waitForPort directory child (remaining - 1)

/-- Run `action` against a freshly started broker, and stop the broker
afterwards however the action ends. -/
def withBroker (action : Broker → IO α) : IO α :=
  IO.FS.withTempDir fun directory => do
    let child ← IO.Process.spawn
      { cmd := "nats-server"
        args := #["-a", "127.0.0.1", "-p", "-1", "--ports_file_dir", toString directory]
        stdout := .null
        stderr := .null }
    let stopped ← IO.mkRef false
    let stop : IO Unit := do
      if ← stopped.get then
        return ()
      stopped.set true
      match ← child.tryWait with
      | some _ => pure ()
      | none => do
        child.kill
        let _ ← child.wait
        pure ()
    try
      let port ← waitForPort directory child 500
      action { port, stop }
    finally
      stop

end Nats.Transport.TCP.Test
