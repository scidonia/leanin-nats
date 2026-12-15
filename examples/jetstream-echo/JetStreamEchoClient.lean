/-
  The JetStream echo client example: submit work to the `ECHO` stream and print
  the echo that comes back.

  The answer route is not a JetStream route.  A delivery's `reply` subject is
  the consumer's acknowledgement address, so the caller subscribes to an
  application inbox of its own and names that inbox in the work payload
  (`{"reply": "<inbox>", "body": "<text>"}`).  The worker echoes to the inbox
  the payload names and acknowledges the delivery separately; this file never
  reads an acknowledgement subject.

  The inbox is built from this process's monotonic clock so two runs do not
  answer on the same subject.  The wait for the echo is bounded: a lost echo
  becomes a diagnostic and exit code 1 rather than a hang.

  Run a JetStream broker and `jetstream-echo-server` first, then
  `jetstream-echo-client [payload] [port]` (defaults: `hello, jetstream`, 4222).
  The received body is printed on stdout; diagnostics go to stderr.
-/
import TransportBridge
import Lean.Data.Json

open TransportBridge
open Std
open Std.Async

namespace JetStreamEcho

open Lean

/-- The subject the work is submitted on; `ECHO` stores `echo.>`. -/
def workSubject : String := "echo.requests"

/-- How long the client waits for its echo, in milliseconds. -/
def echoTimeoutMs : Nat := 5000

/-- The payload the first argument names, or `hello, jetstream`. -/
def payloadOf (args : List String) : String :=
  (args.head?).getD "hello, jetstream"

/-- The port the second argument names, or 4222. -/
def portOf (args : List String) : UInt16 :=
  ((args.drop 1).head?.bind String.toNat?).getD 4222 |>.toUInt16

/-- The application inbox this run answers on.

`_INBOX.jetstream.echo.<tick>` is a subject the client may subscribe to, and
the tick makes it unlikely that two runs share one. -/
def inboxFor (tick : Nat) : String := s!"_INBOX.jetstream.echo.{tick}"

/-- What one wait on the application inbox produced. -/
inductive Wait where
  /-- The inbox delivered a message. -/
  | echo (message : Nats.Msg)
  /-- The client ended, closing the inbox with nothing left in it. -/
  | closed
  /-- The client's own deadline elapsed. -/
  | deadline

/-- Wait on `subscription` for at most `timeoutMs`.

The inbox is raced against a timer, so an echo that never arrives is reported
instead of waiting forever.  A message the transport already handed over when
the timer wins is still taken: the deadline never discards a delivery. -/
private partial def waitForEchoLoop (client : Client) (subscription : Subscription)
    (deadline : Nat) : IO Wait := do
  match ← subscription.tryNext with
  | some message => pure (.echo message)
  | none =>
    match ← client.pollClosedDetailed with
    | some _ =>
      match ← subscription.tryNext with
      | some message => pure (.echo message)
      | none => pure .closed
    | none =>
      if (← IO.monoMsNow) ≥ deadline then
        match ← subscription.tryNext with
        | some message => pure (.echo message)
        | none => pure .deadline
      else
        IO.sleep 10
        waitForEchoLoop client subscription deadline

def waitForEcho (client : Client) (subscription : Subscription) (timeoutMs : Nat) : IO Wait := do
  waitForEchoLoop client subscription ((← IO.monoMsNow) + timeoutMs)

/-- Connect, submit the work, and print the echo that comes back.

The first argument is the payload and the second the port; anything unparseable
means the default. -/
def run (args : List String) : IO UInt32 := do
  let payload := payloadOf args
  let port := portOf args
  let inbox := inboxFor (← IO.monoNanosNow)
  match ← start { host := "127.0.0.1", port } with
  | .error error =>
    IO.eprintln s!"could not connect to nats://127.0.0.1:{port}: {error.message}"
    return 1
  | .ok client => do
    -- Subscribe before submitting, so no echo can arrive before the mailbox
    -- exists.
    match ← client.subscribe inbox with
    | .error error =>
      IO.eprintln s!"could not subscribe to {inbox}: {error.message}"
      let _ ← client.close
      return 1
    | .ok subscription => do
      let work : Json :=
        Json.mkObj [("reply", Json.str inbox), ("body", Json.str payload)]
      match ← client.publish workSubject work.compress.toUTF8 with
      | .error error =>
        IO.eprintln s!"could not submit the work on {workSubject}: {error.message}"
        let _ ← client.close
        return 1
      | .ok () =>
        IO.eprintln s!"submitted on {workSubject}; waiting for the echo on {inbox}"
        match ← waitForEcho client subscription echoTimeoutMs with
        | .echo message =>
          let _ ← client.close
          match Nats.Wire.viewText? message.payload with
          | some body =>
            IO.println body
            return 0
          | none =>
            IO.eprintln s!"the echo on {inbox} is not UTF-8 text \
              ({message.payload.size} bytes)"
            return 1
        | .closed =>
          IO.eprintln s!"the connection ended before the echo on {inbox} arrived"
          return 1
        | .deadline =>
          IO.eprintln s!"no echo on {inbox} within {echoTimeoutMs} ms"
          let _ ← client.close
          return 1

end JetStreamEcho

/-- The entry point: `jetstream-echo-client [payload] [port]`. -/
def main (args : List String) : IO UInt32 := TransportBridge.runMain (JetStreamEcho.run args)
