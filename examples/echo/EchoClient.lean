/-
  The echo client example: a request to the echo service, answered through the
  core's request tracker.

  `client.request` subscribes to an inbox on the core's session, publishes
  `PUB <subject> <inbox> <payload>`, and settles when the responder's answer
  arrives on that inbox.  The example proves nothing about the service; it
  shows the caller's side of the same verified model.

  Run a broker and `echo-server` first, then `echo-client [payload] [port]`
  (defaults: `hello, nats`, 4222).
-/
import TransportBridge

open TransportBridge

/-- The payload the first argument names, or `hello, nats`. -/
def payloadOf (args : List String) : String :=
  (args.head?).getD "hello, nats"

/-- The port the second argument names, or 4222. -/
def portOf (args : List String) : UInt16 :=
  ((args.drop 1).head?.bind String.toNat?).getD 4222 |>.toUInt16

def run (args : List String) : IO UInt32 := do
  let payload := payloadOf args
  let port := portOf args
  match ← start { host := "127.0.0.1", port } with
  | .error error =>
    IO.eprintln s!"could not connect to nats://127.0.0.1:{port}: {error.message}"
    return 1
  | .ok client => do
    match ← client.request "echo" payload.toUTF8 5000 with
    | .ok (.ok answer) =>
      let text := (Nats.Wire.viewText? answer.payload).getD s!"<{answer.payload.size} non-text bytes>"
      IO.println s!"{payload} -> {text}"
      let _ ← client.close
      return 0
    | .ok (.error reason) =>
      IO.println s!"no answer on echo: {repr reason}"
      let _ ← client.close
      return 1
    | .error refusal =>
      IO.eprintln s!"the request was refused: {refusal.message}"
      return 1

/-- The entry point: `echo-client [payload] [port]`. -/
def main (args : List String) : IO UInt32 := TransportBridge.runMain (run args)
