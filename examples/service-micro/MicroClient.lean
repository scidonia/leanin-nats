/-
  The service-micro example's discovering client: one connection asks the
  broker-wide discovery forms and prints the responses.

  It is deliberately not the responder's connection: the server is running
  elsewhere, and this client only sends requests.  Run a broker and
  `micro-server` first, then `micro-client [port]` (default 4222).
-/
import TransportBridge

open TransportBridge

/-- The protocol's three discovery verbs, in the broker-wide form. -/
def subjects : List String := ["$SRV.PING", "$SRV.INFO", "$SRV.STATS"]

/-- The port the first argument names, or 4222. -/
def portOf (args : List String) : UInt16 :=
  ((args.head?.bind String.toNat?).getD 4222).toUInt16

def run (args : List String) : IO UInt32 := do
  let port := portOf args
  match ← start { host := "127.0.0.1", port } with
  | .error error =>
    IO.eprintln s!"could not connect to nats://127.0.0.1:{port}: {error.message}"
    return 1
  | .ok client => do
    let mut failed := false
    for subject in subjects do
      match ← client.request subject "".toUTF8 5000 with
      | .ok (.ok answer) =>
        let text := (Nats.Wire.viewText? answer.payload).getD
          s!"<{answer.payload.size} non-text bytes>"
        IO.println s!"{subject} -> {text}"
      | .ok (.error reason) =>
        IO.println s!"no answer on {subject}: {repr reason}"
        failed := true
      | .error refusal =>
        IO.eprintln s!"the request on {subject} was refused: {refusal.message}"
        failed := true
    let _ ← client.close
    return if failed then 1 else 0

/-- The entry point: `micro-client [port]`. -/
def main (args : List String) : IO UInt32 := TransportBridge.runMain (run args)
