/-
  The echo service example: a complete NATS service in this file.

  Everything a service is made of is here — the contract, the handler, the
  routing — and the only thing it borrows is the runtime that carries the
  model's answers over a socket:
 `TransportBridge.Service.start`. The three declarations below are the
  service; the `main` at the bottom is the wiring.

  Run a broker first (`nats-server`), then `echo-server [port]` (default 4222).
  Stop it with Ctrl-C.
-/
import TransportBridge
import Nats.Service.Session

open TransportBridge

/-- What the service promises about its answers.

`accepts` decides which request payloads the handler takes at all; `relates`
says which response payloads satisfy the contract for a request payload.
Keeping the two apart is deliberate: turning a request away and answering it
wrongly are different failures.  The echo contract takes every payload and
requires the response to be byte-identical to the request. -/
def echoContract : Nats.Service.Contract where
  accepts := fun _ => true
  relates := fun request _ response => request = response

/-- The handler: one exact subject, the contract, and the effectful work that
answers a request.

`respond` returns an `Answer`: the bytes to publish together with the proof
that they stand in the contract's relation to the request payload.  The proof
travels in the value, so a handler cannot be written without its correctness
evidence, and the responder session publishes exactly those bytes without
running the handler's work again.  For echo the answer is the request itself, so
the proof is `rfl`.  A handler that computed a digest would have to prove its
digest characteristic here. -/
def echoHandler : Nats.Service.Handler where
  subject := "echo"
  contract := echoContract
  respond := fun payload _ _ => pure ⟨{ headers := none, bytes := payload }, rfl⟩

/-- The service: the routing from a subject key to its handler.

`handlerFor` is the lookup; `handlerFor_is_keyed` says the handler returned for
a key owns that same key, so routing cannot answer a subject with a handler that
carries a different one.  A service with several subjects lists each key here;
this one answers only `echo`. -/
def echoService : Nats.Service.Service where
  handlerFor := fun subject => if subject = "echo" then some echoHandler else none
  handlerFor_is_keyed := by
    intro subject handler h
    by_cases hs : subject = "echo"
    · simp [hs] at h
      cases h
      rw [hs]
      rfl
    · simp [hs] at h

/-- The port the first argument names, or 4222. -/
def portOf (args : List String) : UInt16 :=
  ((args.head?.bind String.toNat?).getD 4222).toUInt16

def run (args : List String) : IO UInt32 := do
  let port := portOf args
  match ← start { host := "127.0.0.1", port } with
  | .error error =>
    IO.eprintln s!"could not connect to nats://127.0.0.1:{port}: {error.message}"
    return 1
  | .ok client =>
    match ← TransportBridge.Service.start client echoService ["echo"] with
    | .error error =>
      IO.eprintln s!"could not serve echo: {error.message}"
      return 1
    | .ok _responder =>
      IO.println s!"echo service serving on nats://127.0.0.1:{port} (subject echo); Ctrl-C to stop"
      (← IO.getStdout).flush
      match ← client.waitClosed with
      | none =>
        IO.println "connection ended"
        return 0
      | some cause =>
        IO.eprintln s!"the connection ended with a fault: {cause}"
        return 1

/-- The entry point: `echo-server [port]`. -/
def main (args : List String) : IO UInt32 := TransportBridge.runMain (run args)
