/-
  WS2 — Flush waits for the server's PONG.

  Actor: a NATS application using a started WS client.
  Boundary: `Client.flush`.
  Given: the loopback peer has started the client and holds its PONG behind a
  release the check controls.
  When: the application calls `flush` with a finite timeout.
  Then: the flush is still unresolved while the PONG is held, the peer confirms
  that it wrote the PONG, and the flush then resolves successfully.

  The check drives only the public `start`, `Client.flush` and `Client.close`,
  and the peer's release.  Each part of the outcome is asserted at its own
  observation: the flush has not settled after a bounded hold, the peer has
  recorded its PONG write, and the flush's own result is a success after it.
-/
import NatsTransportWsTest.ContractPeer
import NatsTransport.WS.Client

open Nats.Transport.WS
open Nats.Transport.WS.Test.Contract

/-- The property this check states, as the line a run reports. -/
private def checkName : String :=
  "flush: a flush stays unresolved until the peer's PONG and then succeeds"

/-- The flush's own deadline.  Finite, so a flush that never settles reports the
timeout instead of hanging the run. -/
private def flushTimeoutMs : Nat := 1500

/-- How long the PONG is held before the unresolved half is observed.  It is
well below the flush's deadline, so the observation cannot be the timeout. -/
private def holdMillis : Nat := 250

/-- How long the peer's reading of the PING is awaited. -/
private def pingDeadlineMs : Nat := 3000

/-- How long the peer's confirmation that it wrote the PONG is awaited. -/
private def pongDeadlineMs : Nat := 2000

/-- Run the check once and return the process status. -/
private def run : IO UInt32 := do
  let peer ← Peer.start
  match ← start { host := peer.host, port := peer.port, connectTimeoutMs := 2000 } with
  | .error error => do
    peer.shutdown
    report checkName (some s!"the client did not start, so no flush could be observed: {error}")
  | .ok client => do
    let flushing ← IO.asTask (client.flush flushTimeoutMs)
    let sawPing ← awaitBounded peer.pingSeen pingDeadlineMs
    let mut detail : Option String := none
    if !sawPing then
      detail := some "the peer never read the client's flush PING"
    else do
      sleepMillis holdMillis
      if ← IO.hasFinished flushing then
        match ← IO.wait flushing with
        | .ok (.ok ()) =>
          detail := some "the flush resolved while the peer was still holding its PONG"
        | .ok (.error error) =>
          detail := some (s!"the flush ended while the peer was still holding its PONG: {error}")
        | .error failure =>
          detail := some s!"the flush could not run: {failure}"
      else do
        IO.Promise.resolve () peer.releasePong
        let pongConfirmed ← awaitBounded peer.pongSent pongDeadlineMs
        if !pongConfirmed then
          detail := some s!"the peer did not confirm its PONG write within {pongDeadlineMs} ms"
        else
          match ← IO.wait flushing with
          | .ok (.ok ()) => pure ()
          | .ok (.error error) => do
            let sent ← IO.Promise.isResolved peer.pongSent
            detail := some (s!"the flush did not resolve successfully after the PONG: {error}\n" ++
              s!"the peer had written its PONG: {sent}")
          | .error failure =>
            detail := some s!"the flush could not run: {failure}"
    -- Release and stop before the process returns, whatever the outcome was.
    IO.Promise.resolve () peer.releasePong
    let _ ← awaitTaskBounded flushing 2000
    let _ ← client.close
    peer.shutdown
    report checkName detail

/-- The check's entry point. -/
def main : IO UInt32 :=
  try
    run
  catch error =>
    report checkName (some s!"the check could not run: {error}")
