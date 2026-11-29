/-
  WS1 — Starting a client completes the WebSocket handshake.

  Actor: a NATS application using the public `Nats.Transport.WS.start`.
  Boundary: `start`.
  Given: the loopback peer accepts the RFC 6455 upgrade and sends a valid binary
  `INFO` greeting.
  When: the application calls `start` for that peer.
  Then: `start` returns a successfully started client, and the peer reads the
  client's binary NATS `CONNECT` line beginning `CONNECT `.

  The check drives only the public `start` and the peer.  A start that reports a
  failure, or whose `CONNECT` the peer does not read within the bounded wait, is
  this check's own failed assertion, with the observed detail a reader needs to
  see which side of the handshake failed.
-/
import NatsTransportWsTest.ContractPeer
import NatsTransport.WS.Client

open Nats.Transport.WS
open Nats.Transport.WS.Test.Contract

/-- The property this check states, as the line a run reports. -/
private def checkName : String :=
  "start: a client starts and the peer reads its CONNECT after the upgrade and INFO greeting"

/-- How long the peer's reading of the CONNECT is awaited. -/
private def connectDeadlineMs : Nat := 2000

/-- Run the check once and return the process status. -/
private def run : IO UInt32 := do
  let peer ← Peer.start
  let started ← start
    { host := peer.host, port := peer.port, connectTimeoutMs := 2000 }
  let outcome ← match started with
    | .ok client => do
      let connect ← awaitConnectLine peer connectDeadlineMs
      -- The client is closed so the peer's session ends with the run.
      let _ ← client.close
      match connect with
      | none =>
        pure (some s!"the peer did not read the client's CONNECT within {connectDeadlineMs} ms")
      | some line =>
        if line.startsWith "CONNECT " then
          pure none
        else
          pure (some s!"the peer read a line that is not a CONNECT: {line}")
    | .error error => do
      let connect := (← peer.connectLine.get).getD "(none)"
      pure (some (s!"start did not return a client: {error}\n" ++
        s!"the peer's CONNECT: {connect}"))
  peer.shutdown
  report checkName outcome

/-- The check's entry point. -/
def main : IO UInt32 :=
  try
    run
  catch error =>
    report checkName (some s!"the check could not run: {error}")
