/-
  The WebSocket transport's check executable.

  The checks themselves are in `NatsTransportWsTest.Suite`; this module only
  provides the process's entry point.
-/
import NatsTransportWsTest.Suite

open Nats.Transport.WS.Test

/-- The executable's entry point. -/
def main : IO UInt32 := do
  let checks ← Checks.new
  withBroker fun broker => do
    IO.println s!"nats-server WebSocket listener at {broker.url}"
    (← IO.getStdout).flush
    runChecks checks broker
  checks.finish
