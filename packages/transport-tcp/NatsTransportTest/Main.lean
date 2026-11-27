/-
  The transport's check executable.

  The checks themselves are in `NatsTransportTest.Suite`; this module only
  provides the process's entry point.  Run it after `lake build` with
  `.lake/build/bin/nats-transport-tcp-test` from the package directory: it
  starts a `nats-server` of its own, prints one line per check, and exits zero
  exactly when every check passed.
-/
import NatsTransportTest.Suite

open Nats.Transport.TCP.Test

/-- The executable's entry point. -/
def main : IO UInt32 := do
  let checks ← Checks.new
  withBroker fun broker => do
    IO.println s!"nats-server on port {broker.port}"
    (← IO.getStdout).flush
    runChecks checks broker.port
  checks.finish
