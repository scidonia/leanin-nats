/-
  TLS9 — an idle direct-TLS client reports a passive close as a typed TLS I/O
  failure.

  Actor: a NATS application using only the public `Nats.Transport.TCP` client,
  holding one idle direct-TLS client.
  Boundary: the public `Client.waitClosedDetailed` of that verified client.
  Given: a real TLS-required loopback `nats-server`, a successful verified
  start over that session, no command issued or pending after the start, and
  the broker already killed with `SIGKILL`, so the TLS stream ended without a
  `close_notify`.
  When: the application calls `waitClosedDetailed` once.
  Then: within 5,000 ms it returns `.some (.tls (.io message))` with a non-empty
  diagnostic.
-/
import NatsTransport.Client
import NatsTransportTest.Checks
import NatsTransportTest.DirectTlsFixture

open Nats.Transport.TCP
open Nats.Transport.TCP.Test
open Nats.Transport.TCP.Test.Contract

private def scenarioName : String :=
  "TLS9: an idle direct-TLS client reports a passive close as ClientError.tls I/O"

/-- How long the passive end may take to be reported after the broker is
killed, measured from the call to `waitClosedDetailed`. -/
private def settleWaitMs : Nat := 5000

private def scenario : IO (Option String) := do
  withTlsBroker "IP:127.0.0.1" fun broker => do
    match ← start
        { host := "127.0.0.1"
          port := broker.port
          connectTimeoutMs := 5000
          allowReconnect := false
          tls := some { caFile := some broker.caFile } } with
    | .error error =>
      return some s!"start against the verified listener failed: {error} ({repr error})"
    | .ok client => do
      try
        -- The client is idle: no command was issued, and none is pending.
        -- This is the Given state being established: the broker is killed and
        -- reaped before the application observes the end, so the TLS stream
        -- ends without a `close_notify`.  The scenario action is the wait.
        broker.abruptStop
        let waiting ← IO.asTask (client.waitClosedDetailed)
        match ← awaitWithin waiting settleWaitMs with
        | none =>
          return some
            s!"waitClosedDetailed did not return within {settleWaitMs} ms after the broker was killed"
        | some (.error failure) =>
          return some s!"waitClosedDetailed raised {failure}"
        | some (.ok none) =>
          return some
            "waitClosedDetailed reported a clean end, although the broker was killed without close_notify"
        | some (.ok (some (.tls (.io message)))) =>
          if message.isEmpty then
            return some "waitClosedDetailed reported ClientError.tls (.io \"\"), an empty diagnostic"
          else
            return none
        | some (.ok (some (.tls other))) =>
          return some
            s!"waitClosedDetailed reported ClientError.tls {repr other}, not the .io stream failure"
        | some (.ok (some cause)) =>
          return some
            s!"waitClosedDetailed reported {cause} ({repr cause}), not ClientError.tls (.io _)"
      finally
        let _ ← client.close

def main : IO UInt32 := do
  match ← tryIO scenario with
  | .ok none => report scenarioName none
  | .ok (some detail) => report scenarioName (some detail)
  | .error failure => report scenarioName (some s!"the scenario could not run: {failure}")
