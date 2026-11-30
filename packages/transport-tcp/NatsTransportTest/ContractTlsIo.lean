/-
  TLS8 — a direct-TLS client reports an abruptly cut TLS stream as a typed I/O
  error.

  Actor: a NATS application using only the public `Nats.Transport.TCP` client.
  Boundary: the public `Client.flush` of a verified direct-TLS client that
  `start` returned.
  Given: a real TLS-required loopback `nats-server` reached through a loopback
  byte relay, a successful start over that verified session, and the relay
  withholding every byte the listener sends so a flush's `PONG` cannot arrive.
  When: the application waits on `flush`, the broker's trace shows the target
  connection's `PING`, and the fixture kills the broker without a `close_notify`
  and releases the withheld path.
  Then: `flush` returns `.error (.tls (.io message))` with a non-empty
  diagnostic.
-/
import NatsTransport.Client
import NatsTransportTest.Checks
import NatsTransportTest.DirectTlsFixture

open Nats.Transport.TCP
open Nats.Transport.TCP.Test
open Nats.Transport.TCP.Test.Contract

private def scenarioName : String :=
  "TLS8: a pending direct-TLS flush fails as ClientError.tls I/O when the broker dies"

/-- How long the target connection's `PING` may take to appear in the trace. -/
private def pingWaitMs : Nat := 3000

/-- How long the flush may take to report the cut stream after the kill. -/
private def settleWaitMs : Nat := 5000

private def scenario : IO (Option String) := do
  withTlsBroker "IP:127.0.0.1" fun broker => do
    let relay ← TlsRelay.start broker.port
    try
      match ← start
          { host := "127.0.0.1"
            port := relay.port
            connectTimeoutMs := 5000
            tls := some { caFile := some broker.caFile } } with
      | .error error =>
        return some s!"start against the relayed listener failed: {error} ({repr error})"
      | .ok client => do
        try
          -- Withhold the listener's bytes before the flush, so the `PONG`
          -- cannot settle it and the failure is the pending flush's own.
          relay.hold
          let flushTask ← IO.asTask (client.flush 30000)
          let rows ← pollTrace broker (fun rows =>
            rows.any (fun row => (row.connect?).isSome) &&
              rows.any (fun row => row.pingIn)) pingWaitMs
          match rows.findSome? (fun row =>
              if (row.connect?).isSome then some row.cid else none) with
          | none =>
            return some "the broker trace recorded no CONNECT for the relayed client"
          | some cid =>
            if !(rowsOf rows cid).any (fun row => row.pingIn) then
              return some
                s!"the broker trace recorded no PING on connection {cid} before termination"
            broker.abruptStop
            relay.cut
            match ← awaitWithin flushTask settleWaitMs with
            | none =>
              return some
                s!"flush did not settle within {settleWaitMs} ms after the broker was killed"
            | some (.error failure) =>
              return some s!"the flush task raised {failure}"
            | some (.ok (.ok ())) =>
              return some "flush succeeded although its PONG was never delivered"
            | some (.ok (.error (.tls (.io message)))) =>
              if message.isEmpty then
                return some "flush reported ClientError.tls (.io \"\"), an empty diagnostic"
              else
                return none
            | some (.ok (.error error)) =>
              return some
                s!"flush reported {error} ({repr error}), not ClientError.tls (.io _)"
        finally
          let _ ← client.close
    finally
      relay.stop

def main : IO UInt32 := do
  match ← tryIO scenario with
  | .ok none => report scenarioName none
  | .ok (some detail) => report scenarioName (some detail)
  | .error failure => report scenarioName (some s!"the scenario could not run: {failure}")
