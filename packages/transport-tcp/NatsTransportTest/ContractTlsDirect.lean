/-
  TLS1 — a direct-TLS client completes verified TLS before its `CONNECT` and
  publishes over it.

  Actor: a NATS application using only the public `Nats.Transport.TCP` client.
  Boundary: `Nats.Transport.TCP.start` with a trusted `caFile`, then
  `Client.publish` and `Client.flush`.
  Given: a real TLS-required loopback `nats-server` whose certificate is signed
  by a temporary authority generated for the run and carries only
  `subjectAltName=IP:127.0.0.1`, with the server's debug/trace log keyed by
  connection id.
  When: the application starts, publishes `tls1` on `tls.contract`, and
  flushes.
  Then: on the one connection id the trace names for the publication, the TLS
  handshake completes before the parsed `CONNECT`, whose options declare
  `tls_required:true`; that `CONNECT` precedes the exact `PUB tls.contract 4`;
  and the publication's payload `tls1` and the flush's inbound `PING` and
  outbound `PONG` follow on that connection.
-/
import NatsTransport.Client
import NatsTransportTest.Checks
import NatsTransportTest.DirectTlsFixture

open Nats.Transport.TCP
open Nats.Transport.TCP.Test
open Nats.Transport.TCP.Test.Contract

private def scenarioName : String :=
  "TLS1: a direct-TLS client completes verified TLS before CONNECT and publishes with its flush"

private def startTls (broker : TlsBroker) : IO (Except ClientError Client) :=
  start
    { host := broker.host
      port := broker.port
      tls := some { caFile := some broker.caFile } }

/-- The relations the trace must show on one connection id. -/
private def verifyConnection (own : List TraceRow) (cid : Nat) : Except String Unit := do
  let tlsAt ← match firstIndexOf own (fun row => row.tlsComplete) with
    | some index => pure index
    | none => throw s!"the trace has no TLS handshake completion for connection {cid}"
  let connectAt ← match firstIndexOf own (fun row => (row.connect?).isSome) with
    | some index => pure index
    | none => throw s!"the trace has no CONNECT for connection {cid}"
  if tlsAt ≥ connectAt then
    throw s!"connection {cid}: the TLS handshake completion (line {tlsAt}) did not \
             precede the CONNECT (line {connectAt})"
  let connectRow ← match own[connectAt]? with
    | some row => pure row
    | none => throw s!"connection {cid}: the CONNECT row is missing"
  match connectRow.connect? with
  | some (.ok info) =>
    if !info.tlsRequired then
      throw s!"connection {cid}: the CONNECT did not declare tls_required:true"
  | some (.error message) =>
    throw s!"connection {cid}: the CONNECT options did not parse: {message}"
  | none =>
    throw s!"connection {cid}: the CONNECT row carried no options"
  let pubAt ← match firstIndexOf own (fun row => row.pub? == some ("tls.contract", 4)) with
    | some index => pure index
    | none => throw s!"connection {cid}: the trace has no exact PUB tls.contract 4"
  if connectAt ≥ pubAt then
    throw s!"connection {cid}: the parsed CONNECT (line {connectAt}) did not \
             precede the PUB (line {pubAt})"
  let after := own.drop (pubAt + 1)
  let payloadRow ← match after with
    | row :: _ => pure row
    | [] => throw s!"connection {cid}: nothing followed the published payload"
  if payloadRow.payload? != some "tls1" then
    throw s!"connection {cid}: the row after PUB was {repr payloadRow.text}, \
             not the payload tls1"
  let later := after.drop 1
  let pingAt ← match firstIndexOf later (fun row => row.pingIn) with
    | some index => pure index
    | none => throw s!"connection {cid}: no flush PING followed the publication"
  match firstIndexOf (later.drop pingAt) (fun row => row.pongOut) with
  | some _ => pure ()
  | none => throw s!"connection {cid}: no PONG followed the flush PING"

private def scenario : IO (Option String) := do
  withTlsBroker "IP:127.0.0.1" fun broker => do
    match ← startTls broker with
    | .error error => return some s!"start failed: {error} ({repr error})"
    | .ok client => do
      let closeWith (detail : String) : IO (Option String) := do
        let _ ← client.close
        return some detail
      match ← client.publish "tls.contract" "tls1".toUTF8 with
      | .error error => closeWith s!"publish failed: {error} ({repr error})"
      | .ok () =>
        match ← client.flush 3000 with
        | .error error => closeWith s!"flush failed: {error} ({repr error})"
        | .ok () => do
          let _ ← client.close
          let rows ← pollTrace broker (fun rows =>
            rows.any (fun row => row.payload? == some "tls1") &&
              rows.any (fun row => row.pingIn) &&
              rows.any (fun row => row.pongOut)) 3000
          match rows.findSome? (fun row =>
              match row.payload? with
              | some payload => if payload == "tls1" then some row.cid else none
              | none => none) with
          | none =>
            return some "the server trace never recorded the published payload tls1"
          | some cid =>
            match verifyConnection (rowsOf rows cid) cid with
            | .ok () => return none
            | .error detail => return some detail

def main : IO UInt32 := do
  match ← tryIO scenario with
  | .ok none => report scenarioName none
  | .ok (some detail) => report scenarioName (some detail)
  | .error failure => report scenarioName (some s!"the scenario could not run: {failure}")
