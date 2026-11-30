/-
  TLS3 — a direct-TLS client refuses a certificate that does not name the host.

  Actor: a NATS application using only the public `Nats.Transport.TCP` client.
  Boundary: `Nats.Transport.TCP.start` against a real TLS-required loopback
  `nats-server`.
  Given: a listener whose trusted certificate's only subject alternative name
  is `IP:127.0.0.2`, the listener accepting on both loopback addresses, and the
  application configured for the host `127.0.0.1` with the signing authority.
  When: the application calls `start` once.
  Then: `start` returns `.error (.tls (.connect message))` containing the
  identity refusal for `127.0.0.1`; the same parser recognizes a
  positive-control `CONNECT` on a different connection id from a client
  configured for `127.0.0.2`, which the certificate does name; and the
  attempted connection's id carries no `CONNECT`.
-/
import NatsTransport.Client
import NatsTransportTest.Checks
import NatsTransportTest.DirectTlsFixture

open Nats.Transport.TCP
open Nats.Transport.TCP.Test
open Nats.Transport.TCP.Test.Contract

private def scenarioName : String :=
  "TLS3: a trusted certificate naming another address is a typed host-mismatch refusal with no CONNECT"

/-- The identity refusal's wording for the host the scenario asks for. -/
private def nameRefusal : String :=
  "the server's certificate does not match 127.0.0.1"

private def startAt (broker : TlsBroker) (host : String) : IO (Except ClientError Client) :=
  start
    { host
      port := broker.port
      tls := some { caFile := some broker.caFile } }

private def scenario : IO (Option String) := do
  withTlsBrokerOn "0.0.0.0" "IP:127.0.0.2" fun broker => do
    let baseline := createdIds (traceRows (← broker.trace))
    match ← startAt broker "127.0.0.1" with
    | .ok client => do
      let _ ← client.close
      return some "start succeeded although the certificate does not name 127.0.0.1"
    | .error error =>
      match error with
      | .tls (.connect message) =>
        if !message.contains nameRefusal then
          return some
            s!"the refusal was {repr message}, which does not contain {repr nameRefusal}"
      | _ =>
        return some
          s!"start reported {error} ({repr error}), not ClientError.tls (.connect _) \
             with the host refusal"
    -- The positive control reaches the same listener at the address the
    -- certificate names, so the parser's CONNECT recognition is established in
    -- this run before the target's absence is read.
    match ← startAt broker "127.0.0.2" with
    | .error error =>
      return some s!"the positive-control client did not start: {error} ({repr error})"
    | .ok control => do
      let _ ← control.close
      let rows ← pollTrace broker
        (fun rows => rows.any (fun row => (row.connect?).isSome)) 3000
      match rows.findSome? (fun row =>
          if (row.connect?).isSome then some row else none) with
      | none =>
        return some
          "the trace parser recognized no CONNECT, so the target's absence has no positive control"
      | some controlRow =>
        match controlRow.connect? with
        | some (.ok info) =>
          if !info.tlsRequired then
            return some "the positive-control CONNECT did not declare tls_required:true"
        | some (.error message) =>
          return some s!"the positive-control CONNECT options did not parse: {message}"
        | none =>
          return some "the positive-control CONNECT row carried no options"
        let controlCid := controlRow.cid
        let attempted := (createdIds rows).filter
          (fun id => !baseline.contains id && id != controlCid)
        match attempted with
        | [targetCid] =>
          if rows.any (fun row => row.cid == targetCid && (row.connect?).isSome) then
            return some
              s!"the attempted connection {targetCid} sent a CONNECT despite the host mismatch"
          return none
        | [] =>
          return some
            "the trace recorded no attempted connection for the refused start"
        | ids =>
          return some
            s!"the trace recorded more than one attempted connection: {ids}"

def main : IO UInt32 := do
  match ← tryIO scenario with
  | .ok none => report scenarioName none
  | .ok (some detail) => report scenarioName (some detail)
  | .error failure => report scenarioName (some s!"the scenario could not run: {failure}")
