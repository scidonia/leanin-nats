/-
  TLS2 — a direct-TLS client refuses an untrusted certificate chain.

  Actor: a NATS application using only the public `Nats.Transport.TCP` client.
  Boundary: `Nats.Transport.TCP.start` against a real TLS-required loopback
  `nats-server`.
  Given: a listener whose certificate is signed by an authority generated for
  the run, a second authority that signed nothing the listener presents, the
  application's `caFile` naming that second authority, and the trace parser.
  When: the application calls `start` once.
  Then: `start` returns `.error (.tls (.connect message))` containing the chain
  refusal; the same parser recognizes a positive-control `CONNECT` from a
  trusted client under a different connection id; and the attempted
  connection's id carries no `CONNECT`.
-/
import NatsTransport.Client
import NatsTransportTest.Checks
import NatsTransportTest.DirectTlsFixture

open Nats.Transport.TCP
open Nats.Transport.TCP.Test
open Nats.Transport.TCP.Test.Contract

private def scenarioName : String :=
  "TLS2: an unrelated authority's chain is a typed TLS refusal with no CONNECT"

/-- The chain refusal's wording, as the TLS layer reports it. -/
private def chainRefusal : String :=
  "the server's certificate chain did not verify"

private def startWith (broker : TlsBroker) (caFile : System.FilePath) :
    IO (Except ClientError Client) :=
  start
    { host := broker.host
      port := broker.port
      tls := some { caFile := some caFile } }

private def scenario : IO (Option String) := do
  withTlsBroker "IP:127.0.0.1" fun broker => do
    let baseline := createdIds (traceRows (← broker.trace))
    match ← startWith broker broker.otherCaFile with
    | .ok client => do
      let _ ← client.close
      return some "start succeeded against a listener the configured authority does not vouch for"
    | .error error =>
      match error with
      | .tls (.connect message) =>
        if !message.contains chainRefusal then
          return some
            s!"the refusal was {repr message}, which does not contain {repr chainRefusal}"
      | _ =>
        return some
          s!"start reported {error} ({repr error}), not ClientError.tls (.connect _) \
             with the chain refusal"
    -- The same parser must recognize a CONNECT in this run before the
    -- target's absence is read from it.
    match ← startWith broker broker.caFile with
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
              s!"the attempted connection {targetCid} sent a CONNECT despite the chain refusal"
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
