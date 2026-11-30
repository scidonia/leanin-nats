/-
  TLS4 — a direct-TLS client bounds the TLS handshake.

  Actor: a NATS application using only the public `Nats.Transport.TCP` client.
  Boundary: `Nats.Transport.TCP.start` against a test-controlled loopback peer.
  Given: a peer that sends a valid no-TLS `INFO`, records the client's TLS
  handshake record, and then withholds every TLS record; the application's
  configuration selecting TLS with `connectTimeoutMs` 2000 ms; and the run's
  `CONNECT` detector.
  When: the application calls `start` once.
  Then: the recorded bytes are a TLS handshake record; `start` returns
  `.error (.tls .timeout)` within 2250 ms (the configured 2000 ms plus a
  250 ms scheduling margin); the detector first recognizes a positive-control
  `CONNECT` on a separate control connection; and the target carries no
  `CONNECT`.
-/
import NatsTransport.Client
import NatsTransportTest.Checks
import NatsTransportTest.DirectTlsFixture

open Nats.Transport.TCP
open Nats.Transport.TCP.Test
open Nats.Transport.TCP.Test.Contract

private def scenarioName : String :=
  "TLS4: a peer that stalls after ClientHello fails start as ClientError.tls timeout"

/-- The deadline the stalled handshake runs into. -/
private def handshakeTimeoutMs : Nat := 2000

/-- The measured cap's scheduling margin: process start-up and scheduler
latency around the configured deadline, not a second deadline. -/
private def deadlineSlackMs : Nat := 250

private def scenario : IO (Option String) := do
  let peer ← StalledTlsPeer.start
  try
    let startedAt ← IO.monoMsNow
    let outcome ← tryIO
      (start
        { host := "127.0.0.1"
          port := peer.port
          connectTimeoutMs := handshakeTimeoutMs
          tls := some {} })
    let elapsed := (← IO.monoMsNow) - startedAt
    match outcome with
    | .error failure => return some s!"start raised {failure} instead of returning"
    | .ok (.ok client) => do
      let _ ← client.close
      return some "start succeeded against a peer that never answers the TLS handshake"
    | .ok (.error error) =>
      match error with
      | .tls .timeout =>
        if elapsed > handshakeTimeoutMs + deadlineSlackMs then
          return some
            s!"start returned the TLS deadline after {elapsed} ms, past the configured \
               {handshakeTimeoutMs} ms plus {deadlineSlackMs} ms of slack"
      | _ =>
        return some
          s!"start reported {error} ({repr error}), not ClientError.tls .timeout"
    if !(← awaitPromise peer.helloSeen 2000) then
      return some
        "the peer read no TLS handshake record from the client, so no stalled TLS handshake was exercised"
    let hello ← peer.targetBytes.get
    if !(looksLikeClientHello hello) then
      return some
        s!"the target's bytes began {hello.extract 0 (min hello.size 8)}, \
           not a TLS handshake record (0x16 0x03 0x01..0x04)"
    sendControlBytes peer.port "CONNECT {\"tls_required\":false}\r\n".toUTF8
    if !(← pollUntil ((← IO.monoMsNow) + 2000)
          (do return (← peer.controlConnect.get).isSome)) then
      return some
        "the CONNECT detector did not recognize its positive control, so the target's \
         absence is not evidence"
    let target ← peer.targetBytes.get
    if (findConnect target).isSome then
      return some "the target connection sent a CONNECT despite the TLS handshake deadline"
    return none
  finally
    peer.stop

def main : IO UInt32 := do
  match ← tryIO scenario with
  | .ok none => report scenarioName none
  | .ok (some detail) => report scenarioName (some detail)
  | .error failure => report scenarioName (some s!"the scenario could not run: {failure}")
