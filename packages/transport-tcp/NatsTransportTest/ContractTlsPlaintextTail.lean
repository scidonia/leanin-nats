/-
  TLS5 — a direct-TLS client refuses bytes after the plaintext `INFO`.

  Actor: a NATS application using only the public `Nats.Transport.TCP` client.
  Boundary: `Nats.Transport.TCP.start` against a test-controlled loopback peer.
  Given: a peer that sends one `INFO` line followed by a plaintext protocol
  suffix in a single write, and records what the target sends; the
  application's configuration selecting TLS; and the run's TLS-record and
  `CONNECT` detectors.
  When: the application calls `start` once.
  Then: `start` returns `.error (.transport message)` with the explicit pre-TLS
  tail diagnostic; both detectors recognize their control connections; and the
  target sent neither a TLS handshake record nor a `CONNECT`.
-/
import NatsTransport.Client
import NatsTransportTest.Checks
import NatsTransportTest.DirectTlsFixture

open Nats.Transport.TCP
open Nats.Transport.TCP.Test
open Nats.Transport.TCP.Test.Contract

private def scenarioName : String :=
  "TLS5: a plaintext suffix after INFO is refused before TLS, with no reinterpretation"

/-- A literal TLS 1.0 handshake record header, used only as the detector's
positive control. -/
private def clientHelloControl : ByteArray :=
  ByteArray.mk #[0x16, 0x03, 0x01, 0x00, 0x05, 0x01, 0x00, 0x00, 0x01, 0x00]

private def scenario : IO (Option String) := do
  let peer ← TlsTailPeer.start
  try
    let outcome ← tryIO
      (start
        { host := "127.0.0.1"
          port := peer.port
          connectTimeoutMs := 3000
          tls := some {} })
    match outcome with
    | .error failure => return some s!"start raised {failure} instead of returning"
    | .ok (.ok client) => do
      let _ ← client.close
      return some "start succeeded despite the plaintext suffix after INFO"
    | .ok (.error error) =>
      match error with
      | .transport message =>
        if !(message.contains "after its INFO line" && message.contains "refused") then
          return some
            s!"start reported {repr message}, not the explicit pre-TLS tail diagnostic"
      | _ =>
        return some
          s!"start reported {error} ({repr error}), not ClientError.transport with the \
             pre-TLS tail diagnostic"
    -- Both detectors get their positive controls from separate control
    -- sockets before the target's absences are read.
    sendControlBytes peer.port clientHelloControl
    sendControlBytes peer.port "CONNECT {\"tls_required\":false}\r\n".toUTF8
    if !(← pollUntil ((← IO.monoMsNow) + 2000) (do return (← peer.controlHello.get))) then
      return some
        "the TLS-record detector did not recognize its positive control, so the target's \
         absence is not evidence"
    if !(← pollUntil ((← IO.monoMsNow) + 2000)
          (do return (← peer.controlConnect.get).isSome)) then
      return some
        "the CONNECT detector did not recognize its positive control, so the target's \
         absence is not evidence"
    let target ← peer.targetBytes.get
    if looksLikeClientHello target then
      return some
        "the target connection sent a TLS ClientHello after the tail refusal, so the suffix \
         may have been reinterpreted as ciphertext"
    if (findConnect target).isSome then
      return some "the target connection sent a CONNECT after the tail refusal"
    return none
  finally
    peer.stop

def main : IO UInt32 := do
  match ← tryIO scenario with
  | .ok none => report scenarioName none
  | .ok (some detail) => report scenarioName (some detail)
  | .error failure => report scenarioName (some s!"the scenario could not run: {failure}")
