/-
  WSS4 — A `wss://` client reports the verified TLS layer's failures as typed
  client errors.

  Actor: a NATS application configured with the public `Nats.Transport.WS`
  client.
  Boundary: `Nats.Transport.WS.start` for a startup failure, and, after a
  successful start, the public `Client.waitClosedDetailed` for how the session
  ended.
  Given: local loopback peers only — a `nats-server` 2.15.3 TLS WebSocket
  listener with a temporary certificate authority and a certificate carrying
  only `subjectAltName=IP:127.0.0.1`, beside an unrelated authority, with a
  fresh listener created for each scenario that needs one; and a plain TCP
  peer that accepts one client, reads its `ClientHello` header, and answers
  nothing.
  Four named scenarios, each reported separately under its own name:

  WSS4a: an untrusted certificate chain makes `start` return
  `.error (.tls (.connect message))` and the message contains the chain
  refusal;
  WSS4b: a fresh trusted listener reached through `0.0.0.0` makes `start`
  return `.error (.tls (.connect message))` and the message contains the name
  refusal;
  WSS4c: a peer that stalls after the `ClientHello` makes `start` return
  `.error (.tls .timeout)`;
  WSS4d: after a successful public `start` against a valid listener, the
  fixture kills the broker with `SIGKILL` without a TLS `close_notify`, and the
  public `Client.waitClosedDetailed` returns `.some (.tls (.io message))`.

  Each scenario creates and cleans its own peer, and WSS4d's successful start is
  checked before the peer is terminated.  WSS4c's peer records the client's TLS
  handshake header, so its deadline is only accepted as the stalled handshake it
  names: a listener that accepted nothing, or a client that never began TLS,
  fails that scenario as a setup failure instead.
-/
import NatsTransport.WS.Client
import NatsTransportWsTest.Checks
import NatsTransportWsTest.ContractPeer
import NatsTransportWsTest.ContractWssPeer
import NatsTransportWsTest.ContractWssTlsErrorPeer

open Nats.Transport.WS
open Nats.Transport.WS.Test.Contract

/-- The chain refusal's wording, as the TLS layer reports it. -/
private def chainRefusal : String :=
  "the server's certificate chain did not verify"

/-- The name refusal's wording, as the TLS layer reports it. -/
private def nameRefusal : String :=
  "the server's certificate does not match"

/-- How long the stalled handshake may run before its deadline. -/
private def stalledHandshakeMs : Nat := 700

/-- How long the start-success case waits for the killed broker's end to be
observed.  It is a bound on the observation, not the deadline under test. -/
private def terminationWaitMs : Nat := 10000

/-- What one `start` call produced.  A raised exception is kept apart from a
returned error, because only a returned error can be the typed client error
this contract is about. -/
private inductive StartOutcome where
  /-- `start` returned a connected client. -/
  | started (client : Client)
  /-- `start` returned its typed error. -/
  | refused (error : ClientError)
  /-- The call raised instead of returning. -/
  | raised (message : String)

/-- Call the public `start` once and classify what it produced. -/
private def observeStart (config : Config) : IO StartOutcome := do
  try
    match ← start config with
    | .ok client => return .started client
    | .error error => return .refused error
  catch error => return .raised (toString error)

/-- A client error with both its words and its structure, so a failure's
explanation shows what was returned rather than only its text. -/
private def describe (error : ClientError) : String :=
  s!"{error} ({repr error})"

/-- Case 1 and case 2: `start` must return a typed TLS connect failure whose
diagnostic contains the certificate check that refused the peer.  A success, a
timeout, a TLS stream failure, a plain `connect` failure, and a raised
exception are each reported as their own failure. -/
private def expectTlsConnectRefusal (config : Config) (diagnostic : String) :
    IO (Option String) := do
  match ← observeStart config with
  | .started client => do
      let _ ← client.close
      pure (some "start succeeded, but this peer must be refused")
  | .refused (.tls (.connect message)) =>
      if message.contains diagnostic then
        pure none
      else
        pure (some
          s!"the TLS refusal was {repr message}, which does not contain {repr diagnostic}")
  | .refused error =>
      pure (some
        s!"start reported {describe error}, not ClientError.tls (ClientError.connect _) \
           whose diagnostic contains {repr diagnostic}")
  | .raised message =>
      pure (some s!"start raised {message} instead of returning its typed error")

/-- Case 3: `start` must report the stalled TLS handshake as a TLS deadline. -/
private def expectTlsTimeout (config : Config) : IO (Option String) := do
  match ← observeStart config with
  | .started client => do
      let _ ← client.close
      pure (some "start succeeded against a peer that never answers the TLS handshake")
  | .refused (.tls .timeout) => pure none
  | .refused error =>
      pure (some s!"start reported {describe error}, not ClientError.tls .timeout")
  | .raised message =>
      pure (some s!"start raised {message} instead of returning its typed error")

/-- Case 4: after a successful start, the killed peer's end must arrive as a
typed TLS stream failure.  The start's success is checked here, before the peer
is terminated, so a start that failed is reported as such rather than confused
with the end under test. -/
private def expectTlsIoEnd (broker : WssBroker) : IO (Option String) := do
  match ← observeStart
      { host := "127.0.0.1"
        scheme := .wss
        port := broker.port
        caFile := some broker.caFile
        connectTimeoutMs := 5000
        allowReconnect := false } with
  | .refused error =>
      pure (some s!"the client did not start against the valid listener: {describe error}")
  | .raised message =>
      pure (some s!"start raised {message} instead of returning")
  | .started client => do
      let waiting ← IO.asTask client.waitClosedDetailed
      broker.abruptStop
      match ← Nats.Transport.WS.Test.awaitWithin waiting terminationWaitMs with
      | none =>
          pure (some
            s!"the client did not report its end within {terminationWaitMs} ms of the peer's termination")
      | some (.error error) =>
          pure (some s!"waitClosedDetailed raised {error} instead of returning")
      | some (.ok none) =>
          pure (some "waitClosedDetailed returned none (a clean end), not a typed TLS failure")
      | some (.ok (some (.tls (.io message)))) =>
          if message.isEmpty then
            pure (some "waitClosedDetailed reported ClientError.tls (.io \"\"), an empty diagnostic")
          else
            pure none
      | some (.ok (some error)) =>
          pure (some
            s!"the end was {describe error}, not ClientError.tls (ClientError.io _)")

/-- Case 1: an untrusted certificate chain. -/
private def caseChain : IO (Option String) := do
  withWssBroker fun broker => do
    expectTlsConnectRefusal
      { host := "127.0.0.1"
        scheme := .wss
        port := broker.port
        caFile := some broker.otherCaFile
        connectTimeoutMs := 5000 }
      chainRefusal

/-- Case 2: a trusted chain at an address the certificate does not name.  The
listener binds `127.0.0.1`, and `0.0.0.0` reaches it while remaining an address
the certificate's `IP:127.0.0.1` subject alternative name does not carry. -/
private def caseName : IO (Option String) := do
  withWssBroker fun broker => do
    expectTlsConnectRefusal
      { host := "0.0.0.0"
        scheme := .wss
        port := broker.port
        caFile := some broker.caFile
        connectTimeoutMs := 5000 }
      nameRefusal

/-- Case 3: a peer that reads the `ClientHello` and withholds every server
byte.  Its recorded handshake header is a precondition: the deadline is only
this case's outcome if the connection really began TLS. -/
private def caseDeadline : IO (Option String) := do
  let peer ← TlsStallPeer.start
  try
    let outcome ← observeStart
      { host := "127.0.0.1"
        scheme := .wss
        port := peer.port
        connectTimeoutMs := stalledHandshakeMs }
    let helloSeen ← Nats.Transport.WS.Test.awaitPromise peer.helloSeen 2000
    let hello ← peer.helloBytes.get
    let helloIsHandshake :=
      hello.size ≥ 5 && hello.get! 0 == (0x16 : UInt8) &&
        hello.get! 1 == (0x03 : UInt8) &&
        (1 : UInt8) ≤ hello.get! 2 && hello.get! 2 ≤ (4 : UInt8)
    if !helloSeen || !helloIsHandshake then
      pure (some
        "the peer did not read a TLS handshake record (0x16 0x03 0x01..0x04) from the \
         client, so no stalled TLS handshake was exercised")
    else
      match outcome with
      | .started client => do
          let _ ← client.close
          pure (some "start succeeded against a peer that never answers the TLS handshake")
      | .refused (.tls .timeout) => pure none
      | .refused error =>
          pure (some s!"start reported {describe error}, not ClientError.tls .timeout")
      | .raised message =>
          pure (some s!"start raised {message} instead of returning its typed error")
  finally
    peer.stop

/-- Case 4: a successful start, then an abrupt peer termination. -/
private def caseTermination : IO (Option String) := do
  withWssBroker fun broker => expectTlsIoEnd broker

/-- Report one case's outcome under its own name. -/
private def reportCase (name : String) (action : IO (Option String)) : IO UInt32 := do
  match ← Nats.Transport.WS.Test.tryIO action with
  | .ok none => Nats.Transport.WS.Test.Contract.report name none
  | .ok (some detail) => Nats.Transport.WS.Test.Contract.report name (some detail)
  | .error failure =>
      Nats.Transport.WS.Test.Contract.report name
        (some s!"the case could not run: {failure}")

/-- Run the four cases, each against its own fresh peer, and return the
aggregate status: `0` only when every case held. -/
private def run : IO UInt32 := do
  let mut status : UInt32 := 0
  status := max status (← reportCase
    "WSS4a: an untrusted WSS certificate chain is reported as ClientError.tls with the chain refusal"
    caseChain)
  status := max status (← reportCase
    "WSS4b: a WSS certificate that does not name the configured host is reported as ClientError.tls with the name refusal"
    caseName)
  status := max status (← reportCase
    "WSS4c: a stalled WSS TLS handshake is reported as ClientError.tls timeout"
    caseDeadline)
  status := max status (← reportCase
    "WSS4d: a WSS stream cut without close_notify ends as ClientError.tls I/O"
    caseTermination)
  return status

/-- The contract's entry point. -/
def main : IO UInt32 :=
  try
    run
  catch error =>
    Nats.Transport.WS.Test.Contract.report
      "WSS4: typed TLS errors contract could not run" (some (toString error))
