/-
  WSS1 — Connecting over `wss://` verifies the peer's certificate and name.

  Actor: a NATS application using the public `Nats.Transport.WS.Channel.connect`.
  Boundary: `Channel.connect`, the connection API.
  Given: a loopback `nats-server` 2.15.3 TLS WebSocket listener whose
  certificate is signed by a temporary authority and carries only
  `subjectAltName=IP:127.0.0.1`, beside a second temporary authority that has
  signed nothing the listener presents.
  When: the application connects with a `wss://` URI naming the listener —
  `127.0.0.1` when the certificate must match, and an address its subject
  alternative name does not carry when it must not — with `SSL_CERT_FILE` set
  explicitly to the path each case names, and `SSL_CERT_DIR` also set where the
  case makes both default paths unusable.
  Then: one vector of six outcomes holds — a certificate trusted through the
  default path and matching the configured name connects; a distinct authority
  supplied by `caFile` connects while the default path names an authority that
  does not vouch for the listener; with no `caFile` and both default paths
  naming nothing, the refusal is the chain check; the same unusable default
  paths still connect through a valid `caFile`; an unknown issuer is refused by
  the chain check; and a trusted certificate at an address its subject
  alternative name does not carry is refused by the name check.  A successful
  connection is closed, and a refusal is the typed connect error naming that
  check rather than a crash, a timeout, or a transport failure.

  The check drives only `Channel.connect` and the fixture's listener.  Each
  vector entry reports its own observed outcome, so a run that fails says
  which of the six did not hold and what the connection reported instead.
-/
import NatsTransportWs
import NatsTransportWsTest.ContractPeer
import NatsTransportWsTest.ContractWssPeer
import Std.Async.System

open Nats.Transport.WS
open Nats.Transport.WS.Test.Contract

/-- The property this check states, as the line a run reports. -/
private def checkName : String :=
  "Channel.connect verifies a wss peer through the default roots or caFile, \
   and refuses an unknown issuer or a mismatched certificate name"

/-- The timeouts every connection attempt here is bounded by. -/
private def options : LeanWs.ClientOptions :=
  { connectTimeoutMs := 5000, handshakeTimeoutMs := 5000 }

/-- The address a mismatch case connects to.

The listener binds `127.0.0.1`, and a client resolving `localhost` takes `::1`
first on a dual-stack host, so a `localhost` attempt can be refused by the
socket before any certificate is seen.  The unspecified IPv4 address is approved
for this Linux-only loopback fixture only: it reaches the loopback listener
while remaining an address the certificate's `IP:127.0.0.1` subject alternative
name does not match. -/
private def mismatchedHost : String := "0.0.0.0"

/-- What one connection attempt produced. -/
private inductive Observed where
  /-- The connection API returned a channel. -/
  | connected (channel : Channel)
  /-- The connection API returned its typed connect error. -/
  | refused (error : LeanWs.ConnectError)
  /-- The attempt raised instead of returning. -/
  | crashed (message : String)
  /-- The check's own URI was not parseable. -/
  | unparseable (message : String)

/-- Put an environment variable back the way it was. -/
private def restoreEnv (name : String) (previous : Option String) : IO Unit :=
  match previous with
  | some value => Std.Async.System.setEnvVar name value
  | none => Std.Async.System.unsetEnvVar name

/-- Run one case with `SSL_CERT_FILE` set, and `SSL_CERT_DIR` set when the case
isolates default-path failure, restoring both afterwards.  Every case names a
certificate file explicitly, so a case never inherits whatever the invoking
shell happened to set. -/
private def withEnvironment (certFile : String) (certDir : Option String)
    (action : IO α) : IO α := do
  let previousFile ← Std.Async.System.getEnvVar "SSL_CERT_FILE"
  let previousDir ← Std.Async.System.getEnvVar "SSL_CERT_DIR"
  Std.Async.System.setEnvVar "SSL_CERT_FILE" certFile
  match certDir with
  | some dir => Std.Async.System.setEnvVar "SSL_CERT_DIR" dir
  | none => pure ()
  try
    action
  finally
    do
      restoreEnv "SSL_CERT_FILE" previousFile
      restoreEnv "SSL_CERT_DIR" previousDir

/-- Connect once and classify what the public API returned. -/
private def observe (url : String) (tls : TLSConfig) : IO Observed := do
  match Std.Http.URI.parse? url with
  | none => return .unparseable s!"{repr url} is not a parseable URI"
  | some uri =>
    try
      match ← Channel.connect uri options tls with
      | .ok channel => return .connected channel
      | .error error => return .refused error
    catch error => return .crashed (toString error)

/-- One accept case: the connection must return a channel with the listed trust
store, and that channel is closed. -/
private def expectConnect (label : String) (url : String) (tls : TLSConfig)
    (certFile : String) (certDir : Option String) : IO (Option String) := do
  match ← withEnvironment certFile certDir (observe url tls) with
  | .connected channel => do
    Channel.close channel
    pure none
  | .refused error => pure (some s!"{label}: the connection was refused with {error}")
  | .crashed message => pure (some s!"{label}: the attempt raised {message}")
  | .unparseable message => pure (some s!"{label}: {message}")

/-- One refusal case: the connection must return the typed connect error of the
certificate check named by `diagnostic`, and its message must contain that
check's wording.  A success, a timeout, another typed error, and a raised
exception are each reported as their own failure, because none of them is the
certificate refusal this case is about. -/
private def expectRefusal (label : String) (url : String) (certFile : String)
    (certDir : Option String) (diagnostic : String) : IO (Option String) := do
  match ← withEnvironment certFile certDir (observe url {}) with
  | .connected channel => do
    Channel.close channel
    pure (some s!"{label}: the connection succeeded, but the peer must be refused")
  | .refused .timeout =>
    pure (some s!"{label}: the attempt timed out instead of reporting a certificate refusal")
  | .refused (.connect message) =>
    if message.contains diagnostic then
      pure none
    else
      pure (some
        s!"{label}: the refusal was {repr message}, which does not contain {repr diagnostic}")
  | .refused error =>
    pure (some
      s!"{label}: the refusal was {error}, not the certificate check that must refuse it")
  | .crashed message =>
    pure (some s!"{label}: the attempt raised {message} instead of returning its typed error")
  | .unparseable message => pure (some s!"{label}: {message}")

/-- Run the check once and return the process status. -/
private def run : IO UInt32 := do
  withWssBroker fun broker => do
    let ca := toString broker.caFile
    let other := toString broker.otherCaFile
    let missing := toString broker.missingCaFile
    let missingDir := toString broker.missingCertDir
    let mismatchUrl := s!"wss://{mismatchedHost}:{broker.port}"
    let steps : Array (IO (Option String)) := #[
      expectConnect
        "a: a certificate trusted through the default path with the matching SAN connects"
        broker.url {} ca none,
      expectConnect
        "b: a distinct caFile authority connects while SSL_CERT_FILE names an unrelated authority"
        broker.url { caFile := some broker.caFile } other none,
      -- (c) and (d) share the same unusable default paths and vary only
      -- `caFile`.  The refusal (c) requires is observed at the handshake, so
      -- the check does not assert that loading the default paths reported
      -- failure.
      expectRefusal
        "c: with no caFile and unusable default paths the refusal is the chain check"
        broker.url missing (some missingDir)
        "the server's certificate chain did not verify",
      expectConnect
        "d: the same unusable default paths with a valid caFile connect"
        broker.url { caFile := some broker.caFile } missing (some missingDir),
      expectRefusal
        "e: an unknown issuer is refused by the chain check"
        broker.url other none
        "the server's certificate chain did not verify",
      expectRefusal
        "f: a trusted certificate at a mismatched address is refused by the name check"
        mismatchUrl ca none
        "the server's certificate does not match" ]
    let mut failures : Array String := #[]
    for step in steps do
      match ← step with
      | some detail => failures := failures.push detail
      | none => pure ()
    report checkName
      (if failures.isEmpty then none
       else some (String.intercalate "\n" failures.toList))

/-- The check's entry point. -/
def main : IO UInt32 :=
  try
    run
  catch error =>
    report checkName (some s!"the check could not run: {error}")
