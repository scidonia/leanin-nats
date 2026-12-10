/-
  The WebSocket carrier's `wss://` trust configuration and typed TLS failure.

  The verified TLS session itself now belongs to the shared WebSocket client
  (`websocket-std`): it establishes the session through the pinned TLS bridge,
  verifies the peer's certificate chain and host name before the upgrade is
  sent, and reports a refusal with the check that refused it.  This module keeps
  what the carrier's own API names: the caller's trust configuration and the
  three TLS failure categories a `Nats.Transport.WS` caller already
  distinguishes.

  The categories are preserved, not the previous package's error value: a
  setup or handshake refusal is `connect`, a bounded wait that ran out is
  `timeout`, and a failure of the stream over an established session is `io`.
  The pinned bridge reports its refusals as constructor tags, so the wording
  below is this package's and keeps the diagnostics the WSS contracts assert.

  Trust is the carrier's: the platform roots plus, when a caller names one, an
  additional certificate-authority file.  The URI's host is the name the
  certificate must carry.  There is no switch that turns verification off, so a
  `wss://` connection either completes with a verified peer or fails with the
  check that refused it.
-/
import Tls.Config

namespace Nats
namespace Transport
namespace WS

/-- How a `wss://` connection is trusted.

`caFile` names a PEM file added to the platform's certificate authorities, so a
private authority can vouch for a listener the platform does not know without
making any other listener untrusted.  The shared WebSocket client performs the
verification; `none` trusts the platform roots alone. -/
structure TLSConfig where
  /-- An additional PEM certificate-authority bundle. -/
  caFile : Option System.FilePath := none
  deriving Inhabited

namespace TLS

/-- Why a TLS connection, or the stream over it, failed.

The distinctions are kept because a caller reports them differently: a refused
certificate is not retried, while a listener that is not up yet is.  `connect`
is the check that refused the connection or a handshake refusal, `timeout` a
bounded wait that ran out, and `io` a failure of the stream over an established
session. -/
inductive Error where
  /-- The handshake could not complete or the peer was refused. -/
  | connect (message : String)
  /-- A bounded wait ran out. -/
  | timeout
  /-- The stream's transport or record layer failed. -/
  | io (message : String)
  deriving Repr, BEq, DecidableEq

/-- A TLS failure in words, naming the repair where there is one. -/
def errorMessage : Error → String
  | .connect message => s!"the TLS connection was refused: {message}"
  | .timeout => "the TLS handshake did not complete within its deadline"
  | .io message => s!"the TLS stream failed: {message}"

/-- The pinned bridge's refusal, mapped to this carrier's TLS categories.

A chain that did not verify, a certificate that does not name the configured
host, a trust file that would not load, a protocol-version refusal and a
handshake refusal are connection refusals.  A transport that ended without the
peer's `close_notify`, a record-layer failure, and a native allocation failure
are stream failures.  The client-identity refusals — a certificate or key that
would not load, a key that does not match its certificate, and a peer that
required an identity the session did not present — happen before a verified
connection is established, so they are connection refusals too.  The wording
of the two certificate checks is the diagnostic the WSS contracts assert, so it
is stated here rather than left to the bridge's constructor names. -/
def ofCarrier : _root_.Tls.Error → Error
  | .untrustedCa => .connect "the server's certificate chain did not verify"
  | .hostnameMismatch =>
      .connect "the server's certificate does not match the configured host name"
  | .caFile =>
      .connect "the configured certificate-authority file could not be loaded"
  | .protocolVersion => .connect "the peer does not speak TLS 1.2 or later"
  | .truncated =>
      .io "the TLS stream ended without the peer's close_notify"
  | .record => .io "the TLS record layer failed"
  | .allocation => .io "the TLS session state could not be allocated"
  | .setup => .connect "the TLS session configuration was refused"
  | .handshake => .connect "the TLS handshake failed"
  | .clientCertificate =>
      .connect "the configured client certificate could not be loaded"
  | .clientKey =>
      .connect "the configured client private key could not be loaded"
  | .clientKeyCheck =>
      .connect "the configured client private key does not match the client certificate"
  | .clientIdentityRequired =>
      .connect "the server required a client identity the session did not present"

end TLS

end WS
end Transport
end Nats
