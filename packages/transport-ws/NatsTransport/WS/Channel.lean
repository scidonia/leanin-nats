/-
  The WebSocket channel a transport reads and writes.

  A NATS-over-WebSocket connection is the NATS byte stream carried inside
  RFC 6455 binary messages.  This module owns that outer layer: it completes the
  upgrade with `leanws`'s client (which masks every outbound frame), hands each
  binary message's payload to the caller, sends each buffer as one binary
  message, and closes the session.  The inner layer — the greeting, `CONNECT`,
  `PING`/`PONG`, subscriptions and the rest — is the core's, so this module
  never looks at the bytes it carries.

  The carrier runs over `ws://` or `wss://`.  A plaintext connection is
  `leanws`'s client unchanged: the upgrade's TLS is left to whatever sits in
  front of the server, and `nats-server`'s WebSocket listener is used with
  `no_tls: true`, a development setting.  A `wss://` connection is completed
  through `NatsTransport.WS.TLS`: the socket first carries an OpenSSL handshake
  that verifies the peer's certificate chain against the system roots (or, when
  those cannot be loaded, against a certificate-authority file the caller
  supplies) and verifies the certificate against the URI's host, and only then
  does the upgrade run over that verified stream.  There is no insecure mode,
  so a `wss://` connection either has a verified peer or fails.

  A text frame is not a NATS byte stream.  `read?` reports it as a failure
  instead of re-encoding it, because a text payload the peer chose to send as
  UTF-8 is not necessarily the bytes it meant the client to parse, and silently
  converting it would hide that mismatch.
-/
import LeanWs
import Std.Http
import Std.Sync.Mutex
import NatsTransport.WS.TLS

namespace Nats
namespace Transport
namespace WS

open Std
open Std.Async

/-- One open connection: the protocol session and the shutdown bookkeeping.

The session is a `leanws` client session, so every frame this side sends is
masked and the peer's frames are unmasked as the RFC requires. -/
structure Channel where
  private mk ::
  /-- The WebSocket session, in the client role. -/
  session : LeanWs.Session
  /-- Whether the shutdown has already been requested. -/
  closed : Std.Mutex Bool
  /-- The verified stream's recorded failure, when this channel runs over TLS.
  A plaintext channel has no such stream and leaves this `none`. -/
  tlsFailure : Option (IO.Ref (Option Nats.Transport.TLS.Error)) := none

/-- Why a detailed channel connect failed: the verified TLS layer's own
failure, or the WebSocket upgrade's.  The two are kept apart so a caller can
report a refused certificate as a TLS failure while an upgrade the listener
refused stays a connection failure. -/
inductive ConnectFailure where
  /-- The TLS layer refused the peer or could not complete its handshake. -/
  | tls (error : Nats.Transport.TLS.Error)
  /-- The WebSocket upgrade failed. -/
  | upgrade (error : LeanWs.ConnectError)
  deriving Repr

/-- Why a channel operation failed: the verified TLS stream's own failure, or
the WebSocket layer's.  The distinction is kept so a client reports a TLS
stream failure as a TLS error and a WebSocket failure as a transport error. -/
inductive ChannelFailure where
  /-- The verified TLS stream failed. -/
  | tls (error : Nats.Transport.TLS.Error)
  /-- The WebSocket session or channel failed. -/
  | transport (message : String)
  deriving Repr

/-- A channel failure in words. -/
def ChannelFailure.message : ChannelFailure → String
  | .tls error => Nats.Transport.WS.TLS.errorMessage error
  | .transport message => message

/-- Connect to `uri` and complete the WebSocket upgrade, keeping a verified TLS
failure and a WebSocket upgrade failure apart.

`ws://` is the plaintext carrier, so its only failure is the upgrade's.  A
`wss://` connection's TLS establishment, handshake and upgrade-response stream
failures are `tls`; a URI that does not resolve, a refused TCP connection, an
unparseable or rejected upgrade, and a socket that closes during the upgrade
are `upgrade`.  The ordinary `Channel.connect` reports both through the
WebSocket library's own connect error. -/
def Channel.connectDetailed (uri : Std.Http.URI) (options : LeanWs.ClientOptions := {})
    (tls : TLSConfig := {}) : IO (Except ConnectFailure Channel) := do
  match uri.scheme.val with
  | "wss" =>
    match ← TLS.connectDetailed uri options tls with
    | .error (.tls error) => return .error (.tls error)
    | .error (.upgrade error) => return .error (.upgrade error)
    | .ok detailed =>
      let closed ← Std.Mutex.new false
      return .ok { session := detailed.session, closed, tlsFailure := some detailed.failure }
  | _ =>
    match ← Async.block (LeanWs.Client.connectDetailed uri options) with
    | .error error => return .error (.upgrade error)
    | .ok connection =>
      let closed ← Std.Mutex.new false
      return .ok { session := connection.session, closed }

/-- Connect to `uri` and complete the WebSocket upgrade.

`ws://` is the plaintext carrier: `options` is `leanws`'s client configuration,
carrying the upgrade's own timeouts, the session limits, and any extra request
headers.  A URI that is not `ws://`, a server that refuses the upgrade, and a
socket that never answers are the library's typed failures, returned as they
are so the caller's diagnostic names the actual cause.

`wss://` is the same upgrade over a verified TLS connection: `tls` names an
optional certificate-authority file.  It is added to the system roots; when the
system roots cannot be loaded, a file that loads is the trust anchor on its
own, and with no usable file the connection fails.  The URI's host is the name
the peer's certificate must carry, and the handshake is bounded by `options`'s
timeouts.  A certificate the trust store refuses, a certificate that does not
carry the host's name, and a handshake the peer never completes are reported
with the check that refused them; no configuration makes the connection skip
them. -/
def Channel.connect (uri : Std.Http.URI) (options : LeanWs.ClientOptions := {})
    (tls : TLSConfig := {}) : IO (Except LeanWs.ConnectError Channel) := do
  match ← Channel.connectDetailed uri options tls with
  | .ok channel => return .ok channel
  | .error (.tls error) => return .error (TLS.toConnectError error)
  | .error (.upgrade error) => return .error error

/-- The verified stream's recorded failure, when this channel runs over TLS. -/
private def Channel.recordedFailure (channel : Channel) :
    IO (Option Nats.Transport.TLS.Error) := do
  match channel.tlsFailure with
  | some failure => failure.get
  | none => return none

/-- Run an action and keep its error as a value.

The channel decides what a failed read or write means at the transport
boundary, so it reads the failure rather than letting the exception unwind
past the session state it has to classify. -/
private def attempted (action : IO α) : IO (Except IO.Error α) :=
  try
    return .ok (← action)
  catch error => return .error error

/-- Read one WebSocket message's payload, keeping a verified TLS stream's own
failure apart from the WebSocket layer's.

A binary message is the NATS byte stream.  `none` means the session has closed
cleanly and the messages already received have been taken; a session that
ended because its verified stream failed reports that failure instead, so the
caller can end with the TLS cause rather than a plain close.  A text message is
the WebSocket layer's failure, not a TLS one: NATS has no UTF-8 payload rule,
and the caller ends the client with it. -/
def Channel.readDetailed? (channel : Channel) :
    IO (Except ChannelFailure (Option ByteArray)) := do
  match ← attempted (Async.block (LeanWs.Session.recv channel.session)) with
  | .error error =>
    match ← channel.recordedFailure with
    | some failure => return .error (.tls failure)
    | none => return .error (.transport (toString error))
  | .ok none =>
    match ← channel.recordedFailure with
    | some failure => return .error (.tls failure)
    | none => return .ok none
  | .ok (some (.binary bytes)) => return .ok (some bytes)
  | .ok (some (.text text)) =>
    let preview := String.ofList (text.toList.take 40)
    return .error (.transport
      s!"the server sent a text frame ({text.utf8ByteSize} bytes, starting {repr preview}), \
         which is not a NATS byte stream")

/-- Read one WebSocket message's payload.

A binary message is the NATS byte stream.  `none` means the session has closed
and the messages already received have been taken.  A text message is reported
as a transport failure rather than converted: NATS has no UTF-8 payload rule,
and the caller ends the client with this failure. -/
def Channel.read? (channel : Channel) : IO (Except String (Option ByteArray)) := do
  match ← Channel.readDetailed? channel with
  | .ok result => return .ok result
  | .error failure => return .error (ChannelFailure.message failure)

/-- Send one NATS byte buffer as one binary WebSocket message, keeping a
verified TLS stream's own failure apart from the WebSocket layer's.

A session that has begun closing refuses the buffer, and a peer that has
stopped draining its queue does too; both are reported rather than retried,
because the transport cannot honestly claim the bytes were carried.  When the
session closed because its verified stream failed, that failure is reported
instead, so a write that fails under a TLS stream ends the client with the TLS
cause. -/
def Channel.writeDetailed (channel : Channel) (bytes : ByteArray) :
    IO (Except ChannelFailure Unit) := do
  match ← attempted (Async.block (LeanWs.Session.send channel.session (.binary bytes))) with
  | .ok (.ok ()) => return .ok ()
  | .ok (.error .closed) =>
    match ← channel.recordedFailure with
    | some failure => return .error (.tls failure)
    | none => return .error (.transport "the WebSocket session is closed")
  | .ok (.error .queueFull) =>
    return .error (.transport "the WebSocket session's send queue is full")
  | .error error =>
    match ← channel.recordedFailure with
    | some failure => return .error (.tls failure)
    | none => return .error (.transport (toString error))

/-- Send one NATS byte buffer as one binary WebSocket message.

A session that has begun closing refuses the buffer, and a peer that has
stopped draining its queue does too; both are reported rather than retried,
because the transport cannot honestly claim the bytes were carried. -/
def Channel.write (channel : Channel) (bytes : ByteArray) : IO (Except String Unit) := do
  match ← Channel.writeDetailed channel bytes with
  | .ok () => return .ok ()
  | .error failure => return .error (ChannelFailure.message failure)

/-- Close the connection: send the closing frame, wait for the peer's answer
bounded by the session's close timeout, and shut the transport down.

The first call closes; later calls are no-ops, so a caller's close racing the
read loop's end shuts the session down once. -/
def Channel.close (channel : Channel) : IO Unit := do
  let first ← channel.closed.atomically do
    let closed ← get
    if closed then
      return false
    else
      set true
      return true
  if first then
    Async.block (LeanWs.Session.close channel.session .normal "the client closed the connection")

end WS
end Transport
end Nats
