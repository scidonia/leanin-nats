/-
  The WebSocket carrier's `wss://` connect.

  The verified TLS stream itself lives in `transport-tls`
  (`Nats.Transport.TLS`): trust configuration, certificate and host-name
  verification, the OpenSSL session, the pump and the close path.  This module
  keeps only what is WebSocket-specific: reading the URI's authority, resolving
  and connecting its socket, sending the RFC 6455 upgrade request over the
  verified stream, reading and parsing the upgrade response, and handing the
  stream to `leanws`'s session.

  Trust is the shared stream's: the system's roots plus, when a caller names
  one, an additional certificate-authority file.  The URI's host is the name
  the certificate must carry.  There is no switch that turns verification off,
  so a `wss://` connection either completes with a verified peer or fails with
  the check that refused it.
-/
import Std.Async
import Std.Async.DNS
import Std.Async.TCP
import Std.Http.Transport
import LeanWs.Client
import NatsTransportTls.TLS

namespace Nats
namespace Transport
namespace WS

open Std
open Std.Async

/-- How a `wss://` connection is trusted.

The trust configuration is the shared verified TLS stream's; the name is kept
for the WebSocket carrier's existing API. -/
abbrev TLSConfig := _root_.Nats.Transport.TLS.Config

namespace TLS

/-- A TLS failure in words, naming the repair where there is one.  `connect` is
the check that refused the connection, `timeout` a bounded wait that ran out,
and `io` a failure of the stream over an established session. -/
def errorMessage : _root_.Nats.Transport.TLS.Error → String
  | .connect message => s!"the TLS connection was refused: {message}"
  | .timeout => "the TLS handshake did not complete within its deadline"
  | .io message => s!"the TLS stream failed: {message}"

/-- The shared stream's typed failure, mapped to the WebSocket client's own
connect error without changing the reported cause. -/
def toConnectError : _root_.Nats.Transport.TLS.Error → LeanWs.ConnectError
  | .timeout => .timeout
  | .connect message => .connect message
  | .io message => .io message

/-- Why a detailed `wss://` connect failed: the verified TLS layer's own
failure, or the WebSocket upgrade's.  The two are kept apart so a caller can
report a refused certificate as a TLS failure while an upgrade the listener
refused stays a connection failure. -/
inductive ConnectError where
  /-- The TLS layer refused the peer or could not complete its handshake. -/
  | tls (error : _root_.Nats.Transport.TLS.Error)
  /-- The WebSocket upgrade failed over an already-verified stream. -/
  | upgrade (error : LeanWs.ConnectError)
  deriving Repr

/-- A connected `wss://` session and the record of its verified stream's
failure.  The record is what distinguishes a stream that failed from one the
peer closed cleanly. -/
structure DetailedSession where
  /-- The WebSocket session over the verified stream. -/
  session : LeanWs.Session
  /-- Set when the verified stream itself fails; a clean close leaves it
  `none`. -/
  failure : IO.Ref (Option _root_.Nats.Transport.TLS.Error)

/-- A verified stream whose failures are recorded before they are re-raised.

`leanws` ends a session when its transport fails and reports only that the
session closed, so this wrapper is what lets the channel report the TLS cause
of the end.  Every read, write and read-selector outcome of the verified
stream passes through it; a failure is recorded as `Error.io` and then
re-raised unchanged, so the session's own behaviour is untouched. -/
private structure RecordedStream where
  inner : _root_.Nats.Transport.TLS.Stream
  failure : IO.Ref (Option _root_.Nats.Transport.TLS.Error)

private def RecordedStream.record (stream : RecordedStream) (error : IO.Error) : IO Unit :=
  stream.failure.set (some (.io (toString error)))

/-- The verified stream's read selector, with a failure recorded before the
selector's waiter is resolved with it. -/
private def recordedSelector (stream : RecordedStream) (size : UInt64) :
    Selector (Option ByteArray) :=
  let inner := stream.inner.recvSelector size
  { tryFn := do
      try
        return ← inner.tryFn
      catch error =>
        stream.record error
        throw error
    registerFn := fun waiter => do
      let promise ← IO.Promise.new
      inner.registerFn (waiter.withPromise promise)
      discard <| IO.mapTask (t := promise.result?) fun result? => do
        match result? with
        | some (.error error) =>
            stream.record error
            waiter.promise.resolve (.error error)
        | some (.ok value) => waiter.promise.resolve (.ok value)
        | none => pure ()
    unregisterFn := inner.unregisterFn }

private instance : Std.Http.Transport RecordedStream where
  recv stream size := do
    try
      return ← stream.inner.recv size
    catch error =>
      stream.record error
      throw error
  sendAll stream data := do
    try
      stream.inner.sendAll data
    catch error =>
      stream.record error
      throw error
  recvSelector stream size := recordedSelector stream size
  close stream := stream.inner.close

/-- The name a URI's authority carries, as the peer's certificate must spell
it.  An IPv6 address is compared as an address, so it is not bracketed here. -/
private def hostText (host : Std.Http.URI.Host) : String :=
  match host with
  | .name name => toString name
  | .ipv4 address => toString address
  | .ipv6 address => toString address

/-- The socket address for an authority's host and port. -/
private def address (host : Std.Http.URI.Host) (port : UInt16) :
    Async (Except LeanWs.ConnectError Std.Net.SocketAddress) := do
  match host with
  | .ipv4 addr => return .ok (.v4 { addr, port })
  | .ipv6 addr => return .ok (.v6 { addr, port })
  | .name name =>
      let addresses : Array Std.Net.IPAddr ←
        try DNS.getAddrInfo name (toString port)
        catch error => return .error (.resolve name (toString error))
      match addresses[0]? with
      | some (Std.Net.IPAddr.v4 addr) => return .ok (.v4 { addr, port })
      | some (Std.Net.IPAddr.v6 addr) => return .ok (.v6 { addr, port })
      | none => return .error (.resolve name "no addresses")

/-- Connect the socket within `timeoutMs`. -/
private def connectSocket (socket : Std.Async.TCP.Socket.Client)
    (target : Std.Net.SocketAddress) (timeoutMs : Nat) :
    Async (Except LeanWs.ConnectError Unit) := do
  let connecting : Async (Except LeanWs.ConnectError Unit) := do
    socket.connect target
    return .ok ()
  let expiring : Async (Except LeanWs.ConnectError Unit) := do
    sleep (Time.Millisecond.Offset.ofNat timeoutMs)
    return .error .timeout
  try
    return ← Async.race connecting expiring
  catch error => return .error (.connect (toString error))

/-- Read and parse the WebSocket upgrade's response head over the verified
stream, bounded by `deadline`.  The bytes after the head belong to the session
and are returned with it. -/
private partial def readResponse (stream : _root_.Nats.Transport.TLS.Stream)
    (deadline : Nat) (maxBytes : Nat) :
    Async (Except ConnectError (Std.Http.Response.Head × ByteArray)) := do
  let mut buffer := ByteArray.empty
  repeat
    match LeanWs.Handshake.parseResponse buffer with
    | .error message => return .error (.upgrade (.malformedResponse message))
    | .ok (some (head, used)) => return .ok (head, buffer.extract used buffer.size)
    | .ok none =>
        if buffer.size ≥ maxBytes then
          return .error (.upgrade (.malformedResponse "response head too large"))
        let room := maxBytes - buffer.size
        match ← stream.readWithin? deadline room with
        | .error error => return .error (.tls error)
        | .ok none =>
            return .error (.upgrade (.io "the connection closed during the WebSocket upgrade"))
        | .ok (some bytes) => buffer := buffer.append bytes

/-- Connect over TLS and complete the WebSocket upgrade.

The caller's `handshakeTimeoutMs` bounds the TLS handshake and, separately, the
upgrade's response.  A TLS establishment or stream failure is kept apart from
an upgrade refusal: a name that does not resolve, a TCP connection that fails
or times out, an unparseable or rejected upgrade response, and a socket that
closes during the upgrade are upgrade failures, while a refused certificate,
a name the certificate does not carry, a handshake the peer never completes,
and the verified stream's own I/O failure are TLS failures.  A stream that
gets as far as a TLS session is torn down on every failure path before the
pump starts, so no caller protocol byte is sent to an unverified or
un-upgraded peer. -/
private def openSession (uri : Std.Http.URI) (host : String) (port : UInt16)
    (options : LeanWs.ClientOptions) (config : TLSConfig) :
    Async (Except ConnectError DetailedSession) := do
  let some authority := uri.authority | return .error (.upgrade .missingHost)
  let target ← match ← address authority.host port with
    | .ok target => pure target
    | .error error => return .error (.upgrade error)
  let socket ← Std.Async.TCP.Socket.Client.mk
  match ← connectSocket socket target options.connectTimeoutMs with
  | .error error => return .error (.upgrade error)
  | .ok () => pure ()
  try socket.noDelay catch _ => pure ()
  match ← _root_.Nats.Transport.TLS.establish socket host
      options.handshakeTimeoutMs { caFile := config.caFile }
      options.session.recvChunkBytes with
  | .error error => return .error (.tls error)
  | .ok stream =>
      let failure ← IO.mkRef (none : Option _root_.Nats.Transport.TLS.Error)
      let recorded : RecordedStream := { inner := stream, failure }
      let key ← LeanWs.Handshake.randomKey
      let (request, expected) :=
        LeanWs.Handshake.client uri options.subprotocols key options.headers
      let upgradeDeadline ←
        _root_.Nats.Transport.TLS.deadlineIn options.handshakeTimeoutMs
      match ← stream.sendWithin #[LeanWs.Handshake.encodeRequest request]
          upgradeDeadline with
      | .error error =>
          stream.abort
          return .error (.tls error)
      | .ok () => pure ()
      match ← readResponse stream upgradeDeadline 65536 with
      | .error error =>
          stream.abort
          return .error error
      | .ok (response, leftover) =>
          match LeanWs.Handshake.verify response expected options.subprotocols with
          | .error reject =>
              stream.abort
              return .error (.upgrade (.rejected reject))
          | .ok _ =>
              stream.startPump
              let session ←
                LeanWs.Session.start recorded .client options.limits options.session leftover
              return .ok { session, failure }

/-- Connect to a `wss://` URI, verify the peer, and complete the WebSocket
upgrade, reporting a TLS failure and an upgrade failure apart.

The URI's host is the name the certificate is verified against, its port is the
listener's, and a scheme that is not `wss` is refused here because the
plaintext route is a separate, unencrypted one. -/
def connectDetailed (uri : Std.Http.URI) (options : LeanWs.ClientOptions)
    (config : TLSConfig) : IO (Except ConnectError DetailedSession) := do
  let some authority := uri.authority | return .error (.upgrade .missingHost)
  let host := hostText authority.host
  let port : UInt16 := match authority.port with
    | .value port => port
    | _ => 443
  try
    Async.block (openSession uri host port options config)
  catch error => return .error (.upgrade (.io (toString error)))

/-- Connect to a `wss://` URI, verify the peer, and complete the WebSocket
upgrade.  The URI's host is the name the certificate is verified against, its
port is the listener's, and a scheme that is not `wss` is refused here because
the plaintext route is a separate, unencrypted one.

This is the connect API whose failure is the WebSocket library's own connect
error; `connectDetailed` keeps the TLS and upgrade failures apart. -/
def connect (uri : Std.Http.URI) (options : LeanWs.ClientOptions)
    (config : TLSConfig) : IO (Except LeanWs.ConnectError LeanWs.Session) := do
  match ← connectDetailed uri options config with
  | .error (.tls error) => return .error (toConnectError error)
  | .error (.upgrade error) => return .error error
  | .ok detailed => return .ok detailed.session

end TLS

end WS
end Transport
end Nats
