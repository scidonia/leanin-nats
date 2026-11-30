/-
  A loopback TCP peer that accepts one TLS client, reads the start of its
  `ClientHello`, and then answers nothing.

  The `wss://` client's handshake deadline needs a peer that is a real
  establishable TCP endpoint yet never completes TLS.  This fixture binds
  `127.0.0.1` on a port the OS chooses, accepts the first connection, reads at
  least the five-byte TLS record header the client sends, and records those
  bytes.  From then on it sends no TLS record, not even an alert: the client's
  handshake runs out its own deadline while the connection stays open.

  The recorded header is the positive control for the stall: it is a TLS
  handshake record (`0x16`, version `0x03 0x01`..`0x03 0x04`) read from the
  same connection the client is waiting on, so a timeout caused by a listener
  that never accepted, or by a client that never began a handshake, is not
  mistaken for a stalled TLS handshake.

  Nothing outside loopback is reached.  The listener and the accepted
  connection exist only while the action runs.  The public TCP server type has
  no close operation, so `stop` releases the listener's one blocking operation
  instead: it closes the stop signal, which wins the accept race and withdraws
  the pending accept through the selector's own cancellation, then awaits the
  accept task and shuts down the accepted connection.
-/
import Std.Async
import Std.Async.TCP
import Std.Sync.Channel

namespace Nats.Transport.WS.Test.Contract

open Std
open Std.Async

/-- A loopback peer that accepts one TLS client and then withholds every server
byte. -/
structure TlsStallPeer where
  /-- The loopback port the peer accepts on. -/
  port : UInt16
  /-- The first TLS record header the client sent, once the peer read it. -/
  helloBytes : IO.Ref ByteArray
  /-- Resolves once the peer has read the client's TLS record header. -/
  helloSeen : IO.Promise Unit
  /-- Release the staller, withdraw a pending accept, and wait for the accept
  task to finish.  Idempotent. -/
  stop : IO Unit

/-- The address the peer binds: loopback, and a port the OS chooses. -/
private def loopback : Std.Net.SocketAddress :=
  .v4 { addr := Std.Net.IPv4Addr.ofParts 127 0 0 1, port := 0 }

/-- Read the client's TLS record header: the five bytes that establish it began
a TLS handshake, without waiting for the rest of the `ClientHello`. -/
private partial def readHello (client : Std.Async.TCP.Socket.Client) (buffer : ByteArray) :
    Async ByteArray := do
  if buffer.size ≥ 5 then
    return buffer
  else
    match ← client.recv? (UInt64.ofNat (5 - buffer.size)) with
    | some bytes =>
        if bytes.isEmpty then return buffer
        else readHello client (buffer ++ bytes)
    | none => return buffer

/-- The peer's dialogue after one connection is accepted: record its
`ClientHello` header, then hold the connection open and silent until the stop
signal is closed. -/
private def stall (client : Std.Async.TCP.Socket.Client) (helloBytes : IO.Ref ByteArray)
    (helloSeen : IO.Promise Unit) (stopping : Std.CloseableChannel.Sync Unit) : Async Unit := do
  let header ← readHello client ByteArray.empty
  helloBytes.set header
  IO.Promise.resolve () helloSeen
  let _ ← Std.CloseableChannel.Sync.recv stopping
  client.shutdown

/-- Bind a loopback listener, accept one TLS client, and withhold every server
byte until `stop`. -/
def TlsStallPeer.start : IO TlsStallPeer := do
  let server ← Std.Async.TCP.Socket.Server.mk
  server.bind loopback
  server.listen 8
  let bound ← server.getSockName
  let port :=
    match bound with
    | .v4 address => address.port
    | .v6 address => address.port
  let helloBytes ← IO.mkRef ByteArray.empty
  let helloSeen ← IO.Promise.new
  let stopping ←
    (Std.CloseableChannel.new (capacity := none) : IO (Std.CloseableChannel.Sync Unit))
  let stopped ← IO.mkRef false
  let task ← IO.asTask do
    try
      Async.block do
        let accepted : Selectable (Option Std.Async.TCP.Socket.Client) :=
          { selector := Std.Async.TCP.Socket.Server.acceptSelector server
            cont := fun client => pure (some client) }
        let released : Selectable (Option Std.Async.TCP.Socket.Client) :=
          { selector := Std.CloseableChannel.recvSelector stopping
            cont := fun _ => pure (none : Option Std.Async.TCP.Socket.Client) }
        match ← Selectable.one #[accepted, released] with
        | none => pure ()
        | some client => stall client helloBytes helloSeen stopping
    catch _ => pure ()
  let stop : IO Unit := do
    if ← stopped.get then
      return ()
    stopped.set true
    Std.CloseableChannel.Sync.close stopping
    let _ ← IO.wait task
    pure ()
  return { port, helloBytes, helloSeen, stop }

end Nats.Transport.WS.Test.Contract
