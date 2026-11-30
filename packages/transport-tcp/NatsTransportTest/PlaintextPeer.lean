/-
  A local peer for the plaintext-default check.

  The check that omitting `Config.tls` keeps the plaintext carrier needs a
  listener that records the client's own `CONNECT`, not a broker whose traces
  would have to be interpreted.  This peer binds loopback on a port the OS
  chooses (and never the protocol default 4222), sends one plaintext `INFO`,
  and reads the client's lines until the `CONNECT` arrives.  The options object
  is parsed with `Nats.Info.parse`, the same parser the core uses for a
  greeting, so the check reads `tls_required` from the field itself rather than
  matching text.

  The peer exists only while the check runs.  The public TCP server type has no
  close operation, so `stop` releases the listener's blocking accept through
  the stop signal, waits for the accept task, and shuts the accepted connection
  down.  Nothing outside loopback is reached.
-/
import Nats.Info
import Std.Async
import Std.Async.Select
import Std.Async.TCP
import Std.Async.Timer
import Std.Sync.Channel

namespace Nats.Transport.TCP.Test

open Std
open Std.Async

/-- A loopback peer that greets once and records the client's parsed
`CONNECT`. -/
structure PlaintextPeer where
  /-- The loopback port the peer accepts on, which the check uses as the
  caller's configured port. -/
  port : UInt16
  /-- The parsed `CONNECT` options once one arrived, or the reason the peer
  could not produce them.  Closed after its one value. -/
  captured : Std.CloseableChannel.Sync (Except String Nats.Info.Info)
  /-- Withdraw a pending accept, release the dialogue, and wait for the accept
  task to finish.  Idempotent. -/
  stop : IO Unit

/-- The greeting the peer sends: plaintext, with the default payload limit and
no TLS demand. -/
private def greeting : String :=
  "INFO {\"max_payload\":1048576,\"tls_required\":false}\r\n"

/-- The address the peer binds: loopback, and a port the OS chooses. -/
private def loopback : Std.Net.SocketAddress :=
  .v4 { addr := Std.Net.IPv4Addr.ofParts 127 0 0 1, port := 0 }

/-- Bind until the OS-chosen port is not the protocol's default, so the check's
caller port cannot coincide with it.  An abandoned listener exists only for the
remainder of this process. -/
private partial def bindNonDefault (remaining : Nat) :
    IO (Std.Async.TCP.Socket.Server × UInt16) := do
  let server ← Std.Async.TCP.Socket.Server.mk
  server.bind loopback
  server.listen 8
  let bound ← server.getSockName
  let port :=
    match bound with
    | .v4 address => address.port
    | .v6 address => address.port
  if port == 4222 then
    if remaining == 0 then
      throw (IO.userError "the OS kept choosing the default port 4222 for the plaintext peer")
    else
      bindNonDefault (remaining - 1)
  else
    return (server, port)

/-- The first complete `CONNECT` line in `pending`, with the bytes of an
incomplete final line kept for the next read.

Every complete line before the last is examined; the last is the partial one
because its CRLF has not arrived.  The options object is parsed with
`Nats.Info.parse`, so the recorded value is the field the client declared. -/
private partial def readConnect (client : Std.Async.TCP.Socket.Client) (pending : String) :
    Async (Option (Except String Nats.Info.Info)) := do
  let lines := pending.splitOn "\r\n"
  let complete := lines.dropLast
  let incomplete := lines.getLastD ""
  match complete.findSome? (fun line => line.dropPrefix? "CONNECT ") with
  | some options =>
    match Nats.Info.parse options.toString.toUTF8 with
    | .ok info => return some (.ok info)
    | .error message =>
      return some (.error s!"the CONNECT options object did not parse: {message}")
  | none =>
    match ← client.recv? 65536 with
    | none => return none
    | some bytes =>
      if bytes.isEmpty then readConnect client incomplete
      else readConnect client (incomplete ++ (String.fromUTF8? bytes).getD "")

/-- Greet one accepted client, record its parsed `CONNECT`, then hold the
connection until the check stops the peer. -/
private def converse (client : Std.Async.TCP.Socket.Client)
    (captured : Std.CloseableChannel.Sync (Except String Nats.Info.Info))
    (stopping : Std.CloseableChannel.Sync Unit) : Async Unit := do
  client.send greeting.toUTF8
  let result ← readConnect client ""
  let outcome :=
    match result with
    | some parsed => parsed
    | none => .error "the client closed before sending its CONNECT"
  Std.CloseableChannel.Sync.send captured outcome
  Std.CloseableChannel.Sync.close captured
  let _ ← Std.CloseableChannel.Sync.recv stopping
  client.shutdown

/-- Bind a loopback listener on a non-default port, accept one client, and
record the `CONNECT` it sends. -/
def PlaintextPeer.start : IO PlaintextPeer := do
  let (server, port) ← bindNonDefault 10
  let captured ←
    (Std.CloseableChannel.new (capacity := none) :
      IO (Std.CloseableChannel.Sync (Except String Nats.Info.Info)))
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
        | some client => converse client captured stopping
    catch error =>
      Std.CloseableChannel.Sync.send captured
        (.error s!"the plaintext peer failed: {error}")
      Std.CloseableChannel.Sync.close captured
  let stop : IO Unit := do
    if ← stopped.get then
      return ()
    stopped.set true
    Std.CloseableChannel.Sync.close stopping
    let _ ← IO.wait task
    pure ()
  return { port, captured, stop }

/-- Wait at most `milliseconds` for the client's parsed `CONNECT`.  `none` means
the deadline elapsed or the peer released before a value arrived. -/
def PlaintextPeer.connectWithin (peer : PlaintextPeer) (milliseconds : Nat) :
    IO (Option (Except String Nats.Info.Info)) :=
  Async.block do
    let arriving : Selectable (Option (Except String Nats.Info.Info)) :=
      { selector := Std.CloseableChannel.recvSelector peer.captured
        cont := fun result => pure result }
    let expiring : Selectable (Option (Except String Nats.Info.Info)) :=
      { selector := ← Selector.sleep (Time.Millisecond.Offset.ofNat milliseconds)
        cont := fun () => pure none }
    Selectable.one #[arriving, expiring]

end Nats.Transport.TCP.Test
