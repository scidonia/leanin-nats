/-
  The TCP byte channel a transport reads and writes.

  This is the piece of the package that owns a socket: it resolves a host and a
  port, connects, hands over whatever bytes a read returned, writes a buffer,
  and shuts the connection down.  A channel may also carry the shared verified
  TLS stream: a connection upgrades the same socket after reading the server's
  plaintext `INFO`, and from then on reads and writes plaintext through that
  stream.  The plaintext carrier leaves the stream `none` and behaves exactly
  as before.  It carries no protocol meaning — the frames
  and their order belong to the core, and the read loop and the effect executor
  belong to `Nats.Transport.TCP.Client`.  Keeping the split here is what lets a
  check drive the core from literal bytes without a socket, and what makes the
  runtime choice visible in one place: the channel is built on Lean's standard
  library asynchronous IO (`Std.Async`), whose socket operations are libuv
  requests exposed as promises.

  A read returns `none` at end of stream, which is the peer's close, and throws
  on a socket error; the caller decides what either means for the session.  One
  reader at a time may call `read?`, which is the underlying socket's own
  restriction, and it is the read loop that honours it.  Writes are serialized
  by the channel's own lock, so two callers' buffers can never interleave within
  a write even though their order is the effect executor's to decide.
-/
import Std.Async.Basic
import Std.Async.DNS
import Std.Async.Select
import Std.Async.TCP
import Std.Sync.Channel
import Std.Sync.Mutex
import Std.Async.Timer
import NatsTransportTls.TLS

namespace Nats
namespace Transport
namespace TCP

open Std
open Std.Async

/-- The host name a channel connects to could not be resolved to an address.

The failure is raised at the point of cause, carrying the host it names, so the
caller's diagnostic does not have to guess which input was wrong. -/
def unresolvedHost (host : String) : IO.Error :=
  IO.userError s!"cannot resolve {repr host} to a network address"

/-- A resolved address for `host` and `port`, preferring IPv4.

A literal address is parsed directly, so the common case does not consult a
resolver at all; anything else is looked up.  IPv4 is preferred because that is
the address family the repository's checks use and NATS servers listen on by
default, and the resolver's order is not something this client should depend
on. -/
def resolve (host : String) (port : UInt16) : IO Std.Net.SocketAddress := do
  match Std.Net.IPv4Addr.ofString host with
  | some addr => return .v4 { addr, port }
  | none =>
    match Std.Net.IPv6Addr.ofString host with
    | some addr => return .v6 { addr, port }
    | none =>
      let found ← Async.block (Async.DNS.getAddrInfo host (toString port))
      let asAddress : Std.Net.IPAddr → Std.Net.SocketAddress
        | .v4 addr => .v4 { addr, port }
        | .v6 addr => .v6 { addr, port }
      match found.toList.findSome? (fun addr =>
          match addr with
          | .v4 _ => some (asAddress addr)
          | .v6 _ => none) with
      | some address => return address
      | none =>
        match found.toList with
        | [] => throw (unresolvedHost host)
        | addr :: _ => return asAddress addr

/-- One connected TCP socket, with the read size a read asks for.

`readSize` is the largest buffer a single read may return; the caller hands the
bytes to the core, which keeps a split frame in its own buffer, so the size is
a throughput choice rather than a framing one.  `writeLock` serializes whole
writes, `closed` makes the shutdown idempotent, and `stopped` is the signal a
waiting read watches so that closing the channel wakes it instead of leaving it
parked on a socket that is going away.
-/
structure Channel where
  private mk ::
  /-- The underlying socket. -/
  socket : Async.TCP.Socket.Client
  /-- The maximum number of bytes one read returns. -/
  readSize : UInt64
  /-- Serializes whole writes. -/
  writeLock : Std.Mutex Unit
  /-- Whether the shutdown has already been requested. -/
  closed : Std.Mutex Bool
  /-- Closed when the channel is, so a pending read can stop waiting. -/
  stopped : Std.CloseableChannel.Sync Unit
  /-- The verified TLS stream when this channel was upgraded; `none` for the
  plaintext carrier. -/
  tls : Option Nats.Transport.TLS.Stream := none
  /-- Where the verified stream records its own failure, when this channel runs
  over TLS.  A plaintext channel has no such stream and leaves this `none`. -/
  tlsFailure : Option (IO.Ref (Option Nats.Transport.TLS.Error)) := none

/-- Connect to `host`:`port` and return the channel over the socket.

The socket is connected before the channel exists, so a caller never holds a
channel that is not connected.  `nodelay` is set because a NATS command is
usually one small write whose answer the client waits for, and Nagle's
algorithm would add a round trip's worth of delay to it. -/
def Channel.connect (host : String) (port : UInt16) (readSize : Nat := 65536) :
    IO Channel := do
  let address ← resolve host port
  let socket ← Async.TCP.Socket.Client.mk
  Async.block (Async.TCP.Socket.Client.connect socket address)
  Async.TCP.Socket.Client.noDelay socket
  let writeLock ← Std.Mutex.new ()
  let closed ← Std.Mutex.new false
  let stopped ← Std.CloseableChannel.Sync.new (capacity := none)
  return { socket, readSize := UInt64.ofNat readSize, writeLock, closed, stopped }

/-- The largest plaintext `INFO` greeting the client accepts, in bytes.

A greeting is one short line in every implemented server; a line that keeps
growing without its CRLF is refused here rather than buffered without a bound,
because the framing this client would have to trust is exactly what is missing. -/
def maxGreetingBytes : Nat := 65536

/-- The index just past the first CRLF in `bytes`, searching from `index`. -/
private partial def crlfEnd? (bytes : ByteArray) (index : Nat) : Option Nat :=
  if index + 1 ≥ bytes.size then
    none
  else if bytes.get! index == 13 && bytes.get! (index + 1) == 10 then
    some (index + 2)
  else
    crlfEnd? bytes (index + 1)

/-- One bounded read of the raw socket, before a TLS stream owns its read side.

`none` is the deadline elapsing and `some none` is the peer closing; the losing
side of the race is cancelled by the multiplexer, so a timed-out wait leaves no
receive behind to swallow the server's next bytes. -/
private def receiveWithin (channel : Channel) (deadline : Nat) (size : Nat) :
    IO (Option (Option ByteArray)) :=
  Async.block do
    let current ← Nats.Transport.TLS.nowMs
    if deadline ≤ current then
      return none
    else
      let arriving : Selectable (Option (Option ByteArray)) :=
        { selector := Async.TCP.Socket.Client.recvSelector channel.socket size.toUInt64
          cont := fun bytes => pure (some bytes) }
      let expiring : Selectable (Option (Option ByteArray)) :=
        { selector := ← Selector.sleep (Time.Millisecond.Offset.ofNat (deadline - current))
          cont := fun () => pure (Option.none : Option (Option ByteArray)) }
      Selectable.one #[arriving, expiring]

/-- Read the server's plaintext `INFO` greeting before any TLS handshake.

The greeting is one CRLF-terminated line, bounded by the absolute monotonic
`deadline` and by `maxGreetingBytes`.  The returned bytes include the CRLF the
core's `feed` expects.

A read may over-consume past the CRLF; those bytes are a plaintext tail the
server must not send before TLS, so they are refused with their size instead of
being discarded, handed to the TLS session as ciphertext, or left for a later
read.  A greeting that never completes, exceeds the bound, or ends at the peer's
close is refused with the reason. -/
def Channel.readGreeting (channel : Channel) (deadline : Nat) (budget : Nat) :
    IO (Except String ByteArray) := do
  let mut buffer := ByteArray.empty
  repeat
    match crlfEnd? buffer 0 with
    | some stop =>
        let tail := buffer.extract stop buffer.size
        if tail.isEmpty then
          return .ok (buffer.extract 0 stop)
        else
          return .error
            s!"the server sent {tail.size} byte(s) after its INFO line and before the TLS handshake; \
               those plaintext bytes are refused rather than treated as TLS"
    | none =>
        if buffer.size ≥ maxGreetingBytes then
          return .error
            s!"the server's INFO exceeded {maxGreetingBytes} bytes without a CRLF"
        else
          match ← receiveWithin channel deadline (maxGreetingBytes - buffer.size) with
          | none => return .error s!"the server did not send its INFO within {budget} ms"
          | some none => return .error "the server closed the connection before sending its INFO"
          | some (some bytes) => buffer := buffer ++ bytes

/-- Upgrade this channel's already-connected socket to verified TLS and start
the stream's pump, returning the channel the read loop and the effect executor
use from then on.

`host` is the name the server's certificate must carry and `timeoutMs` is the
remaining startup budget, so the handshake shares the greeting's deadline
instead of starting a second one.  `establish` shuts the socket down on every
failure, so a returned error leaves no TLS state behind and the caller must not
have sent, and must not send, a protocol byte. -/
def Channel.upgradeTls (channel : Channel) (host : String) (timeoutMs : Nat)
    (config : Nats.Transport.TLS.Config) :
    IO (Except Nats.Transport.TLS.Error Channel) := do
  match ← Async.block (Nats.Transport.TLS.establish channel.socket host timeoutMs config) with
  | .error error => return .error error
  | .ok stream =>
      let failure ← IO.mkRef (none : Option Nats.Transport.TLS.Error)
      stream.startPump
      return .ok { channel with tls := some stream, tlsFailure := some failure }

/-- The verified stream's recorded failure, when this channel runs over TLS.

A clean end of stream records nothing; a stream that failed records the shared
error category the client reports instead of a plain close. -/
def Channel.recordedTlsFailure (channel : Channel) :
    IO (Option Nats.Transport.TLS.Error) := do
  match channel.tlsFailure with
  | some failure => failure.get
  | none => return none

/-- Record a stream failure as the shared TLS I/O category before it is
re-raised, so the client can report the cause rather than a bare socket error. -/
private def Channel.recordTlsFailure (channel : Channel) (error : IO.Error) : IO Unit := do
  match channel.tlsFailure with
  | some failure => failure.set (some (.io (toString error)))
  | none => pure ()

/-- Read once from the channel: the bytes that arrived, or `none` at end of
stream or once the channel has been closed.

One reader at a time.  The bytes are the socket's own buffer and the core keeps
whatever frame they leave incomplete, so no read has to align with a frame.
Over TLS the read is the verified stream's plaintext, and a stream failure is
recorded as the shared TLS I/O category before it is raised.

The wait is a race between the transport and the channel's own close, so closing
the channel resolves the read rather than leaving it parked on a socket that is
being shut down.  The losing branch's cleanup is what cancels the receive, so no
byte is consumed after the close wins. -/
def Channel.read? (channel : Channel) : IO (Option ByteArray) :=
  match channel.tls with
  | none =>
    Async.block do
      let arriving : Selectable (Option ByteArray) :=
        { selector := Async.TCP.Socket.Client.recvSelector channel.socket channel.readSize
          cont := fun bytes => pure bytes }
      let stopping : Selectable (Option ByteArray) :=
        { selector := Std.CloseableChannel.recvSelector channel.stopped
          cont := fun _ => pure none }
      Selectable.one #[arriving, stopping]
  | some stream =>
    try
      Async.block do
        let arriving : Selectable (Option ByteArray) :=
          { selector := stream.recvSelector channel.readSize
            cont := fun bytes => pure bytes }
        let stopping : Selectable (Option ByteArray) :=
          { selector := Std.CloseableChannel.recvSelector channel.stopped
            cont := fun _ => pure none }
        Selectable.one #[arriving, stopping]
    catch error =>
      channel.recordTlsFailure error
      throw error

/-- Write one buffer, whole, before returning.

The write lock makes the buffer atomic with respect to other writers; the order
of two writes is the caller's, which for this package is the effect list's.  Over
TLS the buffer is encrypted and sent as one stream write under that same lock, so
records cannot interleave, and a stream failure is recorded as the shared TLS I/O
category before it is raised. -/
def Channel.write (channel : Channel) (bytes : ByteArray) : IO Unit :=
  channel.writeLock.atomically do
    match channel.tls with
    | none => Async.block (Async.TCP.Socket.Client.send channel.socket bytes)
    | some stream =>
      try
        Async.block (stream.sendAll #[bytes])
      catch error =>
        channel.recordTlsFailure error
        throw error

/-- Push the channel's buffered writes to the socket.

There is nothing to push: a write completes only after the socket accepted the
bytes, and the channel holds no userspace write buffer.  The function exists so
that a caller's write path has the shape a buffered channel would need, and so
that the protocol's own flush — a `PING` whose `PONG` the core records — is not
confused with it. -/
def Channel.flush (_channel : Channel) : IO Unit :=
  pure ()

/-- Shut the connection down.  The first call shuts it down; later calls are
no-ops.

A read that is already waiting is woken through the channel's own stop signal,
which makes its race resolve as end of stream and cancels the receive.
A shutdown alone leaves the outstanding receive parked, so the read loop would
never learn that the connection is over.  Over TLS the stream's own close sends
the peer's `close_notify` and shuts the socket down; over plaintext the socket's
write side is shut down.  A socket the peer has already closed may refuse the
shutdown; the caller's cause for the connection is the one to report then, so
the error is that caller's to handle rather than this function's to hide. -/
def Channel.close (channel : Channel) : IO Unit := do
  let first ← channel.closed.atomically do
    let closed ← get
    if closed then
      return false
    else
      set true
      return true
  if first then
    Std.CloseableChannel.Sync.close channel.stopped
    match channel.tls with
    | some stream => stream.close
    | none => Async.block (Async.TCP.Socket.Client.shutdown channel.socket)

end TCP
end Transport
end Nats
