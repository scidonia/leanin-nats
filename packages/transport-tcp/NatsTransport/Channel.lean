/-
  The TCP byte channel a transport reads and writes.

  This is the piece of the package that owns a socket: it resolves a host and a
  port, connects, hands over whatever bytes a read returned, writes a buffer,
  and shuts the connection down.  It carries no protocol meaning — the frames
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

/-- Read once from the channel: the bytes that arrived, or `none` at end of
stream or once the channel has been closed.

One reader at a time.  The bytes are the socket's own buffer and the core keeps
whatever frame they leave incomplete, so no read has to align with a frame.

The wait is a race between the socket and the channel's own close, so closing
the channel resolves the read rather than leaving it parked on a socket that is
being shut down.  The losing branch's cleanup is what cancels the socket
receive, so no byte is consumed after the close wins. -/
def Channel.read? (channel : Channel) : IO (Option ByteArray) :=
  Async.block do
    let arriving : Selectable (Option ByteArray) :=
      { selector := Async.TCP.Socket.Client.recvSelector channel.socket channel.readSize
        cont := fun bytes => pure bytes }
    let stopping : Selectable (Option ByteArray) :=
      { selector := Std.CloseableChannel.recvSelector channel.stopped
        cont := fun _ => pure none }
    Selectable.one #[arriving, stopping]

/-- Write one buffer, whole, before returning.

The write lock makes the buffer atomic with respect to other writers; the order
of two writes is the caller's, which for this package is the effect list's. -/
def Channel.write (channel : Channel) (bytes : ByteArray) : IO Unit :=
  channel.writeLock.atomically do
    Async.block (Async.TCP.Socket.Client.send channel.socket bytes)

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
which makes its race resolve as end of stream and cancels the socket receive.
A shutdown alone leaves the outstanding receive parked, so the read loop would
never learn that the connection is over.  A socket the peer has already closed
may refuse the shutdown; the caller's cause for the connection is the one to
report then, so the error is that caller's to handle rather than this
function's to hide. -/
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
    Async.block (Async.TCP.Socket.Client.shutdown channel.socket)

end TCP
end Transport
end Nats
