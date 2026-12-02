module

public import LeanIn.Net.Tcp
public import LeanIn.Net.Tls
public import LeanIn.Net.WebSocket
public import LeanIn.Runtime.Time

public section
/-!
# The LeanIn-backed byte channel

The package's one socket value. An `Endpoint` selects how the channel connects,
`Channel.connect` returns a `Channel` only once that connection is established,
and the connected value carries bytes: `Channel.read?` returns the next chunk of
the stream, `Channel.write` carries one whole buffer, and `Channel.close`
releases the connection.

**Plain TCP is the raw carrier.** `Endpoint.tcp` connects one
`LeanIn.Net.Tcp.Client` and applies no framing of its own; every read is the
carrier's own chunk and every write is one whole buffer.

**Direct TLS is a preface and then an upgrade of one socket.** A NATS server
using `tls://` sends its `INFO` greeting in plaintext on the accepted connection
and only then begins the TLS handshake. So this channel connects one
`LeanIn.Net.Tcp.Client`, reads the greeting with `LeanIn.Net.Tls.readPreface` on
that client, and passes that same client to `LeanIn.Net.Tls.start`. `start`
claims the client through its exclusive `claim`, which refuses a client that
still has an admitted read or write outstanding; `readPreface` has returned by
then, so the client it hands over is exactly the socket the greeting arrived on.
The preface read returns the first newline-terminated line and refuses a
plaintext suffix that arrived in the same read, before any TLS byte is produced.
The greeting is the caller's first data, not the TLS session's: `connect` keeps
the exact bytes `readPreface` returned, and `Channel.read?` hands them back in
order — at most `readSize` bytes per call — before any TLS application byte.
Only once that preface is drained does a read continue on the upgraded stream;
those bytes are never fed to TLS and never dropped.

**Secure WebSocket verifies and then upgrades.** A `wss://` server runs TLS from
its first byte, so there is no greeting to read in the clear: this channel
connects the TCP client, upgrades that client with `Tls.start` — the same
verified handshake, with the endpoint's host as the identity its certificate
must carry and its `Config` as the trust anchor — and only then passes
`Tls.Stream.transport` of the resulting stream to
`LeanIn.Net.WebSocket.connectOver`. The upgrade therefore runs inside the
verified session, and a peer the TLS stage refuses is never sent an upgrade
request. The connected channel keeps the WebSocket client that upgrade returned.

**Plain WebSocket upgrades the raw carrier.** `Endpoint.ws` sends the same
WebSocket upgrade over the connected `Tcp.Client`; there is no TLS stage on that
route.

**WebSocket routes are message-framed.** The upgrade uses the endpoint's
`target` as the request's origin-form path and its `host:port` as the `Host`
field. `write` sends the whole buffer as one binary message, and `read?` returns
one binary message payload, in order; the control frames the WebSocket layer
answers are not data, and a text message is reported as a WebSocket protocol
failure rather than converted, because this channel carries a byte stream and
has no encoding rule for text. A peer close ends the read as `none`.

**One read size; the carrier owns admission.** `readSize` is the largest number
of bytes a byte-stream read asks the carrier for, and it also bounds each chunk
of the direct-TLS preface that `read?` returns; it is recorded on every endpoint
for a uniform `Endpoint` shape, but a WebSocket route delivers one message
payload per read and therefore does not split a message by it. Apart from the
direct-TLS preface `connect` must keep so `read?` can return it, this module adds
no read or write queue of its own: each operation is one carrier operation, so
admission, buffering and ordering are the carrier's.

Trust, certificate verification and the host-name decision are LeanIn's: this
module passes the endpoint's host and `LeanIn.Net.Tls.Config` through unchanged
and adds no policy of its own. There is no setting that skips verification.

**Failure categories stay the pinned layer's, and establishment is separate
from operation.** A failed TCP connection reports `LeanIn.Net.Error` unchanged, a
failed preface read or handshake reports `LeanIn.Net.Tls.Error` unchanged, and a
failed WebSocket upgrade reports `LeanIn.Net.WebSocket.Error` unchanged, all on
`Channel.connect`'s establishment `Error`, so a caller can distinguish the three
stages and the causes inside each rather than parse one flattened message. A
read, write or close after establishment reports `OperationError`, whose
`.transport` carries the byte carrier's own `LeanIn.Net.Error` and whose
`.websocket` carries the WebSocket layer's `LeanIn.Net.WebSocket.Error` with its
transport cause still nested inside `.transport`; neither is a string fold.
A preface refusal leaves the plaintext socket unusable, so `connect` closes the
TCP client before reporting it; `Tls.start` already closes the client on a
failed establishment, and `WebSocket.connectOver` closes the stream it was
handed when its upgrade fails. When the preface cleanup itself fails, its own
message is appended to the original failure instead of being discarded.

The runtime surface is LeanIn-native: the public computations are
`LeanIn.Task.EAsync` on typed error channels, no executor is owned here, and no
`Std.Async` socket reactor is used.
-/

namespace Nats.Transport.LeanIn

/-- Where and how a channel connects.

Every route carries the server's host and port and the read size one byte-stream
read asks for. The TLS routes additionally carry the configuration the handshake
uses, with the host also the identity the peer's certificate must carry. The
WebSocket routes carry the origin-form `target` the upgrade requests, and both
default it to `/`.
-/
inductive Endpoint where
  /-- A `tcp://` server: connect one TCP client and carry bytes over it. -/
  | tcp (host : String) (port : UInt16) (readSize : UInt64 := 65536)
  /-- A `tls://` server: connect TCP, read its plaintext `INFO` line, upgrade
  that same socket to verified TLS, and hand the line to `read?` before any
  application byte of the upgraded stream. -/
  | tls (host : String) (port : UInt16) (config : LeanIn.Net.Tls.Config)
      (readSize : UInt64 := 65536)
  /-- A `ws://` server: connect TCP, then upgrade that client to a WebSocket
  with `target` as the request path. -/
  | ws (host : String) (port : UInt16) (target : String := "/")
      (readSize : UInt64 := 65536)
  /-- A `wss://` server: connect TCP, complete verified TLS on that client, then
  upgrade the verified stream to a WebSocket with `target` as the request path. -/
  | wss (host : String) (port : UInt16) (config : LeanIn.Net.Tls.Config)
      (target : String := "/") (readSize : UInt64 := 65536)

/-- Why establishing a channel failed.

`connect` is the TCP connection stage and carries the pinned transport category —
a refused connection, a resolution failure, an expired connect deadline or the
runtime's own I/O description. `tls` is the TLS stage and carries the pinned TLS
category, either the plaintext preface read or the handshake, so a caller still
sees `connect`, `timeout` or `io` where the TLS layer reported one.
`websocket` is the WebSocket upgrade stage and carries the pinned WebSocket
category, whose own `.transport` cause keeps the lower layer's constructor.
-/
inductive Error where
  /-- The TCP client could not be connected; the cause is the pinned transport category. -/
  | connect (error : LeanIn.Net.Error)
  /-- The plaintext preface or the TLS handshake failed; the cause is the pinned TLS category. -/
  | tls (error : LeanIn.Net.Tls.Error)
  /-- The WebSocket upgrade failed; the cause is the pinned WebSocket category. -/
  | websocket (error : LeanIn.Net.WebSocket.Error)

/-- Why a byte operation on an established channel failed.

The carrier's own constructors stay visible instead of being folded into one
message: `.transport` is the byte transport below — a plain `Tcp.Client` or the
verified `Tls.Stream` of a secured WebSocket — and `.websocket` is the WebSocket
layer above it, whose `.transport` constructor still carries that lower cause.
A caller can therefore tell a protocol refusal from a carrier refusal without
parsing text.
-/
inductive OperationError where
  /-- The byte carrier failed; its typed cause is unchanged. -/
  | transport (error : LeanIn.Net.Error)
  /-- The WebSocket layer failed; a lower failure is still its typed `.transport` cause. -/
  | websocket (error : LeanIn.Net.WebSocket.Error)

/-- The plaintext `INFO` bytes a direct-TLS channel still owes its caller.

`bytes` is exactly what `Tls.readPreface` returned, newline included, and
`delivered` counts how many of them `read?` has already handed out. The pair
sits behind the channel's mutex so two concurrent reads cannot receive the same
bytes. -/
private structure Preface where
  /-- The bytes the server sent in the clear, from its first byte. -/
  bytes : ByteArray
  /-- How many leading bytes of `bytes` a caller has already received. -/
  delivered : Nat

/-- The carrier behind a connected channel: a plain TCP client, a direct-TLS
stream, or a WebSocket client over one of the two. -/
private inductive Connected where
  | tcp (client : LeanIn.Net.Tcp.Client)
  /-- The verified stream plus the plaintext preface read before the upgrade;
  `read?` delivers the preface before the stream's own bytes. -/
  | tls (stream : LeanIn.Net.Tls.Stream) (preface : Std.Mutex Preface)
  | ws (client : LeanIn.Net.WebSocket.Client LeanIn.Net.Tcp.Client)
  | wss (client : LeanIn.Net.WebSocket.Client LeanIn.Net.Tls.Stream)

/-- A connected channel. The constructor and the connected carrier are private,
so a caller holds a channel only after `connect` has established it. -/
structure Channel where
  private mk ::
  /-- The carrier the connected socket became. -/
  private connected : Connected
  /-- The largest number of bytes one byte-stream read asks for. A WebSocket
  route delivers one message payload per read, so the value is carried but does
  not split a message there. -/
  private readSize : UInt64

/-- Re-expose a computation's failure as its `Except` value on a wider error
channel, so `connect` can name the stage that failed instead of letting either
stage's error short-circuit past its cleanup. -/
private def captureAs {ε outer : Type} {α : Type}
    (computation : LeanIn.Task.EAsync ε α) :
    LeanIn.Task.EAsync outer (Except ε α) :=
  ⟨fun k ctx => computation.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-- Run a plain `IO` action as a computation on this module's error channel, so
the WebSocket client's runtime seams and the direct-TLS preface's guarded state
are created inside `connect`, and a preface chunk can be taken on
`OperationError`, without an executor of this module's own. -/
private def liftIO {ε : Type} {α : Type} (act : IO α) : LeanIn.Task.EAsync ε α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO act)

/-- Report a preface failure after closing the client it came from.

The preface refusal is the original cause and `Tls.start` must not be reached, so
the socket is closed here. If closing fails too, that message is appended to the
cause rather than replacing it, so the caller learns that the connection was
also left behind. `readPreface` reports its failures as `connect`; the other
constructors are handled so a later preface failure can never be flattened by
omission. -/
private def failPreface {α : Type} (tcp : LeanIn.Net.Tcp.Client)
    (original : LeanIn.Net.Tls.Error) : LeanIn.Task.EAsync Error α := do
  match (← captureAs (LeanIn.Net.Tcp.close tcp) : Except IO.Error Unit) with
  | .ok () => throw (.tls original)
  | .error cleanup =>
    let detail := s!" (and the TCP socket could not be closed: {cleanup})"
    throw (.tls (match original with
      | .connect message => .connect (message ++ detail)
      | .io message => .io (message ++ detail)
      | .timeout => .io ("the preface read timed out" ++ detail)))

/-- Read the direct-TLS plaintext preface under an absolute deadline, reporting
the deadline's expiry as the TLS layer's own `.timeout` constructor.

`deadlineMs` is a monotonic-millisecond instant; when it has already passed the
read is not started, and when the read is still outstanding at the instant the
race resolves as `none`. Whatever the read had not yet delivered is left to
`Tcp.close`, which the caller performs: the cancellation a timeout performs sets
the read computation's token, and an outstanding raw read is released by closing
the socket it was admitted on. -/
private def readPrefaceUntil (tcp : LeanIn.Net.Tcp.Client) (deadlineMs : Nat) :
    LeanIn.Task.EAsync Error (Except LeanIn.Net.Tls.Error ByteArray) := do
  let now ← (liftIO IO.monoMsNow : LeanIn.Task.EAsync Error Nat)
  if now >= deadlineMs then return .error .timeout
  let hooks ← (liftIO LeanIn.Runtime.Hooks.new : LeanIn.Task.EAsync Error LeanIn.Runtime.Hooks)
  let clock := LeanIn.Runtime.Clock.live hooks
  let budget := deadlineMs - now
  let bounded : LeanIn.Task.EAsync Error
      (Option (Except LeanIn.Net.Tls.Error ByteArray)) :=
    LeanIn.Task.EAsync.ofAsync
      (LeanIn.Runtime.withTimeout clock (Std.Time.Millisecond.Offset.ofNat budget)
        (LeanIn.Net.Tls.readPreface tcp))
  match ← bounded with
  | none => pure (.error .timeout)
  | some result => pure result

/-- Report an expired preface deadline after closing the socket the preface read
was admitted on. The failure stays the TLS layer's `.timeout`, as it would have
been had the read itself timed out; a failed release is named inside
`.tls (.io …)` instead, because then the connection was not left cleanly. -/
private def failPrefaceTimeout {α : Type} (tcp : LeanIn.Net.Tcp.Client) :
    LeanIn.Task.EAsync Error α := do
  match (← captureAs (LeanIn.Net.Tcp.close tcp) : Except IO.Error Unit) with
  | .ok () => throw (.tls .timeout)
  | .error cleanup =>
    throw (.tls (.io
      s!"the preface read timed out and the TCP socket could not be closed: {cleanup}"))

/-- Re-expose a byte-transport failure as an operation failure, constructor
intact. -/
private def fromTransport {α : Type}
    (computation : LeanIn.Task.EAsync LeanIn.Net.Error α) :
    LeanIn.Task.EAsync OperationError α :=
  ⟨fun k ctx => computation.step (fun result ctx' => k (match result with
    | .ok value => .ok value
    | .error error => .error (.transport error)) ctx') ctx⟩

/-- Re-expose a WebSocket-layer failure as an operation failure, its own
constructors and their nested carrier cause intact. -/
private def fromWebSocket {α : Type}
    (computation : LeanIn.Task.EAsync LeanIn.Net.WebSocket.Error α) :
    LeanIn.Task.EAsync OperationError α :=
  ⟨fun k ctx => computation.step (fun result ctx' => k (match result with
    | .ok value => .ok value
    | .error error => .error (.websocket error)) ctx') ctx⟩

/-- Read one binary message's payload from a WebSocket client.

A binary message is the byte stream. `none` is the end of the stream, which the
layer reports both for an ordinary transport end and for the peer's close frame
after the layer has released the connection. The layer's control events are not
data: a `ping` or `pong` is already answered or recorded by the layer and the
read continues to the next message. A `text` message is a protocol failure for
this binary channel, not something to re-encode. -/
private partial def readWebSocket {carrier : Type}
    (client : LeanIn.Net.WebSocket.Client carrier) :
    LeanIn.Task.EAsync OperationError (Option ByteArray) := do
  match (← captureAs (LeanIn.Net.WebSocket.recv client) :
      Except LeanIn.Net.WebSocket.Error (Option LeanIn.Net.WebSocket.Message)) with
  | .error error => throw (.websocket error)
  | .ok none => return none
  | .ok (some (.binary bytes)) => return some bytes
  | .ok (some (.text text)) =>
      throw (.websocket (.protocol
        s!"the WebSocket peer sent a text message of {text.utf8ByteSize} bytes; \
this channel carries binary payloads"))
  | .ok (some (.ping _)) => readWebSocket client
  | .ok (some (.pong _)) => readWebSocket client
  | .ok (some (.close _ _)) => return none

/-- Send a WebSocket close frame and release the layer's transport. The
WebSocket client records the outcome of its first close; the byte channel's
basic close reports only whether the release itself failed. -/
private def closeWebSocket {carrier : Type}
    (client : LeanIn.Net.WebSocket.Client carrier) :
    LeanIn.Task.EAsync OperationError Unit := do
  match (← captureAs (LeanIn.Net.WebSocket.close client) :
      Except LeanIn.Net.WebSocket.Error LeanIn.Net.WebSocket.CloseOutcome) with
  | .error error => throw (.websocket error)
  | .ok _ => pure ()

/-- Take the next chunk of a direct-TLS preface, at most `size` bytes.

The guard makes the take atomic, so concurrent reads receive disjoint chunks in
byte order. `size` is the endpoint's `readSize`, and a zero size delivers the
rest in one chunk, which is how the TLS layer's own plaintext split treats a
zero size. `none` means the preface is drained and the caller continues on the
stream; the returned chunk is the only copy made of those bytes. -/
private def takePreface (preface : Std.Mutex Preface) (size : UInt64) :
    IO (Option ByteArray) :=
  preface.atomically do
    let state ← get
    let remaining := state.bytes.size - state.delivered
    if remaining == 0 then
      return none
    else
      let count := if size == 0 then remaining else min size.toNat remaining
      set { state with delivered := state.delivered + count }
      return some (state.bytes.extract state.delivered (state.delivered + count))

namespace Channel

/-- Connect a channel from its endpoint.

For `tcp://` this is one `Tcp.Client` connect. For `tls://` it is the direct-TLS
sequence on one socket: connect the TCP client, read the plaintext `INFO`
preface on it, then upgrade that same client with `Tls.start`.

For `wss://` this is verification and then the WebSocket upgrade: connect the
TCP client, upgrade that client with `Tls.start`, then hand
`Tls.Stream.transport` of the verified stream to `WebSocket.connectOver` with
the endpoint's target. The upgrade travels inside the verified session, so a
peer the TLS stage refuses never receives an upgrade request. The WebSocket
client takes the stream over; its own failed upgrade closes the stream.

For `ws://` the same WebSocket upgrade runs over the plain TCP client, with no
TLS stage in between.

A caller may bound the direct-TLS plaintext preface read with an absolute
monotonic-millisecond deadline. When it expires while the preface is still
outstanding, the TCP client socket — still hidden inside this computation — is
closed before the failure is reported, and the failure is the TLS layer's
`.timeout` constructor. No deadline leaves the preface read unbounded, which is
how every call without one behaves.

The returned channel exists only after establishment succeeded; every failure
returns the pinned typed cause and leaves no channel.
-/
def connect (endpoint : Endpoint) (prefaceDeadlineMs : Option Nat := none) :
    LeanIn.Task.EAsync Error Channel := do
  match endpoint with
  | .tcp host port readSize =>
    match (← captureAs (LeanIn.Net.Tcp.connectHost host port) :
        Except LeanIn.Net.Error (LeanIn.Net.Tcp.Client)) with
    | .error error => throw (.connect error)
    | .ok tcp => return ⟨.tcp tcp, readSize⟩
  | .tls host port config readSize =>
    match (← captureAs (LeanIn.Net.Tcp.connectHost host port) :
        Except LeanIn.Net.Error (LeanIn.Net.Tcp.Client)) with
    | .error error => throw (.connect error)
    | .ok tcp =>
      let prefaceResult ← match prefaceDeadlineMs with
        | none => captureAs (LeanIn.Net.Tls.readPreface tcp)
        | some deadline => readPrefaceUntil tcp deadline
      match prefaceResult with
      | .error .timeout =>
        -- With no caller deadline the preface read's own constructors are the
        -- only ones that can reach here, so a timeout value keeps the
        -- pre-existing reporting rather than becoming the deadline's.
        match prefaceDeadlineMs with
        | some _ => failPrefaceTimeout tcp
        | none => failPreface tcp .timeout
      | .error error => failPreface tcp error
      | .ok info =>
        match (← captureAs (LeanIn.Net.Tls.start tcp host config) :
            Except LeanIn.Net.Tls.Error LeanIn.Net.Tls.Stream) with
        | .error error => throw (.tls error)
        | .ok stream =>
          let preface ← (liftIO (Std.Mutex.new { bytes := info, delivered := 0 }) :
            LeanIn.Task.EAsync Error (Std.Mutex Preface))
          return ⟨.tls stream preface, readSize⟩
  | .ws host port target readSize =>
    match (← captureAs (LeanIn.Net.Tcp.connectHost host port) :
        Except LeanIn.Net.Error (LeanIn.Net.Tcp.Client)) with
    | .error error => throw (.connect error)
    | .ok tcp =>
      let hooks ← (liftIO LeanIn.Runtime.Hooks.new :
        LeanIn.Task.EAsync Error LeanIn.Runtime.Hooks)
      let clock := LeanIn.Runtime.Clock.live hooks
      match (← captureAs (LeanIn.Net.WebSocket.connectOver
          LeanIn.Net.Tcp.transport hooks clock tcp s!"{host}:{port}" target) :
          Except LeanIn.Net.WebSocket.Error
            (LeanIn.Net.WebSocket.Client LeanIn.Net.Tcp.Client)) with
      | .error error => throw (.websocket error)
      | .ok client => return ⟨.ws client, readSize⟩
  | .wss host port config target readSize =>
    match (← captureAs (LeanIn.Net.Tcp.connectHost host port) :
        Except LeanIn.Net.Error (LeanIn.Net.Tcp.Client)) with
    | .error error => throw (.connect error)
    | .ok tcp =>
      match (← captureAs (LeanIn.Net.Tls.start tcp host config) :
          Except LeanIn.Net.Tls.Error LeanIn.Net.Tls.Stream) with
      | .error error => throw (.tls error)
      | .ok stream =>
        let hooks ← (liftIO LeanIn.Runtime.Hooks.new :
          LeanIn.Task.EAsync Error LeanIn.Runtime.Hooks)
        let clock := LeanIn.Runtime.Clock.live hooks
        match (← captureAs (LeanIn.Net.WebSocket.connectOver
            (LeanIn.Net.Tls.Stream.transport stream) hooks clock stream
            s!"{host}:{port}" target) :
            Except LeanIn.Net.WebSocket.Error
              (LeanIn.Net.WebSocket.Client LeanIn.Net.Tls.Stream)) with
        | .error error => throw (.websocket error)
        | .ok client => return ⟨.wss client, readSize⟩

/-- Read the next chunk of the byte stream.

A direct-TLS route first returns the plaintext `INFO` preface `connect` read,
in byte order and at most the endpoint's `readSize` bytes per call; once that
preface is drained, a read continues on the upgraded stream. A plain route
returns at most the endpoint's `readSize` bytes from the carrier either way. A
WebSocket route returns one binary message's payload, whatever its size. `none`
is the end of the stream. The preface was received before the upgrade, so it is
returned even if the stream is closed while it is still being drained. A
failure is the carrier's or the WebSocket layer's typed cause on
`OperationError`.
-/
def read? (channel : Channel) :
    LeanIn.Task.EAsync OperationError (Option ByteArray) :=
  match channel.connected with
  | .tcp client =>
      fromTransport ((LeanIn.Net.Tcp.transport).recv client channel.readSize)
  | .tls stream preface => do
      match ← liftIO (takePreface preface channel.readSize) with
      | some bytes => return some bytes
      | none => fromTransport (LeanIn.Net.Tls.recv stream channel.readSize)
  | .ws client => readWebSocket client
  | .wss client => readWebSocket client

/-- Write one whole buffer.

A plain or TLS route hands the complete buffer to the carrier and completes only
after the carrier accepted it. A WebSocket route sends it as one binary message.
A failure is the carrier's or the WebSocket layer's typed cause on
`OperationError`.
-/
def write (channel : Channel) (bytes : ByteArray) :
    LeanIn.Task.EAsync OperationError Unit :=
  match channel.connected with
  | .tcp client =>
      fromTransport ((LeanIn.Net.Tcp.transport).sendAll client #[bytes])
  | .tls stream _ =>
      fromTransport (LeanIn.Net.Tls.sendAll stream #[bytes])
  | .ws client =>
      fromWebSocket (LeanIn.Net.WebSocket.sendBinary client bytes)
  | .wss client =>
      fromWebSocket (LeanIn.Net.WebSocket.sendBinary client bytes)

/-- Release the connection.

The first close tears the connection down: a plain TCP client closes its
socket. A TLS stream sends `close_notify` and closes the socket it owns. A
WebSocket route sends a normal close frame, waits for the peer's answer within
the layer's bound, and releases the transport.

**A close after a successful close succeeds without closing again.** The
carrier owns that result: a TCP client whose native close was acknowledged
makes a later call a no-op, a TLS stream reports the first close's successful
outcome without producing another `close_notify`, and a WebSocket client
reports the outcome it recorded without writing a second close frame. Two
sequential closes on one channel therefore both return `.ok ()`, on every
route — `tcp`, `tls`, `ws` and `wss` — and the peer sees exactly one normal
close exchange. This operation keeps no close state of its own.

A close that fails, including the first, still reports the failure: the
carrier's or the WebSocket layer's typed cause on `OperationError`. Whether a
close attempted after a failed close retries or reports that failure again is
the carrier's own behaviour, not a promise this operation adds.
-/
def close (channel : Channel) : LeanIn.Task.EAsync OperationError Unit :=
  match channel.connected with
  | .tcp client =>
      fromTransport ((LeanIn.Net.Tcp.transport).close client)
  | .tls stream _ =>
      fromTransport (LeanIn.Net.Tls.close stream)
  | .ws client => closeWebSocket client
  | .wss client => closeWebSocket client

end Channel

end Nats.Transport.LeanIn

end
