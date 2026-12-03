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

**One read size; the channel trims the cancelable read.** `readSize` is the
largest number of bytes one public byte-stream read returns, and it also bounds
each chunk of the direct-TLS preface that `read?` returns. The ordinary carrier
read asks for it; the carrier's cancelable read owns its own read size, so the
channel trims its result to `readSize` and keeps the suffix for the next read.
On a WebSocket route a message is returned whole; `readSize` does not bound the
layer's internal reads and never splits a message. It is recorded on every
endpoint for a uniform `Endpoint` shape. Apart from the direct-TLS preface
`connect` must keep and the one suffix the byte-route trim preserves, this
module adds no read or write queue of its own: each operation is one carrier
operation, and the carrier keeps its own buffering and ordering.

The one state this module does own is the single read admission. `read?` and
`readCancelable?` share one per-channel cell, so a second public read started
while another is outstanding is refused at once with this route's typed
`.busy` — `.transport .busy` below a byte carrier and `.websocket .busy` above
the WebSocket layer — rather than reaching the carrier. The cell is released
when the outstanding read settles: data, end of stream, a failure, a caller's
stop, or an expired deadline. A later read can therefore proceed, and bytes a
stop or deadline left behind are still there for it. Writes are not guarded
here; their admission stays the carrier's.

**Cancellation is the caller's stop or deadline, and a cancelled read consumes
nothing.** `readCancelable?` is the public cancelable read. A stop winner is
`none`, end of stream `some none`, data `some (some bytes)`, and an expired
deadline is the route's own typed `.deadline` — `.transport` below a byte
carrier and `.websocket` above the WebSocket layer. A byte route races only the
carrier's non-consuming readiness wait; a stop or deadline winner leaves every
byte for the next public read, the channel trims the returned chunk to at most
`readSize` bytes, and the rest is preserved in the channel's suffix for the next
read. A direct-TLS preface `connect` already received is delivered before the
upgraded stream is consulted. A WebSocket route passes the caller's stop and
the deadline still owed to the whole read into the layer's cancelable receive,
which is also where a pending pong write is retained: a stop or deadline that
wins while a pong is pending leaves that write with the layer, and the one
later public read that claims it resumes the same send before reading another
frame.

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
  with `target` as the request path and `readSize` for the uniform endpoint
  shape; a WebSocket route delivers whole messages. -/
  | ws (host : String) (port : UInt16) (target : String := "/")
      (readSize : UInt64 := 65536)
  /-- A `wss://` server: connect TCP, complete verified TLS on that client, then
  upgrade the verified stream to a WebSocket with `target` as the request path
  and `readSize` for the uniform endpoint shape; a WebSocket route delivers
  whole messages. -/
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

/-- Bytes a cancelable read received past the channel's `readSize`. The next
read hands them out before the carrier is asked again, so the chunk bound holds
and a stop or deadline winner consumes nothing. -/
private structure Suffix where
  /-- The buffered bytes, from their first byte. -/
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
  /-- The largest number of bytes one byte-stream read hands back. A WebSocket
  route delivers one message payload per read, so the value does not split a
  message there. -/
  private readSize : UInt64
  /-- The runtime registration bookkeeping a cancelable read's readiness race
  runs on. Created with the connection, so the public read does not take it
  from its caller. -/
  private hooks : LeanIn.Runtime.Hooks
  /-- The live clock a cancelable read's deadline wait runs on. Created with
  the connection, so the public read does not take one from its caller. -/
  private clock : LeanIn.Runtime.Clock
  /-- The one read admission shared by `read?` and `readCancelable?`: `true`
  while a public read is outstanding. It sits on the channel because the TLS
  stream has no read admission of its own and the WebSocket layer's is a
  message-level receive lease; releasing the cell when the guarded read
  settles is what lets a later read proceed after any terminal result. -/
  private readAdmission : Std.Mutex Bool
  /-- Bytes a cancelable read received past `readSize`, handed to the next read
  before the carrier is asked again. -/
  private suffix : Std.Mutex Suffix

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

/-- Take the channel's one read admission if it is free. `false` means another
public read is outstanding. -/
private def tryAdmitRead (channel : Channel) : IO Bool :=
  channel.readAdmission.atomically do
    let outstanding ← get
    if outstanding then return false
    set true
    return true

/-- Release the read admission once the read it guarded has settled. -/
private def releaseReadAdmission (channel : Channel) : IO Unit :=
  channel.readAdmission.atomically do set false

/-- The typed refusal a second concurrent public read receives on this
channel's route. -/
private def readRefusal (channel : Channel) : OperationError :=
  match channel.connected with
  | .tcp _ | .tls _ _ => .transport .busy
  | .ws _ | .wss _ => .websocket .busy

/-- Run one public read under the channel's single read admission.

The admission is taken at the computation's first step, so constructing a read
does not hold it. A read that finds it taken is refused immediately with this
route's typed `.busy`, before the carrier is consulted. The admission is
released when the guarded computation settles — data, end of stream, a failure,
a caller's stop or an expired deadline — before the result is delivered, so a
later read can proceed; a stop or deadline still leaves the carrier's bytes for
that later read. -/
private def admittedRead {α : Type} (channel : Channel)
    (read : LeanIn.Task.EAsync OperationError α) :
    LeanIn.Task.EAsync OperationError α :=
  ⟨fun k ctx => do
    if ← tryAdmitRead channel then
      read.step (fun result ctx' => do
        releaseReadAdmission channel
        k result ctx') ctx
    else
      k (.error (readRefusal channel)) ctx⟩

/-- Read one chunk through a byte carrier's cancelable read.

The carrier races only its non-consuming readiness wait against the caller's
stop and deadline, so either winner leaves the buffered outcome and any
unreturned suffix for the next read. The carrier owns its read size; the
channel trims the chunk to its own `readSize`. -/
private def recvCancelable {carrier : Type}
    (transport : LeanIn.Net.Transport carrier) (connection : carrier)
    (hooks : LeanIn.Runtime.Hooks) (clock : LeanIn.Runtime.Clock)
    (stop : LeanIn.Task.Task Unit) (deadline : Option Std.Time.Millisecond.Offset) :
    LeanIn.Task.EAsync OperationError (Option (Option ByteArray)) :=
  fromTransport (transport.recv? hooks clock connection stop deadline)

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

/-- Read one binary message's payload from a WebSocket client cancelably.

The layer's cancelable receive is given the caller's stop and the deadline
still owed to this whole read, so a control event it answers does not reset the
budget. `none` is the caller's stop, `some none` the end of the stream, and
`some (some bytes)` one whole binary message, whatever `readSize` bounded the
transport chunks that carried it. The layer already answers a `ping` or records
a `pong`, so those are not data and the read continues with the remaining
budget. A pong write the layer could not complete before the stop or deadline
stays with the layer, and the next public read claims it and resumes the same
send. A text message remains a protocol failure for this binary channel. -/
private partial def readWebSocketCancelable {carrier : Type}
    (client : LeanIn.Net.WebSocket.Client carrier) (clock : LeanIn.Runtime.Clock)
    (started : Option Nat) (stop : LeanIn.Task.Task Unit)
    (deadline : Option Std.Time.Millisecond.Offset) :
    LeanIn.Task.EAsync OperationError (Option (Option ByteArray)) := do
  let remaining ← match deadline, started with
    | some offset, some begin =>
        let now ← liftIO (clock.now : IO Nat)
        let elapsedMs := (now - begin) / 1000000
        let ms := offset.toInt - Int.ofNat elapsedMs
        if ms <= 0 then
          throw (.websocket (.transport .deadline))
        else
          pure (some (Std.Time.Millisecond.Offset.ofInt ms))
    | _, _ => pure none
  match (← captureAs (LeanIn.Net.WebSocket.recv? client stop remaining) :
      Except LeanIn.Net.WebSocket.Error
        (Option (Option LeanIn.Net.WebSocket.Message))) with
  | .error error => throw (.websocket error)
  | .ok none => return none
  | .ok (some none) => return (some none)
  | .ok (some (some (.binary bytes))) => return (some (some bytes))
  | .ok (some (some (.text text))) =>
      throw (.websocket (.protocol
        s!"the WebSocket peer sent a text message of {text.utf8ByteSize} bytes; \
this channel carries binary payloads"))
  | .ok (some (some (.ping _))) =>
      readWebSocketCancelable client clock started stop deadline
  | .ok (some (some (.pong _))) =>
      readWebSocketCancelable client clock started stop deadline
  | .ok (some (some (.close _ _))) => return (some none)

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

/-- Take the next `size`-bounded chunk of carrier bytes stashed past
`readSize`. -/
private def takeSuffix (suffix : Std.Mutex Suffix) (size : UInt64) : IO (Option ByteArray) :=
  suffix.atomically do
    let state ← get
    let remaining := state.bytes.size - state.delivered
    if remaining == 0 then
      return none
    else
      let count := if size == 0 then remaining else min size.toNat remaining
      set { state with delivered := state.delivered + count }
      return some (state.bytes.extract state.delivered (state.delivered + count))

namespace Channel

/-- Build a connected channel, creating the one read admission it owns. -/
private def mkConnected (connected : Connected) (readSize : UInt64)
    (hooks : LeanIn.Runtime.Hooks) (clock : LeanIn.Runtime.Clock) :
    LeanIn.Task.EAsync Error Channel := do
  let readAdmission ← (liftIO (Std.Mutex.new false) :
    LeanIn.Task.EAsync Error (Std.Mutex Bool))
  let suffix ← (liftIO (Std.Mutex.new ({ bytes := .empty, delivered := 0 } : Suffix)) :
    LeanIn.Task.EAsync Error (Std.Mutex Suffix))
  return ⟨connected, readSize, hooks, clock, readAdmission, suffix⟩

/-- Establish a channel on a supplied runtime bookkeeping and clock pair.

Production `connect` supplies `LeanIn.Runtime.Hooks.new` and
`Runtime.Clock.live`; the test-only seam in `Channel.Testing` supplies a harness
clock, so a cancelable read's deadline is advanced rather than waited out on the
wall clock. -/
private def connectWith (hooks : LeanIn.Runtime.Hooks) (clock : LeanIn.Runtime.Clock)
    (endpoint : Endpoint) (prefaceDeadlineMs : Option Nat) :
    LeanIn.Task.EAsync Error Channel := do
  match endpoint with
  | .tcp host port readSize =>
    match (← captureAs (LeanIn.Net.Tcp.connectHost host port) :
        Except LeanIn.Net.Error (LeanIn.Net.Tcp.Client)) with
    | .error error => throw (.connect error)
    | .ok tcp => return ← mkConnected (.tcp tcp) readSize hooks clock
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
          return ← mkConnected (.tls stream preface) readSize hooks clock
  | .ws host port target readSize =>
    match (← captureAs (LeanIn.Net.Tcp.connectHost host port) :
        Except LeanIn.Net.Error (LeanIn.Net.Tcp.Client)) with
    | .error error => throw (.connect error)
    | .ok tcp =>
      match (← captureAs (LeanIn.Net.WebSocket.connectOver
          LeanIn.Net.Tcp.transport hooks clock tcp s!"{host}:{port}" target) :
          Except LeanIn.Net.WebSocket.Error
            (LeanIn.Net.WebSocket.Client LeanIn.Net.Tcp.Client)) with
      | .error error => throw (.websocket error)
      | .ok client => return ← mkConnected (.ws client) readSize hooks clock
  | .wss host port config target readSize =>
    match (← captureAs (LeanIn.Net.Tcp.connectHost host port) :
        Except LeanIn.Net.Error (LeanIn.Net.Tcp.Client)) with
    | .error error => throw (.connect error)
    | .ok tcp =>
      match (← captureAs (LeanIn.Net.Tls.start tcp host config) :
          Except LeanIn.Net.Tls.Error LeanIn.Net.Tls.Stream) with
      | .error error => throw (.tls error)
      | .ok stream =>
        match (← captureAs (LeanIn.Net.WebSocket.connectOver
            (LeanIn.Net.Tls.Stream.transport stream) hooks clock stream
            s!"{host}:{port}" target) :
            Except LeanIn.Net.WebSocket.Error
              (LeanIn.Net.WebSocket.Client LeanIn.Net.Tls.Stream)) with
        | .error error => throw (.websocket error)
        | .ok client => return ← mkConnected (.wss client) readSize hooks clock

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
returns the pinned typed cause and leaves no channel. It also keeps the
runtime's registration bookkeeping and live clock, on which its cancelable read
races readiness and waits out a deadline without asking its caller for either.
-/
def connect (endpoint : Endpoint) (prefaceDeadlineMs : Option Nat := none) :
    LeanIn.Task.EAsync Error Channel := do
  let hooks ← (liftIO LeanIn.Runtime.Hooks.new :
    LeanIn.Task.EAsync Error LeanIn.Runtime.Hooks)
  let clock := LeanIn.Runtime.Clock.live hooks
  connectWith hooks clock endpoint prefaceDeadlineMs

/-- Stash the carrier bytes past `readSize` for the next read. -/
private def stashSuffix (channel : Channel) (bytes : ByteArray) : IO Unit :=
  channel.suffix.atomically do
    let state ← get
    let pending := state.bytes.extract state.delivered state.bytes.size
    set ({ bytes := pending ++ bytes, delivered := 0 } : Suffix)

/-- Trim a byte-route read to the channel's `readSize`, holding the suffix for
the next read. The carrier's ordinary read may return more than the channel
asked for when its slot already held a longer buffered outcome, so the channel
enforces its own bound here as it does for the cancelable read. -/
private def trimRead (channel : Channel) (bytes : ByteArray) :
    LeanIn.Task.EAsync OperationError (Option ByteArray) := do
  if channel.readSize == 0 || bytes.size <= channel.readSize.toNat then
    return (some bytes)
  else
    let count := channel.readSize.toNat
    liftIO (stashSuffix channel (bytes.extract count bytes.size))
    return (some (bytes.extract 0 count))

/-- Read the next chunk of the byte stream.

A direct-TLS route first returns the plaintext `INFO` preface `connect` read,
in byte order and at most the endpoint's `readSize` bytes per call; once that
preface is drained, a read continues on the upgraded stream. A plain route
returns at most the endpoint's `readSize` bytes from the carrier either way. A
WebSocket route returns one binary message's payload, whatever its size. `none`
is the end of the stream. The preface was received before the upgrade, so it is
returned even if the stream is closed while it is still being drained. A
second public read started while one is outstanding is refused at once with
this route's typed `.busy`, and the admission is released as soon as this read
settles. A failure is the carrier's or the WebSocket layer's typed cause on
`OperationError`.
-/
def read? (channel : Channel) :
    LeanIn.Task.EAsync OperationError (Option ByteArray) :=
  admittedRead channel (match channel.connected with
    | .tcp client => do
        match ← liftIO (takeSuffix channel.suffix channel.readSize) with
        | some bytes => return some bytes
        | none =>
          match ← fromTransport ((LeanIn.Net.Tcp.transport).recv client channel.readSize) with
          | some bytes => trimRead channel bytes
          | none => return none
    | .tls stream preface => do
        match ← liftIO (takePreface preface channel.readSize) with
        | some bytes => return some bytes
        | none =>
          match ← liftIO (takeSuffix channel.suffix channel.readSize) with
          | some bytes => return some bytes
          | none =>
            match ← fromTransport (LeanIn.Net.Tls.recv stream channel.readSize) with
            | some bytes => trimRead channel bytes
            | none => return none
    | .ws client => readWebSocket client
    | .wss client => readWebSocket client)

/-- Read a byte route's next chunk: the stashed suffix first, then the
carrier's cancelable read, trimmed to `readSize` with the rest stashed. -/
private def readCancelableSuffix (channel : Channel)
    (read : Unit → LeanIn.Task.EAsync OperationError (Option (Option ByteArray))) :
    LeanIn.Task.EAsync OperationError (Option (Option ByteArray)) := do
  match ← liftIO (takeSuffix channel.suffix channel.readSize) with
  | some bytes => return some (some bytes)
  | none =>
    match ← read () with
    | some (some bytes) =>
        if bytes.size > channel.readSize.toNat then
          let count := channel.readSize.toNat
          liftIO (stashSuffix channel (bytes.extract count bytes.size))
          return some (some (bytes.extract 0 count))
        else
          return some (some bytes)
    | other => return other

/-- Read the next chunk as a stop- or deadline-cancelable operation.

The result shape is LeanIn's: outer `none` is the caller's stop, `some none` is
the end of the stream, and `some (some bytes)` is data. An expired deadline is
the route's typed `.deadline` on `OperationError`; a closed carrier is that
carrier's `.closed`. A second public read started while this one is outstanding
is refused at once by this channel on the same route-typed `.busy` before
either method reaches the carrier. The admission is released when this read
settles, a stop or deadline winner included, so a later read can proceed and
reconstruct the bytes neither consumed.

For a byte route the carrier's cancelable read races only its
non-consuming readiness wait, so a stop or deadline winner consumes no byte and
the next read receives the same bytes in the same order; the returned chunk is
trimmed to at most `readSize` bytes with the rest held on the channel for the
next read. A direct-TLS preface
`connect` already received is delivered first, in `readSize`-bounded chunks,
because those bytes are the channel's own and arrived before the upgraded
stream. A WebSocket route receives through the layer's cancelable path with the
same stop and the deadline still owed to the whole read, so a message is
returned whole and a pong write left pending by a cancellation stays with the
layer, which owns that send and resumes it on the next read. The channel
neither races nor cancels that retained sender, and a `none` deadline leaves
the wait indefinite: no default timeout is added. The deadline is a duration
measured from this call. The connection keeps the runtime's registration
bookkeeping and live clock, so neither is a parameter here and no executor is
owned.
-/
def readCancelable? (channel : Channel) (stop : LeanIn.Task.Task Unit)
    (deadline : Option Std.Time.Millisecond.Offset) :
    LeanIn.Task.EAsync OperationError (Option (Option ByteArray)) :=
  admittedRead channel (match channel.connected with
    | .tcp client =>
        readCancelableSuffix channel (fun () =>
          recvCancelable LeanIn.Net.Tcp.transport client channel.hooks
            channel.clock stop deadline)
    | .tls stream preface => do
        match ← liftIO (takePreface preface channel.readSize) with
        | some bytes => return (some (some bytes))
        | none =>
            readCancelableSuffix channel (fun () =>
              recvCancelable (LeanIn.Net.Tls.Stream.transport stream) stream
                channel.hooks channel.clock stop deadline)
    | .ws client =>
        match deadline with
        | none => readWebSocketCancelable client channel.clock none stop none
        | some _ => do
            let started ← liftIO (channel.clock.now : IO Nat)
            readWebSocketCancelable client channel.clock (some started) stop deadline
    | .wss client =>
        match deadline with
        | none => readWebSocketCancelable client channel.clock none stop none
        | some _ => do
            let started ← liftIO (channel.clock.now : IO Nat)
            readWebSocketCancelable client channel.clock (some started) stop deadline)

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

/-! **Test-only seams.** Nothing here is part of the production channel surface:
`connect` always supplies `Runtime.Clock.live`, and a caller of the production
API never observes this namespace. -/
namespace Testing

/-- **Test-only:** connect a channel on a harness clock.

The connection is built by the same `connectWith` sequence as `connect`, so
every route — including the WebSocket client's retained clock from
`connectOver` — uses the harness clock for timer operations. The harness stores
its virtual instant in milliseconds, while `Clock.now` is measured in
nanoseconds; this seam scales only the `now` reading so deadline accounting
matches the production clock contract. A scenario run with
`Runtime.runVirtual harness executor …` then advances an armed deadline on an
idle round instead of waiting on the wall clock, and may also call
`Runtime.HarnessClock.advance` explicitly. The connect-time preface read is left
unbounded, so no wall-clock deadline enters such a scenario. -/
def connectWithHarnessClock (harness : LeanIn.Runtime.HarnessClock)
    (endpoint : Endpoint) :
    LeanIn.Task.EAsync Error Channel := do
  let hooks ← (liftIO LeanIn.Runtime.Hooks.new :
    LeanIn.Task.EAsync Error LeanIn.Runtime.Hooks)
  let harnessClock := LeanIn.Runtime.HarnessClock.clock harness
  let clock := { harnessClock with
    now := do
      return (← harnessClock.now) * 1_000_000
  }
  connectWith hooks clock endpoint none

end Testing

end Channel

end Nats.Transport.LeanIn

end
