import LeanIn.Net.Tcp
import NatsTransport.LeanIn.Tls
import NatsTransport.LeanIn.WebSocket

/-!
# The LeanIn-backed byte channel

The package's one connected value. An `Endpoint` selects how the channel connects,
`Channel.connect` returns a `Channel` only once that connection is established,
and the connected value carries bytes: `Channel.read?` returns the next chunk of
the stream, `Channel.write` carries one whole buffer, and `Channel.close`
releases the connection.

**Plain TCP is the raw carrier.** `Endpoint.tcp` connects one
`LeanIn.Net.Tcp.PinnedClient` and applies no framing of its own; every read is
the pinned carrier's own chunk and every write is one whole buffer.

**Direct TLS is a preface and then an upgrade of one connection.** A NATS server
using `tls://` sends its `INFO` greeting in plaintext on the accepted connection
and only then begins the TLS handshake. So this channel connects one
`LeanIn.Net.Tcp.PinnedClient`, reads the greeting with this package's
`Tls.readPreface` on that handle, and passes that same handle to this package's
`Tls.start`, whose `sc_tls` session drives the handle's `Transport` dictionary.
`readPreface` has returned by then, so the handle it hands over is exactly the
connection the greeting arrived on. The preface read returns the first
newline-terminated line and refuses a plaintext suffix that arrived in the same
read, before any TLS byte is produced.
The greeting is the caller's first data, not the TLS session's: `connect` keeps
the exact bytes `readPreface` returned, and `Channel.read?` hands them back in
order — at most `readSize` bytes per call — before any TLS application byte.
Only once that preface is drained does a read continue on the upgraded stream;
those bytes are never fed to TLS and never dropped.

**WebSocket routes establish through `WebSocketLeanin`.** A `wss://` endpoint
dials the owner-lane pinned carrier through the pinned `WebSocketLeanin` client,
which verifies TLS — host identity, chain and handshake, with the endpoint's
`Config` as trust anchor — before sending any Upgrade request, so a peer the
TLS stage refuses is never sent an Upgrade. `ws://` uses the same pinned dial
with no TLS stage. The endpoint's `target` is the origin-form request path and
is validated before any byte is written.

**WebSocket routes are message-framed reads and view-backed writes.** The
connected channel holds the one `WebSocket.Client` that dial and Upgrade
established, and both the message-level receive and the Socket-pattern
byte-stream view run on that same client. `read?` and `readCancelable?` stay on
the message-level receive, so each returns one complete binary message payload,
in order, whatever `readSize` says; a read that observes the peer's close
returns `none`, and a later read refuses at once with
`.websocket (.transport .closed)`. `write` runs on the view's `write`: a
nonempty buffer is split into consecutive complete masked binary messages in
order at `WebSocket.writeFrameBytes` (1 MiB), an empty buffer sends no frame,
and a write after the peer's close was observed or after the channel closed is
refused with `.websocket (.transport .closed)` instead of waiting on the closed
session. Frames, message reassembly, message and fragment bounds, ping/pong and
the close handshake belong to `WebSocketLeanin`. A text message is a
non-fatal protocol failure rather than converted, because this channel carries
a byte stream and has no encoding rule for text; it does not release the
connection, so a later read can receive the next binary message.

**One read size; the carrier bounds it.** `readSize` is the largest number of
bytes one public byte-stream read returns, and it also bounds each chunk of the
direct-TLS preface that `read?` returns. The ordinary carrier read asks for it,
and the cancelable read goes through the carrier's sized cancelable read, which
returns at most `readSize` bytes and keeps any unreturned suffix in the
carrier's own buffer for the next read. On a WebSocket route a read returns a
message whole; `readSize` does not bound the layer's internal reads and never
splits a message. A WebSocket write runs on the layer's byte-stream view, which
fragments at `WebSocket.writeFrameBytes` (1 MiB), and an empty write sends no
frame. `readSize` is recorded on every endpoint for a uniform `Endpoint`
shape. Apart from the direct-TLS preface `connect` must keep, this module adds
no read or write queue of its own: each operation is one carrier operation, and
the carrier keeps its own buffering and ordering.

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
byte for the next public read, the carrier's sized read returns at most
`readSize` bytes, and the rest stays in the carrier's suffix for the next read.
A direct-TLS preface `connect` already received is delivered before the
upgraded stream is consulted. A WebSocket route passes the caller's stop and
the deadline still owed to the whole read into the layer's cancelable receive,
which is also where a pending pong write is retained: a stop or deadline that
wins while a pong is pending leaves that write with the layer, and the one
later public read that claims it resumes the same send before reading another
frame.

Trust, certificate verification and the host-name decision are the package
TLS adapter's over `sc_tls` v0.9.0: this module validates the endpoint's
`Tls.Config` before dialing a `tls://` or `wss://` endpoint and passes the
endpoint host and the adapter's `Config` through, whose `serverName` selects the
effective verified identity while the endpoint host remains what TCP dials.
For `wss://`, `WebSocket.Config` carries the effective name into the URL
authority and maps it back to the endpoint host through a resolver wrapper, so
the Upgrade `Host` authority becomes the effective server name; sc-http-lean
#248 supersedes that interim workaround with an override distinct from URL
authority. Verification is mandatory: `Tls.Config.insecureSkipVerify := true` is
refused with `Tls.Error.insecureSkipVerify` before any connection or TLS byte,
and no configuration path disables verification.

**Failure categories stay the pinned layer's, and establishment is separate
from operation.** A failed TCP connection reports `LeanIn.Net.Error` unchanged,
a failed preface read or handshake reports this package's `Tls.Error` unchanged,
and a failed WebSocket upgrade reports this package's `WebSocketError` —
`.protocol` for a refused or inconsistent handshake, `.transport` for the
carrier below it — all on `Channel.connect`'s establishment `Error`, so a
caller can distinguish the three stages and the causes inside each rather than
parse one flattened message.
A read, write or close after establishment reports `OperationError`, whose
`.transport` carries the byte carrier's own `LeanIn.Net.Error` and whose
`.websocket` carries the WebSocket layer's `WebSocketError` with its transport
cause still nested inside `.transport`; neither is a string fold.
A preface refusal leaves the plaintext connection unusable, so `connect` closes
the pinned client before reporting it; `Tls.start` already closes the handle on
a failed establishment, and `WebSocketLeanin` releases its carrier when the
upgrade fails. When the preface cleanup itself fails, its own message is
appended to the original failure instead of being discarded.

**A pinned route belongs to the carrier that connected it.** Every operation
that reaches the handle on `tcp://`, `ws://` and the TLS routes must run on
the carrier that established the connection. On a `tcp://` channel this module
calls the handle's own operations directly, so an operation from a foreign
carrier is refused before any socket work and that refusal is surfaced
unchanged: `OperationError.transport (.io "PinnedClient: operation is not on its
owning carrier")` for an established read, write or close, and
`Error.connect (.io …)` when establishment itself is refused. A WebSocket route
keeps the layer's own wrapper around the same typed cause. This module adds no
proxy that would hide or reclassify the handle's refusal.

The runtime surface is LeanIn-native: the public computations are
`LeanIn.Task.EAsync` on typed error channels, no executor is owned here, and no
`Std.Async` socket reactor is used.
-/

namespace Nats.Transport.LeanIn

/-- Where and how a channel connects.

Every route carries the server's host and port and the read size one byte-stream
read asks for. The TLS routes additionally carry the configuration the handshake
uses; the endpoint host is what the TCP dial reaches, and the verified identity
is `config.effectiveServerName host`, which is the configured `serverName` when
one is set. The WebSocket routes carry the origin-form `target` the upgrade
requests, and both default it to `/`.
-/
inductive Endpoint where
  /-- A `tcp://` server: connect one TCP client and carry bytes over it. -/
  | tcp (host : String) (port : UInt16) (readSize : UInt64 := 65536)
  /-- A `tls://` server: connect TCP, read its plaintext `INFO` line, upgrade
  that same socket to verified TLS, and hand the line to `read?` before any
  application byte of the upgraded stream. -/
  | tls (host : String) (port : UInt16) (config : Tls.Config)
      (readSize : UInt64 := 65536)
  /-- A `ws://` server: dial the owner-lane pinned carrier through the pinned
  `WebSocketLeanin` client, with `target` as the request path and `readSize`
  for the uniform endpoint shape; a WebSocket route reads whole messages and
  writes on the layer's byte-stream view. -/
  | ws (host : String) (port : UInt16) (target : String := "/")
      (readSize : UInt64 := 65536)
  /-- A `wss://` server: dial the owner-lane pinned carrier through the pinned
  `WebSocketLeanin` client, verifying TLS before the Upgrade, with `target` as
  the request path and `readSize` for the uniform endpoint shape; a WebSocket
  route reads whole messages and writes on the layer's byte-stream view. -/
  | wss (host : String) (port : UInt16) (config : Tls.Config)
      (target : String := "/") (readSize : UInt64 := 65536)

/-- Why establishing a channel failed.

`connect` is the TCP connection stage and carries the pinned transport category —
a refused connection, a resolution failure, an expired connect deadline or the
runtime's own I/O description. `tls` is the TLS stage and carries this
package's `Tls.Error`, either the plaintext preface read, the direct-TLS
handshake or a `wss://` TLS establishment refused by `WebSocketLeanin`, so a
caller still sees `connect`, `timeout` or `io` where the TLS adapter reported
one.
`websocket` is the WebSocket upgrade stage and carries this package's
`WebSocketError`, whose own `.transport` cause keeps the lower layer's
constructor.
-/
inductive Error where
  /-- The pinned client could not be connected; the cause is the transport category. -/
  | connect (error : LeanIn.Net.Error)
  /-- The plaintext preface or the TLS handshake failed; the cause is this package's `Tls.Error`. -/
  | tls (error : Tls.Error)
  /-- The WebSocket upgrade failed; the cause is the pinned WebSocket category. -/
  | websocket (error : WebSocketError)

/-- Why a byte operation on an established channel failed.

The carrier's own constructors stay visible instead of being folded into one
message: `.transport` is the byte transport below — a plain `Tcp.PinnedClient`
or the verified `Tls.Stream` of a direct-TLS route — and `.websocket` is the
WebSocket layer above its own pinned carrier, whose `.transport` constructor
still carries that lower cause.
A caller can therefore tell a protocol refusal from a carrier refusal without
parsing text.
-/
inductive OperationError where
  /-- The byte carrier failed; its typed cause is unchanged. -/
  | transport (error : LeanIn.Net.Error)
  /-- The WebSocket layer failed; a lower failure is still its typed `.transport` cause. -/
  | websocket (error : WebSocketError)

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
stream, or a WebSocket session over one of the two. -/
private inductive Connected where
  | tcp (client : LeanIn.Net.Tcp.PinnedClient)
  /-- The verified stream plus the plaintext preface read before the upgrade;
  `read?` delivers the preface before the stream's own bytes. -/
  | tls (stream : Tls.Stream) (preface : Std.Mutex Preface)
  | ws (client : WebSocket.Client)
  | wss (client : WebSocket.Client)

/-- A connected channel. The constructor and the connected carrier are private,
so a caller holds a channel only after `connect` has established it. -/
structure Channel where
  private mk ::
  /-- The carrier the connected socket became. -/
  private connected : Connected
  /-- The largest number of bytes one byte-stream read hands back. A WebSocket
  route reads one message payload per read, so the value does not split a
  message there; writes run on the layer's view and fragment at its own bound.
  -/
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
  /-- The negotiated TLS facts the successful establishment observed: `some`
  for a verified `tls` or `wss` carrier, `none` for `tcp` and `ws`. -/
  private facts : Option Tls.Facts

/-- Re-expose a computation's failure as its `Except` value on a wider error
channel, so `connect` can name the stage that failed instead of letting either
stage's error short-circuit past its cleanup. -/
private def captureAs {ε outer : Type} {α : Type}
    (computation : LeanIn.Task.EAsync ε α) :
    LeanIn.Task.EAsync outer (Except ε α) :=
  ⟨fun k ctx => computation.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-- Run a plain `IO` action as a computation on this module's error channel, so
the WebSocket session's mutable state and the direct-TLS preface's guarded state
are created inside `connect`, and a preface chunk can be taken on
`OperationError`, without an executor of this module's own. -/
private def liftIO {ε : Type} {α : Type} (act : IO α) : LeanIn.Task.EAsync ε α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO act)

/-- Render a transport failure for a cleanup message. -/
private def netErrorText : LeanIn.Net.Error → String
  | .connect message => s!"connect: {message}"
  | .dns message => s!"dns: {message}"
  | .deadline => "deadline"
  | .cancelled => "cancelled"
  | .busy => "busy"
  | .closed => "closed"
  | .io message => s!"io: {message}"

/-- Report a preface failure after closing the handle it came from.

The preface refusal is the original cause and `Tls.start` must not be reached, so
the connection is closed here. If closing fails too, that message is appended to
the cause rather than replacing it, so the caller learns that the connection was
also left behind. `readPreface` reports its failures as `connect`; the other
constructors are handled so a later preface failure can never be flattened by
omission. -/
private def failPreface {α : Type} (pc : LeanIn.Net.Tcp.PinnedClient)
    (original : Tls.Error) : LeanIn.Task.EAsync Error α := do
  match (← captureAs (LeanIn.Net.Tcp.PinnedClient.close pc) :
      Except LeanIn.Net.Error Unit) with
  | .ok () => throw (.tls original)
  | .error cleanup =>
    let detail := s!" (and the connection could not be closed: {netErrorText cleanup})"
    throw (.tls (match original with
      | .connect message => .connect (message ++ detail)
      | .io message => .io (message ++ detail)
      | .timeout => .io ("the preface read timed out" ++ detail)
      | .insecureSkipVerify | .clientIdentityPair | .invalidServerName => original))

/-- Report an expired preface deadline after closing the handle the preface read
was admitted on. The failure stays the TLS layer's `.timeout`, as it would have
been had the read itself timed out; a failed release is named inside
`.tls (.io …)` instead, because then the connection was not left cleanly. -/
private def failPrefaceTimeout {α : Type} (pc : LeanIn.Net.Tcp.PinnedClient) :
    LeanIn.Task.EAsync Error α := do
  match (← captureAs (LeanIn.Net.Tcp.PinnedClient.close pc) :
      Except LeanIn.Net.Error Unit) with
  | .ok () => throw (.tls .timeout)
  | .error cleanup =>
    throw (.tls (.io
      s!"the preface read timed out and the connection could not be closed: {netErrorText cleanup}"))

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
    (computation : LeanIn.Task.EAsync WebSocketError α) :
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

/-- Read one chunk bounded by the channel's `readSize` through a byte carrier's
sized cancelable read.

The carrier's sized read races only its non-consuming readiness wait against
the caller's stop and deadline, bounds every returned chunk by `readSize`, and
keeps any unreturned suffix in its own buffer for the next read, so either
winner leaves the buffered outcome and suffix intact. A carrier that does not
advertise a sized cancelable read is refused loudly rather than silently
returning a chunk past the channel's bound. -/
private def recvCancelableSized {carrier : Type}
    (transport : LeanIn.Net.Transport carrier) (connection : carrier)
    (hooks : LeanIn.Runtime.Hooks) (clock : LeanIn.Runtime.Clock) (readSize : UInt64)
    (stop : LeanIn.Task.Task Unit) (deadline : Option Std.Time.Millisecond.Offset) :
    LeanIn.Task.EAsync OperationError (Option (Option ByteArray)) :=
  match transport.recvSized? with
  | some recv => fromTransport (recv hooks clock connection readSize stop deadline)
  | none => throw (.transport (.io "the carrier offers no sized cancelable read"))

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

/-- Build a connected channel, creating the one read admission it owns. -/
private def mkConnected (connected : Connected) (facts : Option Tls.Facts)
    (readSize : UInt64) (hooks : LeanIn.Runtime.Hooks)
    (clock : LeanIn.Runtime.Clock) :
    LeanIn.Task.EAsync Error Channel := do
  let readAdmission ← (liftIO (Std.Mutex.new false) :
    LeanIn.Task.EAsync Error (Std.Mutex Bool))
  return ⟨connected, readSize, hooks, clock, readAdmission, facts⟩

/-- The transport category a resolution failure keeps. -/
private def resolveError : LeanIn.Runtime.Io.ResolveFailure → LeanIn.Net.Error
  | .failed message => .dns message
  | .local message => .io message

/-- Try each resolved address in order until one connection is accepted.

The default resolver's answers keep their order, so this is the same address
preference the host connect path uses. A refused connect is the typed
`.connect` category; when every address refuses, the last refusal is reported.
An empty answer is `.dns`, because no connection was attempted. -/
private partial def connectPinnedRecords (host : String) (records : Array LeanIn.Net.Resolved)
    (index : Nat) (last? : Option LeanIn.Net.Error) :
    LeanIn.Task.EAsync Error LeanIn.Net.Tcp.PinnedClient := do
  match records[index]? with
  | none =>
      match last? with
      | some error => throw (.connect error)
      | none => throw (.connect (.dns s!"the resolver returned no address for {host}"))
  | some record =>
      match (← captureAs (LeanIn.Net.Tcp.PinnedClient.connect record.address) :
          Except LeanIn.Net.Error LeanIn.Net.Tcp.PinnedClient) with
      | .ok client => pure client
      | .error error => connectPinnedRecords host records (index + 1) (some error)

/-- Connect the owner-pinned TCP carrier used by the `tcp://` and `tls://`
routes.

`PinnedClient.connect` takes a resolved address, so the host is resolved first
with the runtime's default resolver; a failed lookup is `.dns` and a local
lookup failure is `.io`. The `ws://` and `wss://` routes use no part of this
helper: they dial through `WebSocketLeanin.Client.connect`, which opens its own
pinned carrier. -/
private def connectPinned (host : String) (port : UInt16) :
    LeanIn.Task.EAsync Error LeanIn.Net.Tcp.PinnedClient := do
  match (← captureAs (LeanIn.Net.Resolver.default.resolveUntracked host port.toNat) :
      Except (LeanIn.Runtime.Io.ResolveFailure × LeanIn.Net.ResolvedSource)
        (Array LeanIn.Net.Resolved × LeanIn.Net.ResolvedSource)) with
  | .error (failure, _) => throw (.connect (resolveError failure))
  | .ok (records, _) => connectPinnedRecords host records 0 none

/-- Upgrade one connected handle to TLS. Production `connect` passes `none`, so
the stream is `Tls.start`'s own live-clock construction; the test-only seam in
`Channel.Testing` passes the clock its TLS stream arms its timers on, which lets
a virtual scenario keep the carrier loop's wheel on its harness clock. -/
private def startTls (tlsClock : Option LeanIn.Runtime.Clock)
    (client : LeanIn.Net.Tcp.PinnedClient) (host : String) (config : Tls.Config) :
    LeanIn.Task.EAsync Tls.Error Tls.Stream :=
  match tlsClock with
  | none => Tls.start client host config
  | some clock => Tls.Testing.startWithClock client host config clock

/-- A fresh unresolved stop token for one route's runtime controls. -/
private def newStop : IO (LeanIn.Task.Task Unit) := do
  let cell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let token ← (LeanIn.Task.Cancel.new : IO LeanIn.Task.Cancel)
  pure ⟨cell, token⟩

/-- Map the adapter's establishment stages onto the channel's establishment
categories. -/
private def channelErrorOfConnect : WebSocket.ConnectError → Error
  | .connect error => .connect error
  | .tls error => .tls error
  | .websocket error => .websocket error

/-- Establish a channel on a supplied runtime bookkeeping and clock pair.

Production `connect` supplies `LeanIn.Runtime.Hooks.new` and
`Runtime.Clock.live`; the test-only seam in `Channel.Testing` supplies a harness
clock, so a cancelable read's deadline is advanced rather than waited out on the
wall clock. The optional TLS clock is what the TLS stream's own timers arm on:
production leaves it to `Tls.start`, while the test-only seam supplies a live
clock whose arms stay off the scenario's carrier loop, so the harness clock
keeps that loop's wheel. -/
private def connectWith (hooks : LeanIn.Runtime.Hooks) (clock : LeanIn.Runtime.Clock)
    (tlsClock : Option LeanIn.Runtime.Clock)
    (endpoint : Endpoint) (prefaceDeadlineMs : Option Nat) :
    LeanIn.Task.EAsync Error Channel := do
  match endpoint with
  | .tcp host port readSize =>
    return ← mkConnected (.tcp (← connectPinned host port)) none readSize hooks clock
  | .tls host port config readSize =>
    match config.validate with
    | .error error => throw (.tls error)
    | .ok () =>
      let client ← connectPinned host port
      let prefaceResult ← match prefaceDeadlineMs with
        | none => captureAs (Tls.readPreface client)
        | some deadline => captureAs (Tls.readPrefaceUntil client 65536 deadline)
      match prefaceResult with
      | .error .timeout =>
        -- With no caller deadline the preface read's own constructors are the
        -- only ones that can reach here, so a timeout value keeps the
        -- pre-existing reporting rather than becoming the deadline's.
        match prefaceDeadlineMs with
        | some _ => failPrefaceTimeout client
        | none => failPreface client .timeout
      | .error error => failPreface client error
      | .ok info =>
        match (← captureAs (startTls tlsClock client host config) :
            Except Tls.Error Tls.Stream) with
        | .error error => throw (.tls error)
        | .ok stream =>
          let preface ← (liftIO (Std.Mutex.new { bytes := info, delivered := 0 }) :
            LeanIn.Task.EAsync Error (Std.Mutex Preface))
          return ← mkConnected (.tls stream preface)
            (some (Tls.Stream.tlsFacts stream)) readSize hooks clock
  | .ws host port target readSize =>
    let stop ← liftIO newStop
    let wsConfig : WebSocket.Config :=
      { host := host, port := port, target := target, tls := none }
    match (← captureAs (WebSocket.connect wsConfig hooks clock stop) :
        Except WebSocket.ConnectError WebSocket.Client) with
    | .error error => throw (channelErrorOfConnect error)
    | .ok ws => return ← mkConnected (.ws ws) none readSize hooks clock
  | .wss host port config target readSize =>
    match config.validate with
    | .error error => throw (.tls error)
    | .ok () =>
      let stop ← liftIO newStop
      let wsConfig : WebSocket.Config :=
        { host := host, port := port, target := target, tls := some config }
      match (← captureAs (WebSocket.connect wsConfig hooks clock stop) :
          Except WebSocket.ConnectError WebSocket.Client) with
      | .error error => throw (channelErrorOfConnect error)
      | .ok ws =>
        return ← mkConnected (.wss ws) (WebSocket.tlsFacts wsConfig)
          readSize hooks clock

/-- Connect a channel from its endpoint.

For `tcp://` this is one `Tcp.PinnedClient` connect. For `tls://` it is the
direct-TLS sequence on one connection: connect the pinned client, read the
plaintext `INFO` preface on it, then upgrade that same handle with `Tls.start`.

For `wss://` this is the pinned `WebSocketLeanin` dial with verified TLS before
the Upgrade: a peer the TLS stage refuses never receives an upgrade request, and
the TLS refusal stays `Error.tls` while an Upgrade refusal stays
`Error.websocket`. `ws://` uses the same pinned dial with no TLS stage; TCP/DNS
failures stay `Error.connect`.

A caller may bound the direct-TLS plaintext preface read with an absolute
monotonic-millisecond deadline. When it expires while the preface is still
outstanding, the pinned connection — still hidden inside this computation — is
closed before the failure is reported, and the failure is the TLS adapter's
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
  connectWith hooks clock none endpoint prefaceDeadlineMs

/-- The negotiated TLS facts this established channel observed, read-only:
`some { serverName, verified := true }` after a verified `tls://` or `wss://`
establishment — naming the effective server name — and `none` for `tcp://` and
`ws://`. No channel exists for a failed establishment. `verified = true` is
derived from mandatory-verification `sc_tls` handshake completion, not an
independently observed flag: pinned `sc_tls` v0.9.0 exposes no verified query
(sc-tls-lean #27). -/
def tlsFacts? (channel : Channel) : Option Tls.Facts := channel.facts

/-- Read the next chunk of the byte stream.

A direct-TLS route first returns the plaintext `INFO` preface `connect` read,
in byte order and at most the endpoint's `readSize` bytes per call; once that
preface is drained, a read continues on the upgraded stream. A plain route
returns at most the endpoint's `readSize` bytes from the carrier either way. A
WebSocket route reads through the message-level receive on the same client that
carries the layer's byte-stream view, returning one binary message's payload,
whatever its size; a read that observes the peer's close returns `none`, and a
later read refuses with `.websocket (.transport .closed)`. `none` is the end of
the stream. The preface was received before the upgrade, so it is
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
        match ← fromTransport ((LeanIn.Net.Tcp.PinnedClient.transport).recv client channel.readSize) with
        | some bytes => return some bytes
        | none => return none
    | .tls stream preface => do
        match ← liftIO (takePreface preface channel.readSize) with
        | some bytes => return some bytes
        | none =>
          match ← fromTransport (Tls.recv stream channel.readSize) with
          | some bytes => return some bytes
          | none => return none
    | .ws client => fromWebSocket (WebSocket.recv client)
    | .wss client => fromWebSocket (WebSocket.recv client))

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
the next read receives the same bytes in the same order; the carrier's sized
read returns at most `readSize` bytes and keeps any unreturned suffix in its
own buffer for the next read. A direct-TLS preface
`connect` already received is delivered first, in `readSize`-bounded chunks,
because those bytes are the channel's own and arrived before the upgraded
stream. A WebSocket route receives through the layer's message-level cancelable
path on the same client that carries its byte-stream view, with the same stop
and the deadline still owed to the whole read, so a message is returned whole,
a later read after an observed peer close refuses with
`.websocket (.transport .closed)`, and a pong write left pending by a
cancellation stays with the layer, which owns that send and resumes it on the
next read. The channel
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
        recvCancelableSized LeanIn.Net.Tcp.PinnedClient.transport client
          channel.hooks channel.clock channel.readSize stop deadline
    | .tls stream preface => do
        match ← liftIO (takePreface preface channel.readSize) with
        | some bytes => return (some (some bytes))
        | none =>
            recvCancelableSized (Tls.Stream.transport stream) stream
              channel.hooks channel.clock channel.readSize stop deadline
    | .ws client => fromWebSocket (WebSocket.recv? client stop deadline)
    | .wss client => fromWebSocket (WebSocket.recv? client stop deadline))

/-- Write one whole buffer.

A plain or TLS route hands the complete buffer to the carrier and completes only
after the carrier accepted it. A WebSocket route runs on the layer's
byte-stream view: an empty buffer sends no frame and completes without carrier
work, while a nonempty buffer is sent as consecutive complete masked binary
messages of at most `WebSocket.writeFrameBytes` octets (1 MiB) in order,
completing after the last one was accepted. A write after the peer's close was
observed or after this channel closed is refused with `.websocket (.transport
.closed)` rather than waiting on the closed session. A failure is the carrier's
or the WebSocket layer's typed cause on `OperationError`.
-/
def write (channel : Channel) (bytes : ByteArray) :
    LeanIn.Task.EAsync OperationError Unit :=
  match channel.connected with
  | .tcp client =>
      fromTransport ((LeanIn.Net.Tcp.PinnedClient.transport).sendAll client #[bytes])
  | .tls stream _ =>
      fromTransport (Tls.sendAll stream #[bytes])
  | .ws client => do
      let _ ← fromWebSocket (WebSocket.write client bytes)
      return ()
  | .wss client => do
      let _ ← fromWebSocket (WebSocket.write client bytes)
      return ()

/-- Release the connection.

The first close tears the connection down: a plain pinned client closes its
connection. A TLS stream sends `close_notify` and closes the pinned client it
owns. A WebSocket route first signals any parked read's stop and waits for its
settlement and admission release, then sends a normal close frame, waits for
the peer's answer, and releases the transport; a close concurrent with an
outstanding read therefore sequences behind that read rather than racing its
receive admission.

**A close after a successful close succeeds without closing again.** The
carrier owns that result: a TCP client whose native close was acknowledged
makes a later call a no-op, a TLS stream reports the first close's successful
outcome without producing another `close_notify`, and the WebSocket adapter
reports the closed state without writing a second close frame. Two sequential
closes on one channel therefore both return `.ok ()`, on every route — `tcp`,
`tls`, `ws` and `wss` — and the peer sees exactly one normal close exchange.
This operation keeps no close state of its own; the carriers do.

A close that fails, including the first, still reports the failure: the
carrier's or the WebSocket layer's typed cause on `OperationError`. Whether a
close attempted after a failed close retries or reports that failure again is
the carrier's own behaviour, not a promise this operation adds.
-/
def close (channel : Channel) : LeanIn.Task.EAsync OperationError Unit :=
  match channel.connected with
  | .tcp client =>
      fromTransport ((LeanIn.Net.Tcp.PinnedClient.transport).close client)
  | .tls stream _ =>
      fromTransport (Tls.close stream)
  | .ws client => fromWebSocket (WebSocket.close client)
  | .wss client => fromWebSocket (WebSocket.close client)

/-! **Test-only seams.** Nothing here is part of the production channel surface:
`connect` always supplies `Runtime.Clock.live`, and a caller of the production
API never observes this namespace. -/
namespace Testing

/-- **Test-only:** connect a channel on a harness clock.

  The connection is built by the same `connectWith` sequence as `connect`, so the
channel and its public reads — including a WebSocket session's carrier reads
and deadline budgets, which carry the harness clock in the WebSocket controls —
use the harness clock for timer operations. The direct-TLS stream is the one
exception: it is established on the test-only `Tls.Testing.detachedLiveClock`,
whose sleeps and deadlines keep real time and arm on the default context instead
of on the loop's wheel that this harness clock drives. Only the direct-TLS
stream's own pump, close and handshake timers take that route; a public read,
stop or deadline still races the harness clock. The harness's virtual instant is
the monotone nanosecond reading reported by `Clock.now`, and the public channel
keeps that clock unchanged. Tests must run this while the carrier's `PinnedClient` owner
loop is active, using the suite's `withCarrierLoop` and `runWith` virtual
driver. That driver advances `harness` within the owner-loop lifetime;
`Runtime.runVirtual` without a carrier owner loop is unsupported. The
connect-time preface read is left unbounded, so no wall-clock deadline enters
such a scenario. -/
def connectWithHarnessClock (harness : LeanIn.Runtime.HarnessClock)
    (endpoint : Endpoint) :
    LeanIn.Task.EAsync Error Channel := do
  let hooks ← (liftIO LeanIn.Runtime.Hooks.new :
    LeanIn.Task.EAsync Error LeanIn.Runtime.Hooks)
  let clock := LeanIn.Runtime.HarnessClock.clock harness
  connectWith hooks clock (some Tls.Testing.detachedLiveClock) endpoint none

end Testing

end Channel

end Nats.Transport.LeanIn
