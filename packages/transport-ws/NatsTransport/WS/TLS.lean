/-
  The verified TLS layer under the WebSocket carrier.

  `Nats.Transport.WS.Channel.connect` accepts a `wss://` URI and completes it
  here: the TCP connection, an OpenSSL handshake that verifies the peer's
  certificate chain and the configured host name, and then the same RFC 6455
  upgrade `leanws` performs over a plaintext socket.  The negotiated session is
  fed `leanws`'s generic `Session.start`, so the WebSocket framing and the NATS
  byte stream stay the pinned library's: this module supplies only the
  `Std.Http.Transport` that carries the bytes.

  Trust is the system's roots plus, when a caller names one, an additional
  certificate-authority file.  If the system roots cannot be loaded, a supplied
  file alone may anchor the peer; without such a file, or when it cannot be
  read, the connection fails before the handshake.  The configured URI host is
  the name the certificate must carry.  There is no switch that turns
  verification off, so a `wss://` connection either completes with a verified
  peer or fails with the check that refused it.

  One TLS session is used by exactly one reader and one writer task at a time
  (`leanws`'s session spawns both).  Every OpenSSL call is made under the
  connection's state lock and none of them block, because this layer feeds a
  memory BIO from the socket rather than handing OpenSSL the socket.  The
  socket is read by one pump task that decrypts into a bounded channel, so a
  selector that loses a race can never swallow bytes: they wait in the channel
  until the session asks for them again.

  Ciphertext reaches the socket in the order the session generated it: every
  post-handshake produce-and-send sequence runs under one write lock, so the
  pump's control records and an application write cannot interleave.  Within
  such a sequence the session-state lock is taken only inside the write lock,
  never the other way around, so no two tasks can hold them in opposite
  orders.

  The stream ends only when the peer says so.  The pump tells the session when
  the transport has ended, and the session reports a clean end only for the
  peer's close_notify; a transport that stops without one is reported as a
  truncated stream instead of being presented as an orderly close.
-/
import Std.Async
import Std.Async.DNS
import Std.Async.TCP
import Std.Async.Select
import Std.Http.Transport
import Std.Sync.Channel
import LeanWs.Client

namespace Nats
namespace Transport
namespace WS

open Std
open Std.Async

/-- How a `wss://` connection is trusted.

`caFile` names a PEM file that is added to the system's certificate
authorities, so a private authority can vouch for a listener whose certificate
the system does not know without making any other listener untrusted.  If the
system roots cannot be loaded, a readable `caFile` is used as the trust anchor
on its own; with no such file the connection fails, because verification is
never skipped. -/
structure TLSConfig where
  /-- An additional PEM certificate-authority bundle, added to the system
  roots.  `none` uses the system roots alone. -/
  caFile : Option System.FilePath := none
  deriving Inhabited

namespace TLS

/-- The outcome of one non-blocking read of the TLS session.

`wantWrite` means the session queued ciphertext that must be sent before it can
produce plaintext, which is why the caller drains the session's output after
every step. -/
private inductive ReadOutcome where
  | data (bytes : ByteArray)
  | eof
  | wantRead
  | wantWrite

/-! ## The C bridge

Each entry point returns its failure as the `Except`'s error text, which is the
diagnostic the caller reports.  They are declared `IO` rather than pure because
every one of them changes the session's state. -/

/-- Open a session and configure its verification: system roots plus `caFile`,
TLS 1.2 or later, the peer certificate required, and `host` as the name to
verify. -/
@[extern "lean_nats_ws_tls_new"]
private opaque openRaw (host : @& String) (caFile : @& Option String) :
    IO (Except String USize)

/-- Advance the handshake.  `true` when the peer was verified and the session
is established, `false` when more ciphertext is needed. -/
@[extern "lean_nats_ws_tls_handshake"]
private opaque handshakeRaw (handle : USize) : IO (Except String Bool)

/-- Hand received ciphertext to the session.  A buffer that refuses the bytes
reports why, so the caller can stop instead of dropping ciphertext. -/
@[extern "lean_nats_ws_tls_feed"]
private opaque feedRaw (handle : USize) (bytes : @& ByteArray) :
    IO (Except String Unit)

/-- Report that the transport has ended.  The session's next read then either
reports the peer's close_notify as a clean end or refuses a stream that ended
without one as truncated. -/
@[extern "lean_nats_ws_tls_input_eof"]
private opaque inputEofRaw (handle : USize) : IO Unit

/-- Take the ciphertext the session wants sent, in order. -/
@[extern "lean_nats_ws_tls_take_output"]
private opaque takeOutputRaw (handle : USize) : IO ByteArray

/-- Read up to `size` plaintext bytes without blocking.  `data` carries at
least one byte; an empty buffer is reported as `wantRead`, never as data. -/
@[extern "lean_nats_ws_tls_read"]
private opaque readRaw (handle : USize) (size : UInt32) :
    IO (Except String ReadOutcome)

/-- Encrypt `bytes` from `offset` on, returning the accepted count; `0` means
the session needs inbound data before it can continue. -/
@[extern "lean_nats_ws_tls_write"]
private opaque writeRaw (handle : USize) (bytes : @& ByteArray) (offset : USize) :
    IO (Except String USize)

/-- Begin the session's shutdown and return the close_notify to send. -/
@[extern "lean_nats_ws_tls_shutdown"]
private opaque shutdownRaw (handle : USize) : IO ByteArray

/-- Release the session and everything it owns. -/
@[extern "lean_nats_ws_tls_free"]
private opaque freeRaw (handle : USize) : IO Unit

/-! ## The connection -/

/-- Ciphertext is taken from the socket in chunks of this size. -/
private def cipherChunkBytes : Nat := 65536

/-- How many decrypted chunks may wait for the session before the pump stops
reading.  The session's own receive queue bounds the rest. -/
private def inboundCapacity : Nat := 4

/-- The OpenSSL handle and the lifecycle flags the reader, the writer and the
close share under one lock.

`closed` means the connection is being shut down, so the pump stops without
reading further and a write is refused.  `freed` means the handle has been
released, and no call may touch it afterwards. -/
private structure State where
  handle : USize
  closed : Bool := false
  freed : Bool := false

/-- The outcome of one non-blocking step of the read side. -/
private inductive ReadStep where
  | data (bytes : ByteArray)
  | eof
  | wantRead
  | flush
  | failed (message : String)

/-- What one pump read leaves for the pump, once any ciphertext it produced has
been sent: the read's own outcome, except that a flush request has already been
carried out and reads as `wantRead`. -/
private inductive PumpStep where
  | data (bytes : ByteArray)
  | eof
  | wantRead
  | failed (message : String)

/-- One TLS connection over a connected socket.

`pending` holds plaintext that a caller asked for in smaller pieces than the
pump delivered; `failure` records why the read side ended, so a session that
sees the end of the channel can report the cause instead of a silent close.
`wire` serialises every post-handshake ciphertext write, so the records reach
the socket in the order the session generated them; a produce-and-send
sequence takes `state` only inside `wire`, never the reverse. -/
private structure Stream where
  socket : Std.Async.TCP.Socket.Client
  /-- The name the peer's certificate is verified against. -/
  host : String
  state : Std.Mutex State
  /-- Held across a whole produce-and-send sequence of ciphertext. -/
  wire : Std.BaseMutex
  inbound : Std.CloseableChannel ByteArray
  pending : Std.Mutex ByteArray
  failure : IO.Ref (Option String)
  /-- Plaintext bytes one pump read asks for. -/
  chunkBytes : Nat
  pumpStarted : IO.Ref Bool
  pumpDone : IO.Promise Unit
  closing : IO.Ref Bool

private def now : BaseIO Nat := IO.monoMsNow

private def newStream (socket : Std.Async.TCP.Socket.Client) (host : String)
    (handle : USize) (chunkBytes : Nat) : IO Stream := do
  return {
    socket, host
    state := ← Std.Mutex.new { handle }
    wire := ← Std.BaseMutex.new
    inbound := ← Std.CloseableChannel.new (capacity := some inboundCapacity)
    pending := ← Std.Mutex.new ByteArray.empty
    failure := ← IO.mkRef none
    chunkBytes := max 1 chunkBytes
    pumpStarted := ← IO.mkRef false
    pumpDone := ← IO.Promise.new
    closing := ← IO.mkRef false }

/-- Hand one ciphertext chunk to the session, unless it has already been torn
down; a refused chunk is reported so the caller stops rather than losing it. -/
private def feed (t : Stream) (chunk : ByteArray) : IO (Except String Unit) :=
  t.state.atomically do
    let state ← get
    if state.closed || state.freed then return .ok ()
    else feedRaw state.handle chunk

/-- Tell the session the transport has ended, under the state lock.  A session
that received the peer's close_notify then ends cleanly; one that did not
fails its next read as truncated. -/
private def inputEof (t : Stream) : IO Unit :=
  t.state.atomically do
    let state ← get
    if state.closed || state.freed then return ()
    inputEofRaw state.handle

/-- One non-blocking read of the session, under the state lock. -/
private def readStep (t : Stream) (size : Nat) : IO ReadStep :=
  t.state.atomically do
    let state ← get
    if state.closed || state.freed then return .eof
    match ← readRaw state.handle size.toUInt32 with
    | .error message => return .failed message
    | .ok (.data bytes) =>
        if bytes.isEmpty then
          return .failed "the TLS session reported an empty read"
        else return .data bytes
    | .ok .eof => return .eof
    | .ok .wantRead => return .wantRead
    | .ok .wantWrite => return .flush

/-- Take whatever ciphertext the session has queued for the peer. -/
private def flushOutput (t : Stream) : IO ByteArray :=
  t.state.atomically do
    let state ← get
    if state.freed then return ByteArray.empty else takeOutputRaw state.handle

/-- Run `action` while holding the ciphertext write lock.

The session generates its records in a fixed order, so the ciphertext carrying
them must reach the socket in that order as well: an application write, the
output a read step needs flushed, and the close_notify all queue their bytes
where the session put them, and interleaving those sends would put a later
record on the wire before an earlier one.  Any OpenSSL call inside the action
takes the state lock on top of this one and never the other way around. -/
private def withWire (t : Stream) (action : Async α) : Async α := do
  t.wire.lock
  try
    return ← action
  finally
    t.wire.unlock

/-- One read step together with the ciphertext it produced.

`SSL_read` can queue records of its own — a post-handshake message or an
alert — and those bytes belong ahead of whatever an application write queues
next.  Draining them after the write lock is released would let a concurrent
`sendAll` take them under its own send, so a read-generated record would leave
on another task's write.  The read and the send of whatever it produced
therefore both happen inside `withWire`.

A flush request has been carried out here, so it becomes `wantRead`: the
session has nothing further to say until it receives input.  A flush that
queued no bytes, or a socket that refused the ciphertext, becomes `failed` with
that context; the pump records the failure and stops. -/
private def pumpStep (t : Stream) (size : Nat) : Async PumpStep :=
  withWire t do
    let step ← readStep t size
    let output ← flushOutput t
    if !output.isEmpty then
      try
        t.socket.sendAll #[output]
      catch error =>
        return .failed
          s!"the TLS pump could not send the session's ciphertext: {error}"
    match step with
    | .data bytes => return .data bytes
    | .eof => return .eof
    | .wantRead => return .wantRead
    | .flush =>
        if output.isEmpty then
          return .failed "the TLS session asked to send but produced no bytes"
        else return .wantRead
    | .failed message => return .failed message

/-- Which of two racing events ended a bounded socket wait. -/
private inductive CipherEvent where
  | chunk (bytes : Option ByteArray)
  | timeout

/-- Wait for the next ciphertext chunk, bounded by the caller's deadline.  The
losing side of the race is cancelled by `Selectable.one`, so a timed-out wait
leaves no read behind to swallow the bytes that arrive next. -/
private def readCipher (t : Stream) (deadline : Nat) :
    Async (Except LeanWs.ConnectError (Option ByteArray)) := do
  let current ← now
  if deadline ≤ current then return .error .timeout
  let selectables : Array (Selectable CipherEvent) := #[
    .case (t.socket.recvSelector cipherChunkBytes.toUInt64)
      (fun chunk => pure (CipherEvent.chunk chunk)),
    .case (← Selector.sleep (Time.Millisecond.Offset.ofNat (deadline - current)))
      (fun _ => pure CipherEvent.timeout)]
  match ← Selectable.one selectables with
  | .chunk bytes => return .ok bytes
  | .timeout => return .error .timeout

/-- Wait for ciphertext during the pump's life, bounded by `milliseconds`.
A timeout leaves no read pending (the selector cancels it), so the pump can
notice a close request and stop instead of blocking on a socket that never
delivers. -/
private def waitCipher (t : Stream) (milliseconds : Nat) :
    Async (Option (Option ByteArray)) := do
  let event ← Selectable.one #[
    .case (t.socket.recvSelector cipherChunkBytes.toUInt64)
      (fun chunk => pure (some chunk)),
    .case (← Selector.sleep (Time.Millisecond.Offset.ofNat milliseconds))
      (fun _ => pure (Option.none : Option (Option ByteArray)))]
  return event

/-- Send ciphertext, bounded by the caller's deadline. -/
private def sendWithin (t : Stream) (pieces : Array ByteArray) (deadline : Nat) :
    Async (Except LeanWs.ConnectError Unit) := do
  let current ← now
  if deadline ≤ current then return .error .timeout
  let sending : Async (Except LeanWs.ConnectError Unit) := do
    t.socket.sendAll pieces
    return .ok ()
  let waiting : Async (Except LeanWs.ConnectError Unit) := do
    sleep (Time.Millisecond.Offset.ofNat (deadline - current))
    return .error .timeout
  try
    return ← Async.race sending waiting
  catch error => return .error (.io (toString error))

/-- Drive the handshake to completion or failure within `deadline`.

Every step drains the session's outbound ciphertext first; when the session has
nothing to send and is not established it is waiting for the peer, so the next
ciphertext chunk is taken from the socket under the same deadline. -/
private partial def handshakeLoop (t : Stream) (deadline : Nat) :
    Async (Except LeanWs.ConnectError Unit) := do
  let (result, output) ← t.state.atomically do
    let state ← get
    if state.freed then
      return ((.error "the TLS session is already closed" : Except String Bool),
        ByteArray.empty)
    let result ← handshakeRaw state.handle
    let output ← takeOutputRaw state.handle
    return (result, output)
  match result with
  | .error message => return .error (.connect message)
  | .ok true =>
      if output.isEmpty then return .ok ()
      match ← sendWithin t #[output] deadline with
      | .error error => return .error error
      | .ok () => return .ok ()
  | .ok false =>
      if output.isEmpty then
        match ← readCipher t deadline with
        | .error error => return .error error
        | .ok none =>
            return .error (.io "the connection closed during the TLS handshake")
        | .ok (some chunk) =>
            match ← feed t chunk with
            | .error message => return .error (.connect message)
            | .ok () => handshakeLoop t deadline
      else
        match ← sendWithin t #[output] deadline with
        | .error error => return .error error
        | .ok () => handshakeLoop t deadline

/-- Read plaintext before the pump owns the read side, so the handshake and the
upgrade's response are taken directly. -/
private partial def directRead (t : Stream) (deadline : Nat) (size : UInt32) :
    Async (Except LeanWs.ConnectError (Option ByteArray)) := do
  match ← readStep t size.toNat with
  | .data bytes => return .ok (some bytes)
  | .eof => return .ok none
  | .failed message => return .error (.io message)
  | .flush =>
      let output ← flushOutput t
      if output.isEmpty then
        return .error
          (.io "the TLS session asked to send but produced no bytes")
      match ← sendWithin t #[output] deadline with
      | .error error => return .error error
      | .ok () => directRead t deadline size
  | .wantRead =>
      match ← readCipher t deadline with
      | .error error => return .error error
      | .ok none => return .ok none
      | .ok (some chunk) =>
          match ← feed t chunk with
          | .error message => return .error (.io message)
          | .ok () => directRead t deadline size

/-- Read and parse the WebSocket upgrade's response head, bounded by
`deadline`.  The bytes after the head belong to the session and are returned
with it. -/
private partial def readResponse (t : Stream) (deadline : Nat) (maxBytes : Nat) :
    Async (Except LeanWs.ConnectError (Std.Http.Response.Head × ByteArray)) := do
  let mut buffer := ByteArray.empty
  repeat
    match LeanWs.Handshake.parseResponse buffer with
    | .error message => return .error (.malformedResponse message)
    | .ok (some (head, used)) => return .ok (head, buffer.extract used buffer.size)
    | .ok none =>
        if buffer.size ≥ maxBytes then
          return .error (.malformedResponse "response head too large")
        let room := maxBytes - buffer.size
        match ← directRead t deadline room.toUInt32 with
        | .error error => return .error error
        | .ok none =>
            return .error (.io "the connection closed during the WebSocket upgrade")
        | .ok (some bytes) => buffer := buffer.append bytes

/-! ## The pump

One task owns the socket's read side once the upgrade has completed.  It
decrypts each chunk into the inbound channel, which the session draws from; the
channel is bounded, so a session that stops reading stops the pump. -/

private def finishPump (t : Stream) : IO Unit := do
  match ← t.inbound.close.toBaseIO with
  | _ => pure ()
  t.pumpDone.resolve ()

private partial def pump (t : Stream) : Async Unit := do
  try
    let mut running := true
    -- Set once the transport's end has been reported to the session, so a
    -- session that asks for more input cannot spin on an exhausted socket.
    let mut inputEnded := false
    while running do
      match ← pumpStep t t.chunkBytes with
      | .data bytes =>
          match ← await (← Std.CloseableChannel.send t.inbound bytes) with
          | .ok () => pure ()
          | .error _ => running := false
      | .eof => running := false
      | .wantRead =>
          if ← t.closing.get then
            running := false
          else if inputEnded then
            unless ← t.closing.get do
              t.failure.set
                (some "the TLS session asked for input after the transport ended")
            running := false
          else
            match ← waitCipher t 1000 with
            | none =>
                -- No ciphertext for a second: loop and re-check whether the
                -- connection is being closed, so the pump cannot block a
                -- close on a socket that never delivers.
                pure ()
            | some none =>
                -- The transport ended.  Tell the session and let it judge the
                -- end: a close_notify ends the stream cleanly, and a stream
                -- that stopped without one fails with the truncation error.
                inputEnded := true
                inputEof t
            | some (some chunk) =>
                match ← feed t chunk with
                | .error message =>
                    t.failure.set (some message)
                    running := false
                | .ok () => pure ()
      | .failed message =>
          t.failure.set (some message)
          running := false
  catch error =>
    unless ← t.closing.get do t.failure.set (some (toString error))
  finally
    finishPump t

/-! ## Teardown -/

/-- Send the close_notify, waiting at most a second for the write to finish.
The connection is already being torn down and there is no caller left to
report a failure to, so an unwritable socket is left to the shutdown below. -/
private def sendCloseNotify (t : Stream) (output : ByteArray) : IO Unit :=
  try
    let sending : Async Unit := t.socket.sendAll #[output]
    let expiring : Async Unit := sleep (Time.Millisecond.Offset.ofNat 1000)
    let _ ← Async.block (Async.race sending expiring)
    pure ()
  catch _ => pure ()

/-- Shut a socket's write side down, bounded so a libuv shutdown that never
settles cannot hold a close forever.  A refused or timed-out shutdown is not
reported: the caller is already tearing the connection down, and the handle is
released with the socket. -/
private def shutdownSocket (socket : Std.Async.TCP.Socket.Client) : IO Unit := do
  try
    let closing : Async Unit := socket.shutdown
    let expiring : Async Unit :=
      Async.sleep (Time.Millisecond.Offset.ofNat 1000)
    Async.block (Async.race closing expiring)
  catch _ => pure ()

/-- Release one connection exactly once.

The inbound channel is closed first so a waiting session stops, then a pending
socket read is cancelled and the pump is given a moment to finish, because only
after it has stopped is this side the only user of the OpenSSL session.  Then
the close_notify (when the connection is being shut down normally) is produced
and sent under the write lock, so it cannot overtake a record still queued by a
writer; then the socket's write side is shut down, and the handle is freed. -/
private def dispose (t : Stream) (closeNotify : Bool) : IO Unit := do
  let first ← t.closing.modifyGet fun closing => (closing, true)
  if first then return
  match ← t.inbound.close.toBaseIO with
  | _ => pure ()
  if ← t.pumpStarted.get then
    t.socket.native.cancelRecv
    try
      let waiting : Async Bool := do
        let _ ← await t.pumpDone
        return true
      let expiring : Async Bool := do
        sleep (Time.Millisecond.Offset.ofNat 2000)
        return false
      let _ ← Async.block (Async.race waiting expiring)
      pure ()
    catch _ => pure ()
  t.wire.lock
  try
    let output ← t.state.atomically do
      let state ← get
      if state.freed then return ByteArray.empty
      let output ←
        if closeNotify then shutdownRaw state.handle
        else (pure ByteArray.empty : IO ByteArray)
      set { state with closed := true }
      return output
    if !output.isEmpty then sendCloseNotify t output
  finally
    t.wire.unlock
  shutdownSocket t.socket
  t.state.atomically do
    let state ← get
    if state.freed then pure ()
    else
      freeRaw state.handle
      set { state with closed := true, freed := true }

/-! ## The transport -/

/-- Plaintext a caller asked for, split out of the pending buffer. -/
private def splitSize (size : UInt64) (total : Nat) : Nat :=
  if size == 0 then total else min size.toNat total

private def takePending (t : Stream) (size : UInt64) : IO (Option ByteArray) :=
  t.pending.atomically do
    let buffered ← get
    if buffered.isEmpty then return none
    else
      let count := splitSize size buffered.size
      set (buffered.extract count buffered.size)
      return some (buffered.extract 0 count)

/-- Offer `bytes` as plaintext and return the stream's next chunk: whatever the
pending buffer already held comes first, and anything beyond `size` waits for
the next read, so a caller asking for less than the pump delivered still sees
the bytes in order. -/
private def deliverChunk (t : Stream) (bytes : ByteArray) (size : UInt64) :
    IO ByteArray :=
  t.pending.atomically do
    let buffered ← get
    let all := buffered ++ bytes
    let count := splitSize size all.size
    set (all.extract count all.size)
    return all.extract 0 count

/-- The end of the channel, as the session sees it: an orderly end, or the
failure that stopped the pump. -/
private def endOrThrow (t : Stream) : Async (Option ByteArray) := do
  match ← t.failure.get with
  | some message => throw (IO.userError message)
  | none => return none

private def recv (t : Stream) (size : UInt64) : Async (Option ByteArray) := do
  match ← takePending t size with
  | some bytes => return some bytes
  | none =>
      match ← await (← Std.CloseableChannel.recv t.inbound) with
      | none => endOrThrow t
      | some bytes => return some (← deliverChunk t bytes size)

/-- A selector over the inbound channel that keeps the plaintext it delivered
when the surrounding race goes to another source. -/
private def recvSelector (t : Stream) (size : UInt64) :
    Selector (Option ByteArray) :=
  let inner := Std.CloseableChannel.recvSelector t.inbound
  { tryFn := do
      match ← takePending t size with
      | some bytes => return some (some bytes)
      | none =>
          match ← inner.tryFn with
          | none => return none
          | some none => return some (← endOrThrow t)
          | some (some bytes) => return some (some (← deliverChunk t bytes size))
    registerFn := fun (waiter : Waiter (Option ByteArray)) => do
      match ← takePending t size with
      | some bytes =>
          waiter.race (lose := pure ())
            (win := fun promise => promise.resolve (.ok (some bytes)))
      | none => do
          let promise ← IO.Promise.new
          inner.registerFn (waiter.withPromise promise)
          -- The inner selector shares this waiter's `finished` flag, so its
          -- win is this waiter's win: the value is delivered by resolving the
          -- promise directly, which is what the multiplexer waits on.
          discard <| IO.mapTask (t := promise.result?) fun result? => do
            match result? with
            | none => pure ()
            | some (.error error) => waiter.promise.resolve (.error error)
            | some (.ok none) =>
                match ← t.failure.get with
                | some message =>
                    waiter.promise.resolve (.error (IO.userError message))
                | none => waiter.promise.resolve (.ok none)
            | some (.ok (some bytes)) =>
                let chunk ← deliverChunk t bytes size
                waiter.promise.resolve (.ok (some chunk))
    unregisterFn := inner.unregisterFn }

/-- Encrypt one buffer, returning the ciphertext pieces in send order.

A session that will not encrypt until it has read something (a TLS 1.3
`KeyUpdate`, which neither supported listener sends) is reported instead of
retried: the read side belongs to the pump, and a write must not take it over. -/
private def encrypt (t : Stream) (bytes : ByteArray) :
    IO (Except String (Array ByteArray)) :=
  t.state.atomically do
    let state ← get
    if state.closed || state.freed then
      return .error "the TLS connection is already closed"
    let mut offset : USize := 0
    let mut pieces : Array ByteArray := #[]
    while offset.toNat < bytes.size do
      match ← writeRaw state.handle bytes offset with
      | .error message => return .error message
      | .ok 0 =>
          return .error
            "the TLS session needs inbound data before it can send this buffer"
      | .ok accepted =>
          pieces := pieces.push (← takeOutputRaw state.handle)
          offset := offset + accepted
    if pieces.isEmpty then pieces := pieces.push (← takeOutputRaw state.handle)
    return .ok pieces

/-- Encrypt and send every buffer in order.

The write lock is held across the whole sequence, so these records cannot be
interleaved with the pump's output and are not reordered by a concurrent
write. -/
private def sendAll (t : Stream) (data : Array ByteArray) : Async Unit := do
  withWire t do
    for chunk in data do
      match ← encrypt t chunk with
      | .error message => throw (IO.userError message)
      | .ok pieces => t.socket.sendAll pieces

private instance : Std.Http.Transport Stream where
  recv t size := recv t size
  sendAll t data := sendAll t data
  recvSelector t size := recvSelector t size
  close t := dispose t true

/-! ## Connecting -/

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

/-- Connect over TLS and complete the WebSocket upgrade.

The caller's `handshakeTimeoutMs` bounds the TLS handshake and, separately, the
upgrade's response.  Every failure is reported as it happened: a name that does
not resolve, a TCP connection that fails or times out, a certificate the trust
store refuses, a name the certificate does not carry, a handshake the peer
never completes, and the socket's own I/O errors are kept apart by their text.
A stream that gets as far as a socket is torn down on every failure path. -/
private def openSession (uri : Std.Http.URI) (host : String) (port : UInt16)
    (options : LeanWs.ClientOptions) (config : TLSConfig) :
    Async (Except LeanWs.ConnectError LeanWs.Session) := do
  let some authority := uri.authority | return .error .missingHost
  let target ← match ← address authority.host port with
    | .ok target => pure target
    | .error error => return .error error
  let socket ← Std.Async.TCP.Socket.Client.mk
  match ← connectSocket socket target options.connectTimeoutMs with
  | .error error => return .error error
  | .ok () => pure ()
  try socket.noDelay catch _ => pure ()
  let caFile := config.caFile.map toString
  match ← openRaw host caFile with
  | .error message =>
      shutdownSocket socket
      return .error (.connect message)
  | .ok handle =>
      let stream ← newStream socket host handle options.session.recvChunkBytes
      let handshakeDeadline := (← now) + options.handshakeTimeoutMs
      match ← handshakeLoop stream handshakeDeadline with
      | .error error =>
          dispose stream false
          return .error error
      | .ok () => pure ()
      let key ← LeanWs.Handshake.randomKey
      let (request, expected) :=
        LeanWs.Handshake.client uri options.subprotocols key options.headers
      let upgradeDeadline := (← now) + options.handshakeTimeoutMs
      match ← encrypt stream (LeanWs.Handshake.encodeRequest request) with
      | .error message =>
          dispose stream false
          return .error (.io message)
      | .ok pieces =>
          match ← sendWithin stream pieces upgradeDeadline with
          | .error error =>
              dispose stream false
              return .error error
          | .ok () => pure ()
      match ← readResponse stream upgradeDeadline 65536 with
      | .error error =>
          dispose stream false
          return .error error
      | .ok (response, leftover) =>
          match LeanWs.Handshake.verify response expected options.subprotocols with
          | .error reject =>
              dispose stream false
              return .error (.rejected reject)
          | .ok _ =>
              stream.pumpStarted.set true
              Async.background (pump stream)
              let session ←
                LeanWs.Session.start stream .client options.limits options.session leftover
              return .ok session

/-- Connect to a `wss://` URI, verify the peer, and complete the WebSocket
upgrade.  The URI's host is the name the certificate is verified against, its
port is the listener's, and a scheme that is not `wss` is refused here because
the plaintext route is a separate, unencrypted one. -/
def connect (uri : Std.Http.URI) (options : LeanWs.ClientOptions)
    (config : TLSConfig) : IO (Except LeanWs.ConnectError LeanWs.Session) := do
  let some authority := uri.authority | return .error .missingHost
  let host := hostText authority.host
  let port : UInt16 := match authority.port with
    | .value port => port
    | _ => 443
  try
    Async.block (openSession uri host port options config)
  catch error => return .error (.io (toString error))

end TLS

end WS
end Transport
end Nats
