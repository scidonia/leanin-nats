/-
  The WebSocket channel a transport reads and writes.

  A NATS-over-WebSocket connection is the NATS byte stream carried inside
  RFC 6455 binary messages.  This module owns that outer layer: it connects
  through the shared `WebSocketStd` client (which resolves, connects, verifies a
  `wss://` peer, completes the upgrade and masks every outbound frame), hands
  each binary message's payload to the caller, sends each buffer as one binary
  message, and closes the session.  The inner layer — the greeting, `CONNECT`,
  `PING`/`PONG`, subscriptions and the rest — is the core's, so this module
  never looks at the bytes it carries.

  The carrier runs over `ws://` or `wss://`.  A plaintext connection completes
  the upgrade directly.  A `wss://` connection's TLS session is the shared
  client's: it verifies the peer's certificate chain and host name before the
  upgrade is sent, and there is no insecure mode, so a `wss://` connection
  either has a verified peer or fails.

  A text frame is not a NATS byte stream.  `read?` reports it as a transport
  failure instead of re-encoding it, because a text payload the peer chose to
  send as UTF-8 is not necessarily the bytes it meant the client to parse, and
  silently converting it would hide that mismatch.

  ## Stopping

  The shared client admits one read and one application send at a time and
  returns `.busy` rather than queueing, so this module serializes what the NATS
  transport can issue concurrently: one read at a time through the read gate,
  and application sends through one write lock.  A shutdown marks the channel
  closed (so no new read or write enters), releases a parked read through the
  carrier's cancellation handle when one exists, waits for the in-flight read
  or write to return, and only then closes the carrier.  That ordering is what
  keeps `WebSocketStd.close` from refusing its work with `.busy`.  The first
  close performs that shutdown and every other close call observes the same
  outcome: a concurrent close waits for it and a later close reads its settled
  result, so a close still in flight is never reported as success and a failed
  close reaches all its callers with the same typed failure.

  Cancellation is signalled only for a parked read.  A cancelled carrier also
  refuses a `wss://` write at its next phase boundary, so a shutdown that had to
  wake a read may not deliver its closing frame; the cancel signal has one edge
  and the carrier has one handle, with no second way to release the parked read.
  An idle shutdown therefore sends the closing frame and runs the close handshake
  under the configured close bound.  A close whose carrier refuses for any other
  reason — an expired close deadline, a failed release other than the peer having
  already disconnected, a peer that ends without its closing frame, or a `.busy`
  refusal outlasting the bound — is reported as a typed `ChannelFailure` by
  `Channel.closeDetailed` rather than as a shutdown that did not happen, and so
  is a carrier I/O exception.  `Channel.close` keeps the previous `IO Unit` shape
  for direct callers and raises that failure.  Exactly two outcomes complete a
  shutdown that reported a failure: the cancellation this close itself signalled
  for a parked read, and the carrier's final write-half shutdown finding the
  socket already disconnected by the peer once the close exchange is over.  The
  latter is a teardown race, not a close that did not happen, so it is
  recognised and documented at `disconnectedShutdown` rather than reported.
-/
import WebSocketStd
import TransportStd
import Std.Http
import Std.Async.Timer
import NatsTransport.WS.TLS

namespace Nats
namespace Transport
namespace WS

open Std
open Std.Async

/-- What a caller may configure on one channel connection.

Only what the shared client can perform is offered.  The previous library also
leaked its own request headers, several offered subprotocols, a send queue and
timeout, and an idle ping; the shared client has none of those, so none of them
is a knob here.  `subprotocol` is the one optional protocol the client offers
and requires echoed.

`connectTimeoutMs` bounds name resolution and every TCP connect attempt.
`handshakeTimeoutMs` bounds the whole connect beyond that — the TLS handshake,
the upgrade request, and the upgrade response — as one deadline.  A `wss://`
deadline is reported as a TLS timeout in each of those phases, including a
deadline that elapses while the HTTP upgrade response is awaited: the previous
carrier carried the upgrade response stream inside its TLS failure category, so
this keeps that classification.  The shared client names the phase a failure
came from, but this module assigns categories by scheme and cause alone, so a
`wss://` setup that expires before TLS begins — the overall deadline during name
resolution or the TCP connect — keeps the TLS timeout category.  That pre-TLS
residual is a compatibility choice, not a second classification.
`recvChunkBytes` is the size of one parked carrier
read; a WebSocket read still returns one whole message, however many chunks it
arrived in.  `closeTimeoutMs` bounds the close handshake and the wait for an
in-flight read or write to return. -/
structure Options where
  /-- The bound on name resolution and every TCP connect attempt. -/
  connectTimeoutMs : Nat := 10000
  /-- The bound on the TLS handshake, upgrade request and upgrade response. -/
  handshakeTimeoutMs : Nat := 5000
  /-- The one subprotocol offered; the peer must echo it exactly. -/
  subprotocol : Option String := none
  /-- The bytes one parked carrier read asks for. -/
  recvChunkBytes : Nat := 65536
  /-- The bound on the close handshake and on waiting for an in-flight operation. -/
  closeTimeoutMs : Nat := 2000
  /-- The largest whole message accepted.  The shared client judges this from
  each frame header, before the payload is retained. -/
  maxMessageBytes : Nat := 4 <<< 20
  /-- The most fragments one fragmented message may carry. -/
  maxMessageFragments : Nat := 1024

/-- The channel's state gate: closed, and which operation is in flight.

The in-flight flags are what a shutdown waits on.  They are set before the
carrier call and cleared after it returns, so a close that sets `closed` and
then observes neither flag may call the carrier's close without racing a read
or write that had not started yet. -/
private structure Gate where
  /-- No new read or write is admitted. -/
  closed : Bool := false
  /-- A receive is in flight. -/
  reading : Bool := false
  /-- An application send is in flight. -/
  writing : Bool := false

/-- Whether a channel operation may enter. -/
private inductive Admission where
  /-- The channel is open and this operation entered. -/
  | admitted
  /-- The channel has begun shutting down. -/
  | closed
  /-- Another operation of the same kind is already in flight. -/
  | busy

/-- Why a channel operation failed: the TLS carrier's own failure, a WebSocket
protocol or bound refusal, or the carrier connection's failure.  The categories
are kept because the client's recovery turns on them: a lost carrier connection
is retried, while a text frame where NATS bytes were expected, a message past
the carrier's bounds, and a protocol refusal are the connection's terminal
condition and end the client with their text, as they did before recovery. -/
inductive ChannelFailure where
  /-- The verified TLS stream failed. -/
  | tls (error : TLS.Error)
  /-- A WebSocket protocol, text or message-bound refusal: the connection cannot
  continue past it. -/
  | protocol (message : String)
  /-- The WebSocket session or carrier connection failed. -/
  | transport (message : String)
  deriving Repr

/-- A channel failure in words. -/
def ChannelFailure.message : ChannelFailure → String
  | .tls error => Nats.Transport.WS.TLS.errorMessage error
  | .protocol message => message
  | .transport message => message

/-- One open connection: the shared WebSocket client and the shutdown
bookkeeping. -/
structure Channel where
  private mk ::
  /-- The shared RFC 6455 client over its taken-over carrier. -/
  private client : WebSocketStd.Client
  /-- The carrier's cancellation handle, signalled first on shutdown. -/
  private cancel : TransportStd.Cancel
  /-- The admission and shutdown state. -/
  private gate : Std.Mutex Gate
  /-- One application send at a time, since the shared client refuses a second
  with `.busy` rather than queueing it. -/
  private writeLock : Std.Mutex Unit
  /-- The bound on the close handshake and on waiting for in-flight work. -/
  private closeTimeoutMs : Nat
  /-- The one shutdown's result, shared by every close caller: a concurrent
  caller waits for it and a later caller reads it, so no close call reports
  success for a shutdown it did not observe complete. -/
  private closeOutcome : IO.Promise (Except ChannelFailure Unit)

/-- Why the connection API could not produce a channel.

The categories are the ones the previous carrier exposed, kept because a caller
retries a listener that is not up yet and does not retry a refused certificate
or a refused upgrade.  A `wss://` TLS refusal is reported through this type only
by the plain `Channel.connect`; `connectDetailed` keeps it apart as
`ConnectFailure.tls`. -/
inductive ConnectError where
  /-- The URI's scheme is not one this carrier speaks. -/
  | unsupportedScheme (scheme : String)
  /-- The URI names no host. -/
  | missingHost
  /-- Name resolution produced no address, or failed. -/
  | resolve (host : String) (message : String)
  /-- No resolved address could be connected to. -/
  | connect (message : String)
  /-- Connecting or the handshake exceeded its timeout. -/
  | timeout
  /-- The peer's response was not a valid HTTP response head. -/
  | malformedResponse (message : String)
  /-- The peer refused the upgrade. -/
  | rejected (message : String)
  /-- Reading or writing the carrier failed during the upgrade. -/
  | io (message : String)
  deriving Repr, BEq

/-- A connect error in words, naming the repair where there is one. -/
def ConnectError.message : ConnectError → String
  | .unsupportedScheme scheme => s!"unsupported scheme {scheme} (only ws and wss are supported)"
  | .missingHost => "URI has no host"
  | .resolve host message => s!"cannot resolve {host}: {message}"
  | .connect message => s!"cannot connect: {message}"
  | .timeout => "timed out"
  | .malformedResponse message => s!"malformed handshake response: {message}"
  | .rejected message => s!"handshake rejected: {message}"
  | .io message => s!"I/O error: {message}"

instance : ToString ConnectError where
  toString := ConnectError.message

/-- Why a detailed channel connect failed: the TLS carrier's own failure, or the
connection and upgrade's.  The two are kept apart so a caller can report a
refused certificate as a TLS failure while a refused TCP connection, a refused
upgrade and a protocol refusal stay connection failures. -/
inductive ConnectFailure where
  /-- The TLS carrier refused the peer or could not complete its handshake. -/
  | tls (error : TLS.Error)
  /-- The connection or the WebSocket upgrade failed. -/
  | upgrade (error : ConnectError)
  deriving Repr

/-- The TLS cause of a failure, when the primary cause is one.

`cleanupFailed` carries the operation's failure beside the carrier release's;
only the operation's cause decides the category, because a release that happens
to fail inside the TLS session does not turn a protocol or carrier failure into
a TLS one. -/
private def transportTls? : WebSocketStd.Error → Option _root_.Tls.Error
  | .cleanupFailed operation _ => transportTls? operation
  | .transport (.tls error) => some error
  | _ => none

/-- Whether a close's reported failure is the cancellation this close itself
signalled to release a parked read.  Only the disconnected-socket release
(`disconnectedShutdown`) completes a close as well: an expired close deadline, a
failed carrier release other than that one, and a peer that ends without its
closing frame are failures the caller must see.  A compound failure is never this
cancellation, because its carrier release failed as well. -/
private def cancelledByThisClose (abrupt : Bool) : WebSocketStd.Error → Bool
  | .transport .cancelled => abrupt
  | _ => false

/-- Whether a close's reported failure is the carrier's final write-half shutdown
finding the socket already disconnected by the peer.

`TransportStd` releases a close's carrier by queueing its `close_notify`, freeing
the TLS session, and then shutting down the socket's write side.  A peer that
ends the TCP connection immediately after its Close reply leaves no write side to
shut down, so the kernel reports `ENOTCONN`.  The pinned carrier catches that
raised `IO.Error` and records it as a `sendFailed` detail, which Lean renders as
`"shutting down the socket write side: invalid argument (error code: 107, socket
is not connected)"`: 107 is Linux's `ENOTCONN` and the text is libuv's fixed
description, not a locale-dependent `strerror`.

This is a teardown race, not a close that did not happen.  The failure is only
reachable after the close exchange is over — the peer's Close was observed (or
the frame layer had already ended) and the carrier is being released — and every
frame the close offered was already exchanged, so the channel reports the close
as complete instead of failing a caller for a race it cannot control.

The carrier flattens its raised `IO.Error` into the `sendFailed` detail, so that
detail is the one place the disconnected-socket cause can be recognised; the
`WebSocketStd.Error`/`TransportStd.Error` variant around it stays typed.  The
match is exact and names both the release step and the cause: another release
failure, another shutdown failure, a deadline, and a protocol refusal stay
failures the caller sees. -/
private def disconnectedShutdown : WebSocketStd.Error → Bool
  | .transport (.sendFailed detail) =>
      match detail.dropPrefix? "shutting down the socket write side: " with
      | some cause =>
          cause == "invalid argument (error code: 107, socket is not connected)"
      | none => false
  | _ => false

/-- The text of one WebSocket failure, keeping a failed carrier release visible
without letting it replace the cause that ended the operation. -/
private def describe : WebSocketStd.Error → String
  | .transport cause => TransportStd.Error.toString cause
  | .protocol message => message
  | .messageLimit bound => s!"the WebSocket message exceeded the {bound}-byte bound"
  | .fragmentLimit bound => s!"the WebSocket message exceeded the {bound}-fragment bound"
  | .busy => "the WebSocket client refused the operation because another operation is in progress"
  | .cleanupFailed operation cleanup =>
      describe operation ++ "; releasing the WebSocket carrier failed: "
        ++ TransportStd.Error.toString cleanup

/-- Whether the WebSocket layer refused the connection's protocol rather than
reporting its carrier failed.

A text message where a binary NATS stream was expected, a message past the
carrier's byte or fragment bounds, and a protocol violation are the layer's
statement that this connection cannot continue.  A compound failure is
classified by its operation: the failed carrier release does not turn a
protocol refusal into a transport loss. -/
private def protocolRefusal : WebSocketStd.Error → Bool
  | .cleanupFailed operation _ => protocolRefusal operation
  | .protocol _ => true
  | .messageLimit _ => true
  | .fragmentLimit _ => true
  | _ => false

/-- An operation-time failure.  A TLS carrier cause and a protocol or bound
refusal keep their own categories; every other cause — a carrier read or write
failure, a cancelled operation, an expired deadline — is a transport failure. -/
private def operationFailure (error : WebSocketStd.Error) : ChannelFailure :=
  match transportTls? error with
  | some tls => .tls (TLS.ofCarrier tls)
  | none =>
    if protocolRefusal error then
      .protocol (describe error)
    else
      .transport (describe error)

/-- A close failure as the channel's operation failure.  A TLS carrier cause
keeps its typed category; every other cause, including the close deadline,
carries transport text with the close step named, so a caller can tell it
apart from a data-path failure. -/
private def closeFailure (error : WebSocketStd.Error) : ChannelFailure :=
  match operationFailure error with
  | .tls failure => .tls failure
  | .protocol message => .transport s!"closing the WebSocket carrier failed: {message}"
  | .transport message => .transport s!"closing the WebSocket carrier failed: {message}"

/-- One connection failure as the public connect error. -/
private def connectError (host : String) : WebSocketStd.Error → ConnectError
  | .cleanupFailed operation _ => connectError host operation
  | .transport (.tls tls) => tlsConnectError (TLS.ofCarrier tls)
  | .transport (.resolveFailed detail) => .resolve host detail
  | .transport (.connectFailed detail) => .connect detail
  | .transport (.sendFailed detail) => .io detail
  | .transport (.receiveFailed detail) => .io detail
  | .transport (.invalidUrl detail) => .connect detail
  | .transport (.unsupportedScheme scheme) => .unsupportedScheme scheme
  | .transport (.alpnMismatch protocol) =>
      .connect s!"the peer selected ALPN protocol {protocol}, but this carrier speaks http/1.1"
  | .transport .deadlineExpired => .timeout
  | .transport .cancelled => .io "the connection was cancelled"
  | .transport (.protocolFailed failure) => .malformedResponse (reprStr failure)
  -- The shared transport refuses a one-shot HTTP/2 exchange with `h2`; the
  -- WebSocket client speaks HTTP/1.1, so this case keeps the transport's error
  -- exhaustive and is carried as a connection refusal.
  | .transport (.h2 failure) =>
      .connect (TransportStd.Error.toString (TransportStd.Error.h2 failure))
  | .protocol message =>
      match message.dropPrefix? "unsupported websocket scheme: " with
      | some scheme => .unsupportedScheme scheme.toString
      | none =>
        match message.dropPrefix? "invalid websocket URL: " with
        | some _ => .connect message
        | none => .rejected message
  | .messageLimit bound =>
      .malformedResponse s!"the upgrade message exceeded the {bound}-byte bound"
  | .fragmentLimit bound =>
      .malformedResponse s!"the upgrade message exceeded the {bound}-fragment bound"
  | .busy => .io "the connection was refused because another operation is in progress"
where
  tlsConnectError : TLS.Error → ConnectError
    | .connect message => .connect message
    | .timeout => .timeout
    | .io message => .io message

/-- A connect-time failure, split by the rule the carrier promises: a `wss://`
connection's TLS refusal and its expired overall deadline are TLS failures,
while a name or TCP failure, an upgrade refusal and a protocol refusal are
upgrade failures.  The expired deadline is a TLS failure whether it elapses
during the TLS handshake or while waiting for the HTTP upgrade response,
because the previous carrier carried the upgrade response stream inside its TLS
failure category and this mapping keeps that classification.  The shared client
reports the failing phase, but the phase does not change the category: a
`wss://` setup that expires before TLS begins — during name resolution or the
TCP connect — keeps the same TLS timeout category, decided by scheme and cause
so the caller sees the documented classification. -/
private def connectFailure (scheme : String) (host : String) :
    WebSocketStd.Error → ConnectFailure :=
  let rec go : WebSocketStd.Error → ConnectFailure
    | .cleanupFailed operation _ => go operation
    | .transport (.tls tls) =>
        if scheme == "wss" then ConnectFailure.tls (TLS.ofCarrier tls)
        else ConnectFailure.upgrade (ConnectError.connect (TLS.errorMessage (TLS.ofCarrier tls)))
    | .transport .deadlineExpired =>
        if scheme == "wss" then ConnectFailure.tls .timeout
        else ConnectFailure.upgrade ConnectError.timeout
    | error => ConnectFailure.upgrade (connectError host error)
  go

/-- The host a URI's authority names, for a resolution failure's diagnostic. -/
private def hostOf (uri : Std.Http.URI) : String :=
  match uri.authority with
  | some authority =>
      match authority.host with
      | .name name => toString name
      | .ipv4 address => toString address
      | .ipv6 address => toString address
  | none => ""

/-- The shared client's configuration for one connection. -/
private def carrierConfig (options : Options) (tls : TLSConfig)
    (cancel : TransportStd.Cancel) : WebSocketStd.Config :=
  let offset (milliseconds : Nat) : Option Std.Time.Millisecond.Offset :=
    some (Std.Time.Millisecond.Offset.ofNat milliseconds)
  { transport :=
      { connectTimeout := offset options.connectTimeoutMs
        deadline := offset options.handshakeTimeoutMs
        cancel := some cancel
        tlsCaFile := tls.caFile.map toString
        recvChunkSize := options.recvChunkBytes.toUInt64 }
    maxMessageBytes := options.maxMessageBytes
    maxMessageFragments := options.maxMessageFragments
    subprotocol := options.subprotocol
    closeTimeout := offset options.closeTimeoutMs }

/-- Connect to `uri` and complete the WebSocket upgrade, keeping a TLS carrier
failure and an upgrade failure apart.

`ws://` is the plaintext carrier.  A `wss://` connection's refused certificate,
failed handshake, and expired overall connect deadline are `tls`; a URI that
does not resolve, a refused TCP connection, an unparseable or rejected upgrade,
and a socket that closes during the upgrade are `upgrade`.  The deadline covers
the TLS handshake, the upgrade request and the upgrade response, and a `wss://`
deadline is a TLS timeout in each phase — including while the upgrade response
is awaited, matching the previous carrier's classification of the upgrade
response stream.  A `wss://` setup that expires before TLS begins takes the same
category even though the shared client reports the phase: this mapping decides
by scheme and cause, so the caller's classification is unchanged.  The ordinary
`Channel.connect` reports both through one connect error. -/
def Channel.connectDetailed (uri : Std.Http.URI) (options : Options := {})
    (tls : TLSConfig := {}) : IO (Except ConnectFailure Channel) := do
  let cancel ← TransportStd.Cancel.new
  let scheme := uri.scheme.val
  let host := hostOf uri
  match ← WebSocketStd.connect (carrierConfig options tls cancel) (toString uri) with
  | .error failure => return .error (connectFailure scheme host failure.cause)
  | .ok client =>
      let gate ← Std.Mutex.new ({} : Gate)
      let writeLock ← Std.Mutex.new ()
      let closeOutcome ← IO.Promise.new
      return .ok ⟨client, cancel, gate, writeLock, options.closeTimeoutMs, closeOutcome⟩

/-- Connect to `uri` and complete the WebSocket upgrade.

A URI that is not `ws://` or `wss://`, a server that refuses the upgrade, and a
socket that never answers are the connect error's own cases, returned as they
are so the caller's diagnostic names the actual cause.  For `wss://`, `tls`
names an optional certificate-authority file; the peer's certificate chain and
the URI's host are verified before the upgrade is sent, and no configuration
makes the connection skip them. -/
def Channel.connect (uri : Std.Http.URI) (options : Options := {})
    (tls : TLSConfig := {}) : IO (Except ConnectError Channel) := do
  match ← Channel.connectDetailed uri options tls with
  | .ok channel => return .ok channel
  | .error (ConnectFailure.tls error) => return .error (tlsConnectError error)
  | .error (ConnectFailure.upgrade error) => return .error error
where
  tlsConnectError : TLS.Error → ConnectError
    | .connect message => .connect message
    | .timeout => .timeout
    | .io message => .io message

/-- Run an action and keep its error as a value. -/
private def attempted (action : IO α) : IO (Except IO.Error α) :=
  try
    return .ok (← action)
  catch error => return .error error

/-- Sleep for a number of milliseconds without blocking the runtime's thread. -/
private def sleepMillis (milliseconds : Nat) : IO Unit :=
  Async.block do
    let sleep ← Sleep.mk (Std.Time.Millisecond.Offset.ofNat milliseconds)
    Sleep.wait sleep

/-- Admit one receive, unless the channel has begun shutting down or another
receive is in flight. -/
private def Channel.admitRead (channel : Channel) : IO Admission :=
  channel.gate.atomically do
    let gate ← get
    if gate.closed then return .closed
    if gate.reading then return .busy
    set { gate with reading := true }
    return .admitted

/-- Release the receive admission. -/
private def Channel.releaseRead (channel : Channel) : IO Unit :=
  channel.gate.atomically do
    set { (← get) with reading := false }

/-- Admit one application send, unless the channel has begun shutting down.

There is no busy answer for a write: concurrent sends are serialized by the
write lock rather than refused, so only a closing channel refuses one. -/
private def Channel.admitWrite (channel : Channel) : IO Bool :=
  channel.gate.atomically do
    let gate ← get
    if gate.closed then
      return false
    else
      set { gate with writing := true }
      return true

/-- Release the send admission. -/
private def Channel.releaseWrite (channel : Channel) : IO Unit :=
  channel.gate.atomically do
    set { (← get) with writing := false }

/-- Read one WebSocket message's payload, keeping a TLS carrier failure apart
from the WebSocket layer's.

A binary message is the NATS byte stream.  `none` means the session closed — the
carrier ended cleanly or the peer sent its close frame, which the transport
reports as the connection's end.  A text message is a protocol refusal, not a
TLS or transport one: NATS has no UTF-8 payload rule, and the client ends with
it rather than treating the connection as a recoverable loss. -/
def Channel.readDetailed? (channel : Channel) :
    IO (Except ChannelFailure (Option ByteArray)) := do
  match ← channel.admitRead with
  | .closed => return .error (.transport "the WebSocket session is closed")
  | .busy => return .error (.transport "the WebSocket session is already being read")
  | .admitted =>
    try
      match ← attempted (WebSocketStd.receive? channel.client) with
      | .error error => return .error (.transport (toString error))
      | .ok (.error failure) => return .error (operationFailure failure)
      | .ok (.ok none) => return .ok none
      | .ok (.ok (some (.binary bytes))) => return .ok (some bytes)
      | .ok (.ok (some (.close _ _))) => return .ok none
      | .ok (.ok (some (.text text))) =>
        let preview := String.ofList (text.toList.take 40)
        return .error (.protocol
          s!"the server sent a text frame ({text.utf8ByteSize} bytes, starting {repr preview}), \
             which is not a NATS byte stream")
    finally
      channel.releaseRead

/-- Read one WebSocket message's payload.

A binary message is the NATS byte stream.  `none` means the session has closed
and the messages already received have been taken.  A text message is reported
as a transport failure rather than converted: NATS has no UTF-8 payload rule,
and the caller ends the client with this failure. -/
def Channel.read? (channel : Channel) : IO (Except String (Option ByteArray)) := do
  match ← Channel.readDetailed? channel with
  | .ok result => return .ok result
  | .error failure => return .error (ChannelFailure.message failure)

/-- Send one NATS byte buffer as one binary WebSocket message, keeping a TLS
carrier failure apart from the WebSocket layer's.

Application sends are serialized: the shared client refuses a second concurrent
send with `.busy`, and a NATS transition waits for its turn instead of turning
that local conflict into a transport failure.  A channel that has begun
shutting down refuses the buffer, because the transport cannot honestly claim
the bytes were carried. -/
def Channel.writeDetailed (channel : Channel) (bytes : ByteArray) :
    IO (Except ChannelFailure Unit) := do
  if ← channel.admitWrite then
    try
      channel.writeLock.atomically fun _ => do
        match ← attempted (WebSocketStd.sendBinary channel.client bytes) with
        | .error error => return .error (.transport (toString error))
        | .ok (.error failure) => return .error (operationFailure failure)
        | .ok (.ok ()) => return .ok ()
    finally
      channel.releaseWrite
  else
    return .error (.transport "the WebSocket session is closed")

/-- Send one NATS byte buffer as one binary WebSocket message.

A channel that has begun shutting down refuses the buffer, because the transport
cannot honestly claim the bytes were carried. -/
def Channel.write (channel : Channel) (bytes : ByteArray) : IO (Except String Unit) := do
  match ← Channel.writeDetailed channel bytes with
  | .ok () => return .ok ()
  | .error failure => return .error (ChannelFailure.message failure)

/-- Wait until no read or write is in flight, bounded by `milliseconds`. -/
private partial def awaitIdle (channel : Channel) (milliseconds : Nat) : IO Unit := do
  let busy ← channel.gate.atomically do
    let gate ← get
    return gate.reading || gate.writing
  if busy && milliseconds > 0 then
    sleepMillis 5
    awaitIdle channel (milliseconds - 5)
  else
    return ()

/-- Close the connection and report the outcome as a typed failure, so a
background shutdown cannot lose it.  `Channel.close` is the raising wrapper for
direct callers.

The first call performs the shutdown; every close call shares its result.  A
concurrent caller waits for the shutdown to settle and a later caller reads the
settled outcome, so a still-pending close never reports success and a failed
close returns its typed failure to every caller.  The carrier's cancellation
handle is signalled only when a receive is in flight: that is the one admission
the shared client's close refuses, and the signal releases it.  With no read
parked nothing is cancelled, so the carrier's closing frame is written and the
close handshake runs under the configured close bound.

Success is `.ok ()`.  A shutdown that reported a failure still completes when
that failure is the cancellation the shutdown itself signalled for a parked read,
or the carrier's final write-half shutdown finding the socket the peer already
disconnected (`disconnectedShutdown`: the close exchange is over, so only the
socket release raced the peer's end).  A `.busy` refusal that outlasts the bound,
an expired close deadline, a peer that ends without its closing frame, and every
other failed carrier release are returned as `ChannelFailure` (TLS causes kept
typed, everything else transport text).  A carrier I/O exception is caught at
this boundary and returned the same way. -/
def Channel.closeDetailed (channel : Channel) : IO (Except ChannelFailure Unit) := do
  let (first, readParked) ← channel.gate.atomically do
    let gate ← get
    if gate.closed then
      return (false, false)
    set { gate with closed := true }
    return (true, gate.reading)
  if first then do
    -- Any exception escaping the shutdown is turned into this call's typed
    -- failure before the shared promise is resolved: a close caller waiting on
    -- that promise must receive a result, never a hang.
    let outcome ← match ← attempted (do
        -- The close admission refuses a live read, and a parked read can only
        -- be released through this handle.  With no read in flight nothing is
        -- cancelled, so the closing frame and the peer's answering close are
        -- not cut short; a `wss://` write would stop at the next TLS boundary
        -- if the handle were fired.
        if readParked then channel.cancel.signal
        awaitIdle channel channel.closeTimeoutMs
        let rec closeCarrier (remaining : Nat) : IO (Except ChannelFailure Unit) := do
          match ← attempted (WebSocketStd.close channel.client (some 1000)
              "the client closed the connection") with
          | .error error =>
              return .error (.transport s!"closing the WebSocket carrier failed: {error}")
          | .ok (.ok ()) => return .ok ()
          | .ok (.error .busy) =>
              if remaining > 0 then
                sleepMillis 5
                closeCarrier (remaining - 5)
              else
                return .error (.transport
                  s!"the WebSocket carrier did not accept its close within \
                     {channel.closeTimeoutMs} ms")
          | .ok (.error error) =>
              if cancelledByThisClose readParked error then
                return .ok ()
              else if disconnectedShutdown error then
                -- The close exchange is over and only the final socket release
                -- raced the peer's own end; the close itself completed.
                return .ok ()
              else
                return .error (closeFailure error)
        closeCarrier channel.closeTimeoutMs) with
      | .ok outcome => pure outcome
      | .error error =>
          pure (.error (.transport s!"closing the WebSocket carrier failed: {error}"))
    IO.Promise.resolve outcome channel.closeOutcome
    return outcome
  else
    -- A concurrent or later close observes the one shutdown rather than
    -- claiming success: a close still in flight stays pending here, and a
    -- failed close hands the same typed failure to this caller.
    match ← IO.wait channel.closeOutcome.result? with
    | some outcome => return outcome
    | none =>
        return .error (.transport "the close ended without reporting a result")

/-- Close the connection and raise a detailed close failure.

This is the direct caller's entry point; it keeps the previous `IO Unit` shape
and reports a close that did not complete as an `IO.Error` naming the carrier's
cause.  Every caller observes the one shutdown: a concurrent close waits for it
and a later close reads its settled result, so a failed close raises here for
every caller and only a shutdown that completed cleanly returns normally. -/
def Channel.close (channel : Channel) : IO Unit := do
  match ← Channel.closeDetailed channel with
  | .ok () => pure ()
  | .error (.protocol message) => throw (IO.userError message)
  | .error (.transport message) => throw (IO.userError message)
  | .error (.tls error) =>
      throw (IO.userError
        s!"closing the WebSocket carrier failed: {TLS.errorMessage error}")

end WS
end Transport
end Nats
