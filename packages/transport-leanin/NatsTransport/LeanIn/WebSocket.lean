import Http.WebSocket.ByteView
import LeanIn.Net.Resolver
import LeanIn.Net.Transport
import LeanIn.Runtime.Time
import LeanIn.Task.Sync
import TransportLeanin.Config
import TransportLeanin.Error
import WebSocketLeanin.Client
import WebSocketLeanin.Config
import WebSocketLeanin.Error
import WebSocketLeanin.Socket
import NatsTransport.LeanIn.Tls
import Tls

/-!
# The thin WebSocket adapter over `WebSocketLeanin`

This module owns no RFC 6455 protocol code. Dialing the carrier, the HTTP upgrade handshake,
the RFC 6455 frame/message pump, masking, fragmentation, ping/pong, the close handshake and
close-code parsing all belong to the pinned `WebSocketLeanin` package over `TransportLeanin`.
This adapter maps the NATS endpoint/TLS configuration onto `WebSocketLeanin.Config` and the
worker's hooks, clock and stop token onto `TransportLeanin.Controls`, builds one connection
through `WebSocketLeanin.Client.connect`, and exposes the NATS-visible `WebSocketError`
channel, whole-message reads (`recv`/`recv?`/`sendBinary`) and the byte-stream view
(`read?`/`readWith?`/`write`/`flush`/`close`/`stream`).

The message-level surface keeps the NATS error taxonomy: a peer protocol or handshake refusal
is `.protocol`, the message and fragment bounds stay `.messageLimit` and `.fragmentLimit`, a
concurrent receive is `.busy`, and a carrier failure keeps its mapped `LeanIn.Net.Error`
constructors (TLS truncation after establishment is the `.io` carrier cause). A text message on
the binary NATS route is refused as a non-fatal `.protocol`: it is not delivered as bytes and the
next receive still proceeds. The view refuses text the same way because NATS carries a binary
byte stream and a text frame that looks like a NATS message must not be parsed as one.

**TLS configuration on `wss://`.** For a `wss://` endpoint the adapter validates
`Tls.Config` before the dial (a refusal is `ConnectError.tls` with the typed
`Tls.Error` constructor for `insecureSkipVerify`, an unpaired client
certificate/key, or an invalid `serverName`), then maps `caFile`,
`clientCertFile` and `clientKeyFile` onto `TransportLeanin.Config`'s `caFile`,
`tlsClientCertFile` and `tlsClientKeyFile`. Verification is mandatory: pinned
`sc_tls` v0.9.0 has no verification-off hook (sc-tls-lean #26), so
`insecureSkipVerify := true` is refused before any connection or TLS byte. The
effective verified name is `Tls.Config.effectiveServerName config.host`. When
`serverName` is set, the URL authority is built from that effective name (the
endpoint `host` and `port` stay what the resolver reaches), and
`TransportLeanin.Config.resolver` maps that URL host to the endpoint host through
`LeanIn.Net.Resolver.default` with `source := .custom` and no tracked or trace
lookup, so a traced resolution cannot bypass the mapping. Because the pinned
`TransportLeanin.Config` has no separate server-name field, the WebSocket Upgrade
`Host` authority is the effective server name; sc-http-lean #248 tracks an
override distinct from URL authority and supersedes this interim workaround once
it lands. TLS failure wording names the effective server name (including the
host-name mismatch message), while dialing and resolution still use
`config.host`. A `TransportLeanin` dial creates a new `Tls.Session` each time, so
a new connection or reconnect reads the current `clientCertFile`, `clientKeyFile`
and `caFile`, while an established session keeps the identity it loaded. Observed
negotiated facts (`Tls.Facts`, exposed by `WebSocket.tlsFacts` and the channel
and connection facts accessors) are derived from the endpoint's effective
server name and the mandatory-verification handshake completion rather than an
independently observed flag because pinned `sc_tls` v0.9.0 exposes no client
facts query (sc-tls-lean #27).

**One writer and one closing path.** The adapter runs over `WebSocketLeanin` v0.29.0 and
adopts its additive W3 client surface: one `SendMailbox` per connection, opened with
`Config.writeQueue`, carries every view `write` chunk and every `sendBinary` chunk as one
`.binary` `OutboundMessage` in mailbox FIFO order; the call completes only after
`Client.flushMailbox` reports `FlushResult.writtenSeq` covering its last accepted sequence, so
a NATS `FLUSH`/PING buffer written through the same mailbox after prior `PUB` buffers is ordered
after them at both the mailbox sequence and the pinned client's write slot. Both a view write
and `sendBinary` split their payload into consecutive complete binary messages at the effective
chunk bound: `Config.socketWriteChunkBytes` (default `writeFrameBytes`, 1 MiB; `0` falls back to
it), capped by a positive `writeQueue.maxQueuedBytes` so one chunk fits an empty queue. Before
each offer the adapter flushes the mailbox when the next chunk would exceed
`writeQueue.maxQueuedMessages` or `writeQueue.maxQueuedBytes`, tracking unflushed message count
and payload bytes, so a bounded queue never parks an offer; a zero message or byte bound refuses
a positive payload with the typed `.protocol` refusal instead of parking. `writeQueue.coalesce`
batches wire frames into one carrier write without merging messages. The adapter maps
`outboundFragmentBytes`,
`maxOutboundMessageBytes` (checked before an offer so an oversized message is the typed
non-fatal `.messageLimit` refusal and leaves the mailbox clean) and `closeTimeout` (default
`none`, preserving the existing unbounded close wait; a caller may set a bounded budget such as
`some 5000 ms`) into `WebSocketLeanin.Config` alongside the existing message, fragment,
subprotocol and transport fields.

Close keeps its deterministic sequence because the pinned client still refuses close admission
with `.busy` while a read is active: it marks the adapter closing, signals the stop token of any
parked receive, awaits that receive's settlement (so its WebSocketLeanin admission is released),
and only then calls `Socket.close`; there is no polling loop and no local pump. Overlapping
closes and aborts share one serialized exchange; there is no local RFC 6455 frame pump. After
close starts, new reads and writes fail `.transport .closed`; a peer close observed by a read is
sticky view EOF (`none`) and makes later view reads return end of stream while application
writes and flushes fail `.transport .closed`. `peerCloseInfo?` delegates to the client and
surfaces the peer's code and reason, including 1008.

The adapter keeps one write-operation lock across the whole of each `write`, `sendBinary` and
`flush` (enqueue plus the `flushMailbox` loop). The pinned `flushMailbox` reports
`FlushResult.closed := true` through its closed-mailbox path whenever `tryAcquireWriteSlot`
is false, even on an open session, so overlapping adapter flushes could read a busy write slot
as a close fence and falsely throw `.transport .closed`; holding the lock across the full
operation also keeps a caller's consecutive chunks contiguous in mailbox sequence order and
orders every flush before a close. The close/abort exchange takes that lock plus its own close
mutex so an in-flight write operation finishes before the close fence and overlapping closes
stay ordered; stop-read, await-settlement and `Socket.close` remain because pinned close
admission still refuses an active read. The pinned `Client.startPump` is not adopted: it takes
ownership of read admission (direct receives and close become `.busy`), requires awaits on its
owner worker, and would duplicate the persistent `wsConnectionReader` on the worker lane, the
channel stop and NATS reconnect/heartbeat policy.

The view reads over `WebSocketLeanin.Client.receiveWith?` with an
`Http.WebSocket.RetainedBuffer` for the retained suffix and `RetainedBuffer.takeView?` /
`ByteView.toByteArray` for slicing, rather than delegating to `Socket.readView?` /
`readWithView?`. Two pinned view semantics make that non-adoption necessary on this binary NATS
route: the pinned view converts a text message to its UTF-8 octets, while the adapter must
refuse text as a non-fatal `.protocol`, and the pinned view treats an abrupt carrier end as
`.protocol`, while the adapter must report it as ordinary sticky end of stream so NATS reconnect
policy classifies the loss. Slicing takes a view of the retained suffix and copies only the
taken extent into the public `ByteArray`; stop and `readDeadline` pass through the received
`ReceiveControls` unchanged, a stop or deadline consumes no byte, and message boundaries stay
invisible. No frame decoding, reassembly, ping/pong or close handling is reintroduced here;
close and `peerCloseInfo?` run over the one `Socket.over` view of the same
`WebSocketLeanin.Client`.
-/

namespace Nats.Transport.LeanIn

/-- **Why a WebSocket operation failed.** `transport` keeps the LeanIn carrier's
own cause intact, `protocol` is a peer refusal or a handshake the upgrade
required, `messageLimit` and `fragmentLimit` are the shared message layer's
bounds, and `busy` is a second concurrent receive. -/
inductive WebSocketError where
  /-- The byte transport below failed; the cause is the carrier's own constructor. -/
  | transport (cause : LeanIn.Net.Error)
  /-- The peer's bytes, or the Upgrade, broke RFC 6455 or this client's rules. -/
  | protocol (message : String)
  /-- A message's size passed the layer's bound; `bound` is that bound. -/
  | messageLimit (bound : Nat)
  /-- A fragmented message's fragment count passed the layer's bound. -/
  | fragmentLimit (bound : Nat)
  /-- A receive is already in progress. -/
  | busy
  /-- A primary failure whose transport release also failed; both causes are
  preserved so a caller can inspect the refusal and the cleanup failure. -/
  | releaseFailure (primary : WebSocketError) (cleanup : LeanIn.Net.Error)

/-- A carrier error in one line, for a release failure's cleanup cause. -/
private def netErrorName : LeanIn.Net.Error → String
  | .connect message => s!"connect: {message}"
  | .dns message     => s!"dns: {message}"
  | .deadline        => "deadline"
  | .cancelled       => "cancelled"
  | .busy            => "busy"
  | .closed          => "closed"
  | .io message      => s!"io: {message}"

/-- A `WebSocketError` in one line, keeping the transport cause visible. A
release failure describes both its primary refusal and its cleanup cause. -/
def WebSocketError.describe : WebSocketError → String
  | .transport (.connect message) => "transport.connect:" ++ message
  | .transport (.dns message)     => "transport.dns:" ++ message
  | .transport .deadline          => "transport.deadline"
  | .transport .cancelled         => "transport.cancelled"
  | .transport .busy              => "transport.busy"
  | .transport .closed            => "transport.closed"
  | .transport (.io message)      => "transport.io:" ++ message
  | .protocol message             => "protocol:" ++ message
  | .messageLimit bound           => s!"messageLimit:{bound}"
  | .fragmentLimit bound          => s!"fragmentLimit:{bound}"
  | .busy                         => "busy"
  | .releaseFailure primary cleanup =>
      s!"{WebSocketError.describe primary} (and the WebSocket transport could not be \
closed: {netErrorName cleanup})"

instance : ToString WebSocketError := ⟨WebSocketError.describe⟩

namespace WebSocket

abbrev Async (α : Type) := LeanIn.Task.EAsync WebSocketError α

/-- The largest payload one stream-view write puts in one complete binary data
message. A longer buffer is split into consecutive messages at this bound, in
order; `Config.socketWriteChunkBytes` defaults to it and `0` falls back to it. -/
def writeFrameBytes : Nat := 1048576

/-- The NATS endpoint and TLS configuration this adapter maps onto a
`WebSocketLeanin` connection. `tls` is `none` for `ws://` and the endpoint's
`Tls.Config` for `wss://`; the carrier is always the owner-lane pinned client. -/
structure Config where
  /-- The endpoint host the resolver reaches. For `wss://` with `Tls.Config.serverName`
  set, the effective verified name (and URL authority) is that override while this
  host remains what is resolved and dialed. -/
  host : String
  /-- The server port. -/
  port : UInt16
  /-- The origin-form Upgrade request target. -/
  target : String := "/"
  /-- TLS verification configuration for `wss://`, `none` for `ws://`. Its
  `caFile`, `clientCertFile` and `clientKeyFile` map to `TransportLeanin.Config`,
  its `serverName` selects the effective URL authority and resolver mapping, and
  an invalid configuration is refused before the dial. -/
  tls : Option Tls.Config := none
  /-- The dial timeout handed to `TransportLeanin.Config`. -/
  connectTimeout : Std.Time.Millisecond.Offset := Std.Time.Millisecond.Offset.ofNat 10000
  /-- Bounds and coalescing policy for the client send mailbox. `coalesce` only
  batches the distinct wire frames of one flush into one carrier write; it never
  merges application messages. -/
  writeQueue : WebSocketLeanin.SendQueueConfig := {}
  /-- Largest payload octets one outbound application fragment carries; zero
  keeps one frame per message. -/
  outboundFragmentBytes : Nat := 0
  /-- Largest payload octets an outbound application message may carry; `none`
  is unbounded and `some bound` refuses a larger message with the typed
  `.messageLimit` refusal without ending the session. -/
  maxOutboundMessageBytes : Option Nat := none
  /-- Largest chunk one view `write` sends in one complete binary message; the
  default is `writeFrameBytes` (1 MiB) and `0` falls back to it. -/
  socketWriteChunkBytes : Nat := writeFrameBytes
  /-- Total close-handshake wait budget. The default `none` preserves the
  unbounded close wait; `some span` bounds a withholding peer with the typed
  transport deadline and releases the carrier when the budget expires. -/
  closeTimeout : Option Std.Time.Millisecond.Offset := none

/-- Why connecting a WebSocket failed, keeping the NATS establishment stages:
the TCP/DNS stage, the TLS verification stage, and the WebSocket upgrade/protocol
stage. A caller maps these onto its own typed establishment error. -/
inductive ConnectError where
  /-- The carrier could not be connected or resolved. -/
  | connect (error : LeanIn.Net.Error)
  /-- The TLS stage refused verification, the name or the handshake. -/
  | tls (error : Tls.Error)
  /-- The WebSocket Upgrade or a frame/protocol rule failed. -/
  | websocket (error : WebSocketError)

/-- A `ConnectError` in one line. -/
def ConnectError.describe : ConnectError → String
  | .connect error => s!"connect: {netErrorName error}"
  | .tls error =>
    match error with
    | .connect message => s!"tls connect: {message}"
    | .timeout => "tls timeout"
    | .io message => s!"tls io: {message}"
    | .insecureSkipVerify | .clientIdentityPair | .invalidServerName =>
      Tls.Error.message error
  | .websocket error => WebSocketError.describe error

instance : ToString ConnectError := ⟨ConnectError.describe⟩

/-! ## Small lifts and typed error mapping -/

private def liftIO {ε : Type} {α : Type} (act : IO α) : LeanIn.Task.EAsync ε α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO act)

private def mapE {ε δ : Type} {α : Type} (f : ε → δ)
    (a : LeanIn.Task.EAsync ε α) : LeanIn.Task.EAsync δ α :=
  ⟨fun k ctx => a.step (fun result ctx' => k (match result with
    | .ok value => .ok value
    | .error error => .error (f error)) ctx') ctx⟩

private def captureE {α : Type} (a : Async α) : Async (Except WebSocketError α) :=
  ⟨fun k ctx => a.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-- Keep a carrier-view failure's own `StreamError` constructor so close can
distinguish a peer TLS truncation after its Close frame from a protocol or
other close failure. -/
private def captureStream {α : Type}
    (a : LeanIn.Task.EAsync WebSocketLeanin.StreamError α) :
    Async (Except WebSocketLeanin.StreamError α) :=
  ⟨fun k ctx => a.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-- The TLS failure text the NATS TLS stage already reports, so the `wss://`
establishment error keeps the same wording (notably the exact chain refusal and
the effective server-name mismatch). -/
private def tlsFailureText (serverName : String) : _root_.Tls.Error → String
  | .caFile => "the TLS session could not load the certificate-authority file"
  | .untrustedCa => "the server's certificate chain did not verify"
  | .hostnameMismatch => s!"the server's certificate does not match {serverName}"
  | .protocolVersion =>
      "the TLS handshake failed: the peer does not speak protocol version TLS 1.2 or later"
  | .truncated => "the TLS stream ended without a close_notify (truncated)"
  | .record => "the TLS record layer failed"
  | .allocation => "cannot allocate the TLS connection's state"
  | .setup => "the TLS session could not be configured"
  | .handshake => "the TLS handshake failed"
  | .clientCertificate => "the TLS session could not load the configured client certificate"
  | .clientKey => "the TLS session could not load the configured client private key"
  | .clientKeyCheck => "the TLS client private key does not match the client certificate"
  | .clientIdentityRequired =>
      "the TLS peer required a client certificate the session did not present"

/-- Map one `TransportLeanin.Error` onto the plain NATS carrier error, keeping
the connect/dns/deadline/cancelled categories and folding TLS or protocol causes
into the carrier's `.io` detail. -/
private def mapTransportError (serverName : String) : TransportLeanin.Error → LeanIn.Net.Error
  | .resolveFailed detail => .dns detail
  | .connectFailed detail =>
      if detail == "connect: the deadline expired" then .deadline
      else if detail == "connect: the carrier operation was cancelled" then .cancelled
      else .connect detail
  | .tlsFailed error => .io (tlsFailureText serverName error)
  | .protocolFailed .cancelled => .cancelled
  | .protocolFailed .deadlineExpired => .deadline
  | .protocolFailed (.wire error) => .io (reprStr error)
  | .protocolFailed (.invalidRequestBody detail) => .io detail
  | .sendFailed detail => .io detail
  | .receiveFailed detail => .io detail
  | .unsupportedScheme scheme => .io s!"unsupported scheme: {scheme}"
  | .invalidUrl detail => .io s!"invalid URL: {detail}"
  | .unsupportedAlpn protocol => .io s!"unsupported ALPN selection: {protocol}"
  | .invalidRecvChunkSize =>
      .io "invalid TLS configuration: recvChunkSize must be greater than zero"
  | .cleanupFailed detail => .io detail

/-- Map a message-level failure onto the NATS adapter's typed channel; TLS wording
names the effective server name rather than the dial host. -/
private def mapMessageError (serverName : String) : WebSocketLeanin.Error → WebSocketError
  | .transport cause => .transport (mapTransportError serverName cause)
  | .protocol message => .protocol message
  | .messageLimit bound => .messageLimit bound
  | .fragmentLimit bound => .fragmentLimit bound
  | .busy => .busy
  | .cleanupFailed operation cleanup =>
      .releaseFailure (mapMessageError serverName operation) (mapTransportError serverName cleanup)

/-- Map a stream-view failure onto the NATS adapter's typed channel; TLS wording
names the effective server name rather than the dial host. -/
private def mapStreamError (serverName : String) : WebSocketLeanin.StreamError → WebSocketError
  | .connect message => .transport (.connect message)
  | .dns message => .transport (.dns message)
  | .deadline => .transport .deadline
  | .cancelled => .transport .cancelled
  | .busy => .busy
  | .closed => .transport .closed
  | .io message => .transport (.io message)
  | .protocol message => .protocol message
  | .messageLimit bound => .messageLimit bound
  | .fragmentLimit bound => .fragmentLimit bound
  | .transport cause => .transport (mapTransportError serverName cause)

/-- The first decimal run after a `wrongStatus` record's `code` field, for the
NATS Upgrade refusal wording. -/
private def isDigitChar (c : Char) : Bool :=
  0x30 ≤ c.toNat && c.toNat ≤ 0x39

private def wrongStatusCode? (message : String) : Option String :=
  match message.splitOn "code" with
  | _ :: rest :: _ =>
      let chars := rest.toList.dropWhile fun (c : Char) => c != ':' && c != '='
      let chars := (match chars with | _ :: tail => tail | [] => []).dropWhile
        fun (c : Char) => !isDigitChar c
      let digits := chars.takeWhile fun (c : Char) => isDigitChar c
      if digits.isEmpty then none else some (String.ofList digits)
  | _ => none

/-- Keep the NATS-visible Upgrade refusal wording: a non-101 status is named
as `the WebSocket upgrade returned HTTP <code>`; every other response refusal
keeps the WebSocket handshake's reason. -/
private def refineUpgradeMessage (message : String) : String :=
  if (message.splitOn "wrongStatus").length > 1 then
    match wrongStatusCode? message with
    | some code => s!"the WebSocket upgrade returned HTTP {code}"
    | none => s!"the WebSocket upgrade response was refused: {message}"
  else
    s!"the WebSocket upgrade response was refused: {message}"

/-- Classify a connect-stage carrier failure into the channel's establishment
stages: TCP/DNS refusals, TLS verification failures and WebSocket upgrade
failures remain distinct. -/
private def mapConnectTransport (serverName : String) : TransportLeanin.Error → ConnectError
  | .resolveFailed detail => .connect (.dns detail)
  | .connectFailed detail =>
      if detail == "connect: the deadline expired" then .connect .deadline
      else if detail == "connect: the carrier operation was cancelled" then .connect .cancelled
      else .connect (.connect detail)
  | .tlsFailed error => .tls (.connect (tlsFailureText serverName error))
  | .protocolFailed .cancelled => .websocket (.transport .cancelled)
  | .protocolFailed .deadlineExpired => .websocket (.transport .deadline)
  | .protocolFailed (.wire error) =>
      .websocket (.protocol s!"the WebSocket upgrade response was refused: {reprStr error}")
  | .protocolFailed (.invalidRequestBody detail) =>
      .websocket (.protocol s!"the WebSocket upgrade response was refused: {detail}")
  | .sendFailed detail => .websocket (.transport (.io detail))
  | .receiveFailed detail => .websocket (.transport (.io detail))
  | .unsupportedScheme scheme =>
      .websocket (.protocol s!"unsupported websocket scheme: {scheme}")
  | .invalidUrl detail => .websocket (.protocol s!"invalid websocket URL: {detail}")
  | .unsupportedAlpn protocol =>
      .tls (.connect (TransportLeanin.Error.toString (.unsupportedAlpn protocol)))
  | .invalidRecvChunkSize =>
      .tls (.connect "the TLS read geometry is unusable")
  | .cleanupFailed detail => .websocket (.transport (.io detail))

private def appendTlsCleanup (error : Tls.Error) (cleanup : TransportLeanin.Error) : Tls.Error :=
  let detail := s!" (and the connection could not be closed: {TransportLeanin.Error.toString cleanup})"
  match error with
  | .connect message => .connect (message ++ detail)
  | .timeout => .timeout
  | .io message => .io (message ++ detail)
  | .insecureSkipVerify => .insecureSkipVerify
  | .clientIdentityPair => .clientIdentityPair
  | .invalidServerName => .invalidServerName

private def appendNetCleanup : LeanIn.Net.Error → TransportLeanin.Error → LeanIn.Net.Error
  | .connect message, cleanup => .connect (message ++ s!"; releasing the carrier failed: {TransportLeanin.Error.toString cleanup}")
  | .dns message, cleanup => .dns (message ++ s!"; releasing the carrier failed: {TransportLeanin.Error.toString cleanup}")
  | .io message, cleanup => .io (message ++ s!"; releasing the carrier failed: {TransportLeanin.Error.toString cleanup}")
  | other, _ => other

private def mapConnectError (serverName : String) : WebSocketLeanin.Error → ConnectError
  | .protocol message => .websocket (.protocol (refineUpgradeMessage message))
  | .messageLimit bound => .websocket (.messageLimit bound)
  | .fragmentLimit bound => .websocket (.fragmentLimit bound)
  | .busy => .websocket .busy
  | .transport cause => mapConnectTransport serverName cause
  | .cleanupFailed operation cleanup =>
      match mapConnectError serverName operation with
      | .websocket error =>
          .websocket (.releaseFailure error (mapTransportError serverName cleanup))
      | .tls error => .tls (appendTlsCleanup error cleanup)
      | .connect error => .connect (appendNetCleanup error cleanup)

/-! ## Endpoint validation -/

/-- The `Host` authority for an endpoint's host and port. An unbracketed
colon-bearing host is an IPv6 literal and is bracketed; an already bracketed
one is left as it is so the request does not gain a second pair. -/
private def authority (host : String) (port : UInt16) : String :=
  let hostText :=
    if host.startsWith "[" && host.endsWith "]" then host
    else if host.toList.contains ':' then "[" ++ host ++ "]"
    else host
  s!"{hostText}:{port}"

private def visibleAscii (s : String) : Bool :=
  s.toList.all fun c => 0x21 ≤ c.toNat && c.toNat ≤ 0x7e

private def isHexDigit (c : Char) : Bool :=
  let n := c.toNat
  (0x30 ≤ n && n ≤ 0x39) || (0x41 ≤ n && n ≤ 0x46) || (0x61 ≤ n && n ≤ 0x66)

private def pctEscapesOk : List Char → Bool
  | '%' :: a :: b :: rest => isHexDigit a && isHexDigit b && pctEscapesOk rest
  | '%' :: _ => false
  | _ :: rest => pctEscapesOk rest
  | [] => true

private def pchar (c : Char) : Bool :=
  let n := c.toNat
  (0x41 ≤ n && n ≤ 0x5a) || (0x61 ≤ n && n ≤ 0x7a) || (0x30 ≤ n && n ≤ 0x39) ||
  "-._~%!$&'()*+,;=:@".toList.contains c

private def digitsOk (s : String) : Bool :=
  !s.isEmpty && s.toList.all fun c => 0x30 ≤ c.toNat && c.toNat ≤ 0x39

private def portOk (s : String) : Bool :=
  digitsOk s && s.length ≤ 5 && (s.toNat?.getD 65536) ≤ 65535

private def hostOk (s : String) : Bool :=
  !s.isEmpty && s.toList.all fun c => pchar c && c != ':' && c != '@'

private def digit (c : Char) : Bool := 0x30 ≤ c.toNat && c.toNat ≤ 0x39

private def nonzeroDigit (c : Char) : Bool := 0x31 ≤ c.toNat && c.toNat ≤ 0x39

private def decOctetOk (s : String) : Bool :=
  match s.toList with
  | [d] => digit d
  | [a, b] => nonzeroDigit a && digit b
  | [a, b, c] => nonzeroDigit a && digit b && digit c && (s.toNat?.getD 256) ≤ 255
  | _ => false

private def ipv4Ok (s : String) : Bool :=
  match s.splitOn "." with
  | [a, b, c, d] => decOctetOk a && decOctetOk b && decOctetOk c && decOctetOk d
  | _ => false

private def hexGroupOk (s : String) : Bool :=
  !s.isEmpty && s.length ≤ 4 && s.toList.all isHexDigit

private def ipv6Groups (allowIpv4 : Bool) (groups : List String) : Option Nat :=
  let total := groups.length
  let rec go (gs : List String) (i : Nat) (acc : Nat) : Option Nat :=
    match gs with
    | [] => some acc
    | g :: rest =>
      if g.toList.contains '.' then
        if allowIpv4 && i + 1 == total && ipv4Ok g then some (acc + 2) else none
      else if hexGroupOk g then go rest (i + 1) (acc + 1)
      else none
  go groups 0 0

private def ipv6Ok (s : String) : Bool :=
  match s.splitOn "::" with
  | [single] =>
    match ipv6Groups true (single.splitOn ":") with
    | some n => n == 8
    | none => false
  | [left, right] =>
    let leftCount := if left.isEmpty then some 0 else ipv6Groups false (left.splitOn ":")
    let rightCount := if right.isEmpty then some 0 else ipv6Groups true (right.splitOn ":")
    match leftCount, rightCount with
    | some l, some r => l + r ≤ 7
    | _, _ => false
  | _ => false

private def authorityOk (s : String) : Bool :=
  if s.startsWith "[" then
    match s.splitOn "]" with
    | [literal, rest] =>
      ipv6Ok (literal.drop 1).toString &&
        (rest == "" || (rest.startsWith ":" && portOk (rest.drop 1).toString))
    | _ => false
  else
    match s.splitOn ":" with
    | [host] => hostOk host
    | [host, port] => hostOk host && portOk port
    | _ => false

private def targetOk (s : String) : Bool :=
  s.toList.all fun c => pchar c || c == '/' || c == '?'

/-- The NATS-visible preflight for the authority and origin-form target, run
before any Upgrade byte is written (and before the dial, so an invalid target
puts no bytes on the wire). The wording is the package's existing vocabulary. -/
private def validateTarget (authority target : String) : Except String Unit := do
  if authority.isEmpty then throw "the websocket authority is empty"
  if authority.toList.any Char.isWhitespace then
    throw "the websocket authority contains whitespace"
  if !visibleAscii authority then
    throw "the websocket authority contains a control or non-ASCII character"
  if !authorityOk authority then
    throw "the websocket authority is not a valid host authority"
  if !pctEscapesOk authority.toList then
    throw "the websocket authority has a malformed percent escape"
  if (authority.splitOn "/").length != 1 then
    throw "the websocket authority must not contain a path"
  if !target.startsWith "/" then throw "the websocket target must be an origin-form path"
  if target.startsWith "//" then throw "the websocket target must not begin with //"
  if (target.splitOn "#").length != 1 then
    throw "the websocket target must not contain a fragment"
  if target.toList.any Char.isWhitespace then
    throw "the websocket target contains whitespace"
  if !visibleAscii target then
    throw "the websocket target contains a control or non-ASCII character"
  if !targetOk target then
    throw "the websocket target is not a valid origin-form request target"
  if !pctEscapesOk target.toList then
    throw "the websocket target has a malformed percent escape"

/-- The effective server name for a `wss://` configuration: `Tls.Config.serverName`
when set, otherwise the endpoint host. For `ws://` it is the endpoint host. The
URL authority, the Upgrade `Host` header and TLS failure wording use this name;
the resolver still reaches the endpoint host. -/
private def effectiveServerName (config : Config) : String :=
  match config.tls with
  | none => config.host
  | some tlsConfig => tlsConfig.effectiveServerName config.host

private def websocketUrl (config : Config) : String :=
  let scheme := if config.tls.isSome then "wss" else "ws"
  s!"{scheme}://{authority (effectiveServerName config) config.port}{config.target}"

/-- The negotiated TLS facts an established `wss://` session under `config`
reports: `some { serverName := effective server name, verified := true }` for
an endpoint with a `Tls.Config`, and `none` for `ws://` with no TLS stage.
`verified = true` is derived from the endpoint's effective server name and the
mandatory-verification `sc_tls` handshake `WebSocketLeanin` completed before the
Upgrade, not an independently observed flag: `sc_tls` v0.9.0 exposes no verified
query (sc-tls-lean #27). Callers use it only after `connect` succeeded. -/
def tlsFacts (config : Config) : Option Tls.Facts :=
  match config.tls with
  | none => none
  | some _ =>
    some { serverName := effectiveServerName config, verified := true }

/-- The resolver for one `wss://` connection. With no `serverName` override the
default resolver stays unchanged. With an override, the URL authority is the
effective server name, while the endpoint host is what must be reached; the
wrapped resolver maps that URL host to `config.host` through
`LeanIn.Net.Resolver.default`. Its tracked/trace fields are cleared and its
declared source is `.custom`, so a traced lookup cannot bypass the mapping. -/
private def resolverFor (config : Config) : LeanIn.Net.Resolver :=
  match config.tls with
  | none => LeanIn.Net.Resolver.default
  | some tlsConfig =>
    match tlsConfig.serverName with
    | none => LeanIn.Net.Resolver.default
    | some name =>
      let default := LeanIn.Net.Resolver.default
      { resolve := fun h port =>
          if h == name then default.resolve config.host port
          else default.resolve h port
        trace? := none
        source := .custom
        resolveTracked? := none
        traceGauge? := none }

private def toWebSocketLeaninConfig (config : Config) : WebSocketLeanin.Config :=
  let caFile :=
    match config.tls with
    | none => none
    | some tlsConfig => tlsConfig.caFile.map fun path => path.toString
  let clientCertFile :=
    match config.tls with
    | none => none
    | some tlsConfig => tlsConfig.clientCertFile.map fun path => path.toString
  let clientKeyFile :=
    match config.tls with
    | none => none
    | some tlsConfig => tlsConfig.clientKeyFile.map fun path => path.toString
  { transport :=
      { clientKind := .pinned
        connectTimeout := config.connectTimeout
        caFile := caFile
        tlsClientCertFile := clientCertFile
        tlsClientKeyFile := clientKeyFile
        resolver := resolverFor config }
    maxMessageBytes := 8 * 1024 * 1024
    maxMessageFragments := 65536
    subprotocol := none
    closeTimeout := config.closeTimeout
    writeQueue := config.writeQueue
    outboundFragmentBytes := config.outboundFragmentBytes
    maxOutboundMessageBytes := config.maxOutboundMessageBytes
    socketWriteChunkBytes := config.socketWriteChunkBytes }

/-! ## Session state, admission and serialization -/

/-- One outstanding read: the stop token close can signal and the cell resolved
after the receive (and its released admission) has settled. -/
private structure ActiveRead where
  stop : LeanIn.Task.Task Unit
  done : LeanIn.Task.Join Unit

private structure State where
  /-- Close has started; new reads and writes are refused closed. -/
  closing : Bool := false
  /-- The carrier release completed; close is idempotent. -/
  closed : Bool := false
  /-- The one read currently admitted. -/
  active : Option ActiveRead := none

/-- A connected WebSocket session: the one `WebSocketLeanin.Client`, its one
`Socket` view for close, its one send mailbox, the retained view suffix, the
read admission/close state, the write-enqueue and close/abort mutexes, and the
outbound bounds the adapter checks before offering. -/
structure Client where
  private mk ::
  private inner : WebSocketLeanin.Client
  private socket : WebSocketLeanin.Socket
  private mailbox : WebSocketLeanin.SendMailbox
  private retained : IO.Ref Http.WebSocket.RetainedBuffer
  private state : Std.Mutex State
  private writeLock : LeanIn.Task.Sync.Mutex
  private closeLock : LeanIn.Task.Sync.Mutex
  /-- The effective server name that TLS failure wording names. -/
  private serverName : String
  private writeChunkBytes : Nat
  private maxOutboundMessageBytes : Option Nat
  private maxQueuedMessages : Nat
  private maxQueuedBytes : Nat
  /-- The stop token the session's transport was established with, captured by
  its takeover controls. Cancelling it makes a captured-controls receive take
  the non-scoped stop failure path and release the carrier without a Close
  frame, which is how `abort` tears away an establishment that never completed. -/
  private wireStop : LeanIn.Task.Task Unit

private def newStop : IO (LeanIn.Task.Task Unit) := do
  let cell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let token ← (LeanIn.Task.Cancel.new : IO LeanIn.Task.Cancel)
  pure ⟨cell, token⟩

private def stopReady (stop : LeanIn.Task.Task Unit) : IO Bool := do
  if ← stop.token.isSet then return true
  return (← LeanIn.Task.Join.value? stop.cell).isSome

private def signalStop (stop : LeanIn.Task.Task Unit) : Async Unit := do
  let push ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.push
  liftIO (LeanIn.Task.Task.cancel stop push ())

private def awaitJoin (done : LeanIn.Task.Join Unit) : Async Unit :=
  LeanIn.Task.EAsync.ofAsync ⟨fun k ctx =>
    LeanIn.Task.Join.onReady done ctx (fun _ ctx' => k () ctx')⟩

private def watchStopAsync (source target : LeanIn.Task.Task Unit) :
    LeanIn.Task.Async Unit := do
  let _ ← LeanIn.Task.Async.await source
  let push ← LeanIn.Task.Async.push
  let _ ← LeanIn.Task.Async.ofIO (LeanIn.Task.Task.cancel target push ())
  pure ()

private def adapterClosed (client : Client) : IO Bool := do
  let s ← client.state.atomically do pure (← get)
  pure (s.closing || s.closed)

/-- Whether the WebSocket client itself has ended, closed, started a local
close, or observed the peer's close. -/
private def sessionClosed (client : Client) : IO Bool := do
  let ended ← WebSocketLeanin.ended? client.inner
  if ended then return true
  let closed ← WebSocketLeanin.closed? client.inner
  if closed then return true
  let localClose ← WebSocketLeanin.localClose? client.inner
  if localClose then return true
  WebSocketLeanin.peerClosed? client.inner

/-- Take the one read admission, refusing closed or concurrent reads, and keep
`active` set until the read and its admission release have settled. -/
private def withReadAdmission {α : Type} (client : Client)
    (externalStop? : Option (LeanIn.Task.Task Unit))
    (body : LeanIn.Task.Task Unit → Async α) : Async α := do
  let stop ← liftIO newStop
  let done ← liftIO (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let admitted ← liftIO (client.state.atomically do
    let s ← get
    if s.closing || s.closed then return Except.error (.transport .closed)
    if s.active.isSome then return Except.error .busy
    set { s with active := some { stop := stop, done := done } }
    return Except.ok ())
  match admitted with
  | .error error => throw error
  | .ok () => do
      let watcher? ← match externalStop? with
        | none => pure (none : Option (LeanIn.Task.Task Unit))
        | some source =>
          if ← liftIO (stopReady source) then
            let _ ← signalStop stop
            pure none
          else
            let w ← LeanIn.Task.EAsync.ofAsync
              (LeanIn.Task.Async.spawn (watchStopAsync source stop))
            pure (some w)
      let outcome ← captureE (body stop)
      let push ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.push
      liftIO (client.state.atomically do
        let s ← get
        set { s with active := none })
      match watcher? with
      | some watcher => let _ ← liftIO (LeanIn.Task.Task.cancel watcher push ()); pure ()
      | none => pure ()
      let _ ← liftIO (LeanIn.Task.Join.resolveFirst? done push ())
      match outcome with
      | .ok value => pure value
      | .error error => throw error

/-- Run one action under a task mutex, releasing it on every outcome. -/
private def withMutex {α : Type} (mutex : LeanIn.Task.Sync.Mutex) (act : Async α) : Async α := do
  let _ ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Sync.Mutex.lock mutex)
  let push ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.push
  let outcome ← captureE act
  let _ ← liftIO (LeanIn.Task.Sync.Mutex.unlock mutex push)
  match outcome with
  | .ok value => pure value
  | .error error => throw error

/-- Serialize one whole adapter write operation (`write`, `sendBinary` or `flush`):
the enqueue sequence plus its `flushMailbox` loop. This keeps a caller's chunks
contiguous, avoids overlapping flushes misreading the pinned busy write slot as a
closed fence, and orders the operation before a close exchange. -/
private def withWriteLock {α : Type} (client : Client) (act : Async α) : Async α :=
  withMutex client.writeLock act

/-- Serialize overlapping close/abort exchanges on the adapter. -/
private def withCloseLock {α : Type} (client : Client) (act : Async α) : Async α :=
  withMutex client.closeLock act

/-- Refuse a write, send or flush once the session is closing, closed, or the
peer's close was observed (or a fatal failure ended the session). -/
private def refuseWrite (client : Client) : Async Unit := do
  let closedAdapter ← liftIO (adapterClosed client)
  if closedAdapter then throw (.transport .closed)
  let closedSession ← liftIO (sessionClosed client)
  if closedSession then throw (.transport .closed)

/-- Refuse a message-level receive after this side's close, a fatal end, or an
already-observed peer close; the read that observes the close still returns end
of stream once. -/
private def refuseMessageRead (client : Client) : Async Unit := do
  let closedAdapter ← liftIO (adapterClosed client)
  if closedAdapter then throw (.transport .closed)
  let closedSession ← liftIO (sessionClosed client)
  if closedSession then throw (.transport .closed)

/-- Refuse a view read after this side's close or a fatal end; an observed peer
close is ordinary sticky end of stream and is not refused. -/
private def refuseViewLocalClose (client : Client) : Async Unit := do
  let closedAdapter ← liftIO (adapterClosed client)
  if closedAdapter then throw (.transport .closed)
  let closed ← liftIO (WebSocketLeanin.closed? client.inner)
  if closed then
    let localClose ← liftIO (WebSocketLeanin.localClose? client.inner)
    if localClose then throw (.transport .closed)

/-- Map a receive cancellation: the caller's own stop wins as its stop (outer
`none`); a close that won instead is the typed closed refusal. -/
private def onCancelled (client : Client) (externalStop? : Option (LeanIn.Task.Task Unit)) :
    Async (Option (Option ByteArray)) := do
  let externalReady ← match externalStop? with
    | some stop => liftIO (stopReady stop)
    | none => pure false
  if externalReady then pure none
  else
    let closedAdapter ← liftIO (adapterClosed client)
    if closedAdapter then throw (.transport .closed)
    else pure none

/-! ## Connecting -/

/-- **Connect to a WebSocket endpoint through `WebSocketLeanin`.**

For `wss://` the `Tls.Config` is validated before any byte is written: a refused
configuration is `ConnectError.tls` with its typed `Tls.Error` constructor. The
effective authority and origin-form target then pass the NATS-visible preflight
before the dial. The pinned `WebSocketLeanin.Client.connect` dials the owner-lane
carrier (TLS verified before the Upgrade for `wss://`), performs the Upgrade and
hands over the session; this adapter builds the one `Socket` view over that same
client. The establishment error keeps the NATS stages: TCP/DNS failures stay
`.connect`, TLS verification/name/handshake failures stay `.tls` with the
existing wording (the host-name mismatch naming the effective server name), and
Upgrade/protocol failures stay `.websocket`. -/
def connect (config : Config) (hooks : LeanIn.Runtime.Hooks)
    (clock : LeanIn.Runtime.Clock) (stop : LeanIn.Task.Task Unit) :
    LeanIn.Task.EAsync ConnectError Client := do
  match config.tls with
  | some tlsConfig =>
    match tlsConfig.validate with
    | .error error => throw (.tls error)
    | .ok () => pure ()
  | none => pure ()
  let serverName := effectiveServerName config
  match validateTarget (authority serverName config.port) config.target with
  | .error message => throw (.websocket (.protocol message))
  | .ok () => pure ()
  let wsConfig := toWebSocketLeaninConfig config
  let url := websocketUrl config
  let controls : TransportLeanin.Controls :=
    { hooks := hooks, clock := clock, stop := stop }
  let inner ← mapE (mapConnectError serverName)
    (WebSocketLeanin.connect wsConfig url controls)
  let socket ← liftIO (WebSocketLeanin.Socket.over inner)
  let mailbox ← liftIO (WebSocketLeanin.openMailbox inner wsConfig.writeQueue)
  let retained ← liftIO (IO.mkRef Http.WebSocket.RetainedBuffer.empty)
  let state ← liftIO (Std.Mutex.new ({} : State))
  let writeLock ← liftIO LeanIn.Task.Sync.Mutex.new
  let closeLock ← liftIO LeanIn.Task.Sync.Mutex.new
  let writeChunkBytes :=
    if config.socketWriteChunkBytes == 0 then writeFrameBytes else config.socketWriteChunkBytes
  pure ⟨inner, socket, mailbox, retained, state, writeLock, closeLock, serverName,
    writeChunkBytes, config.maxOutboundMessageBytes, config.writeQueue.maxQueuedMessages,
    config.writeQueue.maxQueuedBytes, stop⟩

/-! ## Whole-message reads and sends -/

/-- Read one message on the message-level surface. `none` is end of stream,
`some message` is data; the caller's stop and relative deadline pass unchanged
through `WebSocketLeanin.ReceiveControls`. -/
private def receiveMessageWith (client : Client) (externalStop? : Option (LeanIn.Task.Task Unit))
    (stop : LeanIn.Task.Task Unit) (deadline : Option Std.Time.Millisecond.Offset) :
    Async (Option (Option ByteArray)) := do
  let outcome ← captureE (do
    refuseMessageRead client
    if ← liftIO (stopReady stop) then throw (.transport .cancelled)
    let controls : WebSocketLeanin.ReceiveControls :=
      { stop := stop, readDeadline := deadline }
    let received ← mapE (mapMessageError client.serverName)
      (WebSocketLeanin.receiveWith? client.inner controls)
    match received with
    | none => pure (some none)
    | some (.binary bytes) => pure (some (some bytes))
    | some (.text value) =>
        throw (.protocol
          s!"the WebSocket peer sent a text message of {value.utf8ByteSize} bytes; \
this channel carries binary payloads")
    | some (.close _ _) => pure (some none))
  match outcome with
  | .ok value => pure value
  | .error error =>
    match error with
    | .transport .cancelled => onCancelled client externalStop?
    | other => throw other

/-- Receive one message cancelably.

Outer `none` is the caller's stop, `some none` the end of the stream, and
`some (some bytes)` one whole binary message. A text message is the route's
non-fatal `.protocol` refusal: nothing is delivered and the next receive still
proceeds. After a local close or an observed peer close the message-level route
refuses with `.transport .closed`. -/
def recv? (client : Client) (stop : LeanIn.Task.Task Unit)
    (deadline : Option Std.Time.Millisecond.Offset) :
    Async (Option (Option ByteArray)) :=
  withReadAdmission client (some stop) fun targetStop =>
    receiveMessageWith client (some stop) targetStop deadline

/-- Read one binary message, ending the stream on the peer's close. -/
def recv (client : Client) : Async (Option ByteArray) := do
  match ← withReadAdmission client none fun targetStop =>
      receiveMessageWith client none targetStop none with
  | none => return none
  | some none => return none
  | some (some bytes) => return (some bytes)

/-- Refuse an outbound application message whose payload exceeds
`Config.maxOutboundMessageBytes` before it is offered, so the refusal is the
typed non-fatal `.messageLimit` result and leaves the mailbox clean. -/
private def checkOutboundBound (client : Client) (payloadBytes : Nat) : Async Unit := do
  match client.maxOutboundMessageBytes with
  | none => pure ()
  | some bound =>
      if payloadBytes > bound then throw (.messageLimit bound)
      else pure ()

/-- The largest chunk one adapter message may carry under the send queue's byte
bound: the resolved socket write chunk, capped by a positive
`writeQueue.maxQueuedBytes` so a chunk fits an empty queue. The caller has
already refused a positive payload when the byte bound is zero. -/
private def effectiveChunkBytes (client : Client) : Nat :=
  if client.maxQueuedBytes == 0 then client.writeChunkBytes
  else min client.writeChunkBytes client.maxQueuedBytes

/-- Refuse a payload the configured send queue could never admit instead of
letting the awaitable mailbox offer park forever: `maxQueuedMessages` zero
refuses any message, and `maxQueuedBytes` zero refuses a positive payload. A
zero-length `sendBinary` is still admitted when only the byte bound is zero,
matching the pinned queue's `0 + 0 <= 0` check. -/
private def checkQueueBounds (client : Client) (payloadBytes : Nat) : Async Unit := do
  if client.maxQueuedMessages == 0 then
    throw (.protocol
      "the WebSocket send queue allows no queued messages: writeQueue.maxQueuedMessages is 0")
  if payloadBytes > 0 && client.maxQueuedBytes == 0 then
    throw (.protocol
      "the WebSocket send queue allows no queued bytes: writeQueue.maxQueuedBytes is 0")

/-- Offer one message to the client mailbox and return its accepted sequence.
The awaitable offer waits for queue space; a closed fence is the typed closed
refusal. -/
private def offerOne (client : Client)
    (message : WebSocketLeanin.OutboundMessage) : Async Nat := do
  match ← mapE (mapMessageError client.serverName)
      (WebSocketLeanin.SendMailbox.offer client.mailbox message) with
  | .accepted seq => pure seq
  | .closed => throw (.transport .closed)
  | .full => throw (.protocol "the WebSocket send mailbox refused an offered message")

/-- Flush the client mailbox until `FlushResult.writtenSeq` covers `lastSeq`.
A closed fence before coverage is the typed closed refusal; a fence reported
after the admitted entries were written still counts as coverage. -/
private partial def flushWritten (client : Client) (lastSeq : Nat) : Async Unit := do
  let result ← mapE (mapMessageError client.serverName)
    (WebSocketLeanin.flushMailbox client.inner client.mailbox)
  if result.writtenSeq >= lastSeq then pure ()
  else if result.closed then throw (.transport .closed)
  else flushWritten client lastSeq

/-- Offer `bytes` as consecutive complete `.binary` mailbox messages of at most
`chunkBytes` octets, completing only once `flushMailbox` reports the last
chunk's sequence written. Empty bytes remain one empty message (callers that
write no message handle the empty view write before calling). The loop flushes
before an offer that would leave the queue over `maxQueuedMessages` or
`maxQueuedBytes`, tracking unflushed message count and payload bytes, and
resets both after the flush; every chunk is at most the effective chunk bound,
which fits an empty queue, so an offer never parks on the queue bounds. The
caller holds the adapter write lock and has already refused closed and
outbound-bound violations. -/
private def offerChunks (client : Client) (bytes : ByteArray) (chunkBytes : Nat) :
    Async Unit := do
  let total := bytes.size
  if total == 0 then
    let lastSeq ← offerOne client { kind := .binary, payload := bytes }
    flushWritten client lastSeq
  else do
    let mut offset := 0
    let mut lastSeq := 0
    let mut unflushedMessages := 0
    let mut unflushedBytes := 0
    while offset < total do
      let count := min chunkBytes (total - offset)
      if unflushedMessages + 1 > client.maxQueuedMessages
          || unflushedBytes + count > client.maxQueuedBytes then
        flushWritten client lastSeq
        unflushedMessages := 0
        unflushedBytes := 0
      let chunk :=
        if offset == 0 && count == total then bytes
        else bytes.extract offset (offset + count)
      let seq ← offerOne client { kind := .binary, payload := chunk }
      lastSeq := seq
      unflushedMessages := unflushedMessages + 1
      unflushedBytes := unflushedBytes + count
      offset := offset + count
    flushWritten client lastSeq

/-- Send binary `bytes` on the whole-message surface, split into consecutive
complete `.binary` mailbox messages at the effective chunk bound (the resolved
`Config.socketWriteChunkBytes` capped by a positive `writeQueue.maxQueuedBytes`)
and completed only after `flushMailbox` reports the last chunk's sequence
written. A payload within the chunk bound stays one application message (so a
small send remains one frame), while `outboundFragmentBytes` may still split
any message's wire frames; the whole payload is checked against
`Config.maxOutboundMessageBytes` before any offer so an oversized send is the
typed non-fatal `.messageLimit` refusal and leaves the mailbox clean. The
enqueue and flush loop run under the adapter write lock. -/
def sendBinary (client : Client) (bytes : ByteArray) : Async Unit :=
  withWriteLock client do
    refuseWrite client
    checkOutboundBound client bytes.size
    checkQueueBounds client bytes.size
    offerChunks client bytes (effectiveChunkBytes client)

/-! ## Stream view -/

private def viewRequest (size : UInt64) : Nat :=
  if size == 0 then 65536 else size.toNat

/-- Take up to `request` octets from the retained suffix as a copied byte array,
advancing the retained offset without copying the suffix. -/
private def takeRetained (client : Client) (request : Nat) : Async (Option ByteArray) := do
  let buffer ← liftIO client.retained.get
  if buffer.isEmpty then pure none
  else
    match buffer.takeView? request with
    | none => throw (.protocol "the WebSocket view could not slice the retained suffix")
    | some (taken, rest) =>
        liftIO (client.retained.set rest)
        pure (some taken.toByteArray)

/-- Append one received message to the retained suffix, take up to `request`
octets as a copied byte array and retain the rest without copying it. -/
private def takeMessage (client : Client) (bytes : ByteArray) (request : Nat) :
    Async (Option ByteArray) := do
  let buffer ← liftIO client.retained.get
  let combined := buffer.append bytes
  match combined.takeView? request with
  | none => throw (.protocol "the WebSocket view could not slice a received message")
  | some (taken, rest) =>
      liftIO (client.retained.set rest)
      pure (some taken.toByteArray)

private partial def viewReadGo (client : Client) (stop : LeanIn.Task.Task Unit)
    (deadline : Option Std.Time.Millisecond.Offset) (request : Nat) :
    Async (Option ByteArray) := do
  match ← takeRetained client request with
  | some taken => pure (some taken)
  | none => do
      if ← liftIO (stopReady stop) then throw (.transport .cancelled)
      let controls : WebSocketLeanin.ReceiveControls :=
        { stop := stop, readDeadline := deadline }
      let outcome ← captureE (do
        let received ← mapE (mapMessageError client.serverName)
          (WebSocketLeanin.receiveWith? client.inner controls)
        match received with
        | none => pure none
        | some (.binary bytes) => pure (some bytes)
        | some (.text value) =>
            throw (.protocol
              s!"the WebSocket peer sent a text message of {value.utf8ByteSize} bytes; \
this channel carries binary payloads")
        | some (.close _ _) => pure none)
      match outcome with
      | .error error => throw error
      | .ok none => pure none
      | .ok (some bytes) =>
          if bytes.isEmpty then
            viewReadGo client stop deadline request
          else takeMessage client bytes request

private def readViewWith (client : Client)
    (externalStop? : Option (LeanIn.Task.Task Unit)) (size : UInt64)
    (deadline : Option Std.Time.Millisecond.Offset) :
    Async (Option (Option ByteArray)) :=
  withReadAdmission client externalStop? fun stop => do
    let outcome ← captureE (do
      refuseViewLocalClose client
      let read ← viewReadGo client stop deadline (viewRequest size)
      pure read)
    match outcome with
    | .ok (some bytes) => pure (some (some bytes))
    | .ok none => pure (some none)
    | .error error =>
      match error with
      | .transport .cancelled => onCancelled client externalStop?
      | other => throw other

/-- Read up to `size` octets of the stream view, or `none` at end of stream.

Octets are delivered in stream order with message boundaries invisible,
retained suffix first; a zero `size` asks for at most 65,536 octets and a
nonzero `size` is taken as written. A text message is refused as a non-fatal
`.protocol`; an observed peer close and an abrupt carrier end without a peer
Close are both ordinary sticky end of stream, leaving NATS reconnect policy to
classify the loss, while malformed frames and protocol violations stay typed
`.protocol` failures. -/
def read? (client : Client) (size : UInt64) : Async (Option ByteArray) := do
  match ← readViewWith client none size none with
  | none => pure none
  | some none => pure none
  | some (some bytes) => pure (some bytes)

/-- Read up to `size` octets of the stream view cancelably.

The result shape is the carrier's cancelable read: outer `none` is the caller's
stop, `some none` is end of stream, and `some (some bytes)` is data. Stop and
relative deadline pass through `WebSocketLeanin.ReceiveControls` unchanged; a
stop or deadline consumes no byte and leaves the retained suffix for the next
read. -/
def readWith? (client : Client) (stop : LeanIn.Task.Task Unit)
    (deadline : Option Std.Time.Millisecond.Offset) (size : UInt64) :
    Async (Option (Option ByteArray)) :=
  readViewWith client (some stop) size deadline

/-- Write `bytes` to the stream view, returning its length on success.

A session that is closed, closing, or has observed the peer's close refuses
with `.transport .closed` before any work; an empty buffer writes no message and
returns `0`. Otherwise the buffer is split into consecutive chunks of at most
the effective chunk bound — `Config.socketWriteChunkBytes` octets
(`writeFrameBytes`, 1 MiB, when zero), capped by a positive
`writeQueue.maxQueuedBytes` — each offered as its own complete `.binary`
mailbox message in order. Before each offer the mailbox is flushed when the
next chunk would exceed `writeQueue.maxQueuedMessages` or
`writeQueue.maxQueuedBytes` (tracking unflushed message count and payload bytes,
resetting both after the flush), and the call completes only once
`flushMailbox` reports every chunk's sequence written; a zero queue bound
refuses a positive buffer with the typed `.protocol` refusal rather than
parking. The whole enqueue-plus-flush operation holds the adapter write lock so
concurrent callers' chunks stay contiguous and flushes never overlap. -/
def write (client : Client) (bytes : ByteArray) : Async Nat := do
  let total := bytes.size
  withWriteLock client do
    refuseWrite client
    if total == 0 then pure 0
    else do
      checkQueueBounds client total
      let chunkBytes := effectiveChunkBytes client
      checkOutboundBound client (min chunkBytes total)
      offerChunks client bytes chunkBytes
      pure total

/-- Drain the client mailbox's admitted entries through `flushMailbox` until a
flush writes no frames; a closed fence with nothing left to drain is the typed
closed refusal. -/
private partial def drainMailbox (client : Client) : Async Unit := do
  let result ← mapE (mapMessageError client.serverName)
    (WebSocketLeanin.flushMailbox client.inner client.mailbox)
  if result.framesWritten > 0 then drainMailbox client
  else if result.closed then throw (.transport .closed)
  else pure ()

/-- Complete the stream view's write path: a view write completes once
`flushMailbox` reports its written sequence covered, and `flush` drains any
pending admitted mailbox entries under the adapter write lock; a closed,
closing or peer-closed session refuses `.transport .closed`. -/
def flush (client : Client) : Async Unit :=
  withWriteLock client do
    refuseWrite client
    drainMailbox client

/-- Close the client: mark the adapter closing, signal any parked receive's
stop, await its settlement (so its `WebSocketLeanin` receive admission is
released), then send this side's close frame, await the peer's answer under
`Config.closeTimeout` (`none` by default; a configured budget ends a withholding
peer with the typed transport deadline and releases the carrier) and release the
carrier through `Socket.close`. Sequential and overlapping closes share the one serialized
exchange, which also waits for an in-flight write/send/flush operation to
finish so no admitted chunk group is fenced midway and no flush races the close;
a close after release is an idempotent success. -/
def close (client : Client) : Async Unit := do
  let (alreadyClosed, active?) ← liftIO (client.state.atomically do
    let s ← get
    if s.closed then return (true, none)
    else
      set { s with closing := true }
      return (false, s.active))
  if alreadyClosed then pure ()
  else do
    match active? with
    | some active =>
        signalStop active.stop
        awaitJoin active.done
    | none => pure ()
    withCloseLock client do
      withWriteLock client do
        let closedNow ← liftIO (client.state.atomically do pure (← get).closed)
        if closedNow then pure ()
        else do
          let outcome ← captureStream (WebSocketLeanin.Socket.close client.socket)
          match outcome with
          | .ok () =>
              liftIO (client.state.atomically do
                let s ← get
                set { s with closed := true })
          | .error streamError =>
              let error := mapStreamError client.serverName streamError
              let benign ←
                match streamError with
                | .transport (.tlsFailed .truncated) =>
                    liftIO (WebSocketLeanin.localClose? client.inner)
                | _ => pure false
              if benign then
                liftIO (client.state.atomically do
                  let s ← get
                  set { s with closed := true })
              else throw error

/-- Release an established-but-unusable session without a Close handshake.
Establishment failure paths release the carrier directly, as the previous
transport did: cancelling the connect control stop makes WebSocketLeanin's
captured-controls receive fail with the non-scoped cancellation, which marks
the client failed and releases its carrier. If buffered input let that receive
deliver a message before reaching the carrier, `Socket.close` with the stopped
controls remains the release fallback. -/
def abort (client : Client) : Async Unit := do
  let (alreadyClosed, active?) ← liftIO (client.state.atomically do
    let s ← get
    if s.closed then return (true, none)
    else
      set { s with closing := true }
      return (false, s.active))
  if alreadyClosed then pure ()
  else do
    match active? with
    | some active =>
        signalStop active.stop
        awaitJoin active.done
    | none => pure ()
    withCloseLock client do
      withWriteLock client do
        let closedNow ← liftIO (client.state.atomically do pure (← get).closed)
        if closedNow then pure ()
        else do
          let push ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.push
          liftIO (LeanIn.Task.Task.cancel client.wireStop push ())
          let _ ← captureE (mapE (mapMessageError client.serverName)
            (WebSocketLeanin.receive? client.inner))
          let closedFirst ← liftIO (WebSocketLeanin.closed? client.inner)
          let fallback? ←
            if closedFirst then pure (none : Option (Except WebSocketError Unit))
            else do
              let outcome ← captureE (mapE (mapStreamError client.serverName)
                (WebSocketLeanin.Socket.close client.socket))
              pure (some outcome)
          let closedAfter ← liftIO (WebSocketLeanin.closed? client.inner)
          if !closedAfter then
            match fallback? with
            | some (.error error) => throw error
            | _ => throw (.transport .closed)
          liftIO (client.state.atomically do
            let s ← get
            set { s with closed := true })

/-- The peer's validated close frame, with its code and reason, once a read has
observed it; `none` before any peer close was observed. -/
def peerCloseInfo? (client : Client) : IO (Option Http.WebSocket.CloseInfo) :=
  WebSocketLeanin.peerCloseInfo? client.inner

/-- **The session as a byte `ConnectedStream`**, so LeanIn's `BufReader` and
`BufWriter` wrap it directly. `read` delegates to `read?`, `write` to `write`,
`flush` to `flush`, `close` to `close`, and the optional cancelable read to
`readWith?` with a zero size (at most 65,536 octets). -/
def stream : LeanIn.Net.ConnectedStream WebSocketError Client :=
  { read := fun client size => read? client size
    write := fun client bytes => write client bytes
    flush := fun client => flush client
    close := fun client => close client
    recv? := some (fun _hooks _clock client stop deadline =>
      readWith? client stop deadline 0) }

end WebSocket

end Nats.Transport.LeanIn
