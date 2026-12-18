import LeanIn.Net.Transport
import LeanIn.Runtime.Time
import Http.WebSocket.Handshake
import Http.WebSocket.Frame
import Http.WebSocket.Message
import Http.Wire

/-!
# The RFC 6455 client over a LeanIn transport

This module carries the two WebSocket routes of the package on the shared,
runtime-free `sc-http-lean` layers. The upgrade request is rendered and the
response is validated by `Http.WebSocket.Handshake`; a response head is parsed
by `Http.Wire.parseResponseHead`; frames are decoded and encoded by
`Http.WebSocket.Frame`; and frames are reassembled into messages, with their
bounds and UTF-8 rules, by `Http.WebSocket.Message`.

The carrier stays LeanIn's: `Client` is parameterised by any
`LeanIn.Net.Transport`, so `ws://` is the pinned TCP client's transport and
`wss://` is the verified `Tls.Stream`'s. A read still races only the transport's
non-consuming readiness wait, so a caller's stop or expired deadline leaves the
transport's buffered outcome and this layer's accumulated bytes for the next
read.

A received close frame ends the stream: it is validated, echoed once, and the
transport is released. A text message is a protocol refusal for this binary
channel, but it is not fatal; the connection stays usable for a later read. A
ping is answered with the same payload as a pong; a pong is consumed. A pong
that could not be written before a stop or deadline stays recorded here and the
next read resumes that send before it reads another frame.

The same session exposes a Socket-pattern byte-stream view: `read?` and
`readWith?` deliver contiguous octets in stream order with message boundaries
invisible, draining the retained suffix first and keeping any octets past the
request for the next view read; `write` splits at `writeFrameBytes` into
complete binary messages in order and an empty write sends nothing; `flush` has
no native work on an open session; `peerCloseInfo?` surfaces the peer's
validated close frame; and `stream` publishes the `ConnectedStream` view. An
observed peer close is ordinary end of stream for view reads and stays end on
later view reads, while application writes and flushes after peer close fail
with `.transport .closed` instead of parking. The message-level
`recv?`/`recv`/`sendBinary` keep their whole-message behavior and refuse after
an observed peer close with `.transport .closed`; a local close or fatal end
also refuses view reads with `.transport .closed`.

The upgrade's failure is this layer's `.protocol` when the peer refuses or
misdescribes the handshake, and `.transport` when the carrier itself fails.
TCP and TLS establishment happen before this module is called, so their
failures keep their own typed stages.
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

/-- The largest Upgrade response head this client retains, through the
terminating CRLFCRLF. -/
private def maxHeadBytes : Nat := 65536

/-- The bound on one Upgrade response head's field lines. -/
private def headLimits : Http.Wire.Limits :=
  { maxHeadBytes := maxHeadBytes, maxHeaderFields := 128 }

/-- The shared message layer's bounds. The message bound is the package's
pre-existing 8 MiB; the fragment bound is the layer's conservative default. -/
private def bounds : Http.WebSocket.Message.Bounds :=
  { maxMessageBytes := 8 * 1024 * 1024
    maxMessageFragments := 65536 }

/-- The peer's answering close is awaited for at most this long during a public
close, matching the pre-existing WebSocket close bound. -/
private def closeWaitMs : Nat := 2000

/-- Run a plain `IO` action as a computation on this layer's error channel. -/
private def liftIO {α : Type} (act : IO α) : Async α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO act)

/-- Re-expose a carrier failure as this layer's failure, constructor intact. -/
private def mapTransport {α : Type} (a : LeanIn.Task.EAsync LeanIn.Net.Error α) : Async α :=
  ⟨fun k ctx => a.step (fun result ctx' => k (match result with
    | .ok value => .ok value
    | .error error => .error (.transport error)) ctx') ctx⟩

/-- Run an action and keep its failure as a value, so a teardown can run before
it is reported. -/
private def captureE {α : Type} (a : Async α) : Async (Except WebSocketError α) :=
  ⟨fun k ctx => a.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-- Run a carrier action and keep its failure as a value, so a release's own
cause can be paired with the failure that prompted it. -/
private def captureNet {α : Type} (a : LeanIn.Task.EAsync LeanIn.Net.Error α) :
    Async (Except LeanIn.Net.Error α) :=
  ⟨fun k ctx => a.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-- Catch a failure so a release can run before it is re-thrown. -/
private def catchE {α : Type} (a : Async α) (h : WebSocketError → Async α) : Async α :=
  MonadExcept.tryCatch (m := LeanIn.Task.EAsync WebSocketError) a h

/-- A handle that never becomes ready, for a read the public API did not make
cancelable. -/
private def neverStop : IO (LeanIn.Task.Task Unit) := do
  let cell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let token ← LeanIn.Task.Cancel.new
  return ⟨cell, token⟩

/-- RFC 4648 base64, standard alphabet with `=` padding, for the Upgrade key's
16-byte nonce. -/
private def base64 (input : ByteArray) : String := Id.run do
  let alphabet : Array Char :=
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/".toList.toArray
  let mut out := ""
  let mut i := 0
  while i + 3 ≤ input.size do
    let x := (input[i]!.toNat <<< 16) ||| (input[i + 1]!.toNat <<< 8)
      ||| input[i + 2]!.toNat
    out := out.push alphabet[(x >>> 18) &&& 63]!
    out := out.push alphabet[(x >>> 12) &&& 63]!
    out := out.push alphabet[(x >>> 6) &&& 63]!
    out := out.push alphabet[x &&& 63]!
    i := i + 3
  if input.size - i == 1 then
    let x := input[i]!.toNat <<< 16
    out := out.push alphabet[(x >>> 18) &&& 63]!
    out := out.push alphabet[(x >>> 12) &&& 63]!
    out := out.push '='
    out := out.push '='
  else if input.size - i == 2 then
    let x := (input[i]!.toNat <<< 16) ||| (input[i + 1]!.toNat <<< 8)
    out := out.push alphabet[(x >>> 18) &&& 63]!
    out := out.push alphabet[(x >>> 12) &&& 63]!
    out := out.push alphabet[(x >>> 6) &&& 63]!
    out := out.push '='
  return out

/-- Strip one pair of IPv6 brackets so the URL carries the bare host text that
`Url.authorityHost` brackets again when it renders `Host`. -/
private def unbracketHost (host : String) : String :=
  if host.startsWith "[" && host.endsWith "]" then
    String.ofList ((host.toList.drop 1).reverse.drop 1).reverse
  else
    host

/-- The `Host` authority for an endpoint's host and port. An unbracketed
colon-bearing host is an IPv6 literal and is bracketed; an already bracketed
one is left as it is so the request does not gain a second pair. -/
private def authority (host : String) (port : UInt16) : String :=
  let hostText :=
    if host.startsWith "[" && host.endsWith "]" then host
    else if host.toList.contains ':' then "[" ++ host ++ "]"
    else host
  s!"{hostText}:{port}"

/-- The request line carries visible ASCII: a control character, a space or a
non-ASCII byte would end or split the request line the peer parses. -/
private def visibleAscii (s : String) : Bool :=
  s.toList.all fun c => 0x21 ≤ c.toNat && c.toNat ≤ 0x7e

private def isHexDigit (c : Char) : Bool :=
  let n := c.toNat
  (0x30 ≤ n && n ≤ 0x39) || (0x41 ≤ n && n ≤ 0x46) || (0x61 ≤ n && n ≤ 0x66)

/-- Every `%` begins a two-hex-digit escape. -/
private def pctEscapesOk : List Char → Bool
  | '%' :: a :: b :: rest => isHexDigit a && isHexDigit b && pctEscapesOk rest
  | '%' :: _ => false
  | _ :: rest => pctEscapesOk rest
  | [] => true

/-- RFC 3986's `pchar`: unreserved, sub-delims, `:` and `@`. A percent sign is
admitted here and checked by `pctEscapesOk`. -/
private def pchar (c : Char) : Bool :=
  let n := c.toNat
  (0x41 ≤ n && n ≤ 0x5a) || (0x61 ≤ n && n ≤ 0x7a) || (0x30 ≤ n && n ≤ 0x39) ||
  "-._~%!$&'()*+,;=:@".toList.contains c

private def digitsOk (s : String) : Bool :=
  !s.isEmpty && s.toList.all fun c => 0x30 ≤ c.toNat && c.toNat ≤ 0x39

/-- A decimal port, at most five digits and within the 16-bit range. -/
private def portOk (s : String) : Bool :=
  digitsOk s && s.length ≤ 5 && (s.toNat?.getD 65536) ≤ 65535

/-- A registered name or IPv4 host: `pchar` without the colon and the `@` that
would begin user information. -/
private def hostOk (s : String) : Bool :=
  !s.isEmpty && s.toList.all fun c => pchar c && c != ':' && c != '@'

private def digit (c : Char) : Bool := 0x30 ≤ c.toNat && c.toNat ≤ 0x39

private def nonzeroDigit (c : Char) : Bool := 0x31 ≤ c.toNat && c.toNat ≤ 0x39

/-- RFC 3986's `dec-octet`: one to three digits, no leading zero, and at most
255. -/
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

/-- The groups an IPv6 side contributes: a trailing dotted quad counts as two,
and is accepted only in the last position of the whole literal (`allowIpv4`,
false for the left side of `::`). `none` when a group is neither a 1–4 digit hex
group nor such a dotted quad. -/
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

/-- An IPv6 literal: eight groups, or fewer with one `::` compressing at least
one group, and a trailing dotted quad counting as two. A literal without a colon
is not an IPv6 address. IPvFuture is not accepted. -/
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

private def ipLiteralOk (s : String) : Bool := ipv6Ok s

/-- A `Host` authority: a registered name, an IP literal in brackets, and an
optional decimal port. User information is not part of the authority this
client accepts. -/
private def authorityOk (s : String) : Bool :=
  if s.startsWith "[" then
    match s.splitOn "]" with
    | [literal, rest] =>
      ipLiteralOk (literal.drop 1).toString &&
        (rest == "" || (rest.startsWith ":" && portOk (rest.drop 1).toString))
    | _ => false
  else
    match s.splitOn ":" with
    | [host] => hostOk host
    | [host, port] => hostOk host && portOk port
    | _ => false

/-- An origin-form request target: a path and optional query, with no fragment. -/
private def targetOk (s : String) : Bool :=
  s.toList.all fun c => pchar c || c == '/' || c == '?'

/-- The legacy authority/target refusal this package's WebSocket routes have
always applied before an Upgrade is written. It runs after the TCP and TLS
stages, so their failures keep their own categories and sequencing. -/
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

/-- The URL `Handshake.renderRequest` renders the origin-form target from. -/
private def upgradeUrl (host : String) (port : UInt16) (target : String) : Http.Url :=
  { scheme := "ws", host := unbracketHost host, port := some port.toNat, path := target }

/-- The mutable state of one established WebSocket session: the unconsumed
carrier bytes, the fragments being collected, whether the connection has ended,
and a pong whose write a cancellation interrupted. -/
private structure State where
  /-- Bytes read from the transport that do not yet form one complete frame. -/
  pending : Http.WebSocket.Message.Pending := {}
  /-- The fragmented message being collected. -/
  reassembly : Http.WebSocket.Message.Reassembly := {}
  /-- A receive is parked or assembling. -/
  reading : Bool := false
  /-- This side has closed, the peer's close was seen, or the transport ended. -/
  closed : Bool := false
  /-- The peer's close frame was observed. -/
  peerClosed : Bool := false
  /-- The peer's validated close frame, recorded with `peerClosed` at
  observation. -/
  peerCloseInfo : Option Http.WebSocket.CloseInfo := none
  /-- A close frame has been written. -/
  closeSent : Bool := false
  /-- The close exchange has been claimed. New receives and application writes
  are refused with the closed transport cause while it runs. -/
  closing : Bool := false
  /-- The close owner's result, which overlapping close calls join. -/
  closeResult : Option (LeanIn.Task.Join (Except WebSocketError Unit)) := none
  /-- A pong whose write is still owed to the peer, either before it starts or
  while its one send remains in flight. A later read resumes it. -/
  pongPending : Option ByteArray := none
  /-- The one retained pong send, while its native write is in flight. -/
  pongSend : Option (LeanIn.Task.Task (Except WebSocketError Unit)) := none
  /-- Octets a stream-view read took past its request, retained for the next
  stream-view read. The message-level reads and writes do not consult it. -/
  streamUnread : ByteArray := ByteArray.empty

/-- **A WebSocket session over one connected transport value.** -/
structure Client (α : Type) where
  private mk ::
  private transport : LeanIn.Net.Transport α
  private conn : α
  private hooks : LeanIn.Runtime.Hooks
  private clock : LeanIn.Runtime.Clock
  private state : Std.Mutex State

private def readState (client : Client α) : IO State :=
  client.state.atomically do return (← get)

private def setPending (client : Client α) (pending : Http.WebSocket.Message.Pending) :
    IO Unit :=
  client.state.atomically do set { (← get) with pending }

private def consume (client : Client α) (count : Nat) : IO Unit :=
  client.state.atomically do
    set { (← get) with pending := Http.WebSocket.Message.Pending.consume (← get).pending count }

private def setReassembly (client : Client α)
    (reassembly : Http.WebSocket.Message.Reassembly) : IO Unit :=
  client.state.atomically do set { (← get) with reassembly }

private def setPong (client : Client α) (payload : ByteArray) : IO Unit :=
  client.state.atomically do set { (← get) with pongPending := some payload }

private def clearPong (client : Client α) : IO Unit :=
  client.state.atomically do set { (← get) with pongPending := none }

private def setPongSend (client : Client α)
    (handle : LeanIn.Task.Task (Except WebSocketError Unit)) : IO Unit :=
  client.state.atomically do set { (← get) with pongSend := some handle }

private def clearPongSend (client : Client α) : IO Unit :=
  client.state.atomically do set { (← get) with pongSend := none }

/-- The retained pong is fully answered: neither its payload nor its one send
remains owed. -/
private def clearPongAnswered (client : Client α) : IO Unit :=
  client.state.atomically do
    set { (← get) with pongPending := none, pongSend := none }

/-- Split `bytes` at `count`, returning the leading octets and the retained
suffix without copying when the request covers the whole buffer. -/
private def splitAt (bytes : ByteArray) (count : Nat) : ByteArray × ByteArray :=
  let n := min count bytes.size
  if n == bytes.size then
    (bytes, ByteArray.empty)
  else
    (bytes.extract 0 n, bytes.extract n bytes.size)

/-- Take up to `request` octets of the stream view's retained suffix. -/
private def takeStreamBuffered (client : Client α) (request : Nat) :
    IO (Option ByteArray) :=
  client.state.atomically do
    let s ← get
    if s.streamUnread.isEmpty then
      return none
    else
      let (taken, rest) := splitAt s.streamUnread request
      set { s with streamUnread := rest }
      return some taken

/-- Append one message's octets behind the stream view's retained suffix, take
up to `request` octets, and retain the rest for the next stream view read. -/
private def appendStreamMessage (client : Client α) (bytes : ByteArray) (request : Nat) :
    IO ByteArray :=
  client.state.atomically do
    let s ← get
    let combined := if s.streamUnread.isEmpty then bytes else s.streamUnread ++ bytes
    let (taken, rest) := splitAt combined request
    set { s with streamUnread := rest }
    return taken

/-- Whether the caller's stop has already been resolved, read without parking. -/
private def stopReady (stop : LeanIn.Task.Task Unit) : IO Bool := do
  if ← stop.token.isSet then return true
  return (← LeanIn.Task.Join.value? stop.cell).isSome

private def markCloseSent (client : Client α) : IO Unit :=
  client.state.atomically do set { (← get) with closeSent := true }

private def markPeerClosed (client : Client α) (info : Http.WebSocket.CloseInfo) : IO Unit :=
  client.state.atomically do
    set { (← get) with closed := true, peerClosed := true, peerCloseInfo := some info }

private def markClosed (client : Client α) : IO Unit :=
  client.state.atomically do set { (← get) with closed := true }

/-- End the session on a malformed or out-of-bounds peer input and release the
transport, then rethrow the refusal that caused it. A release failure does not
replace the original typed refusal, because the refusal is what the caller must
act on. -/
private def failFatal {β : Type} (client : Client α) (error : WebSocketError) : Async β := do
  let s ← liftIO (readState client)
  unless s.closed do
    liftIO (markClosed client)
    match ← captureNet (client.transport.close client.conn) with
    | .error cleanup => throw (.releaseFailure error cleanup)
    | .ok () => pure ()
  throw error

private def acquireRead (client : Client α) : IO (Except WebSocketError Unit) :=
  client.state.atomically do
    let s ← get
    if s.closed || s.closing || s.peerClosed then return .error (.transport .closed)
    if s.reading then return .error .busy
    set { s with reading := true }
    return .ok ()

private def releaseRead (client : Client α) : IO Unit :=
  client.state.atomically do set { (← get) with reading := false }

/-- One step of a read: the caller's stop, end of stream, or a frame. -/
private inductive FrameStep where
  | stopped
  | eof
  | frame (frame : Http.WebSocket.Frame)

/-- One public read's outcome. -/
private inductive Step where
  | stopped
  | eof
  | data (bytes : ByteArray)

/-- The milliseconds still owed to this read, measured from its start, so a
peer that delivers one message in many chunks cannot extend the caller's bound
past the deadline it chose. -/
private def remainingMs (client : Client α) (deadline : Option Std.Time.Millisecond.Offset)
    (begun : Option Nat) : Async (Option Int) := do
  match deadline, begun with
  | some offset, some start => do
      let now ← liftIO client.clock.now
      let elapsedMs := (now - start) / 1000000
      return some (offset.toInt - Int.ofNat elapsedMs)
  | _, _ => return none

/-- One transport read with the deadline still owed to the whole read. -/
private def nextChunk (client : Client α) (stop : LeanIn.Task.Task Unit)
    (deadline : Option Std.Time.Millisecond.Offset) (begun : Option Nat) :
    Async (Option (Option ByteArray)) := do
  match ← remainingMs client deadline begun with
  | some ms =>
      if ms <= 0 then throw (.transport .deadline)
      else
        mapTransport (client.transport.recv? client.hooks client.clock client.conn stop
          (some (Std.Time.Millisecond.Offset.ofInt ms)))
  | none =>
      mapTransport (client.transport.recv? client.hooks client.clock client.conn stop none)

/-- Mask and write one client frame. A fresh four-octet key is drawn for every
frame, as RFC 6455 §5.3 requires. -/
private def sendFrame (client : Client α) (frame : Http.WebSocket.Frame) : Async Unit := do
  let mask ← liftIO (IO.getRandomBytes 4)
  match Http.WebSocket.encode mask frame with
  | .error error => throw (.protocol (reprStr error))
  | .ok bytes => mapTransport (client.transport.sendAll client.conn #[bytes])

/-- What settling a retained pong decided for the current read. -/
private inductive PongStep where
  /-- The peer's ping is answered; the frame loop may read another frame. -/
  | answered
  /-- The caller's stop won; the send, if started, stays owned. -/
  | stopped
  /-- The whole-read deadline expired; the send, if started, stays owned. -/
  | deadline

/-- Begin or resume the one retained pong send and wait for it, the caller's
stop, or the read's remaining deadline.

A ready stop or an expired deadline wins before a send is started. Once the
send has started it is never cancelled: LeanIn's carrier has no cancellation
token for `sendAll`, so a stop or deadline that arrives during that write lets
this read return while the exact one send remains in `pongSend` for a later
read to join. The payload is cleared only after the send completes, so a
cancellation neither loses nor duplicates the ping's answer. -/
private def settlePong (client : Client α) (stop : LeanIn.Task.Task Unit)
    (deadline : Option Std.Time.Millisecond.Offset) (begun : Option Nat) :
    Async PongStep := do
  if ← liftIO (stopReady stop) then return .stopped
  let remaining ← remainingMs client deadline begun
  match remaining with
  | some ms => if ms <= 0 then return .deadline else pure ()
  | none => pure ()
  let s ← liftIO (readState client)
  match s.pongPending with
  | none => return .answered
  | some payload =>
      let handle ← match s.pongSend with
        | some handle => pure handle
        | none => do
            let handle ← LeanIn.Task.MonadAsync.spawn
              (sendFrame client { fin := true, opcode := .pong, payload := payload })
            liftIO (setPongSend client handle)
            pure handle
      let stopWatcher : LeanIn.Task.Async (Except WebSocketError Unit) := do
        let _ ← LeanIn.Task.Async.await stop
        pure (.ok ())
      let hStop ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.spawn stopWatcher)
      let watchers ← match remaining with
        | some ms => do
            let expiry : LeanIn.Task.Async (Except WebSocketError Unit) := do
              let _ ← client.clock.sleep (Std.Time.Millisecond.Offset.ofInt ms)
              pure (.ok ())
            let hExpiry ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.spawn expiry)
            pure [hStop, hExpiry]
        | none => pure [hStop]
      let (winner, outcome) ←
        LeanIn.Task.EAsync.ofAsync (LeanIn.Task.select handle watchers)
      let push ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.push
      let mut index := 1
      for watcher in watchers do
        if winner != index then
          liftIO (LeanIn.Runtime.Leaf.cancel client.hooks watcher push (.ok ()))
        index := index + 1
      if winner == 0 then
        liftIO (clearPongSend client)
        match outcome with
        | .ok () => do
            liftIO (clearPongAnswered client)
            return .answered
        | .error error => throw error
      else if winner == 1 then return .stopped
      else return .deadline

/-- Read the leading complete frame, or the caller's stop or the stream's end.

The announcement preflight runs before a payload is awaited: a malformed header
is a protocol refusal, and a data frame past a message or fragment bound is a
typed bound refusal, both from the header alone. Only once the frame is fully
present is it decoded and its exact wire length consumed. -/
private partial def nextFrame (client : Client α) (stop : LeanIn.Task.Task Unit)
    (deadline : Option Std.Time.Millisecond.Offset) (begun : Option Nat) : Async FrameStep := do
  -- Resume a pong a stopped or expired read left with this layer. The stop and
  -- the read's remaining deadline are consulted before a send starts, and a
  -- send already in flight is joined rather than repeated.
  match ← settlePong client stop deadline begun with
  | .answered => pure ()
  | .stopped => return .stopped
  | .deadline => throw (.transport .deadline)
  let s ← liftIO (readState client)
  match Http.WebSocket.Message.Pending.announcement? s.pending with
  | .error error => failFatal client (.protocol (reprStr error))
  | .ok none =>
      match ← nextChunk client stop deadline begun with
      | none => return .stopped
      | some none => do
          liftIO (markClosed client)
          return .eof
      | some (some bytes) => do
          if !bytes.isEmpty then do
            liftIO (setPending client (s.pending.append bytes))
          nextFrame client stop deadline begun
  | .ok (some announcement) =>
      match Http.WebSocket.Message.sequenceRefusal? s.reassembly announcement.opcode with
      | some reason => failFatal client (.protocol reason)
      | none =>
          match Http.WebSocket.Message.boundRefusal? bounds s.reassembly announcement with
          | some (.protocol reason) => failFatal client (.protocol reason)
          | some (.messageLimit limit) => failFatal client (.messageLimit limit)
          | some (.fragmentLimit limit) => failFatal client (.fragmentLimit limit)
          | none =>
              match Http.WebSocket.Message.Pending.readyFrame? s.pending with
              | none =>
                  match ← nextChunk client stop deadline begun with
                  | none => return .stopped
                  | some none => do
                      liftIO (markClosed client)
                      return .eof
                  | some (some bytes) => do
                      if !bytes.isEmpty then do
                        liftIO (setPending client (s.pending.append bytes))
                      nextFrame client stop deadline begun
              | some frameBytes =>
                  match Http.WebSocket.decode frameBytes with
                  | .error error => failFatal client (.protocol (reprStr error))
                  | .ok .incomplete =>
                      failFatal client (.protocol "a complete WebSocket frame decoded as incomplete")
                  | .ok (.complete frame _) => do
                      liftIO (consume client frameBytes.size)
                      return (.frame frame)

/-- Map the shared message layer's refusal onto this layer's typed failure. -/
private def refusalError : Http.WebSocket.Message.Refusal → WebSocketError
  | .protocol reason => .protocol reason
  | .messageLimit limit => .messageLimit limit
  | .fragmentLimit limit => .fragmentLimit limit

/-- Echo a received close frame once, then release the transport. -/
private def finishPeerClose (client : Client α) (frame : Http.WebSocket.Frame) : Async Unit := do
  let info ← match Http.WebSocket.closeInfo frame with
    | .ok info => pure info
    | .error error => failFatal client (.protocol (reprStr error))
  liftIO (markPeerClosed client info)
  let s ← liftIO (readState client)
  unless s.closeSent do
    sendFrame client { fin := true, opcode := .close, payload := frame.payload }
    liftIO (markCloseSent client)
  mapTransport (client.transport.close client.conn)

/-- Apply one data frame through the shared message layer. `none` means the
frame was a fragment and more frames are needed; `some bytes` is a complete
binary message. A complete text message is a non-fatal protocol refusal. -/
private def applyDataFrame (client : Client α) (frame : Http.WebSocket.Frame) :
    Async (Option ByteArray) := do
  let s ← liftIO (readState client)
  match Http.WebSocket.Message.step bounds s.reassembly frame with
  | .error refusal => failFatal client (refusalError refusal)
  | .ok (reassembly', result) => do
      liftIO (setReassembly client reassembly')
      match result with
      | none => return none
      | some (.binary bytes) => return (some bytes)
      | some (.text text) =>
          throw (.protocol
            s!"the WebSocket peer sent a text message of {text.utf8ByteSize} bytes; \
this channel carries binary payloads")
      | some (.close _ _) =>
          throw (.protocol "the message layer reported a close frame as an application message")

/-- Read until one complete binary message, ending the stream on the peer's
close and answering every interleaved control frame. -/
private partial def pump (client : Client α) (stop : LeanIn.Task.Task Unit)
    (deadline : Option Std.Time.Millisecond.Offset) (begun : Option Nat) : Async Step := do
  match ← nextFrame client stop deadline begun with
  | .stopped => return .stopped
  | .eof => return .eof
  | .frame frame =>
      match frame.opcode with
      | .ping => do
          liftIO (setPong client frame.payload)
          pump client stop deadline begun
      | .pong => pump client stop deadline begun
      | .close => do
          finishPeerClose client frame
          return .eof
      | .text | .binary | .continuation =>
          match ← applyDataFrame client frame with
          | some bytes => return (.data bytes)
          | none => pump client stop deadline begun

/-- If a public close observes no peer close before the bound, that bounded
outcome is still a successful release. -/
private def boundedClose (error : WebSocketError) : Bool :=
  match error with
  | .transport .deadline => true
  | .transport .closed => true
  | _ => false

/-- Wait for the peer's answering close, consuming control frames and applying
data frames with `Message.advance` while the close handshake runs. -/
private partial def awaitPeerClose (client : Client α) (begun : Nat) (fuel : Nat) :
    Async Unit := do
  let stop ← liftIO neverStop
  let wait := Std.Time.Millisecond.Offset.ofNat closeWaitMs
  match ← nextFrame client stop (some wait) (some begun) with
  | .stopped => return ()
  | .eof => return ()
  | .frame frame =>
      match frame.opcode with
      | .close => do
          let _ ← match Http.WebSocket.closeInfo frame with
            | .ok info => do
                liftIO (markPeerClosed client info)
                pure info
            | .error error => failFatal client (.protocol (reprStr error))
          return ()
      | .ping => do
          liftIO (setPong client frame.payload)
          awaitPeerClose client begun (fuel - 1)
      | .pong => awaitPeerClose client begun (fuel - 1)
      | .text | .binary | .continuation =>
          if fuel == 0 then
            failFatal client (.protocol "the close handshake did not reach the peer's close")
          else
            let s ← liftIO (readState client)
            match Http.WebSocket.Message.advance bounds s.reassembly frame with
            | .error refusal => failFatal client (refusalError refusal)
            | .ok reassembly' => do
                liftIO (setReassembly client reassembly')
                awaitPeerClose client begun (fuel - 1)

/-- A close call's atomic claim: the exchange is already finished, another call
owns it and this call joins that result, or this call is the owner. -/
private inductive CloseClaim where
  /-- The session is already closed; a close call succeeds without a frame. -/
  | done
  /-- Another close call owns the exchange; join its one result. -/
  | join (result : LeanIn.Task.Join (Except WebSocketError Unit))
  /-- This call owns the exchange. `activeRead` records that a read already
  owns the connection, so the owner releases the carrier directly. -/
  | owner (result : LeanIn.Task.Join (Except WebSocketError Unit)) (activeRead : Bool)

/-- Atomically claim the close exchange before any close-frame I/O or peer
wait. The claim fences later receives and application writes, and every
overlapping close call receives the owner's one result cell instead of running
an exchange of its own. -/
private def claimClose (client : Client α) : IO CloseClaim :=
  client.state.atomically do
    let s ← get
    match s.closeResult with
    | some result => return .join result
    | none =>
        if s.closed then return .done
        else do
          let result ← LeanIn.Task.Join.new
          set { s with closing := true, closeResult := some result }
          return .owner result s.reading

/-- Wait for the close owner's result without ever starting an exchange. -/
private def awaitCloseResult (result : LeanIn.Task.Join (Except WebSocketError Unit)) :
    Async (Except WebSocketError Unit) :=
  LeanIn.Task.EAsync.ofAsync ⟨fun k ctx =>
    LeanIn.Task.Join.onReady result ctx (fun value ctx' => k value ctx')⟩

/-- The close owner's exchange: send this side's close frame, wait for the
peer's answer (bounded), then release the transport. -/
private def closeExchange (client : Client α) : Async Unit := do
  let s ← liftIO (readState client)
  if s.closed then
    pure ()
  else if s.peerClosed then do
    liftIO (markClosed client)
    mapTransport (client.transport.close client.conn)
  else do
    match Http.WebSocket.closeFrame (some 1000) "" with
    | .error error => throw (.protocol (reprStr error))
    | .ok frame => do
        let begun ← liftIO client.clock.now
        let written ← captureE (do
          sendFrame client frame
          liftIO (markCloseSent client))
        match written with
        | .error error => do
            liftIO (markClosed client)
            mapTransport (client.transport.close client.conn)
            throw error
        | .ok () =>
            let waited ← captureE (awaitPeerClose client begun 64)
            let released ← captureE (mapTransport (client.transport.close client.conn))
            liftIO (markClosed client)
            match released with
            | .error error => throw error
            | .ok () =>
                match waited with
                | .ok () => pure ()
                | .error error =>
                    if boundedClose error then pure () else throw error

/-- Send this side's close frame, wait for the peer's answer (bounded), then
release the transport. The close exchange is claimed atomically first, so
overlapping calls share that one exchange and its result. A read already
outstanding owns the connection, so the owner releases the transport directly
without adding a close frame and leaves the read to settle its admission. -/
private def closeNow (client : Client α) : Async Unit := do
  match ← liftIO (claimClose client) with
  | .done => pure ()
  | .join result => do
      match ← awaitCloseResult result with
      | .ok () => pure ()
      | .error error => throw error
  | .owner result activeRead => do
      let outcome ← captureE (do
        if activeRead then do
          liftIO (markClosed client)
          mapTransport (client.transport.close client.conn)
        else
          closeExchange client)
      let push ← LeanIn.Task.EAsync.ofAsync LeanIn.Task.Async.push
      liftIO (LeanIn.Task.Join.resolve result push outcome)
      match outcome with
      | .ok () => pure ()
      | .error error => throw error

/-- Read one Upgrade response head, retaining the bytes after it. The read is
bounded in total and by `Http.Wire.Limits`; an incomplete head reads more, and
a head that cannot parse is a protocol refusal. -/
private partial def readHead {α : Type} (transport : LeanIn.Net.Transport α) (conn : α)
    (buf : ByteArray) (fuel : Nat) : Async (Http.Wire.ResponseHead × ByteArray) := do
  match Http.Wire.parseResponseHead headLimits buf with
  | .ok (head, rest) =>
      if buf.size - rest.size > maxHeadBytes then
        throw (.protocol "the Upgrade response head is too large")
      else
        return (head, rest)
  | .error .headIncomplete =>
      if buf.size > maxHeadBytes then
        throw (.protocol "the Upgrade response head is too large")
      else if fuel == 0 then
        throw (.protocol "the Upgrade response head did not complete within its read bound")
      else
        match ← mapTransport (transport.recv conn 65536) with
        | none => throw (.protocol "the Upgrade response ended before a complete head")
        | some bytes =>
            if bytes.isEmpty then
              throw (.protocol "the Upgrade response delivered an empty read")
            else
              readHead transport conn (buf.append bytes) (fuel - 1)
  | .error error =>
      throw (.protocol s!"the Upgrade response head did not parse: {reprStr error}")

/-- **Upgrade a connected transport to a WebSocket session.**

`authority` is the `Host` value and `target` the origin-form request path. The
request is rendered by the shared handshake, the response head is parsed by
`Http.Wire`, and the response is validated by the shared handshake. Bytes that
arrived after the head seed the frame input. A failed Upgrade closes the
transport it was handed, so no half-open carrier is left behind.
-/
def connect {α : Type} (transport : LeanIn.Net.Transport α) (hooks : LeanIn.Runtime.Hooks)
    (clock : LeanIn.Runtime.Clock) (conn : α) (host : String) (port : UInt16)
    (target : String) : Async (Client α) := do
  let outcome ← captureE (do
    match validateTarget (authority host port) target with
    | .error message => throw (.protocol message)
    | .ok () => pure ()
    let nonce ← liftIO (IO.getRandomBytes 16)
    let key := base64 nonce
    match Http.WebSocket.Handshake.renderRequest
        (upgradeUrl host port target) key none with
    | .error error => throw (.protocol s!"the Upgrade request was refused: {reprStr error}")
    | .ok request => do
        mapTransport (transport.sendAll conn #[request])
        let head ← readHead transport conn ByteArray.empty 64
        let (responseHead, rest) := head
        let response : Http.Response :=
          { version := responseHead.version
            status := responseHead.status
            headers := responseHead.headers }
        if !(Http.Response.headerValues response "sec-websocket-extensions").isEmpty then
          throw (.protocol "the server selected an extension this client did not offer")
        match Http.WebSocket.Handshake.validateResponse key none response with
        | .error (.wrongStatus status) =>
            throw (.protocol s!"the WebSocket upgrade returned HTTP {status.code}")
        | .error error =>
            throw (.protocol s!"the WebSocket upgrade response was refused: {reprStr error}")
        | .ok () => pure (rest))
  match outcome with
  | .error error => do
      match ← captureNet (transport.close conn) with
      | .error cleanup => throw (.releaseFailure error cleanup)
      | .ok () => throw error
  | .ok rest => do
      let state ← liftIO (Std.Mutex.new
        ({ pending := (Http.WebSocket.Message.Pending.empty.append rest) } : State))
      return ⟨transport, conn, hooks, clock, state⟩

/-- **Receive one message cancelably.**

Outer `none` is the caller's stop, `some none` the end of the stream, and
`some (some bytes)` one whole binary message, whatever `readSize` bounded the
transport chunks that carried it. The deadline bounds the whole read, measured
from this call. A stop or deadline that wins consumes nothing: the transport
keeps its buffered outcome and this layer keeps every byte and fragment it had
already taken, including a pong write left to resume. A text message is the
route's protocol refusal and does not release the connection. This is the
message-level surface: after a local or fatal close, or an observed peer close,
it refuses with `.transport .closed`, while the stream view treats an observed
peer close as ordinary end of stream. -/
def recv? (client : Client α) (stop : LeanIn.Task.Task Unit)
    (deadline : Option Std.Time.Millisecond.Offset) :
    Async (Option (Option ByteArray)) := do
  let begun ← match deadline with
    | none => pure none
    | some _ => do
        let now ← liftIO client.clock.now
        pure (some now)
  match ← liftIO (acquireRead client) with
  | .error error => throw error
  | .ok () =>
      catchE
        (do
          let step ← pump client stop deadline begun
          liftIO (releaseRead client)
          match step with
          | .stopped => return none
          | .eof => return (some none)
          | .data bytes => return (some (some bytes)))
        (fun error => do
          liftIO (releaseRead client)
          throw error)

/-- Read one binary message, ending the stream on the peer's close. Like
`recv?`, this message-level read refuses with `.transport .closed` after close
or an observed peer close. -/
def recv (client : Client α) : Async (Option ByteArray) := do
  let stop ← liftIO neverStop
  match ← recv? client stop none with
  | none => return none
  | some none => return none
  | some (some bytes) => return (some bytes)

/-- Send one binary message as one masked binary frame, completed after the
carrier accepted it. Refuses with `.transport .closed` when the session is
closed, closing, or the peer's close has been observed. -/
def sendBinary (client : Client α) (bytes : ByteArray) : Async Unit := do
  let s ← liftIO (readState client)
  if s.closed || s.closing || s.peerClosed then throw (.transport .closed)
  sendFrame client { fin := true, opcode := .binary, payload := bytes }

/-- Send a normal close frame, wait within the close bound for the peer's
answering close, and release the transport. A second call after a successful
close succeeds without writing another frame. -/
def close (client : Client α) : Async Unit := closeNow client

/-- The largest payload one stream-view write puts in one complete binary data
message. A longer buffer is split into consecutive messages at this bound, in
order. -/
def writeFrameBytes : Nat := 1048576

/-- The requested octet count for one stream-view read: a zero `size` asks for
at most 65,536 octets, and a nonzero `size` is taken as written. -/
private def viewRequest (size : UInt64) : Nat :=
  if size == 0 then 65536 else size.toNat

/-- Refuse a view read after a local close or a fatal end; an observed peer
close is ordinary end of stream and is not refused here. -/
private def refuseViewReadClosed (client : Client α) : Async Unit := do
  let s ← liftIO (readState client)
  if s.closing || (s.closeSent && !s.peerClosed) || (s.closed && !s.peerClosed) then
    throw (.transport .closed)

/-- Refuse a view write or flush once the session is closed to application
output: this side closed or began closing, the peer's close was observed, or a
failure ended the session. -/
private def refuseWriteClosed (client : Client α) : Async Unit := do
  let s ← liftIO (readState client)
  if s.closed || s.closing || s.peerClosed then throw (.transport .closed)

/-- Map a message-level receive failure during a view read: a race that
observed the peer's close while this read owned admission is ordinary end of
stream; every other failure stays typed as it was. -/
private def mapViewReceiveError (client : Client α) (error : WebSocketError) :
    Async (Option (Option ByteArray)) := do
  match error with
  | .transport .closed => do
      let s ← liftIO (readState client)
      if s.peerClosed then return (some none)
      else throw error
  | _ => throw error

/-- Read through the view under the caller's stop and the deadline still owed
to the whole call: retained octets first, then complete binary messages in
order, skipping empty binary messages and retaining octets past the request. -/
private partial def viewReadGo (client : Client α) (stop : LeanIn.Task.Task Unit)
    (deadline : Option Std.Time.Millisecond.Offset) (begun : Option Nat)
    (request : Nat) : Async (Option (Option ByteArray)) := do
  match ← liftIO (takeStreamBuffered client request) with
  | some bytes => return (some (some bytes))
  | none =>
      let s ← liftIO (readState client)
      if s.peerClosed then return (some none)
      else
        let outcome ←
          match deadline, begun with
          | some offset, some start => do
              let now ← liftIO client.clock.now
              let elapsedMs := (now - start) / 1000000
              let left := offset.toInt - Int.ofNat elapsedMs
              if left <= 0 then throw (.transport .deadline)
              else
                catchE (recv? client stop (some (Std.Time.Millisecond.Offset.ofInt left)))
                  (mapViewReceiveError client)
          | _, _ =>
              catchE (recv? client stop none) (mapViewReceiveError client)
        match outcome with
        | none => return none
        | some none => return (some none)
        | some (some bytes) =>
            if bytes.isEmpty then
              viewReadGo client stop deadline begun request
            else
              return (some (some (← liftIO (appendStreamMessage client bytes request))))

/-- Start a view read: refuse a local or fatal close first, then drain the
retained suffix, peer end, or one message under the caller's controls. -/
private def viewRead (client : Client α) (stop : LeanIn.Task.Task Unit)
    (deadline : Option Std.Time.Millisecond.Offset) (begun : Option Nat)
    (size : UInt64) : Async (Option (Option ByteArray)) := do
  refuseViewReadClosed client
  viewReadGo client stop deadline begun (viewRequest size)

/-- Read up to `size` octets of the stream view, or `none` at end of stream.

Octets are delivered in stream order with message boundaries invisible. A read
drains the retained suffix first without touching the carrier, bounded by the
request; a zero `size` asks for at most 65,536 octets and a nonzero `size` is
taken as written. Octets one read took past its request are retained for the
next view read. Complete binary messages are read in order through the
message-level receive, skipping empty messages and answering interleaved
control frames. An observed peer close is ordinary end of stream and stays end
on later view reads; a local close or a closed session that did not observe the
peer's close refuses with `.transport .closed`. -/
def read? (client : Client α) (size : UInt64) : Async (Option ByteArray) := do
  let stop ← liftIO neverStop
  match ← viewRead client stop none none size with
  | none => return none
  | some none => return none
  | some (some bytes) => return (some bytes)

/-- Read up to `size` octets of the stream view cancelably.

The result shape is the carrier's cancelable read: outer `none` is the caller's
stop, `some none` is end of stream, and `some (some bytes)` is data. The
deadline is measured from this call's start across skipped empty messages; an
expired deadline throws `.transport .deadline`. A stop or deadline leaves
retained bytes and a pending pong untouched. An observed peer close is ordinary
end of stream; a local close or a closed session that did not observe the
peer's close refuses with `.transport .closed`. -/
def readWith? (client : Client α) (stop : LeanIn.Task.Task Unit)
    (deadline : Option Std.Time.Millisecond.Offset) (size : UInt64) :
    Async (Option (Option ByteArray)) := do
  let begun ← match deadline with
    | none => pure none
    | some _ => do
        let now ← liftIO client.clock.now
        pure (some now)
  viewRead client stop deadline begun size

/-- Send `bytes` as consecutive complete binary messages in order, the last
chunk possibly shorter than `writeFrameBytes`. -/
private partial def sendViewChunks (client : Client α) (bytes : ByteArray)
    (offset total : Nat) : Async Unit := do
  if offset < total then
    let count := min writeFrameBytes (total - offset)
    let chunk :=
      if offset == 0 && count == bytes.size then bytes
      else bytes.extract offset (offset + count)
    sendBinary client chunk
    sendViewChunks client bytes (offset + count) total
  else
    pure ()

/-- Write `bytes` to the stream view, returning its length on success.

A session that is closed, closing, or has observed the peer's close refuses
with the typed `.transport .closed` before any work, so a write after peer
close never parks; each chunk's send also carries that guard. An empty buffer
writes no message and returns `0`. Otherwise the buffer is split into
consecutive chunks of at most `writeFrameBytes` octets, each sent as one
complete binary message through `sendBinary` in order, and the count is the
whole buffer's length; any chunk failure is thrown typed. -/
def write (client : Client α) (bytes : ByteArray) : Async Nat := do
  refuseWriteClosed client
  if bytes.isEmpty then return 0
  else
    sendViewChunks client bytes 0 bytes.size
    return bytes.size

/-- Complete the stream view's write path.

A view write completes when its carrier write completes, so `flush` performs no
native work on an open stream. A closed, closing, or peer-closed session refuses
with the typed `.transport .closed`. -/
def flush (client : Client α) : Async Unit := do
  refuseWriteClosed client

/-- The peer's validated close frame, with its code and reason, once a read has
observed it; `none` before any peer close was observed. -/
def peerCloseInfo? (client : Client α) : IO (Option Http.WebSocket.CloseInfo) := do
  let s ← readState client
  return s.peerCloseInfo

/-- **The session as a byte `ConnectedStream`**, so LeanIn's `BufReader` and
`BufWriter` wrap it directly. `read` delegates to `read?`, `write` to `write`,
`flush` to `flush`, `close` to `close`, and the optional cancelable read to
`readWith?` with a zero size, which asks for at most 65,536 octets. Message
boundaries are invisible on the view, a write fragments at `writeFrameBytes`,
an observed peer close is ordinary end of stream with `peerCloseInfo?` naming
its code and reason, and application output after close fails typed. The
message-level `recv`/`recv?` and `sendBinary` stay the channel's whole-message
surface. -/
def stream {α : Type} : LeanIn.Net.ConnectedStream WebSocketError (Client α) :=
  { read := fun client size => read? client size
    write := fun client bytes => write client bytes
    flush := fun client => flush client
    close := fun client => close client
    recv? := some (fun _hooks _clock client stop deadline =>
      readWith? client stop deadline 0) }

end WebSocket

end Nats.Transport.LeanIn
