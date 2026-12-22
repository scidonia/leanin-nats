import Http.H1
import Http.Value
import Http.Wire
import LeanIn.Async.Service
import LeanIn.Net.Tcp
import LeanIn.Runtime.Blocking
import LeanIn.Runtime.Net
import LeanIn.Runtime.Time
import NatsTransport.LeanIn.Handler
import NatsTransport.LeanIn.Service

/-!
# Service fixtures: the controlled protocol peer and the concurrency machines

This module holds the test-owned pieces the service contracts need beside a
real broker: a controlled loopback NATS peer that records the commands the
responder sends, and a pair of compiled machines — one that suspends on a gate
the driver releases and one that answers immediately.

**The controlled peer.** It speaks just enough NATS for the worker connections
beside it: it greets each accepted connection with one `INFO`, answers the
handshake `PING`, and records each `SUB`/`UNSUB` with the accepted-connection
id as well as `EOF` when a connection's read loop ends. Later flush `PING`s can
be acknowledged, withheld or answered with a fatal `-ERR` under driver control,
which makes setup and cleanup failure paths observable without a real broker.
A delivered request records `MSG|<cid>|<subject>|<reply>` beside the command log.
Every event is appended to one ordered log at the site the peer learned it, so
the caller reads presence and order rather than timestamps.

**The concurrency machines.** Both machines are bound to core handlers at their
own contracts. The slow machine first resolves the driver's entered cell and
then awaits the driver's gate, so the public request stays unanswered while
that gate is closed; the fast machine returns its answer immediately. The core
handlers' `respond` callbacks answer immediately too, so the held state is the
machine's own suspension rather than a blocked `IO` callback.
-/

namespace NatsTransportLeanInTest.ServicePeers

open LeanIn

/-- `Nats.subjectMatches` is a definition, so type-class search does not unfold
it; this scoped instance makes the proposition decidable for the peer's own
pattern check. -/
private instance subjectMatchesDecidable (pattern subject : String) :
    Decidable (Nats.subjectMatches pattern subject) := by
  unfold Nats.subjectMatches
  infer_instance

/-! ## The recording peer -/

private def peerInfoLine : ByteArray :=
  ("INFO {\"server_id\":\"transport-leanin-service-peer\"," ++
    "\"max_payload\":67108864}\r\n").toUTF8

private def peerPongLine : ByteArray := "PONG\r\n".toUTF8
private def peerFatalLine : ByteArray :=
  "-ERR 'transport-leanin service peer fatal'\r\n".toUTF8

/-- Reveal a computation's failure as its `Except` value. -/
private def captureAs {ε α : Type} (a : Task.EAsync ε α) :
    Task.EAsync ε (Except ε α) :=
  ⟨fun k ctx => a.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-- Lift an `IO` action into the peer's failure channel. -/
private def peerLiftIO {ε : Type} {α : Type} (act : IO α) : Task.EAsync ε α :=
  Task.EAsync.ofAsync (Task.Async.ofIO act)

/-- Whether the handshake `PING` was answered; a later `PING` is a flush and
uses the peer's configured acknowledgement, withholding or fatal response. -/
private structure ConnectionState where
  /-- Whether the handshake `PING` was already answered on this connection. -/
  startupAnswered : Bool := false

/-- One pattern-aware delivery the peer made: the concrete arrival subject it
put in the `MSG` frame, the registered pattern that delivery selected, and that
subscription's recorded sid and connection, so a driver can bind every field of
the frame it caused to the `SUB` the client sent. -/
structure Delivery where
  /-- The registered pattern whose subscription carried the message. -/
  pattern : String
  /-- The concrete arrival subject in the `MSG` frame. -/
  subject : String
  /-- The sid recorded for that pattern's subscription. -/
  sid : String
  /-- The reply field in the `MSG` frame. -/
  reply : String
  /-- The accepted connection that owns the subscription. -/
  cid : Nat
  deriving Repr

/-- One subscription the peer recorded, with the connection that owns it, so a
driver can deliver a request to that exact `sid`. -/
private structure PeerSubscription where
  /-- The accepted connection the `SUB` arrived on. -/
  cid : Nat
  /-- The exact subscribed subject. -/
  subject : String
  /-- The sid the client allocated. -/
  sid : String
  /-- The connection itself, for delivering a request later. -/
  conn : Runtime.Conn

/-- A loopback peer that greets, records `CONNECT`/`PING`/`SUB`/`UNSUB` and the
client's own publications, answers the handshake, and controls later flush
`PING`s. It can also deliver a request to a recorded subscription, which is how
a driver issues a late or cancelled request at a known reply subject. -/
structure RecordingPeer where
  listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  /-- The ordered command log, one `KIND|cid|detail` entry per event. -/
  log : Std.Mutex (List String)
  /-- The next accepted-connection id. -/
  nextCid : IO.Ref Nat
  /-- Whether later `PING`s (flushes) are left unanswered. -/
  withholdFlush : Std.Mutex Bool
  /-- Whether later flush `PING`s receive a fatal server error. -/
  fatalFlush : Std.Mutex Bool
  /-- The subscriptions recorded so far, by connection and sid. -/
  subscriptions : Std.Mutex (List PeerSubscription)

/-- Bind a loopback listener on an ephemeral port. Nothing is served until
`serve` runs. -/
def RecordingPeer.start : IO RecordingPeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ServicePeers: the loopback listener was bound to an IPv6 address")
  let log ← Std.Mutex.new ([] : List String)
  let nextCid ← IO.mkRef 0
  let withholdFlush ← Std.Mutex.new false
  let fatalFlush ← Std.Mutex.new false
  let subscriptions ← Std.Mutex.new ([] : List PeerSubscription)
  return { listener, port, log, nextCid, withholdFlush, fatalFlush, subscriptions }

/-- The peer's ordered command log so far. -/
def RecordingPeer.events (p : RecordingPeer) : IO (List String) :=
  p.log.atomically do return (← get)

/-- Append one event to the peer's log. -/
def RecordingPeer.note (p : RecordingPeer) (text : String) : IO Unit :=
  p.log.atomically do set ((← get) ++ [text])

/-- Switch the withhold behaviour for later flush `PING`s. -/
def RecordingPeer.setWithhold (p : RecordingPeer) (value : Bool) : IO Unit :=
  p.withholdFlush.atomically do set value

/-- Switch fatal server errors on later flush `PING`s. -/
def RecordingPeer.setFatalFlush (p : RecordingPeer) (value : Bool) : IO Unit :=
  p.fatalFlush.atomically do set value

/-- Deliver one request to a subscription the peer recorded, returning whether
that subject had a subscription. The `MSG` names the driver-chosen reply
subject, so the response for this request is identifiable by that exact field. -/
def RecordingPeer.deliver (p : RecordingPeer) (hooks : Runtime.Hooks) (subject : String)
    (reply : String) (payload : ByteArray) : Task.EAsync IO.Error Bool := do
  let found ← peerLiftIO (p.subscriptions.atomically do
    let current ← get
    pure (current.find? fun subscription => subscription.subject == subject))
  match found with
  | none => pure false
  | some subscription =>
    let head := s!"MSG {subject} {subscription.sid} {reply} {payload.size}\r\n".toUTF8
    match ← captureAs (Runtime.Conn.send subscription.conn hooks
        (head ++ payload ++ "\r\n".toUTF8)) with
    | .ok () =>
      peerLiftIO (p.note s!"MSG|{subscription.cid}|{subject}|{reply}")
      pure true
    | .error _ => pure false

/-- Deliver one message to the subscription the peer recorded for a registered
pattern, carrying a concrete arrival subject the pattern must match. The
selection is by the pattern the client subscribed, never by the arrival subject:
a subscription recorded as `a.*` cannot be reached by `deliver`'s exact equality
lookup, and this helper sends `MSG` with the concrete arrival subject over that
pattern's own recorded sid and connection, naming the supplied reply field. The
delivery is recorded in the peer's log and returned with the fields that made
it, so the driver can bind the `MSG` frame to the `SUB` the client sent. A
pattern with no recorded subscription, or an arrival the pattern does not match,
delivers nothing; a send the connection refuses is propagated as the peer's own
error instead of being reported as a missing delivery. -/
def RecordingPeer.deliverMatching (p : RecordingPeer) (hooks : Runtime.Hooks)
    (pattern subject reply : String) (payload : ByteArray) :
    Task.EAsync IO.Error (Option Delivery) := do
  let found ← peerLiftIO (p.subscriptions.atomically do
    let current ← get
    pure (current.find? fun subscription => subscription.subject == pattern))
  match found with
  | none => pure none
  | some subscription =>
    if Nats.subjectMatches pattern subject then
      let head := s!"MSG {subject} {subscription.sid} {reply} {payload.size}\r\n".toUTF8
      let _ ← Runtime.Conn.send subscription.conn hooks
        (head ++ payload ++ "\r\n".toUTF8)
      peerLiftIO (p.note
        s!"MSG|{subscription.cid}|{pattern}|{subject}|{subscription.sid}|{reply}")
      pure (some
        { pattern := pattern, subject := subject, sid := subscription.sid,
          reply := reply, cid := subscription.cid })
    else pure none

/-- Close the connection that carries the subscription recorded for `pattern`,
awaiting the native close acknowledgement and leaving the record in place. A
later `deliverMatching` for that pattern therefore still selects its recorded
connection, so it exercises the send's own refusal instead of a missing
subscription. Returns whether such a subscription was recorded. -/
def RecordingPeer.closeSubscription (p : RecordingPeer) (pattern : String) :
    Task.EAsync IO.Error Bool := do
  let found ← peerLiftIO (p.subscriptions.atomically do
    let current ← get
    pure (current.find? fun subscription => subscription.subject == pattern))
  match found with
  | none => pure false
  | some subscription =>
    Runtime.Io.closeWait subscription.conn
    pure true

/-- Split the first CRLF-terminated command line off the peer's buffer, keeping
the bytes after it. `none` when the buffer does not yet hold a whole line. -/
private def splitCommand (buffer : ByteArray) : Option (String × ByteArray) :=
  let rec scan : List UInt8 → Nat → Option Nat
    | first :: second :: rest, index =>
      if first == 13 && second == 10 then some index
      else scan (second :: rest) (index + 1)
    | _, _ => none
  match scan buffer.toList 0 with
  | none => none
  | some index =>
    some ((String.fromUTF8? (buffer.extract 0 index)).getD "",
      buffer.extract (index + 2) buffer.size)

/-- The payload sizes a `PUB` or `HPUB` command line declares: the header-block
size (zero for `PUB`) and the number of bytes after the line. -/
private def declaredFrame (line : String) : Option (Nat × Nat) :=
  let field (text : String) : Option Nat := text.toNat?
  match line.splitOn " " with
  | ["PUB", _subject, size] =>
    match field size with
    | some total => some (0, total)
    | none => none
  | ["PUB", _subject, _reply, size] =>
    match field size with
    | some total => some (0, total)
    | none => none
  | ["HPUB", _subject, headerSize, total] =>
    match field headerSize, field total with
    | some header, some count => some (header, count)
    | _, _ => none
  | ["HPUB", _subject, _reply, headerSize, total] =>
    match field headerSize, field total with
    | some header, some count => some (header, count)
    | _, _ => none
  | _ => none

/-- Whether the bytes a publication's payload must be followed by are the frame
terminator. -/
private def isCrlf (bytes : ByteArray) : Bool :=
  bytes.size == 2 && bytes.toList == [13, 10]

/-- One publication's log entry: the fields the peer already recorded, with the
payload's bytes appended as hex so a driver can tell response bodies apart. An
`HPUB`'s recorded body is the payload after the header block it declares. The
existing subject and size fields keep their positions. -/
private def publicationEvent (kind cid subject : String) (reply : Option String)
    (headerSize total : Nat) (body : ByteArray) : String :=
  let rendered := Nats.Wire.hexOf body
  match reply with
  | some actual =>
    if kind == "HPUB" then
      s!"HPUB|{cid}|{subject}|{actual}|{headerSize}|{total}|{rendered}"
    else
      s!"PUB|{cid}|{subject}|{actual}|{total}|{rendered}"
  | none =>
    if kind == "HPUB" then
      s!"HPUB|{cid}|{subject}|{headerSize}|{total}|{rendered}"
    else
      s!"PUB|{cid}|{subject}|{total}|{rendered}"

/-- Handle one complete command line, recording it at the site the peer learned
it. A publication's payload bytes are recorded with it; every other command's
event keeps its existing shape. -/
private def RecordingPeer.handleCommand (p : RecordingPeer) (cid : Nat)
    (hooks : Runtime.Hooks) (conn : Runtime.Conn) (state : ConnectionState)
    (line : String) (body : Option ByteArray) :
    Task.EAsync IO.Error ConnectionState := do
  if line.startsWith "CONNECT " then do
    peerLiftIO (p.note s!"CONNECT|{cid}")
    pure state
  else if line == "PING" then do
    let startup := !state.startupAnswered
    peerLiftIO (p.note s!"PING|{cid}|{if startup then "startup" else "flush"}")
    let withhold ← peerLiftIO (p.withholdFlush.atomically do return (← get))
    let fatal ← peerLiftIO (p.fatalFlush.atomically do return (← get))
    if startup || (!withhold && !fatal) then
      match ← captureAs (Runtime.Conn.send conn hooks peerPongLine) with
      | .ok () => peerLiftIO (p.note s!"PONG|{cid}")
      | .error _ => peerLiftIO (p.note s!"PONG|{cid}|failed")
    else if fatal then
      match ← captureAs (Runtime.Conn.send conn hooks peerFatalLine) with
      | .ok () => peerLiftIO (p.note s!"FATAL|{cid}")
      | .error _ => peerLiftIO (p.note s!"FATAL|{cid}|failed")
    else
      peerLiftIO (p.note s!"PONG|{cid}|withheld")
    pure { state with startupAnswered := true }
  else if line.startsWith "SUB " then do
    match line.splitOn " " with
    | ["SUB", subject, sid] =>
      peerLiftIO (p.note s!"SUB|{cid}|{subject}|{sid}")
      peerLiftIO (p.subscriptions.atomically do
        let current ← get
        set (({ cid, subject, sid, conn } : PeerSubscription) :: current))
    | ["SUB", subject, _queue, sid] =>
      peerLiftIO (p.note s!"SUB|{cid}|{subject}|{sid}")
      peerLiftIO (p.subscriptions.atomically do
        let current ← get
        set (({ cid, subject, sid, conn } : PeerSubscription) :: current))
    | _ => peerLiftIO (p.note s!"SUB|{cid}|?")
    pure state
  else if line.startsWith "UNSUB " then do
    match line.splitOn " " with
    | ["UNSUB", sid] => peerLiftIO (p.note s!"UNSUB|{cid}|{sid}")
    | _ => peerLiftIO (p.note s!"UNSUB|{cid}|?")
    pure state
  else if line.startsWith "PUB " then do
    match line.splitOn " ", body with
    | ["PUB", subject, size], some payload =>
      peerLiftIO (p.note (publicationEvent "PUB" (toString cid) subject none 0
        (size.toNat?.getD 0) payload))
    | ["PUB", subject, reply, size], some payload =>
      peerLiftIO (p.note (publicationEvent "PUB" (toString cid) subject (some reply) 0
        (size.toNat?.getD 0) payload))
    | _, _ => peerLiftIO (p.note s!"PUB|{cid}|?")
    pure state
  else if line.startsWith "HPUB " then do
    match line.splitOn " ", body with
    | ["HPUB", subject, headerSize, total], some payload =>
      peerLiftIO (p.note (publicationEvent "HPUB" (toString cid) subject none
        (headerSize.toNat?.getD 0) (total.toNat?.getD 0) payload))
    | ["HPUB", subject, reply, headerSize, total], some payload =>
      peerLiftIO (p.note (publicationEvent "HPUB" (toString cid) subject (some reply)
        (headerSize.toNat?.getD 0) (total.toNat?.getD 0) payload))
    | _, _ => peerLiftIO (p.note s!"HPUB|{cid}|?")
    pure state
  else pure state

/-- Handle every complete command the peer has buffered, returning the state and
the bytes that do not yet form a complete command. A publication's payload is
consumed with its command line, so a payload that itself contains CRLF cannot be
read as further commands. -/
private partial def RecordingPeer.handleBuffer (p : RecordingPeer) (cid : Nat)
    (hooks : Runtime.Hooks) (conn : Runtime.Conn) (state : ConnectionState)
    (buffer : ByteArray) : Task.EAsync IO.Error (ConnectionState × ByteArray) := do
  match splitCommand buffer with
  | none => pure (state, buffer)
  | some (line, rest) =>
    match declaredFrame line with
    | some (headerSize, total) =>
      if total + 2 ≤ rest.size then
        let terminator := rest.extract total (total + 2)
        if isCrlf terminator then
          let frame := rest.extract 0 total
          let body := frame.extract headerSize frame.size
          let tail := rest.extract (total + 2) rest.size
          let state ← RecordingPeer.handleCommand p cid hooks conn state line
            (some body)
          RecordingPeer.handleBuffer p cid hooks conn state tail
        else
          pure (state, buffer)
      else
        pure (state, buffer)
    | none =>
      let state ← RecordingPeer.handleCommand p cid hooks conn state line none
      RecordingPeer.handleBuffer p cid hooks conn state rest

/-- Read the caller's bytes, handling every complete command and keeping the
unfinished remainder for the next read. -/
private partial def RecordingPeer.readCommands (p : RecordingPeer) (cid : Nat)
    (hooks : Runtime.Hooks) (conn : Runtime.Conn) (state : ConnectionState)
    (buffer : ByteArray) : Task.EAsync IO.Error Unit := do
  match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
  | .error _ => peerLiftIO (p.note s!"EOF|{cid}")
  | .ok none => peerLiftIO (p.note s!"EOF|{cid}")
  | .ok (some bytes) => do
    let (state, rest) ← RecordingPeer.handleBuffer p cid hooks conn state (buffer ++ bytes)
    RecordingPeer.readCommands p cid hooks conn state rest

/-- **Serve until the runtime stops.** Every accepted connection gets its own
greeting and command reader, so the peer can serve control, withheld-flush and
fatal-flush starts in the same run on separate connections. -/
partial def RecordingPeer.serve (p : RecordingPeer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let conn ← Runtime.Listener.accept p.listener hooks
  let cid ← peerLiftIO (p.nextCid.modifyGet fun id => (id, id + 1))
  let _ ← Task.MonadAsync.spawn (do
    match ← captureAs (Runtime.Conn.send conn hooks peerInfoLine) with
    | .error _ => pure ()
    | .ok () => RecordingPeer.readCommands p cid hooks conn {} ByteArray.empty)
  p.serve hooks

/-! ## The concurrency machines -/

/-- The slow machine's exact subject. -/
def slowSubject : String := "transport.leanin.service.c3.slow"

/-- The fast machine's exact subject. -/
def fastSubject : String := "transport.leanin.service.c3.fast"

/-- The slow request's payload. -/
def slowRequestPayload : ByteArray := "transport-leanin slow request".toUTF8

/-- The fast request's payload. -/
def fastRequestPayload : ByteArray := "transport-leanin fast request".toUTF8

/-- The suffix the slow machine appends. -/
def slowAnswerSuffix : ByteArray := " | slow".toUTF8

/-- The suffix the fast machine appends. -/
def fastAnswerSuffix : ByteArray := " | fast".toUTF8

/-- The slow answer this request must receive. -/
def slowExpectedAnswer : ByteArray := slowRequestPayload ++ slowAnswerSuffix

/-- The fast answer this request must receive. -/
def fastExpectedAnswer : ByteArray := fastRequestPayload ++ fastAnswerSuffix

/-- The slow machine's contract: every payload is taken, and the response is
that request's bytes plus the slow suffix. -/
def slowContract : Nats.Service.Contract where
  accepts := fun _ => true
  relates := fun request _ response => response = request ++ slowAnswerSuffix

/-- The fast machine's contract: every payload is taken, and the response is
that request's bytes plus the fast suffix. -/
def fastContract : Nats.Service.Contract where
  accepts := fun _ => true
  relates := fun request _ response => response = request ++ fastAnswerSuffix

/-- The core handler the slow machine is bound to. Its `respond` answers
immediately, so a route that used the `IO` callback instead of the machine
could not hold the request. -/
def slowCoreHandler : Nats.Service.Handler where
  subject := slowSubject
  contract := slowContract
  respond := fun payload _ _ =>
    pure ⟨{ headers := none, bytes := payload ++ slowAnswerSuffix }, rfl⟩

/-- The core handler the fast machine is bound to. -/
def fastCoreHandler : Nats.Service.Handler where
  subject := fastSubject
  contract := fastContract
  respond := fun payload _ _ =>
    pure ⟨{ headers := none, bytes := payload ++ fastAnswerSuffix }, rfl⟩

/-- The driver-controlled suspensions the slow machine crosses. `entered` is
resolved when the machine has been reached; `gate` stays pending until the
driver releases it. -/
structure ConcurrencyControls where
  /-- The gate the slow machine awaits; the driver resolves its cell. -/
  gate : LeanIn.Task.Task Unit
  /-- Resolved by the slow machine when it enters its suspension. -/
  entered : LeanIn.Task.Task Unit

/-- The slow machine: signal entry, await the driver's gate, then answer the
accepted payload with its own bytes plus the slow suffix. -/
async def slowMachine (u : Unit) (push : LeanIn.Task.Item → BaseIO Unit)
    (controls : ConcurrencyControls) (payload : Nats.Wire.Bytes)
    (_headers : Option Nats.Headers.HeaderBlock)
    (_accepted : slowContract.accepts payload = true) :
    Nats.Service.Answer slowContract payload := do
  let _entered : Unit := await (LeanIn.Async.awaitOp push
    (LeanIn.Task.Async.ofIO
      (LeanIn.Task.Join.resolve controls.entered.cell push ())))
  let _gate : Unit := await (LeanIn.Async.awaitOp push
    (LeanIn.Task.Async.await controls.gate))
  return ⟨{ headers := none, bytes := payload ++ slowAnswerSuffix }, rfl⟩

/-- The fast machine: answer immediately with the accepted payload's bytes plus
the fast suffix. -/
async def fastMachine (u : Unit) (push : LeanIn.Task.Item → BaseIO Unit)
    (_controls : ConcurrencyControls) (payload : Nats.Wire.Bytes)
    (_headers : Option Nats.Headers.HeaderBlock)
    (_accepted : fastContract.accepts payload = true) :
    Nats.Service.Answer fastContract payload := do
  return ⟨{ headers := none, bytes := payload ++ fastAnswerSuffix }, rfl⟩

/-- The slow bundle: the slow machine bound to the core handler whose contract
types its answer. -/
def slowBundle : Nats.Transport.LeanIn.Service.MachineHandler ConcurrencyControls :=
  { handler := slowCoreHandler, run := slowMachine.run }

/-- The fast bundle: the fast machine bound to its core handler. -/
def fastBundle : Nats.Transport.LeanIn.Service.MachineHandler ConcurrencyControls :=
  { handler := fastCoreHandler, run := fastMachine.run }

/-! ## The drain fixtures

The drain machine counts its own entries, resolves `entered` once it has been
reached, and then awaits the driver's gate. The scenario holds the counted
publication attempt at the service's test seam after this gate is released, so
the drain can be observed pending in its two separate waits: the handler before
the gate, and the publication callback after it. -/

/-- The exact subject the drain machine serves. -/
def drainSubject : String := "transport.leanin.service.drain"

/-- The driver-chosen reply subject for a delivered drain request. -/
def drainReply : String := "transport.leanin.service.drain.reply"

/-- The drain request's payload. -/
def drainPayload : ByteArray := "transport-leanin drain request".toUTF8

/-- The drain answer's added bytes. -/
def drainAnswerSuffix : ByteArray := " | drain".toUTF8

/-- The drain machine's contract: every payload is taken. -/
def drainContract : Nats.Service.Contract where
  accepts := fun _ => true
  relates := fun _ _ _ => True

/-- The driver-controlled pieces of the drain machine: the gate it awaits, the
entry signal, and the count of handler entries it took. -/
structure DrainControls where
  /-- The gate the machine awaits after recording its entry. -/
  gate : LeanIn.Task.Task Unit
  /-- Resolved when the machine has entered. -/
  entered : LeanIn.Task.Task Unit
  /-- The number of entries the machine took. -/
  entries : IO.Ref Nat

/-- The drain machine: count the entry, signal it, await the driver's gate, and
answer with this request's bytes plus the drain suffix. -/
async def drainMachine (u : Unit) (push : LeanIn.Task.Item → BaseIO Unit)
    (controls : DrainControls) (payload : Nats.Wire.Bytes)
    (_headers : Option Nats.Headers.HeaderBlock)
    (_accepted : drainContract.accepts payload = true) :
    Nats.Service.Answer drainContract payload := do
  let count : Nat := await (LeanIn.Async.awaitOp push
    (LeanIn.Task.Async.ofIO
      (controls.entries.modifyGet fun count => (count + 1, count + 1))))
  if count == 1 then
    let _entered : Unit := await (LeanIn.Async.awaitOp push
      (LeanIn.Task.Async.ofIO
        (LeanIn.Task.Join.resolve controls.entered.cell push ())))
    pure ()
  else pure ()
  let _gate : Unit := await (LeanIn.Async.awaitOp push
    (LeanIn.Task.Async.await controls.gate))
  let response := payload ++ drainAnswerSuffix
  return ⟨{ headers := none, bytes := response }, by
    simp [drainContract]⟩

/-- The core handler the drain machine is bound to. Its `respond` is not used on
the machine route. -/
def drainCoreHandler : Nats.Service.Handler where
  subject := drainSubject
  contract := drainContract
  respond := fun payload _ _ =>
    pure ⟨{ headers := none, bytes := payload ++ drainAnswerSuffix }, by
      simp [drainContract]⟩

/-- The drain machine bound to its core handler. -/
def drainBundle : Nats.Transport.LeanIn.Service.MachineHandler DrainControls :=
  { handler := drainCoreHandler, run := drainMachine.run }

/-! ## Offload fixtures: a synchronously blocking handler and a recording sibling

The public `Service.start` route runs `IO` handler bodies on the connection's
worker, so a synchronously blocking handler holds its own worker connection
rather than a separate owner lane. The blocking handler's body announces its
entry through a driver-supplied push and then busy-waits on a release mutex, so
the work is deterministic synchronous blocking rather than a sleep; the sibling
handler records its computed answer before returning it. -/

/-- The exact subject the blocking handler serves. -/
def offloadBlockingSubject : String := "transport.leanin.service.offload.blocking"

/-- The exact subject the sibling handler serves. -/
def offloadSiblingSubject : String := "transport.leanin.service.offload.sibling"

/-- The blocking request's payload. -/
def offloadBlockingPayload : ByteArray := "transport-leanin offload blocking request".toUTF8

/-- The sibling request's payload. -/
def offloadSiblingPayload : ByteArray := "transport-leanin offload sibling request".toUTF8

/-- The blocking answer's added bytes. -/
def offloadBlockingSuffix : ByteArray := " | offload blocking".toUTF8

/-- The sibling answer's added bytes. -/
def offloadSiblingSuffix : ByteArray := " | offload sibling".toUTF8

/-- The answer the blocking request must receive. -/
def offloadBlockingExpected : ByteArray := offloadBlockingPayload ++ offloadBlockingSuffix

/-- The answer the sibling request must receive. -/
def offloadSiblingExpected : ByteArray := offloadSiblingPayload ++ offloadSiblingSuffix

/-- A test-controlled blocking gate. `entered` resolves when the handler body
reaches the gate; `released` is the flag the body busy-waits on until the
driver sets it. -/
structure SpinGate where
  /-- Resolved by the handler body as it enters the blocking work. -/
  entered : LeanIn.Task.Task Unit
  /-- Set by the driver to release the busy-waiting handler body. -/
  released : Std.Mutex Bool

/-- Create an armed blocking gate. -/
def SpinGate.new : IO SpinGate := do
  let cell ← LeanIn.Task.Join.new (α := Unit)
  let token ← LeanIn.Task.Cancel.new
  let released ← Std.Mutex.new false
  return { entered := ⟨cell, token⟩, released }

/-- Set the gate's release flag. -/
def SpinGate.release (gate : SpinGate) : IO Unit :=
  gate.released.atomically do set true

/-- Read the gate's release flag. -/
def SpinGate.isReleased (gate : SpinGate) : IO Bool :=
  gate.released.atomically do return (← get)

/-- The gate's synchronous busy-wait: spin on the release flag without sleeping
or yielding the carrier. -/
private partial def SpinGate.spinLoop (gate : SpinGate) : IO Unit := do
  if ← SpinGate.isReleased gate then pure ()
  else SpinGate.spinLoop gate

/-- Announce entry through `push` and then perform the gate's blocking
busy-wait until the driver sets the release flag. -/
def SpinGate.block (gate : SpinGate) (push : LeanIn.Task.Item → BaseIO Unit) : IO Unit := do
  let _ ← LeanIn.Task.Join.resolveFirst? gate.entered.cell push ()
  SpinGate.spinLoop gate

/-- The blocking handler's contract: every payload is taken, and the response is
that request's bytes plus the blocking suffix. -/
def offloadBlockingContract : Nats.Service.Contract where
  accepts := fun _ => true
  relates := fun request _ response => response = request ++ offloadBlockingSuffix

/-- The sibling handler's contract: every payload is taken, and the response is
that request's bytes plus the sibling suffix. -/
def offloadSiblingContract : Nats.Service.Contract where
  accepts := fun _ => true
  relates := fun request _ response => response = request ++ offloadSiblingSuffix

/-- The blocking handler: its `IO` callback announces entry on the gate and
busy-waits there before answering with this request's bytes plus the suffix. -/
def offloadBlockingHandler (gate : SpinGate)
    (push : LeanIn.Task.Item → BaseIO Unit) : Nats.Service.Handler where
  subject := offloadBlockingSubject
  contract := offloadBlockingContract
  respond := fun payload _ _ => do
    SpinGate.block gate push
    pure ⟨{ headers := none, bytes := payload ++ offloadBlockingSuffix }, by
      simp [offloadBlockingContract]⟩

/-- The sibling handler: records its computed answer and returns it
immediately. -/
def offloadSiblingHandler (answers : Std.Mutex (List ByteArray)) :
    Nats.Service.Handler where
  subject := offloadSiblingSubject
  contract := offloadSiblingContract
  respond := fun payload _ _ => do
    let response := payload ++ offloadSiblingSuffix
    answers.atomically do set ((← get) ++ [response])
    pure ⟨{ headers := none, bytes := response }, by
      simp [offloadSiblingContract, response]⟩

/-! ## The publish capability machine

The machine drives `Capability.publish` on its `Service` handle's worker-bound
client for two request paths: one publishes a marker to a side subject while
the handler is held on a driver-controlled gate, and one publishes to a
malformed subject and encodes the typed refusal in its answer. A third path
answers directly so a following request on the same connection can be observed
after the refusal. The observer helper binds a delivered message to the side
subject and the marker bytes the handler publishes.
-/

/-- The exact subject `Capability.publish` sends its marker on. -/
def publishSideSubject : String := "transport.leanin.service.c14.side"

/-- The exact subject the publish machine serves. -/
def publishSubject : String := "transport.leanin.service.c14"

/-- A publish subject with an empty token, which the session refuses locally. -/
def publishMalformedSubject : String := "transport.leanin.service.c14..malformed"

/-- The first request's payload. -/
def publishRequestPayload : ByteArray := "transport-leanin c14 publish request".toUTF8

/-- The second request's payload, whose handler publishes on the malformed subject. -/
def publishRefusedRequestPayload : ByteArray := "transport-leanin c14 refused request".toUTF8

/-- The third request's payload, issued after the refusal on the same connection. -/
def publishAfterRequestPayload : ByteArray := "transport-leanin c14 after request".toUTF8

/-- The marker bytes the handler publishes to the side subject. -/
def publishMarkerPayload : ByteArray :=
  "transport-leanin c14 published marker".toUTF8

/-- The suffix the first answer carries when the publish succeeded. -/
def publishAnswerSuffix : ByteArray := " | published".toUTF8

/-- The suffix the first answer carries when the publish returned an error. -/
def publishFailureAnswerSuffix : ByteArray := " | publish-failed".toUTF8

/-- The suffix the second answer carries when the malformed publish returned
`ConnectionError.command` for that exact malformed subject. -/
def publishRefusedAnswerSuffix : ByteArray := " | refused".toUTF8

/-- The suffix the second answer carries for any other refusal outcome. -/
def publishRefusedOtherAnswerSuffix : ByteArray := " | refused-other".toUTF8

/-- The suffix the second answer carries when the malformed publish unexpectedly
succeeded. -/
def publishRefusedUnexpectedAnswerSuffix : ByteArray := " | refused-unexpected-success".toUTF8

/-- The suffix the third answer carries. -/
def publishAfterAnswerSuffix : ByteArray := " | after".toUTF8

/-- The suffix an answer carries for an unrecognized request payload. -/
def publishUnmatchedAnswerSuffix : ByteArray := " | unmatched".toUTF8

/-- The refusal classification the handler reports when the malformed publish
returned `ConnectionError.command` naming the malformed subject. -/
def publishRefusalCommandKind : String := "command-publishSubject"

/-- The refusal classification for a command error naming another subject. -/
def publishRefusalOtherSubjectPrefix : String := "command-other-subject:"

/-- The refusal classification for another command error. -/
def publishRefusalCommandKindOther : String := "command-other"

/-- The refusal classification for an unexpected successful publish. -/
def publishRefusalUnexpectedKind : String := "unexpected-success"

/-- The publish machine's contract: every payload is taken, and every answer is
that request's own bytes plus one of the branch suffixes the machine produces. -/
def publishContract : Nats.Service.Contract where
  accepts := fun _ => true
  relates := fun request _ response =>
    response = request ++ publishAnswerSuffix ∨
    response = request ++ publishFailureAnswerSuffix ∨
    response = request ++ publishRefusedAnswerSuffix ∨
    response = request ++ publishRefusedOtherAnswerSuffix ∨
    response = request ++ publishRefusedUnexpectedAnswerSuffix ∨
    response = request ++ publishAfterAnswerSuffix ∨
    response = request ++ publishUnmatchedAnswerSuffix

/-- The core handler the publish machine is bound to. Its `respond` answers
immediately with the success suffix, so a route using the `IO` callback instead
of the machine would fail the held-publish and error-branch relations. -/
def publishCoreHandler : Nats.Service.Handler where
  subject := publishSubject
  contract := publishContract
  respond := fun payload _ _ =>
    pure ⟨{ headers := none, bytes := payload ++ publishAnswerSuffix }, by
      simp [publishContract]⟩

/-- The driver-controlled suspensions and signals of the publish machine. `gate`
is released by the driver after the handler has published and parked; `gate`
reached is signalled once the handler's continuation is registered on that gate;
`published` is resolved after `Capability.publish` returns; and `refusal` is
resolved with the refusal classification the malformed-subject path observed. -/
structure PublishControls where
  /-- The gate the handler awaits after publishing; the driver releases it. -/
  gate : LeanIn.Task.Task Unit
  /-- Signalled once the handler's continuation is registered on `gate`. -/
  gateReached : LeanIn.Task.Task Unit
  /-- Resolved after `Capability.publish` returned for the first path. -/
  published : IO.Promise Unit
  /-- Resolved with the refusal classification for the malformed-subject path. -/
  refusal : IO.Promise String

/-- The publish machine's environment: the capability built from the
application's `Service` handle plus the driver's controls. -/
structure PublishEnv where
  /-- The capability environment packed from the responder's `Service` handle. -/
  capability : Nats.Transport.LeanIn.Service.Capability
  /-- The driver's controls and signals. -/
  controls : PublishControls

/-- Register the handler's continuation on the gate cell, then signal `reached`
so the driver can observe that the wait exists before releasing the gate. -/
private def publishAwaitGate (gate reached : LeanIn.Task.Task Unit) : LeanIn.Task.Async Unit :=
  ⟨fun k ctx => do
    LeanIn.Task.Join.onReady gate.cell ctx k
    LeanIn.Task.Join.resolve reached.cell ctx.resumeShared ()⟩

/-- Classify the malformed-subject publish result for the driver's detail line. -/
private def publishRefusalDescription
    (result : Except Nats.Transport.LeanIn.ConnectionError Unit) : String :=
  match result with
  | .error (.command (.publishSubject subject)) =>
    if subject == publishMalformedSubject then publishRefusalCommandKind
    else s!"{publishRefusalOtherSubjectPrefix}{subject}"
  | .error (.command _) => publishRefusalCommandKindOther
  | .error error => s!"other:{error.message}"
  | .ok () => publishRefusalUnexpectedKind

/-- The compiled publish machine. It awaits `Capability.publish` through the
capability's own push. On the first request path it publishes the marker to the
side subject, signals the driver, and waits on the driver's gate before
answering with this request's bytes plus the publish-result suffix. On the
second path it publishes on the malformed subject, matches the typed refusal,
reports its classification to the driver, and answers with the error-branch
suffix. On the third path it answers directly. -/
async def publishMachine (u : Unit) (push : LeanIn.Task.Item → BaseIO Unit)
    (env : PublishEnv) (payload : Nats.Wire.Bytes)
    (_headers : Option Nats.Headers.HeaderBlock)
    (_accepted : publishContract.accepts payload = true) :
    Nats.Service.Answer publishContract payload := do
  match payload == publishRequestPayload with
  | true =>
    let result : Except Nats.Transport.LeanIn.ConnectionError Unit :=
      await (LeanIn.Async.awaitOp env.capability.push
        (Nats.Transport.LeanIn.Service.Capability.publish env.capability
          publishSideSubject publishMarkerPayload))
    let _published : Unit := await (LeanIn.Async.awaitOp env.capability.push
      (LeanIn.Task.Async.ofIO (IO.Promise.resolve () env.controls.published)))
    let _gate : Unit := await (LeanIn.Async.awaitOp env.capability.push
      (publishAwaitGate env.controls.gate env.controls.gateReached))
    match result with
    | .ok () =>
      return ⟨{ headers := none, bytes := payload ++ publishAnswerSuffix }, by
        simp [publishContract]⟩
    | .error _ =>
      return ⟨{ headers := none, bytes := payload ++ publishFailureAnswerSuffix }, by
        simp [publishContract]⟩
  | false =>
    match payload == publishRefusedRequestPayload with
    | true =>
      let result : Except Nats.Transport.LeanIn.ConnectionError Unit :=
        await (LeanIn.Async.awaitOp env.capability.push
          (Nats.Transport.LeanIn.Service.Capability.publish env.capability
            publishMalformedSubject publishMarkerPayload))
      let _refusal : Unit := await (LeanIn.Async.awaitOp env.capability.push
        (LeanIn.Task.Async.ofIO (IO.Promise.resolve
          (publishRefusalDescription result) env.controls.refusal)))
      match result with
      | .error (.command (.publishSubject subject)) =>
        if subject == publishMalformedSubject then
          return ⟨{ headers := none, bytes := payload ++ publishRefusedAnswerSuffix }, by
            simp [publishContract]⟩
        else
          return ⟨{ headers := none, bytes := payload ++ publishRefusedOtherAnswerSuffix }, by
            simp [publishContract]⟩
      | .error _ =>
        return ⟨{ headers := none, bytes := payload ++ publishRefusedOtherAnswerSuffix }, by
          simp [publishContract]⟩
      | .ok () =>
        return ⟨{ headers := none, bytes := payload ++ publishRefusedUnexpectedAnswerSuffix }, by
          simp [publishContract]⟩
    | false =>
      match payload == publishAfterRequestPayload with
      | true =>
        return ⟨{ headers := none, bytes := payload ++ publishAfterAnswerSuffix }, by
          simp [publishContract]⟩
      | false =>
        return ⟨{ headers := none, bytes := payload ++ publishUnmatchedAnswerSuffix }, by
          simp [publishContract]⟩

/-- The publish machine bound to its core handler. -/
def publishBundle : Nats.Transport.LeanIn.Service.MachineHandler PublishEnv :=
  { handler := publishCoreHandler, run := publishMachine.run }

/-- Whether the observer's delivery is exactly the marker bytes on the side
subject, with no reply field and no header block. -/
def publishObserverMessageMatches (message : Option Nats.Msg) : Bool :=
  match message with
  | some msg =>
    Nats.Wire.viewEqString msg.subject publishSideSubject &&
      msg.reply.isNone &&
        msg.headers.isNone &&
          msg.payload.toByteArray == publishMarkerPayload
  | none => false

/-! ## The request capability machine

The machine drives `Capability.request` and `Capability.currentOwnerLane?` on
its `Service` handle's worker-bound capability. Each of the two responder
workers serves its own exact subject and awaits a request to a peer responder
subject while observing the worker lane before the request, after it, and after
a driver-released gate. A second path awaits a request to a subject with no
subscriber, matches the broker's typed no-responders outcome, and encodes that
branch in its answer; a third path answers a following request so the same
connection can be observed serving after the no-responders outcome. Another
path awaits a capability request to a subject with no subscriber and then
raises a controlled error after the await; a further path answers a following
request on the same connection so keep-serving after the fault can be observed.
-/

/-- The exact subject the first responder worker serves. -/
def requestSubjectA : String := "transport.leanin.service.c15.a"

/-- The exact subject the second responder worker serves. -/
def requestSubjectB : String := "transport.leanin.service.c15.b"

/-- The peer responder subject the handlers request through their capability. -/
def requestPeerSubject : String := "transport.leanin.service.c15.peer"

/-- A subject with no subscriber, requested through the capability. -/
def requestNoResponderSubject : String :=
  "transport.leanin.service.c15.no-responder"

/-- The first responder worker's caller request payload. -/
def requestPayloadA : ByteArray := "transport-leanin c15 request A".toUTF8

/-- The second responder worker's caller request payload. -/
def requestPayloadB : ByteArray := "transport-leanin c15 request B".toUTF8

/-- The payload the handlers request from the peer responder. -/
def requestPeerPayload : ByteArray := "transport-leanin c15 peer request".toUTF8

/-- The suffix the peer responder appends to the request payload it receives. -/
def requestPeerAnswerSuffix : ByteArray := " | peer answer".toUTF8

/-- The exact reply bytes the peer responder sends for the peer request. -/
def requestPeerReplyBytes : ByteArray :=
  requestPeerPayload ++ requestPeerAnswerSuffix

/-- The bytes the handler adds before the returned peer reply bytes. -/
def requestPeerPrefixSuffix : ByteArray := " | peer=".toUTF8

/-- The suffix when the peer request produced no answer. -/
def requestPeerNoAnswerSuffix : ByteArray := " | peer-no-answer".toUTF8

/-- The suffix when the peer request failed with a connection error. -/
def requestPeerConnectionSuffix : ByteArray := " | peer-connection-error".toUTF8

/-- The payload the handler requests from the no-responder subject. -/
def requestNoResponderInnerPayload : ByteArray :=
  "transport-leanin c15 no-responder inner".toUTF8

/-- The caller payload whose handler path requests the no-responder subject. -/
def requestNoResponderCallerPayload : ByteArray :=
  "transport-leanin c15 no-responder request".toUTF8

/-- The suffix for the typed no-responders outcome. -/
def requestNoRespondersSuffix : ByteArray := " | no-responders".toUTF8

/-- The suffix for any other typed request outcome on that path. -/
def requestNoRespondersOtherSuffix : ByteArray :=
  " | no-responders-other-outcome".toUTF8

/-- The suffix for a connection error on the no-responder path. -/
def requestNoRespondersConnectionSuffix : ByteArray :=
  " | no-responders-connection-error".toUTF8

/-- The caller payload issued after the no-responders answer. -/
def requestAfterPayload : ByteArray := "transport-leanin c15 after request".toUTF8

/-- The suffix the following request's answer carries. -/
def requestAfterSuffix : ByteArray := " | after".toUTF8

/-- The suffix an answer carries for an unrecognized request payload. -/
def requestUnmatchedSuffix : ByteArray := " | unmatched".toUTF8

/-- A subject with no subscriber that the failing path awaits before raising. -/
def requestFaultSubject : String := "transport.leanin.service.c15.fault-await"

/-- The payload the failing handler requests from the fault-await subject. -/
def requestFaultInnerPayload : ByteArray :=
  "transport-leanin c15 fault inner request".toUTF8

/-- The caller payload whose handler awaits the fault-await request and then
raises the controlled error. -/
def requestFaultPayload : ByteArray :=
  "transport-leanin c15 fault request payload".toUTF8

/-- The controlled error the failing handler raises after its await. -/
def requestControlledFailure : String :=
  "transport-leanin controlled request failure after await"

/-- The caller payload of the following request on the same connection. -/
def requestFaultAfterPayload : ByteArray :=
  "transport-leanin c15 fault-after request payload".toUTF8

/-- The suffix the following request's answer carries. -/
def requestFaultAfterSuffix : ByteArray := " | fault-after".toUTF8

/-- A lane observation the capability returns: the executor's opaque token and
the normalized worker index, or `none` when no lane was captured. -/
abbrev RequestLane := Option (LeanIn.Sched.Executor.OwnerToken × Nat)

/-- The driver-controlled suspensions, lane observations, outcome
classifications, and lifecycle reports of one request machine carrier. -/
structure RequestControls where
  /-- The gate the handler awaits after observing its request and lane. -/
  gate : LeanIn.Task.Task Unit
  /-- Signalled once the handler's continuation is registered on `gate`. -/
  gateReached : LeanIn.Task.Task Unit
  /-- The driver's signal to start this carrier's responder drain. -/
  drainStart : LeanIn.Task.Task Unit
  /-- The lane observed before the handler's peer request. -/
  laneBefore : IO.Promise RequestLane
  /-- The lane observed after the handler's peer request. -/
  laneAfterRequest : IO.Promise RequestLane
  /-- The lane observed after the handler's held gate resumed. -/
  laneAtResume : IO.Promise RequestLane
  /-- The typed outcome classification of the peer request. -/
  peerOutcome : IO.Promise String
  /-- The typed outcome classification of the no-responder request. -/
  noResponderOutcome : IO.Promise String
  /-- The value read by the one public `Responder.nextFault` read. -/
  fault : IO.Promise (Option String)
  /-- The carrier's start outcome. -/
  started : IO.Promise (Except String Unit)
  /-- The drain handle once launched, or the failure that stopped the launch. -/
  drainStarted :
    IO.Promise (Except String
      (LeanIn.Task.Task (Except Nats.Transport.LeanIn.ConnectionError Unit)))
  /-- The drain's settlement once it returned. -/
  drainSettled : IO.Promise (Except String Unit)
  /-- The client-close outcome after the drain returned. -/
  closed : IO.Promise (Except String Unit)

/-- The request machine's environment: the capability built from its carrier's
`Service` handle plus the driver's controls. -/
structure RequestEnv where
  /-- The capability environment packed from the responder's `Service` handle. -/
  capability : Nats.Transport.LeanIn.Service.Capability
  /-- The driver's controls, signals and lane observations. -/
  controls : RequestControls

/-- The request machine's contract: every payload is accepted, and every answer
carries the request's own bytes plus one of the machine's branch suffixes, with
the peer-answer branch embedding the reply bytes the peer returned. -/
def requestContract : Nats.Service.Contract where
  accepts := fun _ => true
  relates := fun request _ response =>
    (∃ reply : ByteArray,
      response = request ++ requestPeerPrefixSuffix ++ reply) ∨
    response = request ++ requestPeerNoAnswerSuffix ∨
    response = request ++ requestPeerConnectionSuffix ∨
    response = request ++ requestNoRespondersSuffix ∨
    response = request ++ requestNoRespondersOtherSuffix ∨
    response = request ++ requestNoRespondersConnectionSuffix ∨
    response = request ++ requestAfterSuffix ∨
    response = request ++ requestFaultAfterSuffix ∨
    response = request ++ requestUnmatchedSuffix

/-- The core handler the request machine is bound to for one exact subject. Its
`respond` answers immediately with the peer-answer shape, so a route using the
`IO` callback instead of the machine cannot hold the request, observes no peer
request in the trace, and answers the no-responders path with the wrong branch. -/
def requestCoreHandlerFor (subject : String) : Nats.Service.Handler where
  subject := subject
  contract := requestContract
  respond := fun payload _ _ =>
    pure ⟨{ headers := none,
            bytes := payload ++ requestPeerPrefixSuffix ++ requestPeerReplyBytes }, by
      exact Or.inl ⟨requestPeerReplyBytes, rfl⟩⟩

/-- Register the handler's continuation on the gate cell, then signal `reached`
so the driver can observe that the wait exists before releasing the gate. -/
private def requestAwaitGate (gate reached : LeanIn.Task.Task Unit) :
    LeanIn.Task.Async Unit :=
  ⟨fun k ctx => do
    LeanIn.Task.Join.onReady gate.cell ctx k
    LeanIn.Task.Join.resolve reached.cell ctx.resumeShared ()⟩

/-- Classify a capability request outcome for the driver's detail lines. -/
private def requestOutcomeKind
    (result : Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult) : String :=
  match result with
  | .ok (.ok _) => "answer"
  | .ok (.error .noResponders) => "no-responders"
  | .ok (.error .timeout) => "timeout"
  | .ok (.error (.closed _)) => "closed"
  | .error _ => "connection-error"

/-- The compiled request machine. It awaits `Capability.request` and
`Capability.currentOwnerLane?` through the capability's own push. On a main
request path it observes its lane before the request, awaits the peer request,
observes its lane again, records the outcome, waits on the driver's gate, then
observes its lane at resume and answers with the request's own bytes plus the
returned reply bytes (or the failure-branch suffix). On the no-responder path
it awaits the no-subscriber request, matches the typed no-responders outcome,
records the classification, and answers with the no-responders branch suffix.
The following path answers directly. On the failing path it awaits
`Capability.request` to the fault-await subject and then raises the controlled
error; the fault-after path answers directly with its own suffix. -/
async def requestMachine (u : Unit) (push : LeanIn.Task.Item → BaseIO Unit)
    (env : RequestEnv) (payload : Nats.Wire.Bytes)
    (_headers : Option Nats.Headers.HeaderBlock)
    (_accepted : requestContract.accepts payload = true) :
    Nats.Service.Answer requestContract payload := do
  match payload == requestNoResponderCallerPayload with
  | true =>
    let result : Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult :=
      await (LeanIn.Async.awaitOp env.capability.push
        (Nats.Transport.LeanIn.Service.Capability.request env.capability
          requestNoResponderSubject requestNoResponderInnerPayload (some 4000)))
    let _kind : Unit := await (LeanIn.Async.awaitOp env.capability.push
      (LeanIn.Task.Async.ofIO (IO.Promise.resolve
        (requestOutcomeKind result) env.controls.noResponderOutcome)))
    match result with
    | .ok (.error .noResponders) =>
      return ⟨{ headers := none,
                bytes := payload ++ requestNoRespondersSuffix }, by
        simp [requestContract]⟩
    | .ok _ =>
      return ⟨{ headers := none,
                bytes := payload ++ requestNoRespondersOtherSuffix }, by
        simp [requestContract]⟩
    | .error _ =>
      return ⟨{ headers := none,
                bytes := payload ++ requestNoRespondersConnectionSuffix }, by
        simp [requestContract]⟩
  | false =>
    match payload == requestAfterPayload with
    | true =>
      return ⟨{ headers := none, bytes := payload ++ requestAfterSuffix }, by
        simp [requestContract]⟩
    | false =>
      match payload == requestPayloadA || payload == requestPayloadB with
      | true =>
        let laneBefore : Option (LeanIn.Sched.Executor.OwnerToken × Nat) :=
          await (LeanIn.Async.awaitOp env.capability.push
            (Nats.Transport.LeanIn.Service.Capability.currentOwnerLane? env.capability))
        let _recordedBefore : Unit := await (LeanIn.Async.awaitOp env.capability.push
          (LeanIn.Task.Async.ofIO (IO.Promise.resolve
            laneBefore env.controls.laneBefore)))
        let result : Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult :=
          await (LeanIn.Async.awaitOp env.capability.push
            (Nats.Transport.LeanIn.Service.Capability.request env.capability
              requestPeerSubject requestPeerPayload (some 8000)))
        let laneAfter : Option (LeanIn.Sched.Executor.OwnerToken × Nat) :=
          await (LeanIn.Async.awaitOp env.capability.push
            (Nats.Transport.LeanIn.Service.Capability.currentOwnerLane? env.capability))
        let _recordedAfter : Unit := await (LeanIn.Async.awaitOp env.capability.push
          (LeanIn.Task.Async.ofIO (IO.Promise.resolve
            laneAfter env.controls.laneAfterRequest)))
        let _peerKind : Unit := await (LeanIn.Async.awaitOp env.capability.push
          (LeanIn.Task.Async.ofIO (IO.Promise.resolve
            (requestOutcomeKind result) env.controls.peerOutcome)))
        let _gate : Unit := await (LeanIn.Async.awaitOp env.capability.push
          (requestAwaitGate env.controls.gate env.controls.gateReached))
        let laneResume : Option (LeanIn.Sched.Executor.OwnerToken × Nat) :=
          await (LeanIn.Async.awaitOp env.capability.push
            (Nats.Transport.LeanIn.Service.Capability.currentOwnerLane? env.capability))
        let _recordedResume : Unit := await (LeanIn.Async.awaitOp env.capability.push
          (LeanIn.Task.Async.ofIO (IO.Promise.resolve
            laneResume env.controls.laneAtResume)))
        match result with
        | .ok (.ok message) =>
          return ⟨{ headers := none,
                    bytes := payload ++ requestPeerPrefixSuffix ++
                      message.payload.toByteArray }, by
            exact Or.inl ⟨message.payload.toByteArray, rfl⟩⟩
        | .ok (.error _) =>
          return ⟨{ headers := none,
                    bytes := payload ++ requestPeerNoAnswerSuffix }, by
            simp [requestContract]⟩
        | .error _ =>
          return ⟨{ headers := none,
                    bytes := payload ++ requestPeerConnectionSuffix }, by
            simp [requestContract]⟩
      | false =>
        match payload == requestFaultPayload with
        | true =>
          let _result : Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult :=
            await (LeanIn.Async.awaitOp env.capability.push
              (Nats.Transport.LeanIn.Service.Capability.request env.capability
                requestFaultSubject requestFaultInnerPayload (some 4000)))
          throw (IO.userError requestControlledFailure)
        | false =>
          match payload == requestFaultAfterPayload with
          | true =>
            return ⟨{ headers := none,
                      bytes := payload ++ requestFaultAfterSuffix }, by
              simp [requestContract]⟩
          | false =>
            return ⟨{ headers := none, bytes := payload ++ requestUnmatchedSuffix }, by
              simp [requestContract]⟩

/-- The request machine bound to its core handler for one exact subject. -/
def requestBundleFor (subject : String) :
    Nats.Transport.LeanIn.Service.MachineHandler RequestEnv :=
  { handler := requestCoreHandlerFor subject, run := requestMachine.run }

/-! ## The HTTP capability machine and loopback HTTP/1.1 peer

The machine drives `Capability.httpSend` through a real supplied `HttpPool`
built over this repository's LeanIn TCP carrier and an independent loopback
HTTP/1.1 peer. The peer parses the rendered request head and body with
`sc-http-lean`'s `Http.H1`/`Http.Wire` codecs, replies from bytes it actually
observed on its own accepted connection, and records the exact request and
response bytes. A pool whose exchange fails typed returns
`HttpExchangeError.transport` when the peer closes without a response and
`HttpExchangeError.protocol` when the peer emits a malformed response.
-/

/-- The exact subject the first HTTP responder worker serves. -/
def httpSubjectA : String := "transport.leanin.service.c16.a"

/-- The exact subject the second HTTP responder worker serves. -/
def httpSubjectB : String := "transport.leanin.service.c16.b"

/-- The first worker's caller request payload. -/
def httpRequestPayloadA : ByteArray := "transport-leanin c16 request A".toUTF8

/-- The second worker's caller request payload. -/
def httpRequestPayloadB : ByteArray := "transport-leanin c16 request B".toUTF8

/-- The payload whose handler path requests the peer that closes without a
response. -/
def httpTransportRequestPayload : ByteArray :=
  "transport-leanin c16 transport request".toUTF8

/-- The payload whose handler path requests the peer that sends a malformed
response. -/
def httpProtocolRequestPayload : ByteArray :=
  "transport-leanin c16 protocol request".toUTF8

/-- A following request issued on the same caller connection after both typed
failure exchanges. -/
def httpAfterRequestPayload : ByteArray :=
  "transport-leanin c16 after request".toUTF8

/-- The suffix the following request's answer carries. -/
def httpAfterSuffix : ByteArray := " | after".toUTF8

/-- The prefix a successful handler answer places before the returned status and
response body. -/
def httpResponsePrefix : ByteArray := " | http-response:".toUTF8

/-- The prefix the transport-error branch encodes before its detail. -/
def httpTransportAnswerPrefix : ByteArray := " | http-transport:".toUTF8

/-- The prefix the protocol-error branch encodes before its detail. -/
def httpProtocolAnswerPrefix : ByteArray := " | http-protocol:".toUTF8

/-- The prefix any unrecognized outcome encodes before its tag. -/
def httpOtherAnswerPrefix : ByteArray := " | http-other:".toUTF8

/-- The detail the supplied pool returns for a peer that closes before a
complete HTTP response. -/
def httpTransportDetail : String :=
  "the HTTP peer closed before a complete response"

/-- The detail the supplied pool returns for a response that is not a valid
HTTP/1.1 message. -/
def httpProtocolDetail : String :=
  "the HTTP response was not a valid HTTP/1.1 message"

/-- The peer's response body begins with this marker after the observed request
body, followed by the request nonce and target. -/
def httpPeerResponseSuffix : ByteArray := " | peer:".toUTF8

/-- The bytes the peer sends for the malformed-response mode. -/
def httpMalformedResponseBytes : ByteArray := "NOT-HTTP\r\n\r\n".toUTF8

private def httpNonceHeaderA : Http.Header :=
  Http.Header.ofValid "X-C16-Nonce" "nonce-a" (by decide)

private def httpStatusHeaderA : Http.Header :=
  Http.Header.ofValid "X-C16-Status" "201" (by decide)

private def httpNonceHeaderB : Http.Header :=
  Http.Header.ofValid "X-C16-Nonce" "nonce-b" (by decide)

private def httpStatusHeaderB : Http.Header :=
  Http.Header.ofValid "X-C16-Status" "202" (by decide)

private def httpNonceHeaderClose : Http.Header :=
  Http.Header.ofValid "X-C16-Nonce" "nonce-close" (by decide)

private def httpStatusHeaderClose : Http.Header :=
  Http.Header.ofValid "X-C16-Status" "200" (by decide)

private def httpNonceHeaderProtocol : Http.Header :=
  Http.Header.ofValid "X-C16-Nonce" "nonce-protocol" (by decide)

private def httpStatusHeaderProtocol : Http.Header :=
  Http.Header.ofValid "X-C16-Status" "200" (by decide)

/-- The exact request the first worker's handler sends through its capability. -/
def httpMainRequestA : Http.Request :=
  { method := .post,
    url := { scheme := "http", host := "127.0.0.1", path := "/c16/a" },
    headers := #[httpNonceHeaderA, httpStatusHeaderA],
    body := httpRequestPayloadA }

/-- The exact request the second worker's handler sends through its capability. -/
def httpMainRequestB : Http.Request :=
  { method := .post,
    url := { scheme := "http", host := "127.0.0.1", path := "/c16/b" },
    headers := #[httpNonceHeaderB, httpStatusHeaderB],
    body := httpRequestPayloadB }

/-- The exact request whose peer accepts and closes without a response. -/
def httpCloseRequest : Http.Request :=
  { method := .post,
    url := { scheme := "http", host := "127.0.0.1", path := "/c16/close" },
    headers := #[httpNonceHeaderClose, httpStatusHeaderClose],
    body := httpTransportRequestPayload }

/-- The exact request whose peer sends a malformed response. -/
def httpMalformedRequest : Http.Request :=
  { method := .post,
    url := { scheme := "http", host := "127.0.0.1", path := "/c16/malformed" },
    headers := #[httpNonceHeaderProtocol, httpStatusHeaderProtocol],
    body := httpProtocolRequestPayload }

/-- Render one request's exact HTTP/1.1 head plus body bytes with the
`sc-http-lean` codec, in the closing connection mode the supplied pool uses. -/
def httpRenderRequestBytes (request : Http.Request) :
    Except Http.Wire.WireError ByteArray := do
  let head ← Http.Wire.renderRequestHead request .closing
  pure (head ++ request.body)

/-- Decode one whole HTTP/1.1 response from bytes with `Http.Wire`'s
incremental decoder, returning its parsed head and body. -/
private def decodeHttpResponseLoop (limits : Http.Wire.Limits)
    (state : Http.Wire.DecoderState) (pieces : Array ByteArray) (input : ByteArray)
    (fuel : Nat) :
    Except Http.Wire.WireError (Http.Wire.ResponseHead × ByteArray) :=
  match fuel with
  | 0 => .error (.malformedFraming "the response decoder did not finish within its fuel")
  | fuel + 1 =>
    match Http.Wire.Decoder.step limits state input with
    | .error error => .error error
    | .terminal _ =>
      match state.head? with
      | some head => .ok (head, Http.Wire.concatBytes pieces)
      | none => .error (.malformedFraming "the response ended before a head arrived")
    | .data bytes next =>
      decodeHttpResponseLoop limits next (pieces.push bytes) ByteArray.empty fuel
    | .needMore next =>
      match Http.Wire.Decoder.endOfInput next with
      | .error error => .error error
      | .terminal _ =>
        match next.head? with
        | some head => .ok (head, Http.Wire.concatBytes pieces)
        | none => .error (.malformedFraming "the response ended before a head arrived")
      | .data bytes next2 =>
        decodeHttpResponseLoop limits next2 (pieces.push bytes) ByteArray.empty fuel
      | .needMore _ =>
        .error (.malformedFraming "the response decoder ended without a terminal outcome")

/-- Decode one whole HTTP/1.1 response for `method` with `Http.Wire`'s codec. -/
def httpDecodeResponse (method : Http.Method) (bytes : ByteArray) :
    Except Http.Wire.WireError Http.Response :=
  let limits : Http.Wire.Limits := {}
  match decodeHttpResponseLoop limits (Http.Wire.DecoderState.initialFor method)
      #[] bytes (bytes.size + 16) with
  | .error error => .error error
  | .ok (head, body) =>
    .ok { version := head.version, status := head.status,
          headers := head.headers, body := body }

/-- One observation the loopback HTTP peer recorded for an accepted connection:
the exact request bytes it read, the parsed fields, and the exact response bytes
it emitted, when it emitted any. -/
structure HttpPeerObservation where
  /-- The peer's accepted connection id. -/
  cid : Nat
  /-- The exact bytes the peer read for the request (head plus body). -/
  requestBytes : ByteArray
  /-- The parsed request method text. -/
  method : String
  /-- The parsed origin-form request target. -/
  target : String
  /-- The request nonce header value the peer observed. -/
  nonce : String
  /-- The parsed request body bytes. -/
  requestBody : ByteArray
  /-- The mode the peer selected from the observed target. -/
  mode : String
  /-- The status code the peer emitted, for a rendered response. -/
  status : Option Nat := none
  /-- The nonce echoed in the response header, for a rendered response. -/
  responseNonce : Option String := none
  /-- The response header fields the peer emitted. -/
  responseHeaders : Array (String × String) := #[]
  /-- The response body bytes the peer emitted, or the malformed bytes. -/
  responseBody : Option ByteArray := none
  /-- The exact response bytes the peer sent on its connection. -/
  responseBytes : Option ByteArray := none
  deriving Repr

/-- A loopback HTTP/1.1 peer on its own LeanIn TCP carrier. It parses each
request with `Http.H1`, binds its reply to the received bytes and nonce, and
records the exact bytes on both sides. -/
structure HttpPeer where
  listener : Runtime.Listener
  /-- The loopback port the listener bound. -/
  port : UInt16
  /-- The ordered observation log. -/
  log : Std.Mutex (List HttpPeerObservation)
  /-- The next accepted-connection id. -/
  nextCid : IO.Ref Nat

/-- Bind a loopback HTTP peer listener on an ephemeral port. Nothing is served
until `serve` runs. -/
def HttpPeer.start : IO HttpPeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ServicePeers: the HTTP listener was bound to an IPv6 address")
  let log ← Std.Mutex.new ([] : List HttpPeerObservation)
  let nextCid ← IO.mkRef 0
  return { listener, port, log, nextCid }

/-- The peer's observations so far, in append order. -/
def HttpPeer.events (p : HttpPeer) : IO (List HttpPeerObservation) :=
  p.log.atomically do return (← get)

/-- Append one observation to the peer's log. -/
def HttpPeer.record (p : HttpPeer) (observation : HttpPeerObservation) : IO Unit :=
  p.log.atomically do set ((← get) ++ [observation])

/-- Ignore a transport failure while closing the peer's own connection. -/
private def httpPeerIgnore {α : Type} (a : Task.EAsync IO.Error α) :
    Task.EAsync IO.Error Unit :=
  ⟨fun k ctx => a.step (fun _ ctx' => k (.ok ()) ctx') ctx⟩

/-- Close one accepted peer connection without failing the peer. -/
private def closeHttpPeerConn (conn : Runtime.Conn) : Task.EAsync IO.Error Unit :=
  httpPeerIgnore (Runtime.Io.closeWait conn)

/-- Read one complete HTTP/1.1 request from the peer connection with the
`Http.H1` request-head and request-body codecs, returning its exact bytes, the
parsed head and the body. -/
private partial def httpPeerReadRequest (conn : Runtime.Conn) (hooks : Runtime.Hooks)
    (limits : Http.Wire.Limits) (buffer : ByteArray) :
    Task.EAsync IO.Error (Option (ByteArray × Http.H1.RequestHead × ByteArray)) := do
  match Http.H1.parseRequestHead limits buffer with
  | .error .headIncomplete =>
    match ← Runtime.Conn.recv conn hooks 65536 with
    | none => pure none
    | some bytes => httpPeerReadRequest conn hooks limits (buffer ++ bytes)
  | .error error =>
    throw (IO.userError s!"HTTP peer could not parse the request head: {repr error}")
  | .ok (head, rest) =>
    match Http.H1.readRequestBody limits head rest with
    | .error (.bodyTooShort _) =>
      match ← Runtime.Conn.recv conn hooks 65536 with
      | none => pure none
      | some bytes => httpPeerReadRequest conn hooks limits (buffer ++ bytes)
    | .error error =>
      throw (IO.userError s!"HTTP peer could not read the request body: {repr error}")
    | .ok (body, _trailers, leftover) =>
      let used := buffer.size - leftover.size
      pure (some (buffer.extract 0 used, head, body))

/-- Build one validated response header from a dynamic name and value. -/
private def httpPeerHeader (name value : String) : Task.EAsync IO.Error Http.Header :=
  match Http.Header.of? name value with
  | .ok header => pure header
  | .error error =>
    throw (IO.userError s!"HTTP peer could not build header {name}: {repr error}")

/-- Whether a response header array carries `name` with `value`. -/
private def httpResponseHeaderHolds (headers : Array (String × String))
    (name value : String) : Bool :=
  headers.any (fun entry => entry.1 == name && entry.2 == value)

/-- Serve one accepted HTTP peer connection: parse the request with `Http.H1`,
select the mode from its observed target, emit the chosen response from the
observed request bytes, and record both exact byte sequences. -/
private partial def httpPeerServeConn (p : HttpPeer) (hooks : Runtime.Hooks)
    (cid : Nat) (conn : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  let limits : Http.Wire.Limits := {}
  match ← httpPeerReadRequest conn hooks limits ByteArray.empty with
  | none =>
    let _ ← closeHttpPeerConn conn
    pure ()
  | some (requestBytes, head, body) =>
    let nonce := (head.header? "x-c16-nonce").getD ""
    let target := head.target
    let base : HttpPeerObservation :=
      { cid := cid, requestBytes := requestBytes, method := head.method.toString,
        target := target, nonce := nonce, requestBody := body, mode := "respond" }
    if target == "/c16/close" then do
      let _ ← Task.EAsync.ofAsync (Task.Async.ofIO
        (p.record { base with mode := "close" }))
      let _ ← httpPeerIgnore (Runtime.Conn.shutdown conn hooks)
      let _ ← closeHttpPeerConn conn
      pure ()
    else if target == "/c16/malformed" then do
      let malformed := httpMalformedResponseBytes
      let malformedObservation : HttpPeerObservation :=
        { base with
          mode := "malformed"
          responseBody := some malformed
          responseBytes := some malformed }
      let _ ← Task.EAsync.ofAsync (Task.Async.ofIO (p.record malformedObservation))
      Runtime.Conn.send conn hooks malformed
      let _ ← httpPeerIgnore (Runtime.Conn.shutdown conn hooks)
      let _ ← closeHttpPeerConn conn
      pure ()
    else do
      let statusCode : Nat :=
        match head.header? "x-c16-status" with
        | some text =>
          match text.toNat? with
          | some code => if 100 ≤ code && code ≤ 999 then code else 200
          | none => 200
        | none => 200
      let status := (Http.Status.ofNat? statusCode).getD { code := 200 }
      let responseBody := body ++ httpPeerResponseSuffix ++ nonce.toUTF8 ++
        "|".toUTF8 ++ target.toUTF8
      let lengthHeader ← httpPeerHeader "Content-Length" (toString responseBody.size)
      let connectionHeader : Http.Header :=
        Http.Header.ofValid "Connection" "close" (by decide)
      let echoNonce ← httpPeerHeader "X-C16-Echo-Nonce" nonce
      let echoTarget ← httpPeerHeader "X-C16-Echo-Target" target
      let headers : Array Http.Header :=
        #[lengthHeader, connectionHeader, echoNonce, echoTarget]
      match Http.H1.encodeResponseHead status headers (reasonPhrase := "C16 Peer") with
      | .error error =>
        throw (IO.userError s!"HTTP peer could not encode its response head: {repr error}")
      | .ok headBytes =>
        let responseBytes := headBytes ++ responseBody
        let headerPairs := headers.map (fun header => (header.name, header.value))
        if !httpResponseHeaderHolds headerPairs "X-C16-Echo-Nonce" nonce then
          throw (IO.userError "HTTP peer response header did not bind its nonce")
        let responseObservation : HttpPeerObservation :=
          { base with
            mode := "respond"
            status := some status.code
            responseNonce := some nonce
            responseHeaders := headerPairs
            responseBody := some responseBody
            responseBytes := some responseBytes }
        let _ ← Task.EAsync.ofAsync (Task.Async.ofIO (p.record responseObservation))
        Runtime.Conn.send conn hooks responseBytes
        let _ ← httpPeerIgnore (Runtime.Conn.shutdown conn hooks)
        let _ ← closeHttpPeerConn conn
        pure ()

/-- Serve accepted HTTP peer connections until the runtime stops. -/
partial def HttpPeer.serve (p : HttpPeer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let conn ← Runtime.Listener.accept p.listener hooks
  let cid ← Task.EAsync.ofAsync
    (Task.Async.ofIO (p.nextCid.modifyGet fun id => (id, id + 1)))
  let _ ← Task.MonadAsync.spawn (httpPeerServeConn p hooks cid conn)
  p.serve hooks

/-- Lift one LeanIn TCP carrier computation into the HTTP exchange's typed error
channel, mapping a carrier failure to `HttpExchangeError.transport`. -/
private def liftHttpNet {α : Type} (a : Task.EAsync LeanIn.Net.Error α) :
    Task.EAsync Nats.Transport.LeanIn.Service.HttpExchangeError α :=
  ⟨fun k ctx => a.step (fun result ctx' => k (match result with
    | .ok value => .ok value
    | .error _ => .error (.transport httpTransportDetail)) ctx') ctx⟩

/-- Lift one runtime `IO.Error` computation into the HTTP exchange's typed
error channel, mapping the failure to `HttpExchangeError.transport`. -/
private def liftHttpIO {α : Type} (a : Task.EAsync IO.Error α) :
    Task.EAsync Nats.Transport.LeanIn.Service.HttpExchangeError α :=
  ⟨fun k ctx => a.step (fun result ctx' => k (match result with
    | .ok value => .ok value
    | .error _ => .error (.transport httpTransportDetail)) ctx') ctx⟩

/-- Close the pool's own exchange connection, ignoring close failures. -/
private def closeHttpConn (conn : Runtime.Conn) :
    Task.EAsync Nats.Transport.LeanIn.Service.HttpExchangeError Unit :=
  ⟨fun k ctx => (Runtime.Io.closeWait conn).step
    (fun _ ctx' => k (.ok ()) ctx') ctx⟩

/-- Read a peer response until the connection ends, accumulating its bytes. -/
private partial def readHttpResponseBytes (conn : Runtime.Conn) (hooks : Runtime.Hooks)
    (acc : ByteArray) :
    Task.EAsync Nats.Transport.LeanIn.Service.HttpExchangeError ByteArray := do
  match ← liftHttpIO (Runtime.Conn.recv conn hooks 65536) with
  | none => pure acc
  | some bytes => readHttpResponseBytes conn hooks (acc ++ bytes)

/-- One exchange on the supplied pool: render the request with `Http.Wire`, open
a fresh LeanIn TCP connection to the loopback HTTP peer, send the rendered head
and body, read the response to connection close, decode it with `Http.Wire`, and
return a typed transport or protocol failure when no valid response arrived. -/
private def httpPoolSend (port : UInt16) (hooks : Runtime.Hooks) (request : Http.Request) :
    Task.EAsync Nats.Transport.LeanIn.Service.HttpExchangeError Http.Response :=
  match httpRenderRequestBytes request with
  | .error _ => Task.EAsync.fail (.protocol httpProtocolDetail)
  | .ok rendered => do
    let client ← liftHttpNet (LeanIn.Net.Tcp.connectHost "127.0.0.1" port)
    let conn ← liftHttpNet (LeanIn.Net.Tcp.claim client)
    let _ ← liftHttpIO (Runtime.Conn.send conn hooks rendered)
    let bytes ← readHttpResponseBytes conn hooks ByteArray.empty
    let _ ← closeHttpConn conn
    if bytes.size == 0 then
      throw (.transport httpTransportDetail)
    else
      match httpDecodeResponse request.method bytes with
      | .error _ => throw (.protocol httpProtocolDetail)
      | .ok response => pure response

/-- The application-supplied `HttpPool`: every exchange opens its own loopback
LeanIn TCP connection to the named HTTP peer port and returns a real parsed
`Http.Response` or a typed `HttpExchangeError`. -/
def httpPoolFor (port : UInt16) (hooks : Runtime.Hooks) :
    Nats.Transport.LeanIn.Service.HttpPool :=
  { send := fun request => httpPoolSend port hooks request }

/-- The suffix form of a successful answer: the returned status code, a colon,
and the returned response body. -/
def httpResponseTail (response : Http.Response) : ByteArray :=
  (toString response.status.code).toUTF8 ++ ":".toUTF8 ++ response.body

/-- The HTTP machine's contract: every payload is accepted. A success answer
carries the response prefix and returned status/body; the transport, protocol
and other branches carry their prefixes and details; the following request
carries the after suffix. -/
def httpContract : Nats.Service.Contract where
  accepts := fun _ => true
  relates := fun request _ response =>
    (∃ tail : ByteArray, response = request ++ httpResponsePrefix ++ tail) ∨
    (∃ tail : ByteArray, response = request ++ httpTransportAnswerPrefix ++ tail) ∨
    (∃ tail : ByteArray, response = request ++ httpProtocolAnswerPrefix ++ tail) ∨
    (∃ tail : ByteArray, response = request ++ httpOtherAnswerPrefix ++ tail) ∨
    response = request ++ httpAfterSuffix

private def httpResponseAnswer (payload : Nats.Wire.Bytes) (response : Http.Response) :
    Nats.Service.Answer httpContract payload :=
  ⟨{ headers := none, bytes := payload ++ httpResponsePrefix ++ httpResponseTail response }, by
    exact Or.inl ⟨httpResponseTail response, rfl⟩⟩

private def httpTransportAnswer (payload : Nats.Wire.Bytes) (detail : String) :
    Nats.Service.Answer httpContract payload :=
  ⟨{ headers := none, bytes := payload ++ httpTransportAnswerPrefix ++ detail.toUTF8 }, by
    exact Or.inr (Or.inl ⟨detail.toUTF8, rfl⟩)⟩

private def httpProtocolAnswer (payload : Nats.Wire.Bytes) (detail : String) :
    Nats.Service.Answer httpContract payload :=
  ⟨{ headers := none, bytes := payload ++ httpProtocolAnswerPrefix ++ detail.toUTF8 }, by
    exact Or.inr (Or.inr (Or.inl ⟨detail.toUTF8, rfl⟩))⟩

private def httpOtherAnswer (payload : Nats.Wire.Bytes) (tag : String) :
    Nats.Service.Answer httpContract payload :=
  ⟨{ headers := none, bytes := payload ++ httpOtherAnswerPrefix ++ tag.toUTF8 }, by
    exact Or.inr (Or.inr (Or.inr (Or.inl ⟨tag.toUTF8, rfl⟩)))⟩

private def httpAfterAnswer (payload : Nats.Wire.Bytes) :
    Nats.Service.Answer httpContract payload :=
  ⟨{ headers := none, bytes := payload ++ httpAfterSuffix }, by
    exact Or.inr (Or.inr (Or.inr (Or.inr rfl)))⟩

/-- The core handler each HTTP machine is bound to. Its `respond` answers
immediately with the after suffix, so a route using the `IO` callback instead of
the machine would not hold a request, would not send an HTTP exchange, and would
answer the failure paths with the wrong branch. -/
def httpCoreHandlerFor (subject : String) : Nats.Service.Handler where
  subject := subject
  contract := httpContract
  respond := fun payload _ _ => pure (httpAfterAnswer payload)

/-- A lane observation the capability returns: the executor's opaque token and
the normalized worker index, or `none` when no lane was captured. -/
abbrev HttpLane := Option (LeanIn.Sched.Executor.OwnerToken × Nat)

/-- The driver-controlled suspensions, lane observations, and lifecycle reports
of one HTTP machine carrier. -/
structure HttpControls where
  /-- The gate the handler awaits after its HTTP exchange and lane observation. -/
  gate : LeanIn.Task.Task Unit
  /-- Signalled once the handler's continuation is registered on `gate`. -/
  gateReached : LeanIn.Task.Task Unit
  /-- The driver's signal to start this carrier's responder drain. -/
  drainStart : LeanIn.Task.Task Unit
  /-- The lane observed before the handler's HTTP await. -/
  laneBefore : IO.Promise HttpLane
  /-- The lane observed after the handler's HTTP await. -/
  laneAfter : IO.Promise HttpLane
  /-- The carrier's start outcome. -/
  started : IO.Promise (Except String Unit)
  /-- The drain handle once launched, or the failure that stopped the launch. -/
  drainStarted :
    IO.Promise (Except String
      (LeanIn.Task.Task (Except Nats.Transport.LeanIn.ConnectionError Unit)))
  /-- The drain's settlement once it returned. -/
  drainSettled : IO.Promise (Except String Unit)
  /-- The client-close outcome after the drain returned. -/
  closed : IO.Promise (Except String Unit)

/-- The HTTP machine's environment: the capability built from its carrier's
`Service` handle plus the driver's controls. -/
structure HttpEnv where
  /-- The capability environment packed from the responder's `Service` handle. -/
  capability : Nats.Transport.LeanIn.Service.Capability
  /-- The driver's controls and signals. -/
  controls : HttpControls

/-- Register the handler's continuation on the gate cell, then signal `reached`
so the driver can observe that the wait exists before releasing the gate. -/
private def httpAwaitGate (gate reached : LeanIn.Task.Task Unit) :
    LeanIn.Task.Async Unit :=
  ⟨fun k ctx => do
    LeanIn.Task.Join.onReady gate.cell ctx k
    LeanIn.Task.Join.resolve reached.cell ctx.resumeShared ()⟩

/-- The compiled HTTP machine. On the two main paths it observes
`Capability.currentOwnerLane?` before the HTTP await, awaits
`Capability.httpSend` with its exact request through the supplied pool, observes
its lane again after the await, waits on the driver's gate, and answers with the
request bytes plus the response prefix and the returned status and body. On the
two failure paths it awaits `Capability.httpSend` to the closing or malformed
peer and encodes the matched typed error branch and detail in its answer. A
following path answers directly with the after suffix. -/
async def httpMachine (u : Unit) (push : LeanIn.Task.Item → BaseIO Unit)
    (env : HttpEnv) (payload : Nats.Wire.Bytes)
    (_headers : Option Nats.Headers.HeaderBlock)
    (_accepted : httpContract.accepts payload = true) :
    Nats.Service.Answer httpContract payload := do
  match payload == httpRequestPayloadA || payload == httpRequestPayloadB with
  | true => do
    let laneBefore : HttpLane :=
      await (LeanIn.Async.awaitOp env.capability.push
        (Nats.Transport.LeanIn.Service.Capability.currentOwnerLane? env.capability))
    let _recordedBefore : Unit :=
      await (LeanIn.Async.awaitOp env.capability.push
        (LeanIn.Task.Async.ofIO (IO.Promise.resolve laneBefore env.controls.laneBefore)))
    let request :=
      if payload == httpRequestPayloadA then httpMainRequestA else httpMainRequestB
    let result : Except Nats.Transport.LeanIn.Service.HttpExchangeError Http.Response :=
      await (LeanIn.Async.awaitOp env.capability.push
        (Nats.Transport.LeanIn.Service.Capability.httpSend env.capability request))
    let laneAfter : HttpLane :=
      await (LeanIn.Async.awaitOp env.capability.push
        (Nats.Transport.LeanIn.Service.Capability.currentOwnerLane? env.capability))
    let _recordedAfter : Unit :=
      await (LeanIn.Async.awaitOp env.capability.push
        (LeanIn.Task.Async.ofIO (IO.Promise.resolve laneAfter env.controls.laneAfter)))
    let _gate : Unit :=
      await (LeanIn.Async.awaitOp env.capability.push
        (httpAwaitGate env.controls.gate env.controls.gateReached))
    match result with
    | .ok response => return httpResponseAnswer payload response
    | .error _ => return httpOtherAnswer payload "unexpected-main-outcome"
  | false =>
    match payload == httpTransportRequestPayload || payload == httpProtocolRequestPayload with
    | true => do
      let request :=
        if payload == httpTransportRequestPayload then httpCloseRequest else httpMalformedRequest
      let result : Except Nats.Transport.LeanIn.Service.HttpExchangeError Http.Response :=
        await (LeanIn.Async.awaitOp env.capability.push
          (Nats.Transport.LeanIn.Service.Capability.httpSend env.capability request))
      match result with
      | .error (.transport detail) => return httpTransportAnswer payload detail
      | .error (.protocol detail) => return httpProtocolAnswer payload detail
      | .error .unavailable => return httpOtherAnswer payload "unavailable"
      | .ok response =>
        return httpOtherAnswer payload
          ("unexpected-response-" ++ toString response.status.code)
    | false =>
      match payload == httpAfterRequestPayload with
      | true => return httpAfterAnswer payload
      | false => return httpOtherAnswer payload "unmatched"

/-- The HTTP machine bound to its core handler for one exact subject. -/
def httpBundleFor (subject : String) :
    Nats.Transport.LeanIn.Service.MachineHandler HttpEnv :=
  { handler := httpCoreHandlerFor subject, run := httpMachine.run }

end NatsTransportLeanInTest.ServicePeers
