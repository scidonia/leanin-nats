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

end NatsTransportLeanInTest.ServicePeers
