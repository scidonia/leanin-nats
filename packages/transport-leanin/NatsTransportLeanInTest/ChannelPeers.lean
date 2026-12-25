import Http.H1
import Http.Wire
import LeanIn.Net.Tcp
import NatsTransport.LeanIn.Tls
import Tls
import LeanIn.Runtime.Net
import LeanIn.Runtime.Blocking
import LeanIn.Runtime.Time

/-!
# The controlled loopback peers of the channel contracts

The `tls://`, `ws://` and `wss://` failure scenarios need a listener whose
behaviour the run chooses: a certificate the caller must refuse, a preface that
never completes, a handshake that is never answered, a plaintext tail, a
truncated stream, a rejected Upgrade. Each peer in this module binds its own
loopback `Runtime.Listener`, assigns an in-run ID to every accepted socket, and
records what it observed against that ID. The direct-TLS peer described below
also lets a scenario observe the plaintext `INFO`, handshake and application
bytes of one accepted connection: it sends one plaintext `INFO` line on the
connection it greets and relays that socket, byte for byte, to a per-connection
`openssl s_server` child.

The child is the pinned external tool, not part of the channel: `openssl` 3.5.9's
`s_server` on `127.0.0.1:0` with `-tls1_3 -ciphersuites
TLS_AES_256_GCM_SHA384`. Its `ACCEPT 127.0.0.1:<port>` line names the ephemeral
address this peer dials, and its `CIPHER is TLS_AES_256_GCM_SHA384` line is
recorded as `TlsHandshakeCompleted` for the front connection whose bytes reached
it. That marker says a server-side handshake completed; it says nothing about
whether the client trusted the certificate, which is why a scenario that needs
trust also requires the public `Channel.connect` to succeed under the test CA.

**What is accepted, and in what order.** The greeting is the peer's front
protocol, so this peer sends it on the **first accepted connection** and on no
later one. The shape is deliberate: a run opens one connection (the intact
greeting-then-upgrade path), and a run whose channel reconnects after the
greeting must find the second connection TLS-only — a plaintext line in front of
a second handshake would be a protocol error on that socket, not a second
greeting. Connection IDs and event ordinals are assigned by this peer, never by
OpenSSL's session identifiers.

**Event order is assigned where the event is learned.** The greeting's
`InfoSent` is recorded in the accept loop, before the connection's body starts
and before the next connection can be accepted, so no later connection's
handshake marker can precede it.

**One listener, one record.** Each connection belongs to the peer's one
assessment, and its trace, failure and settle cell are the record a caller
reads. Connection IDs are assigned in accept order.

**A trace becomes final once, and waits are events.** The assessment owns one
settle cell, resolved the first time its trace becomes final: either a handshake was
recorded, or the peer noticed a setup failure. The driver awaits that cell; it
does not poll a clock and reads no timestamp. A connection whose caller went away
before the handshake produces no handshake event and no failure — the client
closing first is not a peer defect — so such a connection cannot settle the
trace. Only the caller's clean end of stream is that close: a failed read of the
caller's socket is a setup failure with its cause, never an orderly close, and a
write or write-side shutdown of that socket is the close only when the carrier
reports a recognized close name (`EPIPE`, `ECONNRESET`, `ENOTCONN`,
`ECONNABORTED`); any other failure there is setup, naming the operation. A
marker that is absent while the connection is still live, a child that ended its
output before a marker, fuel exhaustion in either child-output reader, a failed
read or write on the peer's own side of a relay, and a child that could not
start, announce, or be dialled are all setup failures, and a setup failure is
reported as setup rather than as a partial trace. A child that could not be
killed at teardown is raised after every other child has been attempted, so a
leaked process is loud rather than silent.

**What bounds a wait.** The peer reads child output with `IO.FS.Handle.getLine`,
which blocks until the child writes a line. Those reads run on
`LeanIn.Runtime.BlockingPool` and are bounded by the live clock, so a carrier
never parks in a blocking pipe read and a silent child fails the setup instead
of hanging the run. That bound is the peer's subprocess bound; it never becomes
an observation, and no clock value enters the trace. The child's stdin stays a
live pipe for its lifetime — an end-of-file there makes `s_server` exit before it
accepts — and every child is killed at teardown.

**The missing-marker control is the detector itself.** The control phase's
`markerFuel` is a budget the child's pre-marker output exhausts, so
`readCipherMarker` itself reports the absent `CIPHER` line; no other path records
that failure. The handshake still completes on the socket, so a trusted client
still succeeds while the trace has no handshake event, and that reader failure is
setup, never an observation.
-/

namespace NatsTransportLeanInTest.ChannelPeers

open LeanIn

/-- One event the peer parsed, bound to the front connection it was observed on
and to the position in which the peer learned it. -/
structure ConnectionEvent where
  /-- The in-run ID of the accepted connection the event belongs to. -/
  id : Nat
  /-- The peer's own event ordinal, assigned when the event was learned. -/
  order : Nat
  deriving Repr, BEq

/-- What the peer observed: the one plaintext greeting, the one completed TLS
handshake, and the one application payload sent after that handshake, each bound
to its front connection. `infoBytes` and `appBytes` are the exact arrays the
peer sent, so a caller's read is compared with what went on the wire rather than
with a retyped literal. -/
structure Trace where
  /-- The connection the peer sent its plaintext `INFO` line on. -/
  infoSent : Option ConnectionEvent := none
  /-- The connection a child completed its TLS handshake on. -/
  handshakeCompleted : Option ConnectionEvent := none
  /-- The connection the peer wrote its application payload on, after the
  handshake. -/
  appSent : Option ConnectionEvent := none
  /-- The exact plaintext bytes passed to the `INFO` send. -/
  infoBytes : ByteArray := ByteArray.empty
  /-- The exact payload written and flushed to the child's stdin after the
  handshake. -/
  appBytes : ByteArray := ByteArray.empty
  deriving BEq

/-- Why a phase stopped without an observation. The marker reader's own budget
exhaustion is one cause, so a caller can require exactly that cause rather than
any setup failure at all. -/
inductive Cause where
  /-- The marker reader's line budget was exhausted before a `CIPHER` line. -/
  | markerFuelExhausted
  /-- Any other setup failure: a child that did not start, announce, or accept a
  dial, a child output that ended before a marker, an unread bound, or an
  unexpected cipher suite. -/
  | other
  deriving Repr, BEq

/-- A phase's first setup failure: its cause and the message that names it. -/
structure Failure where
  cause : Cause
  message : String
  deriving Repr

/-- The child's stdio: its stdin and stdout are pipes this peer owns, and its
stderr is discarded so a failed handshake cannot interleave with the marker the
peer parses. -/
private def serverStdio : IO.Process.StdioConfig :=
  { stdin := .piped, stdout := .piped, stderr := .null }

/-- One assessment's mutable state, under its own lock: the next connection ID,
the event ordinal, the trace so far, and the first failure the peer noticed for
it. -/
private structure State where
  nextId : Nat := 1
  events : Nat := 0
  trace : Trace := {}
  failure : Option Failure := none

/-- **One assessment's record.** Its own state, the cell resolved when its trace
becomes final, and the marker budget its connections read with. -/
private structure Phase where
  state : Std.Mutex State
  settle : Task.Join Unit
  settleToken : Task.Cancel
  /-- How many child-output lines the marker reader may consume. -/
  markerFuel : Nat

private def newPhase (markerFuel : Nat) : IO Phase := do
  let state ← Std.Mutex.new ({} : State)
  let settle ← (Task.Join.new : IO (Task.Join Unit))
  let settleToken ← (Task.Cancel.new : IO Task.Cancel)
  return { state, settle, settleToken, markerFuel }

/-- A bound controlled peer: its listener, the ephemeral port clients connect
to, the certificate and key the children present, and the assessment's record. -/
structure Peer where
  private listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  private cert : System.FilePath
  private key : System.FilePath
  private primary : Phase
  private children : Std.Mutex (Array (IO Unit))

/-- The plaintext greeting line. The contract does not assert its contents; it
only requires that the peer sent one plaintext line before the handshake. -/
private def infoLine : ByteArray :=
  "INFO {\"server_id\":\"transport-leanin-tls2-peer\"}\r\n".toUTF8

/-- The application payload written after the handshake. It is longer than the
greeting by three bytes, and its first `infoLine.size` bytes are not the
greeting, so a caller that receives application bytes where it should receive
the greeting cannot compare equal. The exact array is recorded in the trace at
the write site. -/
private def tls2AppLine : ByteArray :=
  ByteArray.mk (Array.replicate (infoLine.size + 3) (0x41 : UInt8))

/-- Bind a loopback listener on an ephemeral port for children presenting `cert`
and `key`. Nothing is served yet; `serve` is. The marker reader's line budget is
larger than any handshake block, so a missing `CIPHER` line is reported as a
setup failure rather than waited on. -/
def start (cert key : System.FilePath) : IO Peer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ChannelPeers: the loopback listener was bound to an IPv6 address")
  let primary ← newPhase 128
  let children ← Std.Mutex.new (#[] : Array (IO Unit))
  return { listener, port, cert, key, primary, children }

/-- The assessment's trace. -/
def Peer.trace (p : Peer) : IO Trace :=
  p.primary.state.atomically do return (← get).trace

/-- The assessment's first noticed failure, if any. -/
def Peer.failure (p : Peer) : IO (Option Failure) :=
  p.primary.state.atomically do return (← get).failure

/-- The assessment's settle cell. Awaiting it is an event wait: no clock value
and no polling. -/
def Peer.settled (p : Peer) : IO (Task.Task Unit) :=
  pure ⟨p.primary.settle, p.primary.settleToken⟩

/-- Kill every child this peer started, then forget them. Called at teardown;
the children's stdin pipes were held open for their lifetimes. A kill that fails
is reported after every other child has been attempted, because a teardown that
leaves a process behind is loud rather than silent. -/
def Peer.shutdown (p : Peer) : IO Unit := do
  let kills ← p.children.atomically do
    let ks ← get
    set (#[] : Array (IO Unit))
    return ks
  let mut failures : Array String := #[]
  for kill in kills do
    try kill catch error => failures := failures.push (toString error)
  unless failures.isEmpty do
    throw (IO.userError
      s!"ChannelPeers: {failures.size} of the TLS peer's children could not be killed: \
{failures.toList.foldl (fun acc failure => acc ++ "; " ++ failure) ""}")

/-- Take the next front connection ID for `phase`. -/
private def nextId (phase : Phase) : IO Nat :=
  phase.state.atomically do
    let s ← get
    set { s with nextId := s.nextId + 1 }
    return s.nextId

/-- Keep a child's kill action alive for the peer's lifetime, which also keeps
its piped stdin handle referenced and therefore open. -/
private def registerChild (p : Peer) (kill : IO Unit) : IO Unit :=
  p.children.atomically do set ((← get).push kill)

/-- Record that `phase`'s peer sent its plaintext greeting `bytes` on connection
`id`, storing the exact array it sent. -/
private def recordInfo (phase : Phase) (id : Nat) (bytes : ByteArray) : IO Unit :=
  phase.state.atomically do
    let s ← get
    set { s with events := s.events + 1,
                 trace := { s.trace with
                   infoSent := some { id, order := s.events }, infoBytes := bytes } }

/-- Record that connection `id`'s child completed the pinned handshake. -/
private def recordHandshake (phase : Phase) (id : Nat) : IO Unit :=
  phase.state.atomically do
    let s ← get
    set { s with events := s.events + 1,
                 trace := { s.trace with handshakeCompleted := some { id, order := s.events } } }

/-- Record that connection `id`'s application payload `bytes` was written and
flushed to its child's stdin after the handshake, storing the exact array. -/
private def recordApp (phase : Phase) (id : Nat) (bytes : ByteArray) : IO Unit :=
  phase.state.atomically do
    let s ← get
    set { s with events := s.events + 1,
                 trace := { s.trace with
                   appSent := some { id, order := s.events }, appBytes := bytes } }

/-- Note a setup failure of `cause` for `phase`; `true` when this call is the one
that noticed it first. -/
private def recordFailure (phase : Phase) (cause : Cause) (message : String) : IO Bool :=
  phase.state.atomically do
    let s ← get
    if s.failure.isNone then
      set { s with failure := some { cause, message } }
      return true
    else
      return false

/-- Resolve `phase`'s settle cell, delivering whoever awaits it on this step's
own route. -/
private def settleNow (phase : Phase) : Task.EAsync IO.Error Unit := do
  let push ← Task.EAsync.ofAsync Task.Async.push
  Task.EAsync.ofAsync (Task.Async.ofIO (Task.Join.resolveFirst phase.settle push ()))

/-- Report a setup failure of `cause` for `phase` and make its trace final: a
failure is never an observation. -/
private def failSetup (phase : Phase) (cause : Cause) (message : String) :
    Task.EAsync IO.Error Unit := do
  let recorded ← Task.EAsync.ofAsync (Task.Async.ofIO (recordFailure phase cause message))
  if recorded then settleNow phase

/-- Write bytes to a TLS child's stdin and flush them. -/
private def c2WriteChild (child : IO.Process.Child serverStdio) (bytes : ByteArray) :
    IO (Except String Unit) := do
  try
    child.stdin.write bytes
    child.stdin.flush
    return .ok ()
  catch error => return .error s!"the peer could not write to its TLS child: {error}"

/-- Start one `openssl s_server` child for one accepted connection. -/
private def spawnChild (p : Peer) : IO (IO.Process.Child serverStdio) :=
  IO.Process.spawn {
    cmd := "openssl"
    args := #["s_server", "-accept", "127.0.0.1:0", "-tls1_3",
              "-ciphersuites", "TLS_AES_256_GCM_SHA384",
              "-cert", p.cert.toString, "-key", p.key.toString]
    stdin := .piped
    stdout := .piped
    stderr := .null }

/-- Start one child and keep its piped stdin live for its lifetime. A failure to
start it is a setup failure, reported with the carrier's message. -/
private def startChild (p : Peer) (phase : Phase) :
    IO (Option (IO.Process.Child serverStdio)) := do
  try
    let child ← spawnChild p
    registerChild p child.kill
    return some child
  catch error => do
    let _ ← recordFailure phase .other s!"the peer could not start its TLS child: {error}"
    return none

/-- The port of the first `ACCEPT <host>:<port>` line the child prints, or why
no such line arrived before the child's output ended. The child's line is
trimmed first: `Handle.getLine` keeps its terminator. -/
private partial def readAcceptedPort (h : IO.FS.Handle) : Nat → IO (Except String UInt16)
  | 0 => pure (.error "the TLS child printed no ACCEPT line")
  | fuel + 1 => do
      let raw ← h.getLine
      let line := raw.trimAscii.toString
      if raw.isEmpty then
        pure (.error "the TLS child's output ended before an ACCEPT line")
      else if let some rest := line.dropPrefix? "ACCEPT " then
        match (rest.toString.splitOn ":").reverse.head? with
        | some digits =>
          match digits.toNat? with
          | some port =>
            if port < 65536 then pure (.ok (UInt16.ofNat port))
            else pure (.error s!"the TLS child announced an impossible port {port}")
          | none => pure (.error s!"the TLS child announced an unparsable address {line}")
        | none => pure (.error s!"the TLS child announced an unparsable address {line}")
      else readAcceptedPort h fuel

/-- Why the marker reader stopped without a suite. -/
private inductive MarkerRead where
  /-- The line budget was exhausted before a `CIPHER` line. -/
  | fuelExhausted
  /-- The child's output ended before a `CIPHER` line. -/
  | outputEnded

/-- The suite of the first `CIPHER is <suite>` line the child prints, or which
way the read stopped first. The child's line is trimmed first:
`Handle.getLine` keeps its terminator. -/
private partial def readCipherMarker (h : IO.FS.Handle) : Nat → IO (Except MarkerRead String)
  | 0 => pure (.error .fuelExhausted)
  | fuel + 1 => do
      let raw ← h.getLine
      let line := raw.trimAscii.toString
      if raw.isEmpty then
        pure (.error .outputEnded)
      else if let some suite := line.dropPrefix? "CIPHER is " then
        pure (.ok suite.toString)
      else readCipherMarker h fuel


/-- Read the `-www` child's `-trace` output until the selected suite appears in
its ServerHello and both `Finished` messages have been traced. That pair is the
handshake-completed evidence the plain `CIPHER is` line supplies in the default
mode, which the HTTP responder does not print. -/
private partial def readWwwTrace (h : IO.FS.Handle) (fuel finished : Nat) :
    IO (Except String Unit) := do
  if fuel == 0 then
    return .error "the control child's trace exhausted its line budget before the handshake"
  else
    let raw ← h.getLine
    if raw.isEmpty then
      return .error "the control child's trace ended before the handshake completed"
    else
      let line := raw.trimAscii.toString
      if line.contains "cipher_suite {0x13, 0x02} TLS_AES_256_GCM_SHA384" then
        readWwwTrace h (fuel - 1) 0
      else if line.contains "Finished" && line.contains "Length=" then
        let next := finished + 1
        if next >= 2 then return .ok ()
        else readWwwTrace h (fuel - 1) next
      else readWwwTrace h (fuel - 1) finished

/-- Submit a blocking action to the peer's pool and bound how long the carrier
waits for it. The bound is a subprocess bound: it turns a silent child into a
setup failure, and it never becomes an observation. A job that itself fails —
a child-output read whose pipe the child has closed, say — is returned on this
computation's error channel under `operation`, the read or write it was, so the
connection body reports the failing operation rather than panicking on a pool
thread. The action itself may outlive the bound on a pool thread; the teardown
kills the child whose pipe it is reading, which releases it. -/
private def boundedBlocking {α : Type} (pool : Runtime.BlockingPool) (hooks : Runtime.Hooks)
    (clock : Runtime.Clock) (milliseconds : Nat) (operation : String) (act : IO α) :
    Task.EAsync IO.Error (Option α) := do
  let job := Runtime.spawnBlockingE pool hooks act
  let bounded := Runtime.Time.withTimeout clock
    (Std.Time.Millisecond.Offset.ofNat milliseconds) job
  match (← Task.EAsync.ofAsync bounded) with
  | none => pure none
  | some (.ok value) => pure (some value)
  | some (.error error) => Task.EAsync.fail (IO.userError s!"{operation}: {error}")


/-- A transport failure's text, for the peer's own setup reporting. -/
private def netErrorText : LeanIn.Net.Error → String
  | .connect message => s!"connect: {message}"
  | .dns message => s!"dns: {message}"
  | .deadline => "deadline"
  | .cancelled => "cancelled"
  | .busy => "busy"
  | .closed => "closed"
  | .io message => s!"io: {message}"

/-- Run a transport computation on the peer's `IO.Error` channel, keeping its
message: the peer reports a failed dial to its own child as setup. -/
private def liftTransport {α : Type} (a : Task.EAsync LeanIn.Net.Error α) :
    Task.EAsync IO.Error α :=
  ⟨fun k ctx => a.step (fun result ctx' => k (match result with
    | .ok value => .ok value
    | .error error => .error (.userError (netErrorText error))) ctx') ctx⟩

/-- Reveal a computation's failure as its `Except` value, so a failing step is
reported through the peer's own setup state instead of escaping the body. -/
private def capture {ε α : Type} (a : Task.EAsync ε α) : Task.EAsync ε (Except ε α) :=
  ⟨fun k ctx => a.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-- Report a connection body's own failure at the boundary where its handle is
dropped: a spawned body has no awaiter, so this is where its `IO.Error` becomes
the peer's setup failure, once, with the connection's context. The computation
still ends as a failure, so a caller that keeps the handle sees the same error. -/
private def reportBodyFailure {α : Type} (report : IO.Error → Task.EAsync IO.Error Unit)
    (body : Task.EAsync IO.Error α) : Task.EAsync IO.Error α :=
  ⟨fun k ctx => body.step (fun result ctx' => match result with
    | .ok value => k (.ok value) ctx'
    | .error error =>
      (report error).step (fun _ ctx'' => k (.error error) ctx'') ctx') ctx⟩

/-- The libuv names a write or a write-side shutdown reports once the peer's
socket is already closed. These, and only these, are the caller's close: a
cancelled operation, a bad handle and a read failure are other events. -/
private def peerCloseNames : List String :=
  ["EPIPE", "ECONNRESET", "ENOTCONN", "ECONNABORTED"]

/-- Whether a write or write-side shutdown of the caller's socket failed because
the caller's socket is gone. The carrier reports a libuv status as
`"<what>: <NAME> (<status>)"`, so the name is the last token before the status
in the failure's own message. -/
private def recognizedCallerClose (error : IO.Error) : Bool :=
  match error with
  | .userError message =>
    match (message.splitOn ": ").reverse with
    | last :: _ =>
      match last.splitOn " (" with
      | name :: _ => peerCloseNames.contains name
      | [] => false
    | [] => false
  | _ => false

/-- How one relay direction ended. `done` is the direction's ordinary work
finishing; `callerGone` is the caller's socket refusing a write or its write
side already being shut down with a recognized close name, which ends only the
direction that was writing to it. `callerFailed` is a failed read of the
caller's socket — the caller's transport, not this peer — and
`callerSocketFailed` is a write or shutdown there that no close name explains,
which the peer cannot read as the caller's orderly end. `peerFault` is this
peer's own side failing. All but `done` and `callerGone` are reported as setup
failures with the operation and connection context. -/
private inductive RelayEnd where
  /-- The direction finished its ordinary work. -/
  | done
  /-- The caller's socket is gone: a write to it, or a shutdown of its write
  side, failed with a recognized close name. -/
  | callerGone
  /-- A read of the caller's socket failed with `message`. -/
  | callerFailed (message : String)
  /-- An `operation` on the caller's socket failed with `message`, and the
  failure is not a recognized peer close. -/
  | callerSocketFailed (operation : String) (message : String)
  /-- This peer's own side of the relay failed with `message`. -/
  | peerFault (message : String)

/-- How the caller's side of an accepted connection ended. `endOfStream` is the
caller's orderly close; `transportFailed` is its socket failing, which is not
the same event and must never be read as one. -/
private inductive CallerEnd where
  | endOfStream
  | transportFailed (message : String)

/-- Report a spawned relay's failure through `report`: this peer's own fault, a
failed read of the caller's socket, and a write or shutdown there that no close
name explains. The caller's orderly close, and a recognized close reported by a
write to its socket, are the direction's expected ends, not failures;
`relayFront` records the caller's close where the connection's own
classification reads it. -/
private def relayReport (report : String → Task.EAsync IO.Error Unit)
    (run : Task.EAsync IO.Error RelayEnd) : Task.EAsync IO.Error Unit := do
  match (← run) with
  | .peerFault message => report message
  | .callerFailed message => report s!"the caller's socket read failed: {message}"
  | .callerSocketFailed operation message =>
    report s!"the caller's socket {operation} failed: {message}"
  | .done => pure ()
  | .callerGone => pure ()

/-- Relay one direction: every buffer `src` delivers is written to `dst`; the
source's end of stream shuts the destination's write side down. A failed read of
`src` is this peer's own side failing and is returned as a peer fault. `dst` is
the caller's socket at every call site: a write or shutdown there ends the
direction normally only when the carrier reports a recognized close name;
any other failure is returned with the operation that failed, so it reaches the
peer's setup reporting instead of passing as the caller's orderly end. -/
private partial def relay (hooks : Runtime.Hooks) (src dst : Runtime.Conn) :
    Task.EAsync IO.Error RelayEnd := do
  match (← (capture (Runtime.Conn.recv src hooks 65536) :
      Task.EAsync IO.Error (Except IO.Error (Option ByteArray)))) with
  | .ok none =>
    match (← (capture (Runtime.Conn.shutdown dst hooks) :
        Task.EAsync IO.Error (Except IO.Error Unit))) with
    | .error error =>
      if recognizedCallerClose error then pure .callerGone
      else pure (.callerSocketFailed "write-side shutdown" (toString error))
    | .ok () => pure .done
  | .ok (some bytes) =>
    match (← (capture (Runtime.Conn.send dst hooks bytes) :
        Task.EAsync IO.Error (Except IO.Error Unit))) with
    | .error error =>
      if recognizedCallerClose error then pure .callerGone
      else pure (.callerSocketFailed "write" (toString error))
    | .ok () => relay hooks src dst
  | .error error =>
    pure (.peerFault s!"the peer's child-side read failed: {error}")

/-- Relay the caller's side of the connection, recording how the caller's socket
ended before shutting the backend's write side down. The recording runs before
the shutdown, so a child that sees end of stream afterwards cannot have its
marker read classified as a live-connection defect. Only a clean end of stream
is recorded as the caller's orderly close; a failed read is recorded as the
caller's transport failing, and a failed write to the child is a peer fault. A
shutdown of the child's write side after the caller closed is expected teardown
only when the carrier reports a recognized close name; any other failure is a
peer fault that names the shutdown. -/
private partial def relayFront (hooks : Runtime.Hooks) (front backend : Runtime.Conn)
    (ended : IO.Ref (Option CallerEnd)) : Task.EAsync IO.Error RelayEnd := do
  match (← (capture (Runtime.Conn.recv front hooks 65536) :
      Task.EAsync IO.Error (Except IO.Error (Option ByteArray)))) with
  | .ok none => do
    Task.EAsync.ofAsync (Task.Async.ofIO (ended.set (some .endOfStream)))
    match (← (capture (Runtime.Conn.shutdown backend hooks) :
        Task.EAsync IO.Error (Except IO.Error Unit))) with
    | .error error =>
      if recognizedCallerClose error then pure .done
      else pure (.peerFault s!"the peer could not shut its child's write side down after the \
caller closed: {error}")
    | .ok () => pure .done
  | .ok (some bytes) =>
    match (← (capture (Runtime.Conn.send backend hooks bytes) :
        Task.EAsync IO.Error (Except IO.Error Unit))) with
    | .error error =>
      pure (.peerFault s!"the peer could not write the caller's bytes to its child: {error}")
    | .ok () => relayFront hooks front backend ended
  | .error error => do
    Task.EAsync.ofAsync (Task.Async.ofIO
      (ended.set (some (.transportFailed s!"{error}"))))
    pure (.callerFailed s!"{error}")

/-- Serve one accepted connection: start its child, learn the child's address,
dial it, and relay the two sockets in both directions while the child's marker is
read off a pool thread with the connection phase's budget. The marker, or the
absence of one on a live connection, makes that phase's trace final. -/
private def serveConnection (p : Peer) (hooks : Runtime.Hooks) (pool : Runtime.BlockingPool)
    (clock : Runtime.Clock) (phase : Phase) (id : Nat) (front : Runtime.Conn) :
    Task.EAsync IO.Error Unit := do
  match (← Task.EAsync.ofAsync (Task.Async.ofIO (startChild p phase))) with
  | none => settleNow phase
  | some child =>
    match (← boundedBlocking pool hooks clock 20000 "the TLS child's announcement read"
        (readAcceptedPort child.stdout 32)) with
    | none =>
      failSetup phase .other "the child's announcement read did not finish within its bound"
    | some (.error message) => failSetup phase .other message
    | some (.ok port) =>
      match (← (capture (liftTransport (LeanIn.Net.Tcp.connectHost "127.0.0.1" port)) :
          Task.EAsync IO.Error (Except IO.Error LeanIn.Net.Tcp.Client))) with
      | .error error => failSetup phase .other s!"the peer could not dial its TLS child: {error}"
      | .ok client =>
        match (← (capture (liftTransport (LeanIn.Net.Tcp.claim client)) :
            Task.EAsync IO.Error (Except IO.Error Runtime.Conn))) with
        | .error error =>
          failSetup phase .other s!"the peer's client to the TLS child could not be claimed: {error}"
        | .ok backend => do
          let ended ← Task.EAsync.ofAsync
            (Task.Async.ofIO (IO.mkRef (none : Option CallerEnd)))
          let _ ← Task.MonadAsync.spawn
            (relayReport (fun message => failSetup phase .other s!"connection {id}: {message}")
              (relayFront hooks front backend ended))
          let _ ← Task.MonadAsync.spawn
            (relayReport (fun message => failSetup phase .other s!"connection {id}: {message}")
              (relay hooks backend front))
          match (← boundedBlocking pool hooks clock 20000 "the TLS child's cipher-marker read"
              (readCipherMarker child.stdout phase.markerFuel)) with
          | none =>
            failSetup phase .other "the marker read did not finish within its bound"
          | some (.error .fuelExhausted) =>
            failSetup phase .markerFuelExhausted
              "the marker reader's line budget was exhausted before a CIPHER line"
          | some (.error .outputEnded) =>
            let callerEnd ← Task.EAsync.ofAsync (Task.Async.ofIO ended.get)
            match callerEnd with
            | some .endOfStream =>
              -- The caller closed before any handshake: no event, no defect.
              pure ()
            | some (.transportFailed message) =>
              failSetup phase .other
                s!"the caller's socket failed before the handshake: {message}"
            | none =>
              failSetup phase .other "the TLS child's output ended before a CIPHER line"
          | some (.ok suite) =>
            if suite == "TLS_AES_256_GCM_SHA384" then do
              Task.EAsync.ofAsync (Task.Async.ofIO (recordHandshake phase id))
              match (← boundedBlocking pool hooks clock 20000
                  "the TLS child's application-payload write"
                  (c2WriteChild child tls2AppLine)) with
              | none =>
                failSetup phase .other
                  "the application payload write did not finish within its bound"
              | some (.error message) => failSetup phase .other message
              | some (.ok ()) => do
                Task.EAsync.ofAsync (Task.Async.ofIO (recordApp phase id tls2AppLine))
                settleNow phase
            else
              failSetup phase .other s!"the TLS child completed with the cipher suite {suite}, \
not TLS_AES_256_GCM_SHA384"

/-- **Serve until the listener is retired.** One accept at a time, each body
spawned so the next accept can happen while the previous relay is live. The
first accepted connection of the primary assessment is the one the peer greets
in plaintext. -/
partial def Peer.serve (p : Peer) (hooks : Runtime.Hooks) (pool : Runtime.BlockingPool)
    (clock : Runtime.Clock) : Task.EAsync IO.Error Unit := do
  let front ← Runtime.Listener.accept p.listener hooks
  let phase := p.primary
  let id ← Task.EAsync.ofAsync (Task.Async.ofIO (nextId phase))
  if id == 1 then
    Runtime.Conn.send front hooks infoLine
    Task.EAsync.ofAsync (Task.Async.ofIO (recordInfo phase id infoLine))
  let _ ← Task.MonadAsync.spawn
    (reportBodyFailure (fun error => failSetup phase .other s!"connection {id}: {error}")
      (serveConnection p hooks pool clock phase id front))
  Peer.serve p hooks pool clock

/-! ## The controlled `WSS2` peer

`WSS2` needs a peer for `wss://` connections, and its shape differs from the
direct-TLS peer above in three ways. A `wss://` client begins TLS on its first
byte, so the peer sends no plaintext greeting on a WSS connection; only the
first accepted connection — the scenario's direct-TLS control — receives the
`INFO` line. After the child's handshake marker, the peer parses the
*decrypted* HTTP Upgrade head that the child writes to its stdout, derives
`Sec-WebSocket-Accept` from the observed random key with the accept-key
function the contract driver supplies, and writes one `101` response to the
child's stdin so the child encrypts it. Where a connection's first bytes are the
plain `GET` request instead of a TLS record, the same head parser reads them and
the peer answers over the front socket. The peer classifies on those first
bytes, never on a marker timeout.

Connection IDs are assigned in accept order, so the direct-TLS control is the
first accepted connection, the trusted WSS call the second, and the untrusted
WSS call the third. The third connection is served the untrusted certificate:
a client that verifies it is refused and sends no Upgrade, while a client that
would skip verification sends one and the peer records it. The trace therefore
holds exactly the evidence the scenario needs: the control's handshake, the
trusted call's handshake and Upgrade on one connection ID, and the absence of
an Upgrade for the untrusted ID.

The trace settles once: when the control handshake, the trusted Upgrade and
the untrusted connection's outcome have all been recorded, or when a setup
failure is noticed. Untrusted-connection head reads are bounded like every
other child-pipe read, and the bound is the peer's subprocess bound, never an
observation.
-/

/-- One kind of event the `WSS2` peer parsed. -/
inductive WssEventKind where
  /-- A child completed the pinned TLS handshake. -/
  | tlsHandshake
  /-- The peer parsed a WebSocket Upgrade request on a connection. -/
  | upgradeRequested
  /-- The peer sent the `101` response for a connection's Upgrade. -/
  | upgradeResponseSent
  deriving Repr, BEq

/-- One event, bound to the front connection and to the order it was learned. -/
structure WssEvent where
  /-- What the peer learned. -/
  kind : WssEventKind
  /-- The in-run ID of the accepted connection. -/
  id : Nat
  /-- The peer's own event ordinal. -/
  order : Nat
  deriving Repr, BEq

/-- The `WSS2` peer's observations. -/
structure WssTrace where
  /-- The events the peer learned, in the order it learned them. -/
  events : Array WssEvent := #[]
  deriving Repr, BEq

namespace WssTrace
/-- The first event of `kind` on connection `id`, if the peer recorded one. -/
def findEvent (t : WssTrace) (kind : WssEventKind) (id : Nat) : Option WssEvent :=
  t.events.findSome? fun event =>
    if event.kind == kind && event.id == id then some event else none
end WssTrace

/-- One `WSS2` peer's mutable state. -/
private structure WssState where
  nextId : Nat := 1
  events : Nat := 0
  trace : WssTrace := {}
  failure : Option Failure := none
  controlDone : Bool := false
  trustedDone : Bool := false
  untrustedDone : Bool := false

/-- A bound `WSS2` peer: its listener, the certificate each connection is served,
and one record shared by every connection it accepts. -/
structure WssPeer where
  private listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  private trustedCert : System.FilePath
  private trustedKey : System.FilePath
  private untrustedCert : System.FilePath
  private untrustedKey : System.FilePath
  /-- The accept-key derivation the peer answers the Upgrade with. -/
  private acceptKey : String → String
  private state : Std.Mutex WssState
  private settle : Task.Join Unit
  private settleToken : Task.Cancel
  private children : Std.Mutex (Array (IO Unit))

/-- The plaintext greeting line the direct-TLS control receives. It is sent on
the first accepted connection only; no WSS connection receives one. -/
private def wssInfoLine : ByteArray :=
  "INFO {\"server_id\":\"transport-leanin-wss1-peer\"}\r\n".toUTF8

/-- Bind a loopback listener for a trusted and an untrusted certificate pair. -/
def WssPeer.start (trustedCert trustedKey untrustedCert untrustedKey : System.FilePath)
    (acceptKey : String → String) :
    IO WssPeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ChannelPeers: the WSS2 listener was bound to an IPv6 address")
  let state ← Std.Mutex.new ({} : WssState)
  let settle ← (Task.Join.new : IO (Task.Join Unit))
  let settleToken ← (Task.Cancel.new : IO Task.Cancel)
  let children ← Std.Mutex.new (#[] : Array (IO Unit))
  return { listener, port, trustedCert, trustedKey, untrustedCert, untrustedKey,
           acceptKey, state, settle, settleToken, children }

/-- The peer's trace so far. -/
def WssPeer.trace (p : WssPeer) : IO WssTrace :=
  p.state.atomically do return (← get).trace

/-- The peer's first noticed setup failure, if any. -/
def WssPeer.failure (p : WssPeer) : IO (Option Failure) :=
  p.state.atomically do return (← get).failure

/-- The peer's settle cell. Awaiting it is an event wait: no clock value and no
polling. -/
def WssPeer.settled (p : WssPeer) : IO (Task.Task Unit) :=
  pure ⟨p.settle, p.settleToken⟩

/-- Kill every child this peer started, then forget them. A kill that fails is
reported after every other child has been attempted. -/
def WssPeer.shutdown (p : WssPeer) : IO Unit := do
  let kills ← p.children.atomically do
    let ks ← get
    set (#[] : Array (IO Unit))
    return ks
  let mut failures : Array String := #[]
  for kill in kills do
    try kill catch error => failures := failures.push (toString error)
  unless failures.isEmpty do
    throw (IO.userError
      s!"ChannelPeers: {failures.size} of the WSS peer's children could not be killed: \
{failures.toList.foldl (fun acc failure => acc ++ "; " ++ failure) ""}")

private def WssPeer.nextId (p : WssPeer) : IO Nat :=
  p.state.atomically do
    let s ← get
    set { s with nextId := s.nextId + 1 }
    return s.nextId

private def WssPeer.registerKill (p : WssPeer) (kill : IO Unit) : IO Unit :=
  p.children.atomically do set ((← get).push kill)

private def WssPeer.recordEvent (p : WssPeer) (kind : WssEventKind) (id : Nat) : IO Unit :=
  p.state.atomically do
    let s ← get
    set { s with events := s.events + 1,
                 trace := { s.trace with
                   events := s.trace.events.push { kind, id, order := s.events } } }

private def WssPeer.noteFailure (p : WssPeer) (cause : Cause) (message : String) : IO Bool :=
  p.state.atomically do
    let s ← get
    if s.failure.isNone then
      set { s with failure := some { cause, message } }
      return true
    else
      return false

private def WssPeer.markControl (p : WssPeer) : IO Unit :=
  p.state.atomically do set { (← get) with controlDone := true }

private def WssPeer.markTrusted (p : WssPeer) : IO Unit :=
  p.state.atomically do set { (← get) with trustedDone := true }

private def WssPeer.markUntrusted (p : WssPeer) : IO Unit :=
  p.state.atomically do set { (← get) with untrustedDone := true }

/-- Resolve a join cell once, delivering whoever awaits it on this step's own
route. -/
private def wssSettleNow (cell : Task.Join Unit) : Task.EAsync IO.Error Unit := do
  let push ← Task.EAsync.ofAsync Task.Async.push
  Task.EAsync.ofAsync (Task.Async.ofIO (Task.Join.resolveFirst cell push ()))

/-- Resolve the peer's settle cell once the three expected connections have
reached their outcomes. -/
private def WssPeer.maybeSettle (p : WssPeer) : Task.EAsync IO.Error Unit := do
  let ready ← Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
    let s ← get
    return s.controlDone && s.trustedDone && s.untrustedDone))
  if ready then wssSettleNow p.settle else pure ()

/-- Report a setup failure and make the trace final: a failure is never an
observation. -/
private def failWss (p : WssPeer) (cause : Cause) (message : String) :
    Task.EAsync IO.Error Unit := do
  let recorded ← Task.EAsync.ofAsync (Task.Async.ofIO (p.noteFailure cause message))
  if recorded then wssSettleNow p.settle

/-- Report a setup failure and shut the front socket's write side down, so a
client parked in its unbounded upgrade read settles instead of hanging. -/
private def failWssClose (p : WssPeer) (hooks : Runtime.Hooks) (front : Runtime.Conn)
    (cause : Cause) (message : String) : Task.EAsync IO.Error Unit := do
  try Runtime.Conn.shutdown front hooks catch _ => pure ()
  failWss p cause message

/-- Mark the control connection's outcome, then settle if the run is complete. -/
private def finishControl (p : WssPeer) : Task.EAsync IO.Error Unit := do
  Task.EAsync.ofAsync (Task.Async.ofIO p.markControl)
  p.maybeSettle

/-- Mark the trusted WSS connection's outcome, then settle if the run is complete. -/
private def finishTrusted (p : WssPeer) : Task.EAsync IO.Error Unit := do
  Task.EAsync.ofAsync (Task.Async.ofIO p.markTrusted)
  p.maybeSettle

/-- Mark the untrusted WSS connection's outcome, then settle if the run is complete. -/
private def finishUntrusted (p : WssPeer) : Task.EAsync IO.Error Unit := do
  Task.EAsync.ofAsync (Task.Async.ofIO p.markUntrusted)
  p.maybeSettle

/-- Start one `openssl s_server` child presenting `cert`/`key`, in the pinned
default application-data mode: it announces its address, prints the cipher
marker after the server handshake, writes decrypted application data to stdout
and writes to the TLS connection what it reads on stdin. -/
private def spawnChildWith (cert key : System.FilePath) :
    IO (IO.Process.Child serverStdio) :=
  IO.Process.spawn {
    cmd := "openssl"
    args := #["s_server", "-accept", "127.0.0.1:0", "-tls1_3",
              "-ciphersuites", "TLS_AES_256_GCM_SHA384",
              "-cert", cert.toString, "-key", key.toString]
    stdin := .piped
    stdout := .piped
    stderr := .null }

/-- Start one `openssl s_server` child in `-www` mode: it answers one HTTP
request and then shuts its TLS session down with `close_notify`. -/
private def spawnChildWww (cert key : System.FilePath) :
    IO (IO.Process.Child serverStdio) :=
  IO.Process.spawn {
    cmd := "openssl"
    args := #["s_server", "-accept", "127.0.0.1:0", "-tls1_3",
              "-ciphersuites", "TLS_AES_256_GCM_SHA384",
              "-cert", cert.toString, "-key", key.toString, "-www", "-trace"]
    stdin := .piped
    stdout := .piped
    stderr := .null }

/-- Start one child and keep its piped stdin live for its lifetime. -/
private def WssPeer.startChild (p : WssPeer) (cert key : System.FilePath) :
    IO (Option (IO.Process.Child serverStdio)) := do
  try
    let child ← spawnChildWith cert key
    p.registerKill child.kill
    return some child
  catch error => do
    let _ ← p.noteFailure .other s!"the WSS2 peer could not start its TLS child: {error}"
    return none

/-- Whether a front socket's first bytes begin an HTTP request line. -/
private def isHttpRequest (bytes : ByteArray) : Bool :=
  bytes.size ≥ 4 && bytes.get! 0 == 0x47 && bytes.get! 1 == 0x45
    && bytes.get! 2 == 0x54 && bytes.get! 3 == 0x20

/-- Whether `buf` already carries a complete HTTP head. -/
private def headComplete (buf : ByteArray) : Bool := Id.run do
  if buf.size < 4 then return false
  let mut i := 0
  let mut found := false
  while i + 4 ≤ buf.size && !found do
    if buf.get! i == 13 && buf.get! (i + 1) == 10
        && buf.get! (i + 2) == 13 && buf.get! (i + 3) == 10 then
      found := true
    else
      i := i + 1
  return found

/-- Why the decrypted Upgrade head was not read: the child's output ended, or the
reader's line budget ran out while the child was still producing. -/
private inductive WssHeadStop where
  /-- The child's output ended before a complete upgrade head. -/
  | outputEnded
  /-- The line budget ran out before a complete upgrade head. -/
  | fuelExhausted

/-- Read the decrypted Upgrade head that follows the child's handshake banner.
The banner is skipped line by line until the request line, then the head is
collected through its terminating blank line. -/
private partial def readWssUpgradeHead (h : IO.FS.Handle) (fuel : Nat)
    (buf : ByteArray) : IO (Except WssHeadStop ByteArray) :=
  match fuel with
  | 0 => pure (.error .fuelExhausted)
  | fuel + 1 => do
    if headComplete buf then pure (.ok buf)
    else
      let raw ← h.getLine
      if raw.isEmpty then
        pure (.error .outputEnded)
      else
        let line := raw.trimAscii.toString
        if buf.isEmpty then
          if line.startsWith "GET " then
            readWssUpgradeHead h fuel (buf ++ raw.toUTF8)
          else
            readWssUpgradeHead h fuel buf
        else
          readWssUpgradeHead h fuel (buf ++ raw.toUTF8)

/-- The request-head limits the peers apply: the old parser's default field-line
bound, with the shared wire head limit. -/
private def upgradeRequestHeadLimits : Http.Wire.Limits :=
  { maxHeaderFields := 100 }

private def hexDigitValue (b : UInt8) : Option Nat :=
  if 0x30 ≤ b && b ≤ 0x39 then some (b.toNat - 0x30)
  else if 0x41 ≤ b && b ≤ 0x46 then some (b.toNat - 0x41 + 10)
  else if 0x61 ≤ b && b ≤ 0x66 then some (b.toNat - 0x61 + 10)
  else none

/-- Percent-decode a request-target path, `none` on malformed escapes or invalid UTF-8. -/
private def percentDecodePath (bytes : ByteArray) : Option String := Id.run do
  let mut out := ByteArray.empty
  let mut i := 0
  let mut ok := true
  while i < bytes.size && ok do
    let c := bytes.get! i
    if c == 0x25 then
      if i + 2 < bytes.size then
        match hexDigitValue (bytes.get! (i + 1)), hexDigitValue (bytes.get! (i + 2)) with
        | some hi, some lo =>
          out := out.push (hi * 16 + lo).toUInt8
          i := i + 3
        | _, _ => ok := false
      else
        ok := false
    else
      out := out.push c
      i := i + 1
  if ok then String.fromUTF8? out else none

/-- The request target's path, before any query, percent-decoded. -/
private def requestTargetPath (head : Http.H1.RequestHead) : String :=
  let target := head.target.toUTF8
  let stop := Id.run do
    let mut i := 0
    while i < target.size do
      if target.get! i == 0x3F then return i
      i := i + 1
    return target.size
  (percentDecodePath (target.extract 0 stop)).getD ""

/-- Parse a complete Upgrade head with the shared HTTP parser. -/
private def parseWssHead (bytes : ByteArray) : Except String Http.H1.RequestHead :=
  match Http.H1.parseRequestHead upgradeRequestHeadLimits bytes with
  | .ok (head, _) => .ok head
  | .error .headIncomplete => .error "the upgrade head was incomplete"
  | .error error => .error s!"the upgrade head did not parse: {repr error}"

/-- Read a raw Upgrade head from the front socket, one bounded read at a time. -/
private partial def readFrontUpgrade (hooks : Runtime.Hooks) (front : Runtime.Conn)
    (buf : ByteArray) : Nat → Task.EAsync IO.Error (Except String Http.H1.RequestHead)
  | 0 => pure (.error "the front socket did not deliver a complete upgrade head")
  | fuel + 1 => do
    match Http.H1.parseRequestHead upgradeRequestHeadLimits buf with
    | .ok (head, _) => pure (.ok head)
    | .error .headIncomplete =>
      match (← Runtime.Conn.recv front hooks 65536) with
      | some bytes =>
        if bytes.isEmpty then pure (.error "the front socket delivered an empty read")
        else readFrontUpgrade hooks front (buf ++ bytes) fuel
      | none => pure (.error "the front socket ended before a complete upgrade head")
    | .error error =>
      pure (.error s!"the front socket's upgrade head did not parse: {repr error}")

/-- The one valid `101` response for the observed random key, derived with the
accept-key function the caller supplies. -/
private def wss101 (acceptKey : String → String) (key : String) : String :=
  let accept := acceptKey key
  "HTTP/1.1 101 Switching Protocols\r\n" ++
  "Upgrade: websocket\r\n" ++
  "Connection: Upgrade\r\n" ++
  s!"Sec-WebSocket-Accept: {accept}\r\n\r\n"

/-- Write the `101` response to the still-open child stdin and flush it, so the
child encrypts it and the TLS client receives it. -/
private def writeChild101 (child : IO.Process.Child serverStdio)
    (acceptKey : String → String) (key : String) :
    IO (Except String Unit) := do
  try
    child.stdin.write (wss101 acceptKey key).toUTF8
    child.stdin.flush
    return .ok ()
  catch error => return .error s!"the peer could not write the 101 response: {error}"

/-- Answer a raw Upgrade request over the front socket. -/
private def respondRaw (p : WssPeer) (hooks : Runtime.Hooks) (id : Nat)
    (front : Runtime.Conn) (key : String) : Task.EAsync IO.Error Unit := do
  Task.EAsync.ofAsync (Task.Async.ofIO (p.recordEvent .upgradeRequested id))
  match (← (capture (Runtime.Conn.send front hooks (wss101 p.acceptKey key).toUTF8) :
      Task.EAsync IO.Error (Except IO.Error Unit))) with
  | .error error =>
    failWss p .other s!"the peer could not write the raw 101 response: {error}"
  | .ok () => do
    Task.EAsync.ofAsync (Task.Async.ofIO (p.recordEvent .upgradeResponseSent id))
    if id == 2 then finishTrusted p else finishUntrusted p

/-- The direct-TLS control: record the one handshake its child completed. -/
private def serveControl (p : WssPeer) (pool : Runtime.BlockingPool)
    (hooks : Runtime.Hooks) (clock : Runtime.Clock) (id : Nat)
    (front : Runtime.Conn) (child : IO.Process.Child serverStdio) :
    Task.EAsync IO.Error Unit := do
  match (← boundedBlocking pool hooks clock 20000 "the control child's cipher-marker read"
      (readCipherMarker child.stdout 128)) with
  | none =>
    failWssClose p hooks front .other "the control's marker read did not finish within its bound"
  | some (.error .fuelExhausted) =>
    failWssClose p hooks front .other
      "the control's marker reader exhausted its budget before a CIPHER line"
  | some (.error .outputEnded) =>
    failWssClose p hooks front .other "the control's child ended before a CIPHER line"
  | some (.ok suite) =>
    if suite == "TLS_AES_256_GCM_SHA384" then do
      Task.EAsync.ofAsync (Task.Async.ofIO (p.recordEvent .tlsHandshake id))
      finishControl p
    else
      failWssClose p hooks front .other s!"the control completed with the cipher suite {suite}"

/-- The trusted WSS connection: record the handshake, parse the decrypted Upgrade
head, and answer it through the child. -/
private def serveTrustedWss (p : WssPeer) (pool : Runtime.BlockingPool)
    (hooks : Runtime.Hooks) (clock : Runtime.Clock) (id : Nat)
    (front : Runtime.Conn) (child : IO.Process.Child serverStdio) :
    Task.EAsync IO.Error Unit := do
  match (← boundedBlocking pool hooks clock 20000 "the WSS child's cipher-marker read"
      (readCipherMarker child.stdout 128)) with
  | none =>
    failWssClose p hooks front .other "the WSS marker read did not finish within its bound"
  | some (.error .fuelExhausted) =>
    failWssClose p hooks front .other
      "the WSS marker reader exhausted its budget before a CIPHER line"
  | some (.error .outputEnded) =>
    failWssClose p hooks front .other "the WSS child ended before a CIPHER line"
  | some (.ok suite) =>
    if suite != "TLS_AES_256_GCM_SHA384" then
      failWssClose p hooks front .other s!"the WSS child completed with the cipher suite {suite}"
    else do
      Task.EAsync.ofAsync (Task.Async.ofIO (p.recordEvent .tlsHandshake id))
      match (← boundedBlocking pool hooks clock 20000
          "the WSS child's upgrade-head read"
          (readWssUpgradeHead child.stdout 64 ByteArray.empty)) with
      | none =>
        failWssClose p hooks front .other
          "the decrypted upgrade head read did not finish within its bound"
      | some (.error .outputEnded) =>
        failWssClose p hooks front .other
          "the WSS child's output ended before a complete upgrade head"
      | some (.error .fuelExhausted) =>
        failWssClose p hooks front .other
          "the WSS upgrade head did not complete within its read budget while the child was live"
      | some (.ok headBytes) =>
        match parseWssHead headBytes with
        | .error message => failWssClose p hooks front .other message
        | .ok head =>
          match head.header? "sec-websocket-key" with
          | none =>
            failWssClose p hooks front .other
              "the upgrade request carried no Sec-WebSocket-Key"
          | some key => do
            Task.EAsync.ofAsync (Task.Async.ofIO (p.recordEvent .upgradeRequested id))
            match (← Task.EAsync.ofAsync (Task.Async.ofIO (writeChild101 child p.acceptKey key))) with
            | .error message => failWssClose p hooks front .other message
            | .ok () => do
              Task.EAsync.ofAsync (Task.Async.ofIO (p.recordEvent .upgradeResponseSent id))
              finishTrusted p

/-- Shut the front socket's write side down without recording a failure, so a
client parked in its unbounded upgrade read settles. -/
private def closeFront (hooks : Runtime.Hooks) (front : Runtime.Conn) :
    Task.EAsync IO.Error Unit := do
  try Runtime.Conn.shutdown front hooks catch _ => pure ()

/-- Relay the caller's side until it ends, resolving `done` when the front
socket is over. A refused TLS connection therefore completes its outcome on its
own event rather than on a bound. A failed write to the child, a failed read of
the caller's socket, and a shutdown of the child's write side that no recognized
close name explains are reported as setup failures; the caller's own socket
ending is the event this relay exists to report, and only a clean end of stream
is recorded as the caller's orderly close. -/
private partial def relayFrontSignal (hooks : Runtime.Hooks) (front backend : Runtime.Conn)
    (ended : IO.Ref (Option CallerEnd)) (p : WssPeer) (done : Task.Join Unit) :
    Task.EAsync IO.Error Unit := do
  match (← (capture (Runtime.Conn.recv front hooks 65536) :
      Task.EAsync IO.Error (Except IO.Error (Option ByteArray)))) with
  | .ok none => do
    Task.EAsync.ofAsync (Task.Async.ofIO (ended.set (some .endOfStream)))
    match (← (capture (Runtime.Conn.shutdown backend hooks) :
        Task.EAsync IO.Error (Except IO.Error Unit))) with
    | .error error =>
      if recognizedCallerClose error then pure ()
      else failWss p .other s!"the peer could not shut its child's write side down after the \
caller closed: {error}"
    | .ok () => pure ()
    wssSettleNow done
  | .ok (some bytes) =>
    match (← (capture (Runtime.Conn.send backend hooks bytes) :
        Task.EAsync IO.Error (Except IO.Error Unit))) with
    | .error error => do
      failWss p .other
        s!"the peer could not write the caller's bytes to its child: {error}"
      wssSettleNow done
    | .ok () => relayFrontSignal hooks front backend ended p done
  | .error error => do
    Task.EAsync.ofAsync (Task.Async.ofIO
      (ended.set (some (.transportFailed s!"{error}"))))
    failWss p .other s!"the caller's socket read failed: {error}"
    wssSettleNow done

/-- Wait, within a short bound, for the caller's side of the untrusted connection
to end. The caller's close and the child's output ending are the same event seen
from the two sockets, so a resolved cell is the expected refusal's teardown; a
bound that expires with the caller still connected is not. -/
private def awaitCallerEnd (clock : Runtime.Clock) (awaitDone : Task.Task Unit) :
    Task.EAsync IO.Error (Option Unit) :=
  Task.EAsync.ofAsync (Runtime.Time.withTimeout clock
    (Std.Time.Millisecond.Offset.ofNat 5000) (Task.Async.await awaitDone))

/-- The untrusted connection's Upgrade detector. If the client refused the
certificate the front relay's end resolves `done` first and this read is left
to teardown; if the client sent an Upgrade the same parser records it, so a
client that skipped verification cannot pass as refused. A child output that
ends, a read budget that runs out, or a read bound that expires while the caller
is still connected is a setup failure, never a completed observation, and a
complete head that cannot be parsed or answered is one too. -/
private def detectUntrusted (p : WssPeer) (pool : Runtime.BlockingPool)
    (hooks : Runtime.Hooks) (clock : Runtime.Clock) (id : Nat)
    (front : Runtime.Conn) (child : IO.Process.Child serverStdio)
    (done : Task.Join Unit) (awaitDone : Task.Task Unit) : Task.EAsync IO.Error Unit := do
  match (← boundedBlocking pool hooks clock 20000
      "the untrusted WSS child's upgrade-head read"
      (readWssUpgradeHead child.stdout 64 ByteArray.empty)) with
  | none => do
    match (← awaitCallerEnd clock awaitDone) with
    | some _ => wssSettleNow done
    | none => do
      closeFront hooks front
      let _ ← Task.EAsync.ofAsync (Task.Async.ofIO
        (p.noteFailure .other "the untrusted WSS Upgrade read did not finish within its bound"))
      wssSettleNow done
  | some (.error stop) => do
    match (← awaitCallerEnd clock awaitDone) with
    | some _ => wssSettleNow done
    | none => do
      closeFront hooks front
      let message :=
        match stop with
        | .outputEnded =>
          "the untrusted WSS child's output ended before an Upgrade while the caller was still \
connected"
        | .fuelExhausted =>
          "the untrusted WSS Upgrade reader exhausted its budget while the caller was still \
connected"
      let _ ← Task.EAsync.ofAsync (Task.Async.ofIO (p.noteFailure .other message))
      wssSettleNow done
  | some (.ok headBytes) =>
    match parseWssHead headBytes with
    | .error message => do
      closeFront hooks front
      let _ ← Task.EAsync.ofAsync (Task.Async.ofIO (p.noteFailure .other message))
      wssSettleNow done
    | .ok head =>
      match head.header? "sec-websocket-key" with
      | none => do
        closeFront hooks front
        let _ ← Task.EAsync.ofAsync (Task.Async.ofIO
          (p.noteFailure .other "the untrusted upgrade request carried no Sec-WebSocket-Key"))
        wssSettleNow done
      | some key => do
        Task.EAsync.ofAsync (Task.Async.ofIO (p.recordEvent .upgradeRequested id))
        match (← Task.EAsync.ofAsync (Task.Async.ofIO (writeChild101 child p.acceptKey key))) with
        | .error message => do
          closeFront hooks front
          let _ ← Task.EAsync.ofAsync (Task.Async.ofIO (p.noteFailure .other message))
          wssSettleNow done
        | .ok () => do
          Task.EAsync.ofAsync (Task.Async.ofIO (p.recordEvent .upgradeResponseSent id))
          wssSettleNow done

/-- The untrusted WSS connection: the client is expected to refuse the
certificate before an Upgrade. Its outcome is the front socket's end or the
Upgrade detector's result, whichever the peer learns first, so an expected
refusal is a completed observation and a stalled connection is a setup failure. -/
private def serveUntrustedWss (p : WssPeer) (pool : Runtime.BlockingPool)
    (hooks : Runtime.Hooks) (clock : Runtime.Clock) (id : Nat)
    (front : Runtime.Conn) (child : IO.Process.Child serverStdio)
    (done : Task.Join Unit) (awaitDone : Task.Task Unit) :
    Task.EAsync IO.Error Unit := do
  let _ ← Task.MonadAsync.spawn
    (reportBodyFailure
      (fun error => failWssClose p hooks front .other
        s!"the untrusted connection {id}: {error}")
      (detectUntrusted p pool hooks clock id front child done awaitDone))
  Task.EAsync.ofAsync (Task.Async.await awaitDone)
  finishUntrusted p

/-- Serve one accepted connection. The first front bytes classify the
connection: an HTTP request is answered over the front socket by the same head
parser; anything else is the client's TLS handshake and is relayed to a child
of the connection's certificate. -/
private def WssPeer.serveConnection (p : WssPeer) (hooks : Runtime.Hooks)
    (pool : Runtime.BlockingPool) (clock : Runtime.Clock) (id : Nat)
    (front : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  match (← Runtime.Conn.recv front hooks 65536) with
  | none => failWss p .other "the front socket ended before the connection spoke"
  | some first =>
    if isHttpRequest first then
      match (← readFrontUpgrade hooks front first 8) with
      | .error message => failWss p .other message
      | .ok head =>
        match head.header? "sec-websocket-key" with
        | none => failWss p .other "the raw upgrade request carried no Sec-WebSocket-Key"
        | some key => respondRaw p hooks id front key
    else
      let cert := if id == 3 then p.untrustedCert else p.trustedCert
      let certKey := if id == 3 then p.untrustedKey else p.trustedKey
      match (← Task.EAsync.ofAsync (Task.Async.ofIO (p.startChild cert certKey))) with
      | none => do
        closeFront hooks front
        wssSettleNow p.settle
      | some child =>
        match (← boundedBlocking pool hooks clock 20000
            "the WSS2 child's announcement read"
            (readAcceptedPort child.stdout 32)) with
        | none =>
          failWssClose p hooks front .other
            "the WSS2 child's announcement read did not finish within its bound"
        | some (.error message) => failWssClose p hooks front .other message
        | some (.ok port) =>
          match (← (capture (liftTransport
              (LeanIn.Net.Tcp.connectHost "127.0.0.1" port)) :
              Task.EAsync IO.Error (Except IO.Error LeanIn.Net.Tcp.Client))) with
          | .error error =>
            failWssClose p hooks front .other
              s!"the peer could not dial its TLS child: {error}"
          | .ok client =>
            match (← (capture (liftTransport (LeanIn.Net.Tcp.claim client)) :
                Task.EAsync IO.Error (Except IO.Error Runtime.Conn))) with
            | .error error =>
              failWssClose p hooks front .other
                s!"the peer's client to the TLS child could not be claimed: {error}"
            | .ok backend => do
              Runtime.Conn.send backend hooks first
              if id == 3 then
                let ended ← Task.EAsync.ofAsync
                  (Task.Async.ofIO (IO.mkRef (none : Option CallerEnd)))
                let doneCell ← Task.EAsync.ofAsync (Task.Async.ofIO
                  (Task.Join.new : IO (Task.Join Unit)))
                let doneToken ← Task.EAsync.ofAsync (Task.Async.ofIO
                  (Task.Cancel.new : IO Task.Cancel))
                let _ ← Task.MonadAsync.spawn
                  (relayFrontSignal hooks front backend ended p doneCell)
                let _ ← Task.MonadAsync.spawn
                  (relayReport (fun message =>
                      failWss p .other s!"connection {id}: {message}")
                    (relay hooks backend front))
                serveUntrustedWss p pool hooks clock id front child doneCell
                  ⟨doneCell, doneToken⟩
              else
                let ended ← Task.EAsync.ofAsync
                  (Task.Async.ofIO (IO.mkRef (none : Option CallerEnd)))
                let _ ← Task.MonadAsync.spawn
                  (relayReport (fun message => failWss p .other s!"connection {id}: {message}")
                    (relayFront hooks front backend ended))
                let _ ← Task.MonadAsync.spawn
                  (relayReport (fun message => failWss p .other s!"connection {id}: {message}")
                    (relay hooks backend front))
                if id == 1 then
                  serveControl p pool hooks clock id front child
                else
                  serveTrustedWss p pool hooks clock id front child

/-- Serve until the listener is retired: one accept at a time, each body
spawned so the next accept can happen while the previous connection is live. -/
partial def WssPeer.serve (p : WssPeer) (hooks : Runtime.Hooks)
    (pool : Runtime.BlockingPool) (clock : Runtime.Clock) :
    Task.EAsync IO.Error Unit := do
  let front ← Runtime.Listener.accept p.listener hooks
  let id ← Task.EAsync.ofAsync (Task.Async.ofIO p.nextId)
  if id == 1 then
    Runtime.Conn.send front hooks wssInfoLine
  let _ ← Task.MonadAsync.spawn
    (reportBodyFailure
      (fun error => failWssClose p hooks front .other s!"connection {id}: {error}")
      (p.serveConnection hooks pool clock id front))
  p.serve hooks pool clock

/-! ## The plain TCP control peer of `TCP2`

`TCP2` needs a working plain TCP exchange as its same-run positive control
beside the refused endpoint. This peer carries one fixed request length and one
distinct fixed reply over the accepted loopback socket, recording the bytes it
parsed and the bytes it sent, so the driver can relate them to what it wrote and
read. No peer compares the request with an expected buffer.

The WebSocket frame and child-pipe helpers below are shared by the `WS2`,
`WSS2` and `WSS3` peers: their console output is a byte stream, not a line
protocol, and the frame decoder handles the client-to-server mask the pinned
client sends. All child-pipe reads run on the blocking pool under a subprocess
bound, which is setup, never an observation. -/

/-- The first occurrence of `needle` in `hay`. -/
private def c2ByteIndexOf (hay needle : ByteArray) : Option Nat := Id.run do
  if needle.size == 0 then return some 0
  if hay.size < needle.size then return none
  let mut i := 0
  let mut found : Option Nat := none
  while i + needle.size <= hay.size && found.isNone do
    let mut j := 0
    let mut ok := true
    while j < needle.size && ok do
      if hay.get! (i + j) != needle.get! j then ok := false
      j := j + 1
    if ok then found := some i
    i := i + 1
  return found

/-- Read until `needle` appears, returning everything through the needle and the
remaining bytes. `limit` bounds how much output is consumed before the needle. -/
private partial def c2ReadUntil (h : IO.FS.Handle) (needle : ByteArray) (limit : Nat)
    (acc : ByteArray) : IO (Except String (ByteArray × ByteArray)) := do
  match c2ByteIndexOf acc needle with
  | some i =>
    let endPos := i + needle.size
    return .ok (acc.extract 0 endPos, acc.extract endPos acc.size)
  | none =>
    if acc.size > limit then
      return .error "the child's output exceeded its bound before the expected marker"
    else
      let chunk ← h.read 1
      if chunk.isEmpty then
        return .error "the child's output ended before the expected marker"
      else
        c2ReadUntil h needle limit (acc.append chunk)

/-- Read until at least `need` bytes are available and return exactly that prefix. -/
private partial def c2ReadAtLeast (h : IO.FS.Handle) (need : Nat) (acc : ByteArray) :
    IO (Except String ByteArray) := do
  if acc.size >= need then
    return .ok (acc.extract 0 need)
  else
    let chunk ← h.read 1
    if chunk.isEmpty then
      return .error s!"the child's output ended after {acc.size} of {need} application bytes"
    else
      c2ReadAtLeast h need (acc.append chunk)

/-- Read a complete HTTP head through its terminating blank line, retaining the
bytes that follow it. -/
private partial def c2ReadHeadHandle (h : IO.FS.Handle) (acc : ByteArray) (fuel : Nat) :
    IO (Except String (ByteArray × ByteArray)) := do
  match c2ByteIndexOf acc "\r\n\r\n".toUTF8 with
  | some i =>
    let endPos := i + 4
    return .ok (acc.extract 0 endPos, acc.extract endPos acc.size)
  | none =>
    if fuel == 0 then
      return .error "the upgrade head did not complete within its read budget"
    else
      let chunk ← h.read 1
      if chunk.isEmpty then
        return .error "the child's output ended before a complete upgrade head"
      else
        c2ReadHeadHandle h (acc.append chunk) (fuel - 1)

/-- The port of the child's `ACCEPT 127.0.0.1:<port>` line, with the bytes after
the line. -/
private def c2ChildPort (h : IO.FS.Handle) (acc : ByteArray) :
    IO (Except String (UInt16 × ByteArray)) := do
  match ← c2ReadUntil h "ACCEPT 127.0.0.1:".toUTF8 65536 acc with
  | .error message => return .error message
  | .ok (_, rest) =>
    match ← c2ReadUntil h "\n".toUTF8 64 rest with
    | .error message => return .error message
    | .ok (line, rest2) =>
      let digits := (String.fromUTF8? (line.extract 0 (line.size - 1))).getD ""
      match digits.toNat? with
      | some port =>
        if port < 65536 then return .ok (UInt16.ofNat port, rest2)
        else return .error s!"the child announced an impossible port {port}"
      | none => return .error s!"the child announced an unparsable address {digits}"

/-- Remove the client-to-server mask from a frame payload. -/
private def c2Unmask (data mask : ByteArray) : ByteArray := Id.run do
  let mut out := ByteArray.empty
  for i in [0:data.size] do
    out := out.push (data.get! i ^^^ mask.get! (i % 4))
  return out

/-- Encode one unmasked server frame. -/
private def c2EncodeServerFrame (opcode : UInt8) (payload : ByteArray) : ByteArray := Id.run do
  let n := payload.size
  let mut out := ByteArray.empty
  out := out.push (0x80 ||| opcode)
  if n <= 125 then
    out := out.push n.toUInt8
  else if n <= 65535 then
    out := out.push 126
    out := out.push ((n >>> 8).toUInt8)
    out := out.push n.toUInt8
  else
    out := out.push 127
    for i in [0:8] do
      out := out.push ((n >>> (56 - i * 8)).toUInt8)
  return out.append payload

/-- Decode one complete masked client frame, or `none` while more bytes are
needed. The scenario's client sends one final binary message, so a fragmented or
non-binary frame is a protocol finding rather than data. -/
private def c2ParseClientFrame (buf : ByteArray) :
    Except String (Option (ByteArray × ByteArray)) := do
  if buf.size < 2 then return none
  let b0 := buf.get! 0
  let b1 := buf.get! 1
  if b0 &&& 0x80 == 0 then throw "the client sent a fragmented frame"
  let opcode := b0 &&& 0x0F
  if opcode != 0x2 then throw s!"the client sent opcode {opcode}, not a binary message"
  if b1 &&& 0x80 == 0 then throw "the client's frame was not masked"
  let len7 := b1 &&& 0x7F
  let mut off := 2
  let len : Nat ←
    if len7 < 126 then pure len7.toNat
    else if len7 == 126 then
      if buf.size < 4 then return none
      off := 4
      pure (((buf.get! 2).toNat <<< 8) ||| (buf.get! 3).toNat)
    else
      if buf.size < 10 then return none
      off := 10
      let mut n : Nat := 0
      for i in [0:8] do
        n := (n <<< 8) ||| (buf.get! (2 + i)).toNat
      pure n
  if buf.size < off + 4 + len then return none
  let mask := buf.extract off (off + 4)
  let payload := c2Unmask (buf.extract (off + 4) (off + 4 + len)) mask
  let rest := buf.extract (off + 4 + len) buf.size
  return some (payload, rest)

/-- Read one complete client frame from a child's stdout. -/
private partial def c2ReadFrameHandle (h : IO.FS.Handle) (acc : ByteArray) (fuel : Nat) :
    IO (Except String (ByteArray × ByteArray)) := do
  match c2ParseClientFrame acc with
  | .error message => return .error message
  | .ok (some result) => return .ok result
  | .ok none =>
    if fuel == 0 then
      return .error "the client's frame did not complete within its read budget"
    else
      let chunk ← h.read 1
      if chunk.isEmpty then
        return .error "the child's output ended before a complete WebSocket frame"
      else
        c2ReadFrameHandle h (acc.append chunk) (fuel - 1)

/-- Read one complete client frame from a runtime connection. -/
private partial def c2ReadFrameConn (conn : Runtime.Conn) (hooks : Runtime.Hooks)
    (acc : ByteArray) (fuel : Nat) :
    Task.EAsync IO.Error (Except String (ByteArray × ByteArray)) := do
  match c2ParseClientFrame acc with
  | .error message => return .error message
  | .ok (some result) => return .ok result
  | .ok none =>
    if fuel == 0 then
      return .error "the client's frame did not complete within its read budget"
    else
      match ← Runtime.Conn.recv conn hooks 65536 with
      | some bytes => c2ReadFrameConn conn hooks (acc.append bytes) (fuel - 1)
      | none => return .error "the connection ended before a complete WebSocket frame"

/-- Receive at least `need` bytes, or `none` when the connection ends first. -/
private partial def c2RecvAtLeast (conn : Runtime.Conn) (hooks : Runtime.Hooks)
    (need : Nat) (acc : ByteArray) (fuel : Nat) :
    Task.EAsync IO.Error (Option ByteArray) := do
  if acc.size >= need then return some acc
  else if fuel == 0 then return none
  else
    match ← Runtime.Conn.recv conn hooks 65536 with
    | some bytes => c2RecvAtLeast conn hooks need (acc.append bytes) (fuel - 1)
    | none => return none

/-- Decode one complete masked client frame of any opcode, or `none` while more
bytes are needed. -/
private def wsGenericParseClientFrame (buf : ByteArray) :
    Except String (Option ((UInt8 × ByteArray) × ByteArray)) := do
  if buf.size < 2 then return none
  let b0 := buf.get! 0
  let b1 := buf.get! 1
  let opcode := b0 &&& 0x0F
  if b1 &&& 0x80 == 0 then throw "the client's frame was not masked"
  let len7 := b1 &&& 0x7F
  let mut off := 2
  let len : Nat ←
    if len7 < 126 then pure len7.toNat
    else if len7 == 126 then
      if buf.size < 4 then return none
      off := 4
      pure (((buf.get! 2).toNat <<< 8) ||| (buf.get! 3).toNat)
    else
      if buf.size < 10 then return none
      off := 10
      let mut n : Nat := 0
      for i in [0:8] do
        n := (n <<< 8) ||| (buf.get! (2 + i)).toNat
      pure n
  if buf.size < off + 4 + len then return none
  let mask := buf.extract off (off + 4)
  let payload := c2Unmask (buf.extract (off + 4) (off + 4 + len)) mask
  let rest := buf.extract (off + 4 + len) buf.size
  return some ((opcode, payload), rest)

/-- Read one complete client frame of any opcode from a runtime connection. -/
private partial def wsGenericNextFrame (conn : Runtime.Conn) (hooks : Runtime.Hooks)
    (acc : ByteArray) (fuel : Nat) :
    Task.EAsync IO.Error (Option ((UInt8 × ByteArray) × ByteArray)) := do
  match wsGenericParseClientFrame acc with
  | .error _ => return none
  | .ok (some (frame, rest)) => return some (frame, rest)
  | .ok none =>
    if fuel == 0 then return none
    else
      match ← Runtime.Conn.recv conn hooks 65536 with
      | some bytes => wsGenericNextFrame conn hooks (acc.append bytes) (fuel - 1)
      | none => return none

/-- Read one complete client frame of any opcode from a child's stdout. -/
private partial def wsGenericReadFrameHandle (h : IO.FS.Handle) (acc : ByteArray)
    (fuel : Nat) : IO (Option ((UInt8 × ByteArray) × ByteArray)) := do
  match wsGenericParseClientFrame acc with
  | .error _ => return none
  | .ok (some result) => return some result
  | .ok none =>
    if fuel == 0 then return none
    else
      let chunk ← h.read 1
      if chunk.isEmpty then return none
      else wsGenericReadFrameHandle h (acc.append chunk) (fuel - 1)

/-- Resolve a settle cell once. -/
private def c2SettleNow (cell : Task.Join Unit) : Task.EAsync IO.Error Unit := do
  let push ← Task.EAsync.ofAsync Task.Async.push
  Task.EAsync.ofAsync (Task.Async.ofIO (Task.Join.resolveFirst cell push ()))

/-- The plaintext greeting line the direct-TLS byte peer sends on its one
connection. The contract does not assert its contents, only that it arrived
before the handshake and the application bytes. -/
private def c2InfoLine : ByteArray :=
  "INFO {\"server_id\":\"transport-leanin-c2-peer\"}\r\n".toUTF8

/-- The pinned suite line the child prints after its server handshake. -/
private def c2MarkerNeedle : ByteArray :=
  "CIPHER is TLS_AES_256_GCM_SHA384\n".toUTF8

/-- The last banner line OpenSSL writes before application data. -/
private def c2BannerNeedle : ByteArray :=
  "This TLS version forbids renegotiation.\n".toUTF8

/-! ### `TCP1` — one plain TCP connection carrying the request and the reply -/

/-- What the plain TCP peer observed, all on its one accepted connection. -/
structure TcpControlTrace where
  /-- The accepted connection's ID. -/
  acceptedId : Nat := 0
  /-- The ID recorded when the fixed request length arrived. -/
  requestId : Nat := 0
  /-- The ID recorded after the fixed reply was sent. -/
  replyId : Nat := 0
  /-- The bytes the peer parsed. -/
  requestBytes : ByteArray := ByteArray.empty

private structure Tcp1State where
  trace : TcpControlTrace := {}
  failure : Option Failure := none

/-- A bound `TCP1` peer. -/
structure TcpControlPeer where
  private listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  private requestLength : Nat
  private reply : ByteArray
  private state : Std.Mutex Tcp1State
  private settle : Task.Join Unit
  private settleToken : Task.Cancel

/-- Bind a loopback listener for one plain TCP connection. -/
def TcpControlPeer.start (requestLength : Nat) (reply : ByteArray) : IO TcpControlPeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ChannelPeers: the TCP1 listener was bound to an IPv6 address")
  let state ← Std.Mutex.new ({} : Tcp1State)
  let settle ← (Task.Join.new : IO (Task.Join Unit))
  let settleToken ← (Task.Cancel.new : IO Task.Cancel)
  return { listener, port, requestLength, reply, state, settle, settleToken }

/-- The peer's trace so far. -/
def TcpControlPeer.trace (p : TcpControlPeer) : IO TcpControlTrace :=
  p.state.atomically do return (← get).trace

/-- The peer's first setup failure, if any. -/
def TcpControlPeer.failure (p : TcpControlPeer) : IO (Option Failure) :=
  p.state.atomically do return (← get).failure

/-- The peer's settle cell. -/
def TcpControlPeer.settled (p : TcpControlPeer) : IO (Task.Task Unit) :=
  pure ⟨p.settle, p.settleToken⟩

/-- This peer starts no child. -/
def TcpControlPeer.shutdown (_ : TcpControlPeer) : IO Unit := pure ()

private def TcpControlPeer.noteFailure (p : TcpControlPeer) (message : String) : Task.EAsync IO.Error Unit := do
  let recorded ← Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
    let s ← get
    if s.failure.isNone then
      set { s with failure := some { cause := .other, message } }
      return true
    else
      return false))
  if recorded then c2SettleNow p.settle else pure ()

/-- Accept one connection, read exactly the fixed request length, then send the
fixed reply. The request contents never influence the reply. -/
partial def TcpControlPeer.serve (p : TcpControlPeer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let front ← Runtime.Listener.accept p.listener hooks
  let id := 1
  Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
    let s ← get
    set { s with trace := { s.trace with acceptedId := id } }))
  match ← c2RecvAtLeast front hooks p.requestLength ByteArray.empty 256 with
  | none =>
    p.noteFailure "the client ended before the fixed request length"
  | some buf =>
    let request := buf.extract 0 p.requestLength
    Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
      let s ← get
      set { s with trace := { s.trace with requestId := id, requestBytes := request } }))
    match ← (capture (Runtime.Conn.send front hooks p.reply)) with
    | .error error =>
      p.noteFailure s!"the peer could not send its reply: {error}"
    | .ok () => do
      Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
        let s ← get
        set { s with trace := { s.trace with replyId := id } }))
      c2SettleNow p.settle

/-! ## Controlled peers for the C5 category scenarios

`TLS3`, `WS2` and `WSS3` each need one peer that serves an established control
connection and then a deliberately failing second connection in the same run.
Each peer owns one listener, assigns accepted-connection IDs in accept order,
and settles once both connections have reached their recorded outcome. A
deliberate fault — an incomplete preface, a rejected Upgrade, an abrupt
transport truncation — is recorded as an event on the fault connection's ID,
not as a setup failure. A control failure, a missing child, or a fault
connection that never reaches its recorded outcome remains setup. -/

/-- Shut a front socket's write side down, ignoring a failed shutdown: the
connection is being retired either way. -/
private def shutdownFrontQuietly (hooks : Runtime.Hooks) (front : Runtime.Conn) :
    Task.EAsync IO.Error Unit := do
  try Runtime.Conn.shutdown front hooks catch _ => pure ()

/-! ### `TLS3` — the control handshake and the fault connection's partial preface -/

/-- What the `TLS3` peer observed. The control connection carries the plaintext
greeting, the completed handshake and the exchanged application bytes; the fault
connection carries the partial preface fragment and the fact that no TLS child
was started for it. -/
structure Tls3Trace where
  infoSent : Option ConnectionEvent := none
  handshakeCompleted : Option ConnectionEvent := none
  partialPreface : Option ConnectionEvent := none
  partialPrefaceBytes : ByteArray := ByteArray.empty
  noChildStarted : Option ConnectionEvent := none
  /-- The exact plaintext bytes passed to the control connection's `INFO` send. -/
  infoBytes : ByteArray := ByteArray.empty
  requestBytes : ByteArray := ByteArray.empty
  replySent : Option ConnectionEvent := none

private structure Tls3State where
  nextId : Nat := 1
  events : Nat := 0
  trace : Tls3Trace := {}
  failure : Option Failure := none
  controlDone : Bool := false
  faultDone : Bool := false

/-- A bound peer for the direct-TLS control-then-partial-preface scenario. -/
structure Tls3Peer where
  private listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  private cert : System.FilePath
  private key : System.FilePath
  private requestLength : Nat
  private reply : ByteArray
  private fragment : ByteArray
  private state : Std.Mutex Tls3State
  private settle : Task.Join Unit
  private settleToken : Task.Cancel
  private children : Std.Mutex (Array (IO Unit))

/-- Bind a loopback listener for one trusted control connection followed by one
fault connection that receives `partial` and no TLS child. -/
def Tls3Peer.start (cert key : System.FilePath) (requestLength : Nat)
    (reply fragment : ByteArray) : IO Tls3Peer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ChannelPeers: the TLS3 listener was bound to an IPv6 address")
  let state ← Std.Mutex.new ({} : Tls3State)
  let settle ← (Task.Join.new : IO (Task.Join Unit))
  let settleToken ← (Task.Cancel.new : IO Task.Cancel)
  let children ← Std.Mutex.new (#[] : Array (IO Unit))
  return { listener, port, cert, key, requestLength, reply, fragment, state, settle,
           settleToken, children }

/-- The peer's trace so far. -/
def Tls3Peer.trace (p : Tls3Peer) : IO Tls3Trace :=
  p.state.atomically do return (← get).trace

/-- The peer's first setup failure, if any. -/
def Tls3Peer.failure (p : Tls3Peer) : IO (Option Failure) :=
  p.state.atomically do return (← get).failure

/-- The peer's settle cell. -/
def Tls3Peer.settled (p : Tls3Peer) : IO (Task.Task Unit) :=
  pure ⟨p.settle, p.settleToken⟩

/-- Kill every child this peer started. A kill that fails is reported after
every other child has been attempted, because a teardown that leaves a process
behind is loud rather than silent. -/
def Tls3Peer.shutdown (p : Tls3Peer) : IO Unit := do
  let kills ← p.children.atomically do
    let ks ← get
    set (#[] : Array (IO Unit))
    return ks
  let mut failures : Array String := #[]
  for kill in kills do
    try kill catch error => failures := failures.push (toString error)
  unless failures.isEmpty do
    throw (IO.userError
      s!"ChannelPeers: {failures.size} of the TLS3 peer's children could not be killed: \
{failures.toList.foldl (fun acc failure => acc ++ "; " ++ failure) ""}")

private def Tls3Peer.nextId (p : Tls3Peer) : IO Nat :=
  p.state.atomically do
    let s ← get
    set { s with nextId := s.nextId + 1 }
    return s.nextId

private def Tls3Peer.recordEvent (p : Tls3Peer)
    (setter : Tls3Trace → ConnectionEvent → Tls3Trace) (id : Nat) : IO Unit :=
  p.state.atomically do
    let s ← get
    let event : ConnectionEvent := { id, order := s.events }
    set { s with events := s.events + 1, trace := setter s.trace event }

private def Tls3Peer.noteFailure (p : Tls3Peer) (message : String) : IO Bool :=
  p.state.atomically do
    let s ← get
    if s.failure.isNone then
      set { s with failure := some { cause := .other, message } }
      return true
    else
      return false

private def Tls3Peer.markControl (p : Tls3Peer) : IO Unit :=
  p.state.atomically do set { (← get) with controlDone := true }

private def Tls3Peer.markFault (p : Tls3Peer) : IO Unit :=
  p.state.atomically do set { (← get) with faultDone := true }

private def Tls3Peer.maybeSettle (p : Tls3Peer) : Task.EAsync IO.Error Unit := do
  let ready ← Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
    let s ← get
    return s.controlDone && s.faultDone))
  if ready then c2SettleNow p.settle else pure ()

private def Tls3Peer.failSetup (p : Tls3Peer) (message : String) :
    Task.EAsync IO.Error Unit := do
  let recorded ← Task.EAsync.ofAsync (Task.Async.ofIO (p.noteFailure message))
  if recorded then c2SettleNow p.settle else pure ()

private def Tls3Peer.startChild (p : Tls3Peer) :
    IO (Option (IO.Process.Child serverStdio)) := do
  try
    let child ← spawnChildWith p.cert p.key
    p.children.atomically do set ((← get).push child.kill)
    return some child
  catch error => do
    let _ ← p.noteFailure s!"the peer could not start its TLS child: {error}"
    return none

/-- The control connection: greet in plaintext (recorded before the handshake),
complete trusted TLS through the child, then read the fixed request and send the
fixed reply. -/
private def Tls3Peer.serveControl (p : Tls3Peer) (hooks : Runtime.Hooks)
    (pool : Runtime.BlockingPool) (clock : Runtime.Clock) (id : Nat)
    (front : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  Runtime.Conn.send front hooks c2InfoLine
  Task.EAsync.ofAsync (Task.Async.ofIO
    (p.recordEvent (fun trace event => { trace with infoSent := some event }) id))
  Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
    let s ← get
    set { s with trace := { s.trace with infoBytes := c2InfoLine } }))
  match ← Task.EAsync.ofAsync (Task.Async.ofIO p.startChild) with
  | none => c2SettleNow p.settle
  | some child =>
    match ← boundedBlocking pool hooks clock 20000
        "the TLS3 child's announcement read" (c2ChildPort child.stdout ByteArray.empty) with
    | none => p.failSetup "the child's announcement read did not finish within its bound"
    | some (.error message) => p.failSetup message
    | some (.ok (port, rest)) =>
      match ← (capture (liftTransport (LeanIn.Net.Tcp.connectHost "127.0.0.1" port))) with
      | .error error => p.failSetup s!"the peer could not dial its TLS child: {error}"
      | .ok client =>
        match ← (capture (liftTransport (LeanIn.Net.Tcp.claim client))) with
        | .error error =>
          p.failSetup s!"the peer's client to the TLS child could not be claimed: {error}"
        | .ok backend => do
          let ended ← Task.EAsync.ofAsync
            (Task.Async.ofIO (IO.mkRef (none : Option CallerEnd)))
          let _ ← Task.MonadAsync.spawn
            (relayReport (fun message => p.failSetup s!"connection {id}: {message}")
              (relayFront hooks front backend ended))
          let _ ← Task.MonadAsync.spawn
            (relayReport (fun message => p.failSetup s!"connection {id}: {message}")
              (relay hooks backend front))
          match ← boundedBlocking pool hooks clock 20000
              "the control child's cipher-marker read"
              (c2ReadUntil child.stdout c2MarkerNeedle 262144 rest) with
          | none => p.failSetup "the marker read did not finish within its bound"
          | some (.error message) => p.failSetup message
          | some (.ok (_, rest1)) => do
            Task.EAsync.ofAsync (Task.Async.ofIO
              (p.recordEvent (fun trace event =>
                { trace with handshakeCompleted := some event }) id))
            match ← boundedBlocking pool hooks clock 20000
                "the control child's cipher-banner read"
                (c2ReadUntil child.stdout c2BannerNeedle 262144 rest1) with
            | none => p.failSetup "the banner read did not finish within its bound"
            | some (.error message) => p.failSetup message
            | some (.ok (_, rest2)) =>
              match ← boundedBlocking pool hooks clock 20000
                  "the control child's request read"
                  (c2ReadAtLeast child.stdout p.requestLength rest2) with
              | none => p.failSetup "the request read did not finish within its bound"
              | some (.error message) => p.failSetup message
              | some (.ok requestBytes) => do
                Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
                  let s ← get
                  set { s with trace := { s.trace with requestBytes := requestBytes } }))
                match ← Task.EAsync.ofAsync
                    (Task.Async.ofIO (c2WriteChild child p.reply)) with
                | .error message => p.failSetup message
                | .ok () => do
                  Task.EAsync.ofAsync (Task.Async.ofIO
                    (p.recordEvent (fun trace event =>
                      { trace with replySent := some event }) id))
                  Task.EAsync.ofAsync (Task.Async.ofIO p.markControl)
                  p.maybeSettle

/-- The fault connection: send the recorded partial preface fragment with no
newline, record that no child was started for it, then end the write side so the
preface reader sees the incomplete line. -/
private def Tls3Peer.serveFault (p : Tls3Peer) (hooks : Runtime.Hooks) (id : Nat)
    (front : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  match ← (capture (Runtime.Conn.send front hooks p.fragment) :
      Task.EAsync IO.Error (Except IO.Error Unit)) with
  | .error error => p.failSetup s!"the peer could not send the partial preface: {error}"
  | .ok () => do
    Task.EAsync.ofAsync (Task.Async.ofIO
      (p.recordEvent (fun trace event =>
        { trace with partialPreface := some event }) id))
    Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
      let s ← get
      set { s with trace := { s.trace with partialPrefaceBytes := p.fragment } }))
    Task.EAsync.ofAsync (Task.Async.ofIO
      (p.recordEvent (fun trace event =>
        { trace with noChildStarted := some event }) id))
    shutdownFrontQuietly hooks front
    Task.EAsync.ofAsync (Task.Async.ofIO p.markFault)
    p.maybeSettle

private def Tls3Peer.serveConnection (p : Tls3Peer) (hooks : Runtime.Hooks)
    (pool : Runtime.BlockingPool) (clock : Runtime.Clock) (id : Nat)
    (front : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  if id == 1 then p.serveControl hooks pool clock id front
  else p.serveFault hooks id front

/-- Serve until the listener is retired: one accept at a time, each body
spawned so the next accept can happen while the previous connection is live. -/
partial def Tls3Peer.serve (p : Tls3Peer) (hooks : Runtime.Hooks)
    (pool : Runtime.BlockingPool) (clock : Runtime.Clock) :
    Task.EAsync IO.Error Unit := do
  let front ← Runtime.Listener.accept p.listener hooks
  let id ← Task.EAsync.ofAsync (Task.Async.ofIO p.nextId)
  let _ ← Task.MonadAsync.spawn
    (reportBodyFailure (fun error => p.failSetup s!"connection {id}: {error}")
      (p.serveConnection hooks pool clock id front))
  p.serve hooks pool clock

/-! ### `WS2` — the valid `101` control and the rejected Upgrade -/

/-- The complete HTTP 400 response the reject connection sends before ending the
connection. -/
private def http400 : ByteArray :=
  "HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".toUTF8

/-- What the `WS2` peer observed. The control connection carries the parsed
Upgrade, the `101`, the framed request and reply; the reject connection carries
the parsed Upgrade request and the complete HTTP 400 response the peer sent. -/
structure Ws2Trace where
  controlAcceptedId : Nat := 0
  controlTarget : String := ""
  controlUpgrade : Option ConnectionEvent := none
  controlResponse : Option ConnectionEvent := none
  controlRequestReceived : Option ConnectionEvent := none
  controlReplySent : Option ConnectionEvent := none
  controlRequestBytes : ByteArray := ByteArray.empty
  rejectTarget : String := ""
  rejectUpgrade : Option ConnectionEvent := none
  rejectStatusSent : Option ConnectionEvent := none

private structure Ws2State where
  nextId : Nat := 1
  events : Nat := 0
  trace : Ws2Trace := {}
  failure : Option Failure := none
  controlDone : Bool := false
  rejectDone : Bool := false

/-- A bound peer for the valid-`101` control followed by an HTTP 400 rejection. -/
structure Ws2Peer where
  private listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  private reply : ByteArray
  /-- The accept-key derivation the peer answers the Upgrade with. -/
  private acceptKey : String → String
  private state : Std.Mutex Ws2State
  private settle : Task.Join Unit
  private settleToken : Task.Cancel

/-- Bind a loopback listener for one valid control connection and one rejected
Upgrade connection. -/
def Ws2Peer.start (reply : ByteArray) (acceptKey : String → String) : IO Ws2Peer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ChannelPeers: the WS2 listener was bound to an IPv6 address")
  let state ← Std.Mutex.new ({} : Ws2State)
  let settle ← (Task.Join.new : IO (Task.Join Unit))
  let settleToken ← (Task.Cancel.new : IO Task.Cancel)
  return { listener, port, reply, acceptKey, state, settle, settleToken }

/-- The peer's trace so far. -/
def Ws2Peer.trace (p : Ws2Peer) : IO Ws2Trace :=
  p.state.atomically do return (← get).trace

/-- The peer's first setup failure, if any. -/
def Ws2Peer.failure (p : Ws2Peer) : IO (Option Failure) :=
  p.state.atomically do return (← get).failure

/-- The peer's settle cell. -/
def Ws2Peer.settled (p : Ws2Peer) : IO (Task.Task Unit) :=
  pure ⟨p.settle, p.settleToken⟩

/-- This peer starts no child. -/
def Ws2Peer.shutdown (_ : Ws2Peer) : IO Unit := pure ()

private def Ws2Peer.nextId (p : Ws2Peer) : IO Nat :=
  p.state.atomically do
    let s ← get
    set { s with nextId := s.nextId + 1 }
    return s.nextId

private def Ws2Peer.recordEvent (p : Ws2Peer)
    (setter : Ws2Trace → ConnectionEvent → Ws2Trace) (id : Nat) : IO Unit :=
  p.state.atomically do
    let s ← get
    let event : ConnectionEvent := { id, order := s.events }
    set { s with events := s.events + 1, trace := setter s.trace event }

private def Ws2Peer.noteFailure (p : Ws2Peer) (message : String) : IO Bool :=
  p.state.atomically do
    let s ← get
    if s.failure.isNone then
      set { s with failure := some { cause := .other, message } }
      return true
    else
      return false

private def Ws2Peer.markControl (p : Ws2Peer) : IO Unit :=
  p.state.atomically do set { (← get) with controlDone := true }

private def Ws2Peer.markReject (p : Ws2Peer) : IO Unit :=
  p.state.atomically do set { (← get) with rejectDone := true }

private def Ws2Peer.maybeSettle (p : Ws2Peer) : Task.EAsync IO.Error Unit := do
  let ready ← Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
    let s ← get
    return s.controlDone && s.rejectDone))
  if ready then c2SettleNow p.settle else pure ()

private def Ws2Peer.failSetup (p : Ws2Peer) (message : String) :
    Task.EAsync IO.Error Unit := do
  let recorded ← Task.EAsync.ofAsync (Task.Async.ofIO (p.noteFailure message))
  if recorded then c2SettleNow p.settle else pure ()

/-- The control connection: answer the Upgrade with a valid `101`, then read one
binary message and send the fixed reply as one binary message. -/
private def Ws2Peer.serveControl (p : Ws2Peer) (hooks : Runtime.Hooks) (id : Nat)
    (front : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
    let s ← get
    set { s with trace := { s.trace with controlAcceptedId := id } }))
  match ← readFrontUpgrade hooks front ByteArray.empty 16 with
  | .error message => p.failSetup message
  | .ok head =>
    Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
      let s ← get
      set { s with trace := { s.trace with controlTarget := requestTargetPath head } }))
    Task.EAsync.ofAsync (Task.Async.ofIO
      (p.recordEvent (fun trace event =>
        { trace with controlUpgrade := some event }) id))
    match head.header? "sec-websocket-key" with
    | none => p.failSetup "the control upgrade request carried no Sec-WebSocket-Key"
    | some key =>
      match ← (capture (Runtime.Conn.send front hooks (wss101 p.acceptKey key).toUTF8)) with
      | .error error => p.failSetup s!"the peer could not send its 101 response: {error}"
      | .ok () => do
        Task.EAsync.ofAsync (Task.Async.ofIO
          (p.recordEvent (fun trace event =>
            { trace with controlResponse := some event }) id))
        match ← c2ReadFrameConn front hooks ByteArray.empty 256 with
        | .error message => p.failSetup message
        | .ok (payload, _) => do
          Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
            let s ← get
            set { s with trace := { s.trace with controlRequestBytes := payload } }))
          Task.EAsync.ofAsync (Task.Async.ofIO
            (p.recordEvent (fun trace event =>
              { trace with controlRequestReceived := some event }) id))
          match ← (capture (Runtime.Conn.send front hooks
              (c2EncodeServerFrame 0x2 p.reply))) with
          | .error error => p.failSetup s!"the peer could not send its reply: {error}"
          | .ok () => do
            Task.EAsync.ofAsync (Task.Async.ofIO
              (p.recordEvent (fun trace event =>
                { trace with controlReplySent := some event }) id))
            Task.EAsync.ofAsync (Task.Async.ofIO p.markControl)
            p.maybeSettle
            match ← wsGenericNextFrame front hooks ByteArray.empty 256 with
            | some ((opcode, payload), _) =>
              if opcode == 0x8 then
                match ← (capture (Runtime.Conn.send front hooks
                    (c2EncodeServerFrame 0x8 payload)) :
                    Task.EAsync IO.Error (Except IO.Error Unit)) with
                | .ok () => pure ()
                | .error _ => pure ()
              else pure ()
            | none => pure ()

/-- The reject connection: parse the actual Upgrade request, record it, send a
complete HTTP 400 response, and end the connection. -/
private def Ws2Peer.serveReject (p : Ws2Peer) (hooks : Runtime.Hooks) (id : Nat)
    (front : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  match ← readFrontUpgrade hooks front ByteArray.empty 16 with
  | .error message => p.failSetup message
  | .ok head =>
    Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
      let s ← get
      set { s with trace := { s.trace with rejectTarget := requestTargetPath head } }))
    Task.EAsync.ofAsync (Task.Async.ofIO
      (p.recordEvent (fun trace event =>
        { trace with rejectUpgrade := some event }) id))
    match ← (capture (Runtime.Conn.send front hooks http400) :
        Task.EAsync IO.Error (Except IO.Error Unit)) with
    | .error error => p.failSetup s!"the peer could not send its 400 response: {error}"
    | .ok () => do
      Task.EAsync.ofAsync (Task.Async.ofIO
        (p.recordEvent (fun trace event =>
          { trace with rejectStatusSent := some event }) id))
      shutdownFrontQuietly hooks front
      Task.EAsync.ofAsync (Task.Async.ofIO p.markReject)
      p.maybeSettle

private def Ws2Peer.serveConnection (p : Ws2Peer) (hooks : Runtime.Hooks) (id : Nat)
    (front : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  if id == 1 then p.serveControl hooks id front
  else p.serveReject hooks id front

/-- Serve until the listener is retired. -/
partial def Ws2Peer.serve (p : Ws2Peer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let front ← Runtime.Listener.accept p.listener hooks
  let id ← Task.EAsync.ofAsync (Task.Async.ofIO p.nextId)
  let _ ← Task.MonadAsync.spawn (p.serveConnection hooks id front)
  p.serve hooks

/-! ### `WS3` — the valid `101` control and the raw bytes of a malformed target -/

/-- What the `WS3` peer observed. The control connection carries its collected
raw request bytes, the parsed Upgrade, the `101`, the framed request and reply;
any connection other than the `/` control, including one that ends before a
complete Upgrade head, is recorded as an invalid-target acceptance with exactly
the raw bytes the caller sent and a read-completion marker. -/
structure Ws3Trace where
  controlAcceptedId : Nat := 0
  controlTarget : String := ""
  controlMethod : String := ""
  controlRawBytes : ByteArray := ByteArray.empty
  controlUpgrade : Option ConnectionEvent := none
  controlResponse : Option ConnectionEvent := none
  controlRequestReceived : Option ConnectionEvent := none
  controlReplySent : Option ConnectionEvent := none
  controlRequestBytes : ByteArray := ByteArray.empty
  invalidAccepted : Bool := false
  invalidReadCompleted : Bool := false
  invalidAcceptedId : Nat := 0
  invalidRawBytes : ByteArray := ByteArray.empty
  invalidUpgrade : Option ConnectionEvent := none
  invalidTarget : String := ""
  invalidResponse : Option ConnectionEvent := none

private structure Ws3State where
  nextId : Nat := 1
  events : Nat := 0
  activeConnections : Nat := 0
  controlDone : Bool := false
  trace : Ws3Trace := {}
  failure : Option Failure := none

/-- A bound peer for the valid-`101` control and the invalid-target attempt. -/
structure Ws3Peer where
  private listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  private reply : ByteArray
  /-- The accept-key derivation the peer answers the Upgrade with. -/
  private acceptKey : String → String
  private state : Std.Mutex Ws3State
  private settle : Task.Join Unit
  private settleToken : Task.Cancel

/-- Bind a loopback listener for one control connection and any invalid-target
connection the caller opens. -/
def Ws3Peer.start (reply : ByteArray) (acceptKey : String → String) : IO Ws3Peer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ChannelPeers: the WS3 listener was bound to an IPv6 address")
  let state ← Std.Mutex.new ({} : Ws3State)
  let settle ← (Task.Join.new : IO (Task.Join Unit))
  let settleToken ← (Task.Cancel.new : IO Task.Cancel)
  return { listener, port, reply, acceptKey, state, settle, settleToken }

/-- The peer's trace so far. -/
def Ws3Peer.trace (p : Ws3Peer) : IO Ws3Trace :=
  p.state.atomically do return (← get).trace

/-- The peer's first setup failure, if any. -/
def Ws3Peer.failure (p : Ws3Peer) : IO (Option Failure) :=
  p.state.atomically do return (← get).failure

/-- The peer's settle cell: it resolves once the control exchange is complete
and every accepted connection has finished its read, so an invalid-target
connection opened before the control is recorded before the trace is read. -/
def Ws3Peer.settled (p : Ws3Peer) : IO (Task.Task Unit) :=
  pure ⟨p.settle, p.settleToken⟩

/-- This peer starts no child. -/
def Ws3Peer.shutdown (_ : Ws3Peer) : IO Unit := pure ()

private def Ws3Peer.nextId (p : Ws3Peer) : IO Nat :=
  p.state.atomically do
    let s ← get
    set { s with nextId := s.nextId + 1 }
    return s.nextId

private def Ws3Peer.recordEvent (p : Ws3Peer)
    (setter : Ws3Trace → ConnectionEvent → Ws3Trace) (id : Nat) : IO Unit :=
  p.state.atomically do
    let s ← get
    let event : ConnectionEvent := { id, order := s.events }
    set { s with events := s.events + 1, trace := setter s.trace event }

private def Ws3Peer.noteFailure (p : Ws3Peer) (message : String) : IO Unit :=
  p.state.atomically do
    let s ← get
    if s.failure.isNone then
      set { s with failure := some { cause := .other, message } }

private def Ws3Peer.maybeSettle (p : Ws3Peer) : Task.EAsync IO.Error Unit := do
  let ready ← Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
    let s ← get
    return s.controlDone && s.activeConnections == 0))
  if ready then c2SettleNow p.settle else pure ()

/-- The one raw-byte collector both `WS3` connections use: read from a front
connection until a complete Upgrade head is available or the connection ends.
The raw bytes are returned whether or not a head completed, so a connection
that sent nothing is observable as the empty array rather than a setup failure. -/
private partial def ws3CollectRawBytes (front : Runtime.Conn) (hooks : Runtime.Hooks)
    (buf : ByteArray) (fuel : Nat) :
    Task.EAsync IO.Error (ByteArray × Option Http.H1.RequestHead) := do
  match Http.H1.parseRequestHead upgradeRequestHeadLimits buf with
  | .ok (head, _) => pure (buf, some head)
  | .error .headIncomplete =>
    if fuel == 0 then pure (buf, none)
    else
      match ← Runtime.Conn.recv front hooks 65536 with
      | some bytes =>
        if bytes.isEmpty then pure (buf, none)
        else ws3CollectRawBytes front hooks (buf ++ bytes) (fuel - 1)
      | none => pure (buf, none)
  | .error _ => pure (buf, none)

/-- The control connection: record its parsed Upgrade and collected raw bytes,
answer with a valid `101`, then read one binary message and send the fixed reply
as one binary message. -/
private def Ws3Peer.serveControl (p : Ws3Peer) (hooks : Runtime.Hooks) (id : Nat)
    (front : Runtime.Conn) (raw : ByteArray) (head : Http.H1.RequestHead) :
    Task.EAsync IO.Error Unit := do
  Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
    let s ← get
    set { s with trace := { s.trace with
      controlAcceptedId := id,
      controlTarget := requestTargetPath head,
      controlMethod := head.method.toString,
      controlRawBytes := raw } }))
  Task.EAsync.ofAsync (Task.Async.ofIO
    (p.recordEvent (fun trace event =>
      { trace with controlUpgrade := some event }) id))
  match head.header? "sec-websocket-key" with
  | none => Task.EAsync.ofAsync (Task.Async.ofIO
      (p.noteFailure "the control upgrade request carried no Sec-WebSocket-Key"))
  | some key =>
    match ← (capture (Runtime.Conn.send front hooks (wss101 p.acceptKey key).toUTF8)) with
    | .error error =>
      Task.EAsync.ofAsync (Task.Async.ofIO
        (p.noteFailure s!"the peer could not send its 101 response: {error}"))
    | .ok () => do
      Task.EAsync.ofAsync (Task.Async.ofIO
        (p.recordEvent (fun trace event =>
          { trace with controlResponse := some event }) id))
      match ← c2ReadFrameConn front hooks ByteArray.empty 256 with
      | .error message =>
        Task.EAsync.ofAsync (Task.Async.ofIO (p.noteFailure message))
      | .ok (payload, _) => do
        Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
          let s ← get
          set { s with trace := { s.trace with controlRequestBytes := payload } }))
        Task.EAsync.ofAsync (Task.Async.ofIO
          (p.recordEvent (fun trace event =>
            { trace with controlRequestReceived := some event }) id))
        match ← (capture (Runtime.Conn.send front hooks
            (c2EncodeServerFrame 0x2 p.reply))) with
        | .error error =>
          Task.EAsync.ofAsync (Task.Async.ofIO
            (p.noteFailure s!"the peer could not send its reply: {error}"))
        | .ok () => do
          Task.EAsync.ofAsync (Task.Async.ofIO
            (p.recordEvent (fun trace event =>
              { trace with controlReplySent := some event }) id))
          match ← wsGenericNextFrame front hooks ByteArray.empty 256 with
          | some ((opcode, payload), _) =>
            if opcode == 0x8 then
              match ← (capture (Runtime.Conn.send front hooks
                  (c2EncodeServerFrame 0x8 payload)) :
                  Task.EAsync IO.Error (Except IO.Error Unit)) with
              | .ok () => pure ()
              | .error _ => pure ()
            else pure ()
          | none => pure ()
  Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
    let s ← get
    set { s with controlDone := true }))

/-- Any connection other than the `/` control: mark it accepted, record exactly
the raw bytes the caller sent with the shared collector, and mark its read
completed. A complete Upgrade is answered with the same valid `101`, so a
caller that sent a malformed request still sees its own handshake path settle;
an empty read is recorded as zero bytes and is not a setup failure. -/
private def Ws3Peer.serveInvalid (p : Ws3Peer) (hooks : Runtime.Hooks) (id : Nat)
    (front : Runtime.Conn) (raw : ByteArray) (head? : Option Http.H1.RequestHead) :
    Task.EAsync IO.Error Unit := do
  Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
    let s ← get
    set { s with trace := { s.trace with
      invalidAccepted := true, invalidAcceptedId := id,
      invalidRawBytes := raw, invalidReadCompleted := true } }))
  match head? with
  | none => pure ()
  | some head => do
    Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
      let s ← get
      set { s with trace := { s.trace with invalidTarget := requestTargetPath head } }))
    Task.EAsync.ofAsync (Task.Async.ofIO
      (p.recordEvent (fun trace event =>
        { trace with invalidUpgrade := some event }) id))
    match head.header? "sec-websocket-key" with
    | none => Task.EAsync.ofAsync (Task.Async.ofIO
        (p.noteFailure "the invalid-target upgrade request carried no Sec-WebSocket-Key"))
    | some key =>
      match ← (capture (Runtime.Conn.send front hooks (wss101 p.acceptKey key).toUTF8)) with
      | .error error =>
        Task.EAsync.ofAsync (Task.Async.ofIO
          (p.noteFailure s!"the peer could not send its 101 response: {error}"))
      | .ok () =>
        Task.EAsync.ofAsync (Task.Async.ofIO
          (p.recordEvent (fun trace event =>
            { trace with invalidResponse := some event }) id))

/-- Classify one accepted connection by its request: a complete Upgrade whose
target path is `/` is the control, and any other connection or one that ends
before a complete head is an invalid-target attempt. -/
private def Ws3Peer.serveObserved (p : Ws3Peer) (hooks : Runtime.Hooks) (id : Nat)
    (front : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  let (raw, head?) ← ws3CollectRawBytes front hooks ByteArray.empty 16
  match head? with
  | some head =>
    if requestTargetPath head == "/" then
      p.serveControl hooks id front raw head
    else
      p.serveInvalid hooks id front raw (some head)
  | none => p.serveInvalid hooks id front raw none

private def Ws3Peer.serveConnection (p : Ws3Peer) (hooks : Runtime.Hooks) (id : Nat)
    (front : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  p.serveObserved hooks id front
  Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
    let s ← get
    set { s with activeConnections := s.activeConnections - 1 }))
  p.maybeSettle

/-- Serve until the listener is retired. -/
partial def Ws3Peer.serve (p : Ws3Peer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let front ← Runtime.Listener.accept p.listener hooks
  let id ← Task.EAsync.ofAsync (Task.Async.ofIO p.nextId)
  Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
    let s ← get
    set { s with activeConnections := s.activeConnections + 1 }))
  let _ ← Task.MonadAsync.spawn (p.serveConnection hooks id front)
  p.serve hooks

/-! ### `WS4` — an established session and one malformed server frame -/

/-- What the `WS4` peer observed: the parsed Upgrade request, its `101`, the
malformed frame it injected, and the bytes the client sent after the fault
(empty when the client released the transport instead of writing). -/
structure Ws4Trace where
  acceptedId : Nat := 0
  target : String := ""
  upgrade : Option ConnectionEvent := none
  responseSent : Option ConnectionEvent := none
  faultSent : Bool := false
  responseKey : String := ""
  postFaultBytes : ByteArray := ByteArray.empty
  postFaultEnded : Bool := false

private structure Ws4State where
  nextId : Nat := 1
  events : Nat := 0
  trace : Ws4Trace := {}
  failure : Option Failure := none

/-- A bound peer for one established WebSocket session and one malformed
server frame. -/
structure Ws4Peer where
  private listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  /-- The accept-key derivation the peer answers the Upgrade with. -/
  private acceptKey : String → String
  private state : Std.Mutex Ws4State
  private settle : Task.Join Unit
  private settleToken : Task.Cancel

/-- Bind a loopback listener for one Upgrade and one malformed frame. -/
def Ws4Peer.start (acceptKey : String → String) : IO Ws4Peer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ChannelPeers: the WS4 listener was bound to an IPv6 address")
  let state ← Std.Mutex.new ({} : Ws4State)
  let settle ← (Task.Join.new : IO (Task.Join Unit))
  let settleToken ← (Task.Cancel.new : IO Task.Cancel)
  return { listener, port, acceptKey, state, settle, settleToken }

/-- The peer's trace so far. -/
def Ws4Peer.trace (p : Ws4Peer) : IO Ws4Trace :=
  p.state.atomically do return (← get).trace

/-- The peer's first setup failure, if any. -/
def Ws4Peer.failure (p : Ws4Peer) : IO (Option Failure) :=
  p.state.atomically do return (← get).failure

/-- The peer's settle cell. -/
def Ws4Peer.settled (p : Ws4Peer) : IO (Task.Task Unit) :=
  pure ⟨p.settle, p.settleToken⟩

/-- This peer starts no child. -/
def Ws4Peer.shutdown (_ : Ws4Peer) : IO Unit := pure ()

private def Ws4Peer.nextId (p : Ws4Peer) : IO Nat :=
  p.state.atomically do
    let s ← get
    set { s with nextId := s.nextId + 1 }
    return s.nextId

private def Ws4Peer.recordEvent (p : Ws4Peer)
    (setter : Ws4Trace → ConnectionEvent → Ws4Trace) (id : Nat) : IO Unit :=
  p.state.atomically do
    let s ← get
    let event : ConnectionEvent := { id, order := s.events }
    set { s with events := s.events + 1, trace := setter s.trace event }

private def Ws4Peer.noteFailure (p : Ws4Peer) (message : String) : IO Bool :=
  p.state.atomically do
    let s ← get
    if s.failure.isNone then
      set { s with failure := some { cause := .other, message } }
      return true
    else
      return false

private def Ws4Peer.failSetup (p : Ws4Peer) (message : String) :
    Task.EAsync IO.Error Unit := do
  let recorded ← Task.EAsync.ofAsync (Task.Async.ofIO (p.noteFailure message))
  if recorded then c2SettleNow p.settle else pure ()

/-- Collect what the client sends after the malformed frame, stopping at the
first parsable masked binary frame or at end of stream. The client of
the fatal path releases the transport without bytes; the client of the
admitted path sends its one masked binary message. -/
private partial def ws4CollectPostFault (front : Runtime.Conn) (hooks : Runtime.Hooks)
    (acc : ByteArray) (fuel : Nat) : Task.EAsync IO.Error (ByteArray × Bool) := do
  match c2ParseClientFrame acc with
  | .ok (some _) => pure (acc, false)
  | .error _ => pure (acc, false)
  | .ok none =>
    if fuel == 0 then pure (acc, false)
    else
      match ← Runtime.Conn.recv front hooks 65536 with
      | none => pure (acc, true)
      | some bytes => ws4CollectPostFault front hooks (acc ++ bytes) (fuel - 1)

/-- The one connection: parse the Upgrade, answer with a valid `101`, inject a
server frame with the reserved opcode, then record the client's response. -/
private def Ws4Peer.serveConnection (p : Ws4Peer) (hooks : Runtime.Hooks) (id : Nat)
    (front : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  match ← readFrontUpgrade hooks front ByteArray.empty 16 with
  | .error message => p.failSetup message
  | .ok head =>
    Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
      let s ← get
      set { s with trace := { s.trace with
        acceptedId := id, target := requestTargetPath head } }))
    Task.EAsync.ofAsync (Task.Async.ofIO
      (p.recordEvent (fun trace event => { trace with upgrade := some event }) id))
    match head.header? "sec-websocket-key" with
    | none => p.failSetup "the Upgrade request carried no Sec-WebSocket-Key"
    | some key =>
      Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
        let s ← get
        set { s with trace := { s.trace with responseKey := key } }))
      match ← (capture (Runtime.Conn.send front hooks (wss101 p.acceptKey key).toUTF8)) with
      | .error error => p.failSetup s!"the peer could not send its 101 response: {error}"
      | .ok () => do
        Task.EAsync.ofAsync (Task.Async.ofIO
          (p.recordEvent (fun trace event => { trace with responseSent := some event }) id))
        match ← (capture (Runtime.Conn.send front hooks
            (c2EncodeServerFrame 0x3 ByteArray.empty))) with
        | .error error => p.failSetup s!"the peer could not send its fault frame: {error}"
        | .ok () => do
          Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
            let s ← get
            set { s with trace := { s.trace with faultSent := true } }))
          let (bytes, ended) ← ws4CollectPostFault front hooks ByteArray.empty 8
          Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
            let s ← get
            set { s with trace := { s.trace with
              postFaultBytes := bytes, postFaultEnded := ended } }))
          c2SettleNow p.settle

/-- Serve until the listener is retired. -/
partial def Ws4Peer.serve (p : Ws4Peer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let front ← Runtime.Listener.accept p.listener hooks
  let id ← Task.EAsync.ofAsync (Task.Async.ofIO p.nextId)
  let _ ← Task.MonadAsync.spawn (p.serveConnection hooks id front)
  p.serve hooks

/-! ### `WSS3` — trusted Upgrade, then an abrupt transport truncation -/

/-- One event the `WSS3` peer parsed, bound to the front connection and to the
order the peer learned it. -/
inductive Wss3EventKind where
  | tlsHandshake
  | upgradeRequested
  | upgradeResponseSent
  | requestReceived
  | expectedTruncation
  deriving Repr, BEq

structure Wss3Event where
  kind : Wss3EventKind
  id : Nat
  order : Nat
  deriving Repr, BEq

/-- What the `WSS3` peer observed. -/
structure Wss3Trace where
  events : Array Wss3Event := #[]
  controlRequestBytes : ByteArray := ByteArray.empty
  controlReplyBytes : ByteArray := ByteArray.empty
  faultRequestBytes : ByteArray := ByteArray.empty

namespace Wss3Trace
/-- The first event of `kind` on connection `id`, if the peer recorded one. -/
def findEvent (t : Wss3Trace) (kind : Wss3EventKind) (id : Nat) : Option Wss3Event :=
  t.events.findSome? fun event =>
    if event.kind == kind && event.id == id then some event else none
end Wss3Trace

private structure Wss3State where
  nextId : Nat := 1
  events : Nat := 0
  trace : Wss3Trace := {}
  failure : Option Failure := none
  controlDone : Bool := false
  faultDone : Bool := false

/-- A bound peer for the trusted control exchange and the abrupt fault
connection. -/
structure Wss3Peer where
  private listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  private cert : System.FilePath
  private key : System.FilePath
  private reply : ByteArray
  /-- The accept-key derivation the peer answers the Upgrade with. -/
  private acceptKey : String → String
  private state : Std.Mutex Wss3State
  private settle : Task.Join Unit
  private settleToken : Task.Cancel
  private children : Std.Mutex (Array (IO Unit))

/-- Bind a loopback listener for one trusted control connection and one trusted
fault connection whose write side is shut down without a WebSocket close frame
or a TLS `close_notify`. -/
def Wss3Peer.start (cert key : System.FilePath) (reply : ByteArray)
    (acceptKey : String → String) : IO Wss3Peer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ChannelPeers: the WSS3 listener was bound to an IPv6 address")
  let state ← Std.Mutex.new ({} : Wss3State)
  let settle ← (Task.Join.new : IO (Task.Join Unit))
  let settleToken ← (Task.Cancel.new : IO Task.Cancel)
  let children ← Std.Mutex.new (#[] : Array (IO Unit))
  return { listener, port, cert, key, reply, acceptKey, state, settle, settleToken, children }

/-- The peer's trace so far. -/
def Wss3Peer.trace (p : Wss3Peer) : IO Wss3Trace :=
  p.state.atomically do return (← get).trace

/-- The peer's first setup failure, if any. -/
def Wss3Peer.failure (p : Wss3Peer) : IO (Option Failure) :=
  p.state.atomically do return (← get).failure

/-- The peer's settle cell. -/
def Wss3Peer.settled (p : Wss3Peer) : IO (Task.Task Unit) :=
  pure ⟨p.settle, p.settleToken⟩

/-- Kill every child this peer started. A kill that fails is reported after
every other child has been attempted, because a teardown that leaves a process
behind is loud rather than silent. -/
def Wss3Peer.shutdown (p : Wss3Peer) : IO Unit := do
  let kills ← p.children.atomically do
    let ks ← get
    set (#[] : Array (IO Unit))
    return ks
  let mut failures : Array String := #[]
  for kill in kills do
    try kill catch error => failures := failures.push (toString error)
  unless failures.isEmpty do
    throw (IO.userError
      s!"ChannelPeers: {failures.size} of the WSS3 peer's children could not be killed: \
{failures.toList.foldl (fun acc failure => acc ++ "; " ++ failure) ""}")

private def Wss3Peer.nextId (p : Wss3Peer) : IO Nat :=
  p.state.atomically do
    let s ← get
    set { s with nextId := s.nextId + 1 }
    return s.nextId

private def Wss3Peer.recordEvent (p : Wss3Peer) (kind : Wss3EventKind) (id : Nat) :
    IO Unit :=
  p.state.atomically do
    let s ← get
    set { s with events := s.events + 1,
                 trace := { s.trace with
                   events := s.trace.events.push { kind, id, order := s.events } } }

private def Wss3Peer.noteFailure (p : Wss3Peer) (message : String) : IO Bool :=
  p.state.atomically do
    let s ← get
    if s.failure.isNone then
      set { s with failure := some { cause := .other, message } }
      return true
    else
      return false

private def Wss3Peer.markControl (p : Wss3Peer) : IO Unit :=
  p.state.atomically do set { (← get) with controlDone := true }

private def Wss3Peer.markFault (p : Wss3Peer) : IO Unit :=
  p.state.atomically do set { (← get) with faultDone := true }

private def Wss3Peer.maybeSettle (p : Wss3Peer) : Task.EAsync IO.Error Unit := do
  let ready ← Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
    let s ← get
    return s.controlDone && s.faultDone))
  if ready then c2SettleNow p.settle else pure ()

private def Wss3Peer.failSetup (p : Wss3Peer) (message : String) :
    Task.EAsync IO.Error Unit := do
  let recorded ← Task.EAsync.ofAsync (Task.Async.ofIO (p.noteFailure message))
  if recorded then c2SettleNow p.settle else pure ()

private def Wss3Peer.startChild (p : Wss3Peer) :
    IO (Option (IO.Process.Child serverStdio)) := do
  try
    let child ← spawnChildWith p.cert p.key
    p.children.atomically do set ((← get).push child.kill)
    return some child
  catch error => do
    let _ ← p.noteFailure s!"the peer could not start its TLS child: {error}"
    return none

/-- Complete trusted TLS and the Upgrade on one front connection, recording the
handshake and both Upgrade events. Returns the child and the bytes read past the
Upgrade head. -/
private def Wss3Peer.completeUpgrade (p : Wss3Peer) (hooks : Runtime.Hooks)
    (pool : Runtime.BlockingPool) (clock : Runtime.Clock) (id : Nat)
    (front : Runtime.Conn) :
    Task.EAsync IO.Error (Option (IO.Process.Child serverStdio × ByteArray)) := do
  match ← Task.EAsync.ofAsync (Task.Async.ofIO p.startChild) with
  | none => do
    c2SettleNow p.settle
    return none
  | some child =>
    match ← boundedBlocking pool hooks clock 20000
        "the WSS3 child's announcement read"
        (c2ChildPort child.stdout ByteArray.empty) with
    | none => do
      p.failSetup "the WSS3 child's announcement read did not finish within its bound"
      return none
    | some (.error message) => do
      p.failSetup message
      return none
    | some (.ok (port, rest)) =>
      match ← (capture (liftTransport (LeanIn.Net.Tcp.connectHost "127.0.0.1" port))) with
      | .error error => do
        p.failSetup s!"the peer could not dial its TLS child: {error}"
        return none
      | .ok client =>
        match ← (capture (liftTransport (LeanIn.Net.Tcp.claim client))) with
        | .error error => do
          p.failSetup s!"the peer's client to the TLS child could not be claimed: {error}"
          return none
        | .ok backend => do
          let ended ← Task.EAsync.ofAsync
            (Task.Async.ofIO (IO.mkRef (none : Option CallerEnd)))
          let _ ← Task.MonadAsync.spawn
            (relayReport (fun message => p.failSetup s!"connection {id}: {message}")
              (relayFront hooks front backend ended))
          let _ ← Task.MonadAsync.spawn
            (relayReport (fun message => p.failSetup s!"connection {id}: {message}")
              (relay hooks backend front))
          match ← boundedBlocking pool hooks clock 20000
              "the WSS3 child's cipher-marker read"
              (c2ReadUntil child.stdout c2MarkerNeedle 262144 rest) with
          | none => do
            p.failSetup "the marker read did not finish within its bound"
            return none
          | some (.error message) => do
            p.failSetup message
            return none
          | some (.ok (_, rest1)) => do
            Task.EAsync.ofAsync (Task.Async.ofIO (p.recordEvent .tlsHandshake id))
            match ← boundedBlocking pool hooks clock 20000
                "the WSS3 child's cipher-banner read"
                (c2ReadUntil child.stdout c2BannerNeedle 262144 rest1) with
            | none => do
              p.failSetup "the banner read did not finish within its bound"
              return none
            | some (.error message) => do
              p.failSetup message
              return none
            | some (.ok (_, rest2)) =>
              match ← boundedBlocking pool hooks clock 20000
                  "the WSS3 child's upgrade-head read"
                  (c2ReadHeadHandle child.stdout rest2 256) with
              | none => do
                p.failSetup "the upgrade head read did not finish within its bound"
                return none
              | some (.error message) => do
                p.failSetup message
                return none
              | some (.ok (headBytes, rest3)) =>
                match Http.H1.parseRequestHead upgradeRequestHeadLimits headBytes with
                | .error .headIncomplete => do
                  p.failSetup "the decrypted upgrade head was incomplete"
                  return none
                | .error error => do
                  p.failSetup s!"the decrypted upgrade head did not parse: {repr error}"
                  return none
                | .ok (head, _) => do
                  Task.EAsync.ofAsync (Task.Async.ofIO (p.recordEvent .upgradeRequested id))
                  match head.header? "sec-websocket-key" with
                  | none => do
                    p.failSetup "the upgrade request carried no Sec-WebSocket-Key"
                    return none
                  | some key =>
                    match ← Task.EAsync.ofAsync (Task.Async.ofIO
                        (c2WriteChild child (wss101 p.acceptKey key).toUTF8)) with
                    | .error message => do
                      p.failSetup message
                      return none
                    | .ok () => do
                      Task.EAsync.ofAsync (Task.Async.ofIO (p.recordEvent .upgradeResponseSent id))
                      return some (child, rest3)

/-- The control connection: complete TLS and the Upgrade, read the fixed write,
and send the exact binary reply. -/
private def Wss3Peer.serveControl (p : Wss3Peer) (hooks : Runtime.Hooks)
    (pool : Runtime.BlockingPool) (clock : Runtime.Clock) (id : Nat)
    (front : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  match ← p.completeUpgrade hooks pool clock id front with
  | none => pure ()
  | some (child, rest) =>
    match ← boundedBlocking pool hooks clock 20000
        "the control child's frame read"
        (c2ReadFrameHandle child.stdout rest 256) with
    | none => p.failSetup "the control frame read did not finish within its bound"
    | some (.error message) => p.failSetup message
    | some (.ok (payload, _)) => do
      Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
        let s ← get
        set { s with trace := { s.trace with controlRequestBytes := payload } }))
      Task.EAsync.ofAsync (Task.Async.ofIO (p.recordEvent .requestReceived id))
      match ← Task.EAsync.ofAsync (Task.Async.ofIO
          (c2WriteChild child (c2EncodeServerFrame 0x2 p.reply))) with
      | .error message => p.failSetup message
      | .ok () => do
        Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
          let s ← get
          set { s with trace := { s.trace with controlReplyBytes := p.reply } }))
        Task.EAsync.ofAsync (Task.Async.ofIO p.markControl)
        p.maybeSettle
        match ← boundedBlocking pool hooks clock 20000
            "the control child's close-frame read"
            (wsGenericReadFrameHandle child.stdout rest 256) with
        | some (some ((opcode, payload), _)) =>
          if opcode == 0x8 then
            match ← Task.EAsync.ofAsync (Task.Async.ofIO
                (c2WriteChild child (c2EncodeServerFrame 0x8 payload))) with
            | .error message => p.failSetup message
            | .ok () => pure ()
          else pure ()
        | some none => pure ()
        | none => p.failSetup "the control close-frame read did not finish within its bound"

/-- The fault connection: complete TLS and the Upgrade, read the fixed write,
record the expected truncation, then shut the front TCP socket down without a
WebSocket close frame or a TLS `close_notify`. -/
private def Wss3Peer.serveFault (p : Wss3Peer) (hooks : Runtime.Hooks)
    (pool : Runtime.BlockingPool) (clock : Runtime.Clock) (id : Nat)
    (front : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  match ← p.completeUpgrade hooks pool clock id front with
  | none => pure ()
  | some (child, rest) =>
    match ← boundedBlocking pool hooks clock 20000
        "the fault child's frame read"
        (c2ReadFrameHandle child.stdout rest 256) with
    | none => p.failSetup "the fault frame read did not finish within its bound"
    | some (.error message) => p.failSetup message
    | some (.ok (payload, _)) => do
      Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
        let s ← get
        set { s with trace := { s.trace with faultRequestBytes := payload } }))
      Task.EAsync.ofAsync (Task.Async.ofIO (p.recordEvent .requestReceived id))
      Task.EAsync.ofAsync (Task.Async.ofIO (p.recordEvent .expectedTruncation id))
      shutdownFrontQuietly hooks front
      Task.EAsync.ofAsync (Task.Async.ofIO p.markFault)
      p.maybeSettle

private def Wss3Peer.serveConnection (p : Wss3Peer) (hooks : Runtime.Hooks)
    (pool : Runtime.BlockingPool) (clock : Runtime.Clock) (id : Nat)
    (front : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  if id == 1 then p.serveControl hooks pool clock id front
  else p.serveFault hooks pool clock id front

/-- Serve until the listener is retired. -/
partial def Wss3Peer.serve (p : Wss3Peer) (hooks : Runtime.Hooks)
    (pool : Runtime.BlockingPool) (clock : Runtime.Clock) :
    Task.EAsync IO.Error Unit := do
  let front ← Runtime.Listener.accept p.listener hooks
  let id ← Task.EAsync.ofAsync (Task.Async.ofIO p.nextId)
  let _ ← Task.MonadAsync.spawn
    (reportBodyFailure (fun error => p.failSetup s!"connection {id}: {error}")
      (p.serveConnection hooks pool clock id front))
  p.serve hooks pool clock

/-! ## Controlled peers for the C6 direct-TLS refusal scenarios

`TLS4`, `TLS5`, `TLS6`, `TLS7` and `TLS8` each need one loopback listener that
serves a trusted control connection and then one deliberately different fault
connection in the same run. The control always sends its plaintext `INFO` line
and completes the pinned handshake through an `openssl s_server` child under the
trusted certificate. The fault connection is chosen by `TlsFaultKind`:

* `refusedHandshake` presents a second certificate the caller must refuse, and
  the connection ends when the caller's verification refuses it;
* `stalledHandshake` sends `INFO`, reads the `ClientHello`, and answers nothing,
  so the caller's handshake deadline is what ends it;
* `plaintextTail` sends `INFO` and a plaintext tail in one buffer and starts no
  child at all;
* `truncated` completes the handshake and then closes the TCP socket without a
  `close_notify`, while the trusted control child runs `s_server -www`, receives
  the public fixed GET, sends the HTTP response, and closes with `close_notify`
  after the caller drains it.

The peer assigns connection IDs in accept order — the control is 1 and the fault
is 2 — and records every event against that ID. The trace settles once both
connections have reached their recorded outcome, or when a setup failure is
noticed. A caller that refuses a fault certificate is the expected outcome, not
a peer failure; a control whose handshake or marker is missing remains setup. -/

/-- Which deliberate shape the fault connection has. -/
inductive TlsFaultKind where
  /-- The fault child presents `faultCert`, which the caller must refuse. -/
  | refusedHandshake
  /-- The fault sends `INFO` and leaves the `ClientHello` unanswered. -/
  | stalledHandshake
  /-- The fault sends `INFO` plus a plaintext tail in one buffer, without a child. -/
  | plaintextTail
  /-- The fault completes the handshake and then closes the socket abruptly. -/
  | truncated
  deriving Repr, BEq

/-- What the control and fault connections of a C6 refusal scenario observed. -/
structure TlsFailureTrace where
  controlInfo : Option ConnectionEvent := none
  controlHandshake : Option ConnectionEvent := none
  /-- The exact plaintext bytes the control's `INFO` send carried. -/
  controlInfoBytes : ByteArray := ByteArray.empty
  faultInfo : Option ConnectionEvent := none
  /-- The exact plaintext bytes the fault connection sent as its `INFO` prefix. -/
  faultInfoBytes : ByteArray := ByteArray.empty
  /-- Whether a TLS child was started for the fault connection. -/
  faultChildStarted : Bool := false
  /-- A completed handshake on the fault connection, when the fault was trusted. -/
  faultHandshake : Option ConnectionEvent := none
  /-- The fault connection's recorded outcome when it ended without a handshake:
  the caller refused it, stalled it, or read a plaintext tail. -/
  faultAbsent : Option ConnectionEvent := none
  /-- The exact buffer the fault's plaintext-tail send passed, when it sent one. -/
  faultSentBytes : ByteArray := ByteArray.empty
  /-- The exact plaintext tail appended to `INFO`, when the fault had one. -/
  faultTailBytes : ByteArray := ByteArray.empty
  /-- How many bytes the stalled fault read from the caller before it closed. -/
  faultHelloBytes : Nat := 0

private structure TlsFailureState where
  nextId : Nat := 1
  events : Nat := 0
  trace : TlsFailureTrace := {}
  failure : Option Failure := none
  controlDone : Bool := false
  faultDone : Bool := false

/-- A bound peer for one trusted control connection and one fault connection. -/
structure TlsFailurePeer where
  private listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  private controlCert : System.FilePath
  private controlKey : System.FilePath
  private faultCert : System.FilePath
  private faultKey : System.FilePath
  private kind : TlsFaultKind
  private tail : ByteArray
  private state : Std.Mutex TlsFailureState
  private settle : Task.Join Unit
  private settleToken : Task.Cancel
  private children : Std.Mutex (Array (IO Unit))

/-- Bind a loopback listener for one trusted control and one fault connection. -/
def TlsFailurePeer.start (controlCert controlKey faultCert faultKey : System.FilePath)
    (kind : TlsFaultKind) (tail : ByteArray) : IO TlsFailurePeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ChannelPeers: the TLS refusal listener was bound to an IPv6 address")
  let state ← Std.Mutex.new ({} : TlsFailureState)
  let settle ← (Task.Join.new : IO (Task.Join Unit))
  let settleToken ← (Task.Cancel.new : IO Task.Cancel)
  let children ← Std.Mutex.new (#[] : Array (IO Unit))
  return { listener, port, controlCert, controlKey, faultCert, faultKey, kind, tail,
           state, settle, settleToken, children }

/-- The peer's trace so far. -/
def TlsFailurePeer.trace (p : TlsFailurePeer) : IO TlsFailureTrace :=
  p.state.atomically do return (← get).trace

/-- The peer's first setup failure, if any. -/
def TlsFailurePeer.failure (p : TlsFailurePeer) : IO (Option Failure) :=
  p.state.atomically do return (← get).failure

/-- The peer's settle cell. -/
def TlsFailurePeer.settled (p : TlsFailurePeer) : IO (Task.Task Unit) :=
  pure ⟨p.settle, p.settleToken⟩

/-- Kill every child this peer started. A kill that fails is reported after
every other child has been attempted, because a teardown that leaves a process
behind is loud rather than silent. -/
def TlsFailurePeer.shutdown (p : TlsFailurePeer) : IO Unit := do
  let kills ← p.children.atomically do
    let ks ← get
    set (#[] : Array (IO Unit))
    return ks
  let mut failures : Array String := #[]
  for kill in kills do
    try kill catch error => failures := failures.push (toString error)
  unless failures.isEmpty do
    throw (IO.userError
      s!"ChannelPeers: {failures.size} of the TLS-failure peer's children could not be killed: \
{failures.toList.foldl (fun acc failure => acc ++ "; " ++ failure) ""}")

private def TlsFailurePeer.noteFailure (p : TlsFailurePeer) (message : String) : IO Bool :=
  p.state.atomically do
    let s ← get
    if s.failure.isNone then
      set { s with failure := some { cause := .other, message } }
      return true
    else
      return false

private def TlsFailurePeer.nextId (p : TlsFailurePeer) : IO Nat :=
  p.state.atomically do
    let s ← get
    set { s with nextId := s.nextId + 1 }
    return s.nextId

private def TlsFailurePeer.recordEvent (p : TlsFailurePeer)
    (setter : TlsFailureTrace → ConnectionEvent → TlsFailureTrace) (id : Nat) : IO Unit :=
  p.state.atomically do
    let s ← get
    let event : ConnectionEvent := { id, order := s.events }
    set { s with events := s.events + 1, trace := setter s.trace event }

private def TlsFailurePeer.markControl (p : TlsFailurePeer) : IO Unit :=
  p.state.atomically do set { (← get) with controlDone := true }

private def TlsFailurePeer.markFault (p : TlsFailurePeer) : IO Unit :=
  p.state.atomically do set { (← get) with faultDone := true }

private def TlsFailurePeer.maybeSettle (p : TlsFailurePeer) : Task.EAsync IO.Error Unit := do
  let ready ← Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
    let s ← get
    return s.controlDone && s.faultDone))
  if ready then c2SettleNow p.settle else pure ()

private def TlsFailurePeer.failSetup (p : TlsFailurePeer) (message : String) :
    Task.EAsync IO.Error Unit := do
  let recorded ← Task.EAsync.ofAsync (Task.Async.ofIO (p.noteFailure message))
  if recorded then c2SettleNow p.settle else pure ()

/-- Start one child presenting the given certificate, or report setup. `www`
selects the HTTP responder, whose clean shutdown is what the control of the
truncation scenario must receive. -/
private def TlsFailurePeer.startChild (p : TlsFailurePeer)
    (cert key : System.FilePath) (www : Bool) :
    IO (Option (IO.Process.Child serverStdio)) := do
  try
    let child ← if www then spawnChildWww cert key else spawnChildWith cert key
    p.children.atomically do set ((← get).push child.kill)
    return some child
  catch error => do
    let _ ← p.noteFailure s!"the peer could not start its TLS child: {error}"
    return none

/-- Complete the control connection: greet, upgrade through the trusted child,
record the handshake marker. In the truncation scenario the child is the HTTP
responder, whose trace supplies the same handshake-completed evidence and whose
response ends with `close_notify`. -/
private def TlsFailurePeer.serveControl (p : TlsFailurePeer) (hooks : Runtime.Hooks)
    (pool : Runtime.BlockingPool) (clock : Runtime.Clock) (id : Nat)
    (front : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  Runtime.Conn.send front hooks c2InfoLine
  Task.EAsync.ofAsync (Task.Async.ofIO
    (p.recordEvent (fun trace event => { trace with controlInfo := some event }) id))
  Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
    let s ← get
    set { s with trace := { s.trace with controlInfoBytes := c2InfoLine } }))
  match ← Task.EAsync.ofAsync (Task.Async.ofIO (p.startChild p.controlCert p.controlKey (p.kind == .truncated))) with
  | none => c2SettleNow p.settle
  | some child =>
    match ← boundedBlocking pool hooks clock 20000
        "the control child's announcement read"
        (c2ChildPort child.stdout ByteArray.empty) with
    | none => p.failSetup "the control child's announcement read did not finish within its bound"
    | some (.error message) => p.failSetup message
    | some (.ok (port, rest)) =>
      match ← (capture (liftTransport (LeanIn.Net.Tcp.connectHost "127.0.0.1" port))) with
      | .error error => p.failSetup s!"the peer could not dial its control child: {error}"
      | .ok client =>
        match ← (capture (liftTransport (LeanIn.Net.Tcp.claim client))) with
        | .error error =>
          p.failSetup s!"the peer's client to its control child could not be claimed: {error}"
        | .ok backend => do
          let ended ← Task.EAsync.ofAsync
            (Task.Async.ofIO (IO.mkRef (none : Option CallerEnd)))
          let _ ← Task.MonadAsync.spawn
            (relayReport (fun message => p.failSetup s!"connection {id}: {message}")
              (relayFront hooks front backend ended))
          let _ ← Task.MonadAsync.spawn
            (relayReport (fun message => p.failSetup s!"connection {id}: {message}")
              (relay hooks backend front))
          let runMarker : Task.EAsync IO.Error (Option (Except String Unit)) :=
            if p.kind == .truncated then
              boundedBlocking pool hooks clock 20000 "the control child's trace read"
                (readWwwTrace child.stdout 4096 0)
            else do
              match ← boundedBlocking pool hooks clock 20000
                  "the control child's cipher-marker read"
                  (c2ReadUntil child.stdout c2MarkerNeedle 262144 rest) with
              | none => pure none
              | some (.error message) => pure (some (.error message))
              | some (.ok (_, _)) => pure (some (.ok ()))
          let markerOpt ← runMarker
          match markerOpt with
          | none => p.failSetup "the control child's marker read did not finish within its bound"
          | some (.error message) => p.failSetup message
          | some (.ok ()) => do
            Task.EAsync.ofAsync (Task.Async.ofIO
              (p.recordEvent (fun trace event => { trace with controlHandshake := some event }) id))
            Task.EAsync.ofAsync (Task.Async.ofIO (p.markControl))
            p.maybeSettle

/-- Record that the fault connection ended without a handshake and settle once
both connections are complete. -/
private def TlsFailurePeer.finishFaultAbsent (p : TlsFailurePeer) (id : Nat) :
    Task.EAsync IO.Error Unit := do
  Task.EAsync.ofAsync (Task.Async.ofIO
    (p.recordEvent (fun trace event => { trace with faultAbsent := some event }) id))
  Task.EAsync.ofAsync (Task.Async.ofIO (p.markFault))
  p.maybeSettle

/-- Read and discard bytes on a front socket until it ends, keeping it referenced
after the fault's recorded outcome. -/
private partial def drainFront (hooks : Runtime.Hooks) (front : Runtime.Conn) :
    Task.EAsync IO.Error Unit := do
  match ← (capture (Runtime.Conn.recv front hooks 65536) :
      Task.EAsync IO.Error (Except IO.Error (Option ByteArray))) with
  | .ok (some _) => drainFront hooks front
  | _ => pure ()

/-- Forward the fault caller's bytes to its child, then record the connection's
end without a handshake: a refused certificate leaves the caller closing first.
Only the caller's end of stream is the expected close; a failed read, relay or
shutdown is a setup failure that names the operation and its context. -/
private partial def TlsFailurePeer.forwardFault (p : TlsFailurePeer) (hooks : Runtime.Hooks)
    (id : Nat) (front backend : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  match ← (capture (Runtime.Conn.recv front hooks 65536) :
      Task.EAsync IO.Error (Except IO.Error (Option ByteArray))) with
  | .ok (some bytes) =>
    match ← (capture (Runtime.Conn.send backend hooks bytes) :
        Task.EAsync IO.Error (Except IO.Error Unit)) with
    | .ok () => p.forwardFault hooks id front backend
    | .error error =>
      p.failSetup s!"the peer could not relay the fault caller's bytes to its TLS child: {error}"
  | .ok none =>
    match ← (capture (Runtime.Conn.shutdown backend hooks) :
        Task.EAsync IO.Error (Except IO.Error Unit)) with
    | .ok () => p.finishFaultAbsent id
    | .error error =>
      p.failSetup s!"the peer could not shut its fault child's socket down after the caller closed: {error}"
  | .error error =>
    p.failSetup s!"the peer could not read the fault caller's socket: {error}"

/-- Read the fault caller's bytes and answer none of them, recording the end.
Only the caller's end of stream records the absent fault; a failed read is a
setup failure that names the operation and its context. -/
private partial def TlsFailurePeer.stallFault (p : TlsFailurePeer) (hooks : Runtime.Hooks)
    (id : Nat) (front : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  match ← (capture (Runtime.Conn.recv front hooks 65536) :
      Task.EAsync IO.Error (Except IO.Error (Option ByteArray))) with
  | .ok (some bytes) => do
    Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
      let s ← get
      set { s with trace := { s.trace with
        faultHelloBytes := s.trace.faultHelloBytes + bytes.size } }))
    p.stallFault hooks id front
  | .ok none => p.finishFaultAbsent id
  | .error error =>
    p.failSetup s!"the peer could not read the stalled fault caller's socket: {error}"

/-- Send `INFO` and the plaintext tail in one buffer, start no child, and record
the send against the fault connection. -/
private def TlsFailurePeer.servePlaintextTail (p : TlsFailurePeer) (hooks : Runtime.Hooks)
    (id : Nat) (front : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  let combined := c2InfoLine ++ p.tail
  match ← (capture (Runtime.Conn.send front hooks combined) :
      Task.EAsync IO.Error (Except IO.Error Unit)) with
  | .error error => p.failSetup s!"the fault connection could not send its plaintext tail: {error}"
  | .ok () => do
    Task.EAsync.ofAsync (Task.Async.ofIO
      (p.recordEvent (fun trace event => { trace with faultInfo := some event }) id))
    Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
      let s ← get
      set { s with trace := { s.trace with
        faultInfoBytes := c2InfoLine, faultSentBytes := combined,
        faultTailBytes := p.tail } }))
    Task.EAsync.ofAsync (Task.Async.ofIO
      (p.recordEvent (fun trace event => { trace with faultAbsent := some event }) id))
    let _ ← Task.MonadAsync.spawn (drainFront hooks front)
    Task.EAsync.ofAsync (Task.Async.ofIO (p.markFault))
    p.maybeSettle

/-- Serve the fault connection according to the peer's `TlsFaultKind`. -/
private def TlsFailurePeer.serveFault (p : TlsFailurePeer) (hooks : Runtime.Hooks)
    (pool : Runtime.BlockingPool) (clock : Runtime.Clock) (id : Nat)
    (front : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  match p.kind with
  | .plaintextTail => p.servePlaintextTail hooks id front
  | .stalledHandshake => do
    Runtime.Conn.send front hooks c2InfoLine
    Task.EAsync.ofAsync (Task.Async.ofIO
      (p.recordEvent (fun trace event => { trace with faultInfo := some event }) id))
    Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
      let s ← get
      set { s with trace := { s.trace with faultInfoBytes := c2InfoLine } }))
    p.stallFault hooks id front
  | .refusedHandshake => do
    Runtime.Conn.send front hooks c2InfoLine
    Task.EAsync.ofAsync (Task.Async.ofIO
      (p.recordEvent (fun trace event => { trace with faultInfo := some event }) id))
    Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
      let s ← get
      set { s with trace := { s.trace with
        faultInfoBytes := c2InfoLine, faultChildStarted := true } }))
    match ← Task.EAsync.ofAsync
        (Task.Async.ofIO (p.startChild p.faultCert p.faultKey false)) with
    | none => c2SettleNow p.settle
    | some child =>
      match ← boundedBlocking pool hooks clock 20000
          "the fault child's announcement read"
          (c2ChildPort child.stdout ByteArray.empty) with
      | none => p.failSetup "the fault child's announcement read did not finish within its bound"
      | some (.error message) => p.failSetup message
      | some (.ok (port, _)) =>
        match ← (capture (liftTransport (LeanIn.Net.Tcp.connectHost "127.0.0.1" port))) with
        | .error error => p.failSetup s!"the peer could not dial its fault child: {error}"
        | .ok client =>
          match ← (capture (liftTransport (LeanIn.Net.Tcp.claim client))) with
          | .error error =>
            p.failSetup s!"the peer's client to its fault child could not be claimed: {error}"
          | .ok backend => do
            let _ ← Task.MonadAsync.spawn
              (relayReport (fun message => p.failSetup s!"connection {id}: {message}")
                (relay hooks backend front))
            p.forwardFault hooks id front backend
  | .truncated => do
    Runtime.Conn.send front hooks c2InfoLine
    Task.EAsync.ofAsync (Task.Async.ofIO
      (p.recordEvent (fun trace event => { trace with faultInfo := some event }) id))
    Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
      let s ← get
      set { s with trace := { s.trace with
        faultInfoBytes := c2InfoLine, faultChildStarted := true } }))
    match ← Task.EAsync.ofAsync
        (Task.Async.ofIO (p.startChild p.controlCert p.controlKey false)) with
    | none => c2SettleNow p.settle
    | some child =>
      match ← boundedBlocking pool hooks clock 20000
          "the fault child's announcement read"
          (c2ChildPort child.stdout ByteArray.empty) with
      | none => p.failSetup "the fault child's announcement read did not finish within its bound"
      | some (.error message) => p.failSetup message
      | some (.ok (port, rest)) =>
        match ← (capture (liftTransport (LeanIn.Net.Tcp.connectHost "127.0.0.1" port))) with
        | .error error => p.failSetup s!"the peer could not dial its fault child: {error}"
        | .ok client =>
          match ← (capture (liftTransport (LeanIn.Net.Tcp.claim client))) with
          | .error error =>
            p.failSetup s!"the peer's client to its fault child could not be claimed: {error}"
          | .ok backend => do
            let ended ← Task.EAsync.ofAsync
              (Task.Async.ofIO (IO.mkRef (none : Option CallerEnd)))
            let _ ← Task.MonadAsync.spawn
              (relayReport (fun message => p.failSetup s!"connection {id}: {message}")
                (relayFront hooks front backend ended))
            let _ ← Task.MonadAsync.spawn
              (relayReport (fun message => p.failSetup s!"connection {id}: {message}")
                (relay hooks backend front))
            match ← boundedBlocking pool hooks clock 20000
                "the fault child's cipher-marker read"
                (c2ReadUntil child.stdout c2MarkerNeedle 262144 rest) with
            | none => p.failSetup "the fault child's marker read did not finish within its bound"
            | some (.error message) => p.failSetup message
            | some (.ok (_, _)) => do
              Task.EAsync.ofAsync (Task.Async.ofIO
                (p.recordEvent (fun trace event => { trace with faultHandshake := some event }) id))
              match ← (capture (Task.EAsync.ofAsync (Task.Async.ofIO child.kill)) :
                  Task.EAsync IO.Error (Except IO.Error Unit)) with
              | .error error => do
                shutdownFrontQuietly hooks front
                p.failSetup s!"the fault connection's child could not be killed after the \
handshake: {error}"
              | .ok () => do
                shutdownFrontQuietly hooks front
                Task.EAsync.ofAsync (Task.Async.ofIO (p.markFault))
                p.maybeSettle

private def TlsFailurePeer.serveConnection (p : TlsFailurePeer) (hooks : Runtime.Hooks)
    (pool : Runtime.BlockingPool) (clock : Runtime.Clock) (id : Nat)
    (front : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  if id == 1 then p.serveControl hooks pool clock id front
  else p.serveFault hooks pool clock id front

/-- Serve exactly two connections — the trusted control and the fault — then stop
accepting and leave both bodies running. -/
partial def TlsFailurePeer.serve (p : TlsFailurePeer) (hooks : Runtime.Hooks)
    (pool : Runtime.BlockingPool) (clock : Runtime.Clock) :
    Task.EAsync IO.Error Unit := do
  let front ← Runtime.Listener.accept p.listener hooks
  let id ← Task.EAsync.ofAsync (Task.Async.ofIO p.nextId)
  let _ ← Task.MonadAsync.spawn
    (reportBodyFailure (fun error => p.failSetup s!"connection {id}: {error}")
      (p.serveConnection hooks pool clock id front))
  if id < 2 then p.serve hooks pool clock

/-! ## Controlled peers for the `CAN5` repeated-close scenario

`CAN5` drives one public channel per carrier and calls `Channel.close` twice on
that same channel. Each peer here owns one loopback listener, accepts exactly
one connection, and records the normal close exchange it observed on that
connection: the caller's orderly end for plain TCP, the received and sent
`close_notify` for direct TLS, and one parsed close-frame request with its reply
for `ws://` and `wss://`. Every event carries the accepted connection's id and
the order the peer learned it; no relation is read from concatenated output. -/

/-- Forward the caller's bytes to a direct-TLS child. The caller's orderly end
is left as it is: the child's write side stays open so it can answer the close. -/
private partial def can5RelayFront (report : String → Task.EAsync IO.Error Unit)
    (hooks : Runtime.Hooks) (id : Nat) (front backend : Runtime.Conn) :
    Task.EAsync IO.Error Unit := do
  match (← (capture (Runtime.Conn.recv front hooks 65536) :
      Task.EAsync IO.Error (Except IO.Error (Option ByteArray)))) with
  | .ok none => pure ()
  | .ok (some bytes) =>
    match (← (capture (Runtime.Conn.send backend hooks bytes) :
        Task.EAsync IO.Error (Except IO.Error Unit))) with
    | .error error =>
      report s!"connection {id}: the peer could not relay the caller's bytes to its TLS child: \
{error}"
    | .ok () => can5RelayFront report hooks id front backend
  | .error error =>
    report s!"connection {id}: the peer could not read the caller's socket: {error}"

/-- Forward a direct-TLS child's bytes to the caller. Once the caller's socket
is gone, keep draining the child so its writes cannot park; any other failure
is the peer's own and is reported as setup. -/
private partial def can5RelayBackend (report : String → Task.EAsync IO.Error Unit)
    (hooks : Runtime.Hooks) (id : Nat) (front backend : Runtime.Conn)
    (frontGone : Bool) : Task.EAsync IO.Error Unit := do
  match (← (capture (Runtime.Conn.recv backend hooks 65536) :
      Task.EAsync IO.Error (Except IO.Error (Option ByteArray)))) with
  | .ok none => pure ()
  | .ok (some bytes) =>
    if frontGone then
      can5RelayBackend report hooks id front backend true
    else
      match (← (capture (Runtime.Conn.send front hooks bytes) :
          Task.EAsync IO.Error (Except IO.Error Unit))) with
      | .ok () => can5RelayBackend report hooks id front backend false
      | .error error =>
        if recognizedCallerClose error then
          can5RelayBackend report hooks id front backend true
        else
          report s!"connection {id}: the peer could not write to the caller's socket: {error}"
  | .error error =>
    report s!"connection {id}: the peer could not read its TLS child's socket: {error}"

/-- Decode one complete masked client frame of `opcode`, or `none` while more
bytes are needed. A fragmented frame, the wrong opcode or an unmasked frame is a
protocol finding rather than data. -/
private def can5ParseClientFrame (opcode : UInt8) (buf : ByteArray) :
    Except String (Option (ByteArray × ByteArray)) := do
  if buf.size < 2 then return none
  let b0 := buf.get! 0
  let b1 := buf.get! 1
  if b0 &&& 0x80 == 0 then throw "the client sent a fragmented frame"
  let actual := b0 &&& 0x0F
  if actual != opcode then throw s!"the client sent opcode {actual}, not {opcode}"
  if b1 &&& 0x80 == 0 then throw "the client's frame was not masked"
  let len7 := b1 &&& 0x7F
  let mut off := 2
  let len : Nat ←
    if len7 < 126 then pure len7.toNat
    else if len7 == 126 then
      if buf.size < 4 then return none
      off := 4
      pure (((buf.get! 2).toNat <<< 8) ||| (buf.get! 3).toNat)
    else
      if buf.size < 10 then return none
      off := 10
      let mut n : Nat := 0
      for i in [0:8] do
        n := (n <<< 8) ||| (buf.get! (2 + i)).toNat
      pure n
  if buf.size < off + 4 + len then return none
  let mask := buf.extract off (off + 4)
  let payload := c2Unmask (buf.extract (off + 4) (off + 4 + len)) mask
  let rest := buf.extract (off + 4 + len) buf.size
  return some (payload, rest)

/-- Read one complete `opcode` frame from a runtime connection. `ok none` is the
connection ending cleanly with no complete frame; an error is malformed input. -/
private partial def can5NextFrame (opcode : UInt8) (conn : Runtime.Conn)
    (hooks : Runtime.Hooks) (acc : ByteArray) (fuel : Nat) :
    Task.EAsync IO.Error (Except String (Option (ByteArray × ByteArray))) := do
  match can5ParseClientFrame opcode acc with
  | .error message => return .error message
  | .ok (some result) => return .ok (some result)
  | .ok none =>
    if fuel == 0 then
      return .error "the client's frame did not complete within its read budget"
    else
      match ← Runtime.Conn.recv conn hooks 65536 with
      | some bytes => can5NextFrame opcode conn hooks (acc.append bytes) (fuel - 1)
      | none => return .ok none

/-- Read one complete `opcode` frame from a child's stdout. -/
private partial def can5ReadFrameHandle (opcode : UInt8) (h : IO.FS.Handle)
    (acc : ByteArray) (fuel : Nat) :
    IO (Except String (ByteArray × ByteArray)) := do
  match can5ParseClientFrame opcode acc with
  | .error message => return .error message
  | .ok (some result) => return .ok result
  | .ok none =>
    if fuel == 0 then
      return .error "the client's frame did not complete within its read budget"
    else
      let chunk ← h.read 1
      if chunk.isEmpty then
        return .error "the child's output ended before a complete WebSocket frame"
      else
        can5ReadFrameHandle opcode h (acc.append chunk) (fuel - 1)

/-- Read a child handle to its end, discarding the bytes. `ok ()` is the bounded
terminal EOF the caller waits for; `error` is the read budget running out while
the child was still producing. -/
private partial def can5DrainToEof (h : IO.FS.Handle) (fuel : Nat) :
    IO (Except String Unit) := do
  if fuel == 0 then
    return .error "the child's output did not end within its read budget"
  else
    let chunk ← h.read 65536
    if chunk.isEmpty then return .ok ()
    else can5DrainToEof h (fuel - 1)

/-- Start one child whose protocol trace goes to `tracePath` and whose
application-data view stays on stdout: default-mode `s_server` with `-trace`,
`-msgfile` and `-naccept 1`. The child serves the sole connection and exits, so
its stdout ending is a bounded terminal event and the trace file is complete
when it arrives. -/
private def can5SpawnTracedChild (cert key tracePath : System.FilePath) :
    IO (IO.Process.Child serverStdio) :=
  IO.Process.spawn {
    cmd := "openssl"
    args := #["s_server", "-accept", "127.0.0.1:0", "-tls1_3",
              "-ciphersuites", "TLS_AES_256_GCM_SHA384",
              "-cert", cert.toString, "-key", key.toString,
              "-trace", "-msgfile", tracePath.toString, "-naccept", "1"]
    stdin := .piped
    stdout := .piped
    stderr := .null }

/-- The direction a child's protocol trace reported for one record block. -/
private inductive TraceDirection where
  | received
  | sent

/-- What one child's protocol trace reported about its sole connection: the
direction-aware `close_notify` alerts and the plaintext bytes of the caller's
application-data records. Orders are the trace's own record positions, so two
events from the same trace are comparable. -/
private structure TraceSummary where
  /-- How many `close_notify` alerts the trace reported in each direction. -/
  receivedCloseNotifies : Nat := 0
  sentCloseNotifies : Nat := 0
  /-- The trace position of each direction's first `close_notify`. -/
  firstReceivedOrder : Option Nat := none
  firstSentOrder : Option Nat := none
  /-- The trace position of the caller's last application-data record. -/
  lastReceivedApplicationOrder : Option Nat := none
  /-- Plaintext bytes of the caller's application-data records. -/
  receivedApplicationBytes : Nat := 0
  /-- Anything the trace reported that one normal close does not: an alert other
  than a warning `close_notify`, or a malformed application record. -/
  anomalies : Array String := #[]

private structure TraceScan where
  summary : TraceSummary := {}
  direction : Option TraceDirection := none
  alertBlock : Bool := false
  blockLength : Option Nat := none
  order : Nat := 0

/-- The level and description of one alert line the child's trace printed. -/
private def traceAlertDescription (line : String) : Option (String × String) :=
  match (line.splitOn "description=").drop 1 with
  | rest :: _ =>
    match rest.splitOn "(" with
    | description :: _ => some ((line.splitOn ", ").head?.getD "", description)
    | [] => none
  | [] => none

private def traceAnomaly (scan : TraceScan) (message : String) : TraceScan :=
  { scan with summary := { scan.summary with
      anomalies := scan.summary.anomalies.push message } }

/-- Fold one line of the child's protocol trace into the scan. Direction comes
from the record block's own header; a bare alert line is attributed only inside
an alert block, and only a warning `close_notify` counts as the normal close. -/
private def scanTraceLine (scan : TraceScan) (raw : String) : TraceScan :=
  let line := raw.trimAscii.toString
  if line.startsWith "Received TLS Record" then
    { scan with direction := some .received, alertBlock := false,
                 blockLength := none, order := scan.order + 1 }
  else if line.startsWith "Sent TLS Record" then
    { scan with direction := some .sent, alertBlock := false,
                 blockLength := none, order := scan.order + 1 }
  else if line.startsWith "Content Type = Alert (21)"
      || line.startsWith "Inner Content Type = Alert (21)" then
    { scan with alertBlock := true }
  else if line.startsWith "Inner Content Type = ApplicationData (23)" then
    match scan.direction, scan.blockLength with
    | some .received, some length =>
      if length < 17 then
        traceAnomaly scan s!"a received application record of {length} bytes is shorter \
than its tag"
      else
        { scan with summary := { scan.summary with
            receivedApplicationBytes := scan.summary.receivedApplicationBytes + (length - 17),
            lastReceivedApplicationOrder := some scan.order } }
    | some .received, none =>
      traceAnomaly scan "a received application record carried no length"
    | _, _ => scan
  else if line.startsWith "Length = " then
    let length := match line.dropPrefix? "Length = " with
      | some digits => digits.toNat?
      | none => none
    { scan with blockLength := length }
  else if line.startsWith "Level=" then
    if !scan.alertBlock then
      traceAnomaly scan "an alert line appeared outside an alert record"
    else
      match traceAlertDescription line with
      | none => traceAnomaly scan s!"an alert line the trace reader could not read: {line}"
      | some (level, description) =>
        if description != "close notify" || level != "Level=warning(1)" then
          traceAnomaly scan s!"an unexpected alert ({level}, {description})"
        else match scan.direction with
          | some .received =>
            { scan with summary := { scan.summary with
                receivedCloseNotifies := scan.summary.receivedCloseNotifies + 1,
                firstReceivedOrder :=
                  match scan.summary.firstReceivedOrder with
                  | some order => some order
                  | none => some scan.order } }
          | some .sent =>
            { scan with summary := { scan.summary with
                sentCloseNotifies := scan.summary.sentCloseNotifies + 1,
                firstSentOrder :=
                  match scan.summary.firstSentOrder with
                  | some order => some order
                  | none => some scan.order } }
          | none => traceAnomaly scan "an alert line appeared outside a record block"
  else scan

/-- Summarize the trace file the child's `-msgfile` wrote. The file holds only
the child's sole connection, because it served one and exited. -/
private def can5TraceSummary (path : System.FilePath) : IO TraceSummary := do
  let text ← IO.FS.readFile path
  return (text.splitOn "\n").foldl scanTraceLine ({} : TraceScan) |>.summary

/-- Read the child's protocol trace, reporting an unreadable file as a setup
error rather than as a close observation. -/
private def can5ReadTraceSummary (path : System.FilePath) :
    IO (Except String TraceSummary) := do
  try
    return .ok (← can5TraceSummary path)
  catch error => return .error (toString error)

/-! ### `CAN5` plain TCP — one accepted connection, one orderly end -/

/-- What the `CAN5` plain-TCP peer observed on its one accepted connection. -/
structure TcpCloseTrace where
  /-- The sole accepted connection. -/
  accepted : Option ConnectionEvent := none
  /-- The caller's orderly end on that connection. -/
  orderlyEnd : Option ConnectionEvent := none

private structure TcpCloseState where
  events : Nat := 0
  trace : TcpCloseTrace := {}
  failure : Option Failure := none

/-- A bound peer for one plain-TCP connection whose orderly end is the close
exchange. -/
structure TcpClosePeer where
  private listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  private state : Std.Mutex TcpCloseState
  private settle : Task.Join Unit
  private settleToken : Task.Cancel

/-- Bind a loopback listener for one plain-TCP connection. -/
def TcpClosePeer.start : IO TcpClosePeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ChannelPeers: the CAN5 TCP listener was bound to an IPv6 address")
  let state ← Std.Mutex.new ({} : TcpCloseState)
  let settle ← (Task.Join.new : IO (Task.Join Unit))
  let settleToken ← (Task.Cancel.new : IO Task.Cancel)
  return { listener, port, state, settle, settleToken }

/-- The peer's trace so far. -/
def TcpClosePeer.trace (p : TcpClosePeer) : IO TcpCloseTrace :=
  p.state.atomically do return (← get).trace

/-- The peer's first setup failure, if any. -/
def TcpClosePeer.failure (p : TcpClosePeer) : IO (Option Failure) :=
  p.state.atomically do return (← get).failure

/-- The peer's settle cell. -/
def TcpClosePeer.settled (p : TcpClosePeer) : IO (Task.Task Unit) :=
  pure ⟨p.settle, p.settleToken⟩

/-- This peer starts no child. -/
def TcpClosePeer.shutdown (_ : TcpClosePeer) : IO Unit := pure ()

private def TcpClosePeer.recordEvent (p : TcpClosePeer)
    (setter : TcpCloseTrace → ConnectionEvent → TcpCloseTrace) (id : Nat) : IO Unit :=
  p.state.atomically do
    let s ← get
    let event : ConnectionEvent := { id, order := s.events }
    set { s with events := s.events + 1, trace := setter s.trace event }

private def TcpClosePeer.failSetup (p : TcpClosePeer) (message : String) :
    Task.EAsync IO.Error Unit := do
  let recorded ← Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
    let s ← get
    if s.failure.isNone then
      set { s with failure := some { cause := .other, message } }
      return true
    else
      return false))
  if recorded then c2SettleNow p.settle else pure ()

private partial def TcpClosePeer.drain (p : TcpClosePeer) (hooks : Runtime.Hooks)
    (id : Nat) (front : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  match (← (capture (Runtime.Conn.recv front hooks 65536) :
      Task.EAsync IO.Error (Except IO.Error (Option ByteArray)))) with
  | .ok (some _) => p.drain hooks id front
  | .ok none => do
    Task.EAsync.ofAsync (Task.Async.ofIO
      (p.recordEvent (fun trace event => { trace with orderlyEnd := some event }) id))
    c2SettleNow p.settle
  | .error error =>
    p.failSetup s!"the peer could not read the caller's socket: {error}"

/-- Accept one connection and read until the caller ends it. -/
partial def TcpClosePeer.serve (p : TcpClosePeer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let front ← Runtime.Listener.accept p.listener hooks
  let id := 1
  Task.EAsync.ofAsync (Task.Async.ofIO
    (p.recordEvent (fun trace event => { trace with accepted := some event }) id))
  p.drain hooks id front

/-! ### `CAN5` direct TLS — one accepted connection, one close-notify exchange -/

/-- What the `CAN5` direct-TLS peer observed on its one accepted connection.
The two `close_notify` events carry the child's trace positions, so their order
is the order the child reported; their counts are what rules a second exchange
out. `terminalEof` is the bounded event that made the trace final. -/
structure TlsCloseTrace where
  /-- The sole accepted connection. -/
  accepted : Option ConnectionEvent := none
  /-- The child's completed `TLS_AES_256_GCM_SHA384` handshake. -/
  handshake : Option ConnectionEvent := none
  /-- The caller's `close_notify` as the child's protocol trace reported it. -/
  receivedCloseNotify : Option ConnectionEvent := none
  /-- The child's answering `close_notify`. -/
  sentCloseNotify : Option ConnectionEvent := none
  /-- How many `close_notify` alerts the trace reported in each direction. -/
  receivedCloseNotifyCount : Nat := 0
  sentCloseNotifyCount : Nat := 0
  /-- Any trace event outside the single normal close exchange. -/
  anomalies : Array String := #[]
  /-- The bounded terminal event: the child's output ended after its sole
  connection. -/
  terminalEof : Option ConnectionEvent := none

private structure TlsCloseState where
  events : Nat := 0
  trace : TlsCloseTrace := {}
  failure : Option Failure := none

/-- A bound peer that greets one direct-TLS connection in plaintext and serves
its TLS through one pinned `openssl s_server` child. -/
structure TlsClosePeer where
  private listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  private cert : System.FilePath
  private key : System.FilePath
  /-- Where the child writes its protocol trace, apart from its stdout. -/
  private tracePath : System.FilePath
  private state : Std.Mutex TlsCloseState
  private settle : Task.Join Unit
  private settleToken : Task.Cancel
  private children : Std.Mutex (Array (IO.Process.Child serverStdio))

/-- Bind a loopback listener for one direct-TLS connection presenting `cert`. -/
def TlsClosePeer.start (cert key : System.FilePath) : IO TlsClosePeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ChannelPeers: the CAN5 TLS listener was bound to an IPv6 address")
  let state ← Std.Mutex.new ({} : TlsCloseState)
  let settle ← (Task.Join.new : IO (Task.Join Unit))
  let settleToken ← (Task.Cancel.new : IO Task.Cancel)
  let children ← Std.Mutex.new (#[] : Array (IO.Process.Child serverStdio))
  let tracePath := System.FilePath.mk (cert.toString ++ ".can5-tls-trace")
  return { listener, port, cert, key, tracePath, state, settle, settleToken, children }

/-- The peer's trace so far. -/
def TlsClosePeer.trace (p : TlsClosePeer) : IO TlsCloseTrace :=
  p.state.atomically do return (← get).trace

/-- The peer's first setup failure, if any. -/
def TlsClosePeer.failure (p : TlsClosePeer) : IO (Option Failure) :=
  p.state.atomically do return (← get).failure

/-- The peer's settle cell. -/
def TlsClosePeer.settled (p : TlsClosePeer) : IO (Task.Task Unit) :=
  pure ⟨p.settle, p.settleToken⟩

/-- Stop every child this peer started. A child that has already exited — the
`-naccept 1` child does after its sole connection — is reaped rather than
signalled, so teardown does not race the child's own exit. -/
def TlsClosePeer.shutdown (p : TlsClosePeer) : IO Unit := do
  let children ← p.children.atomically do
    let cs ← get
    set (#[] : Array (IO.Process.Child serverStdio))
    return cs
  let mut failures : Array String := #[]
  for child in children do
    let exitCode ← (try child.tryWait catch _ => pure none)
    match exitCode with
    | some _ => pure ()
    | none =>
      try child.kill catch error => failures := failures.push (toString error)
  unless failures.isEmpty do
    throw (IO.userError
      s!"ChannelPeers: {failures.size} of the CAN5 TLS peer's children could not be killed: \
{failures.toList.foldl (fun acc failure => acc ++ "; " ++ failure) ""}")

private def TlsClosePeer.recordEvent (p : TlsClosePeer)
    (setter : TlsCloseTrace → ConnectionEvent → TlsCloseTrace) (id : Nat) : IO Unit :=
  p.state.atomically do
    let s ← get
    let event : ConnectionEvent := { id, order := s.events }
    set { s with events := s.events + 1, trace := setter s.trace event }

/-- Record the child's direction-aware close observation. The two alert events
carry the trace's own record positions, so their relative order is the order the
child reported and never a re-ordering by this peer. -/
private def TlsClosePeer.recordSummary (p : TlsClosePeer) (id : Nat)
    (summary : TraceSummary) : IO Unit :=
  p.state.atomically do
    let s ← get
    let event (position : Option Nat) : Option ConnectionEvent :=
      position.map fun position => ({ id, order := position } : ConnectionEvent)
    set { s with events := s.events + 2,
                 trace := { s.trace with
                   receivedCloseNotify := event summary.firstReceivedOrder
                   sentCloseNotify := event summary.firstSentOrder
                   receivedCloseNotifyCount := summary.receivedCloseNotifies
                   sentCloseNotifyCount := summary.sentCloseNotifies
                   anomalies := summary.anomalies } }

private def TlsClosePeer.failSetup (p : TlsClosePeer) (message : String) :
    Task.EAsync IO.Error Unit := do
  let recorded ← Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
    let s ← get
    if s.failure.isNone then
      set { s with failure := some { cause := .other, message } }
      return true
    else
      return false))
  if recorded then c2SettleNow p.settle else pure ()

/-- Start the traced child that serves this peer's sole connection. Its
protocol trace goes to `tracePath`; its stdout stays the decrypted-data view. -/
private def TlsClosePeer.startChild (p : TlsClosePeer) :
    IO (Option (IO.Process.Child serverStdio)) := do
  try
    let child ← can5SpawnTracedChild p.cert p.key p.tracePath
    p.children.atomically do set ((← get).push child)
    return some child
  catch error => do
    let _ ← p.state.atomically do
      let s ← get
      if s.failure.isNone then
        set { s with failure := some { cause := .other, message :=
          s!"the peer could not start its TLS child: {error}" } }
        return true
      else
        return false
    return none

/-- Greet one connection in plaintext, serve its TLS through one traced child,
and record the close-notify exchange the child reported. The child serves one
connection and exits, so reading the summary only after its stdout has ended
means the trace is complete: the exchange is learned from the child's own
direction-aware trace, never from its status text and never from a kill. -/
partial def TlsClosePeer.serve (p : TlsClosePeer) (hooks : Runtime.Hooks)
    (pool : Runtime.BlockingPool) (clock : Runtime.Clock) :
    Task.EAsync IO.Error Unit := do
  let front ← Runtime.Listener.accept p.listener hooks
  let id := 1
  Task.EAsync.ofAsync (Task.Async.ofIO
    (p.recordEvent (fun trace event => { trace with accepted := some event }) id))
  match (← (capture (Runtime.Conn.send front hooks c2InfoLine) :
      Task.EAsync IO.Error (Except IO.Error Unit))) with
  | .error error => p.failSetup s!"the peer could not send its plaintext INFO: {error}"
  | .ok () =>
    match ← Task.EAsync.ofAsync (Task.Async.ofIO p.startChild) with
    | none => c2SettleNow p.settle
    | some child =>
      match ← boundedBlocking pool hooks clock 20000
          "the CAN5 TLS child's announcement read"
          (c2ChildPort child.stdout ByteArray.empty) with
      | none =>
        p.failSetup "the TLS child's announcement read did not finish within its bound"
      | some (.error message) => p.failSetup message
      | some (.ok (port, rest)) =>
        match (← (capture (liftTransport (LeanIn.Net.Tcp.connectHost "127.0.0.1" port)) :
            Task.EAsync IO.Error (Except IO.Error LeanIn.Net.Tcp.Client))) with
        | .error error => p.failSetup s!"the peer could not dial its TLS child: {error}"
        | .ok client =>
          match (← (capture (liftTransport (LeanIn.Net.Tcp.claim client)) :
              Task.EAsync IO.Error (Except IO.Error Runtime.Conn))) with
          | .error error =>
            p.failSetup s!"the peer's client to the TLS child could not be claimed: {error}"
          | .ok backend => do
            let report : String → Task.EAsync IO.Error Unit := fun message =>
              p.failSetup s!"connection {id}: {message}"
            let reportBody : IO.Error → Task.EAsync IO.Error Unit := fun error =>
              p.failSetup s!"connection {id}: {error}"
            let _ ← Task.MonadAsync.spawn
              (reportBodyFailure reportBody (can5RelayFront report hooks id front backend))
            let _ ← Task.MonadAsync.spawn
              (reportBodyFailure reportBody (can5RelayBackend report hooks id front backend false))
            match ← boundedBlocking pool hooks clock 20000
                "the CAN5 TLS child's cipher-marker read"
                (c2ReadUntil child.stdout c2MarkerNeedle 262144 rest) with
            | none =>
              p.failSetup "the TLS child's cipher-marker read did not finish within its bound"
            | some (.error message) => p.failSetup message
            | some (.ok (_, _)) => do
              Task.EAsync.ofAsync (Task.Async.ofIO
                (p.recordEvent (fun trace event => { trace with handshake := some event }) id))
              match ← boundedBlocking pool hooks clock 20000
                  "the CAN5 TLS child's bounded terminal EOF"
                  (can5DrainToEof child.stdout 4096) with
              | none =>
                p.failSetup "the TLS child did not reach its bounded terminal EOF"
              | some (.error message) => p.failSetup message
              | some (.ok ()) => do
                Task.EAsync.ofAsync (Task.Async.ofIO
                  (p.recordEvent (fun trace event => { trace with terminalEof := some event }) id))
                match ← Task.EAsync.ofAsync
                    (Task.Async.ofIO (can5ReadTraceSummary p.tracePath)) with
                | .error message =>
                  p.failSetup
                    s!"the TLS peer could not read its child's protocol trace: {message}"
                | .ok summary => do
                  Task.EAsync.ofAsync (Task.Async.ofIO (p.recordSummary id summary))
                  c2SettleNow p.settle

/-! ### `CAN5` plain WebSocket — one Upgrade and one close-frame exchange -/

/-- What the `CAN5` plain-WebSocket peer observed on its one accepted
connection. -/
structure WsCloseTrace where
  /-- The sole accepted connection. -/
  accepted : Option ConnectionEvent := none
  /-- The parsed Upgrade request. -/
  upgrade : Option ConnectionEvent := none
  /-- The `101` response the peer sent. -/
  upgradeResponse : Option ConnectionEvent := none
  /-- The client's close-frame request. -/
  closeRequest : Option ConnectionEvent := none
  /-- The peer's close-frame reply. -/
  closeReply : Option ConnectionEvent := none
  /-- A second close-frame request, recorded only if one arrives. -/
  extraCloseRequest : Option ConnectionEvent := none

private structure WsCloseState where
  events : Nat := 0
  trace : WsCloseTrace := {}
  failure : Option Failure := none

/-- A bound peer for one plain-WebSocket connection. -/
structure WsClosePeer where
  private listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  /-- The accept-key derivation the peer answers the Upgrade with. -/
  private acceptKey : String → String
  private state : Std.Mutex WsCloseState
  private settle : Task.Join Unit
  private settleToken : Task.Cancel

/-- Bind a loopback listener for one plain-WebSocket connection. -/
def WsClosePeer.start (acceptKey : String → String) : IO WsClosePeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ChannelPeers: the CAN5 WS listener was bound to an IPv6 address")
  let state ← Std.Mutex.new ({} : WsCloseState)
  let settle ← (Task.Join.new : IO (Task.Join Unit))
  let settleToken ← (Task.Cancel.new : IO Task.Cancel)
  return { listener, port, acceptKey, state, settle, settleToken }

/-- The peer's trace so far. -/
def WsClosePeer.trace (p : WsClosePeer) : IO WsCloseTrace :=
  p.state.atomically do return (← get).trace

/-- The peer's first setup failure, if any. -/
def WsClosePeer.failure (p : WsClosePeer) : IO (Option Failure) :=
  p.state.atomically do return (← get).failure

/-- The peer's settle cell. -/
def WsClosePeer.settled (p : WsClosePeer) : IO (Task.Task Unit) :=
  pure ⟨p.settle, p.settleToken⟩

/-- This peer starts no child. -/
def WsClosePeer.shutdown (_ : WsClosePeer) : IO Unit := pure ()

private def WsClosePeer.recordEvent (p : WsClosePeer)
    (setter : WsCloseTrace → ConnectionEvent → WsCloseTrace) (id : Nat) : IO Unit :=
  p.state.atomically do
    let s ← get
    let event : ConnectionEvent := { id, order := s.events }
    set { s with events := s.events + 1, trace := setter s.trace event }

private def WsClosePeer.failSetup (p : WsClosePeer) (message : String) :
    Task.EAsync IO.Error Unit := do
  let recorded ← Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
    let s ← get
    if s.failure.isNone then
      set { s with failure := some { cause := .other, message } }
      return true
    else
      return false))
  if recorded then c2SettleNow p.settle else pure ()

/-- After the reply, consume buffered and later frames until the connection ends.
Every further close frame is recorded as an extra request and answered, so a
second exchange cannot pass as one. -/
private partial def WsClosePeer.awaitNoFurtherFrame (p : WsClosePeer)
    (hooks : Runtime.Hooks) (id : Nat) (front : Runtime.Conn) (buffer : ByteArray) :
    Task.EAsync IO.Error Unit := do
  match ← can5NextFrame 0x8 front hooks buffer 256 with
  | .error message => p.failSetup message
  | .ok none => c2SettleNow p.settle
  | .ok (some (payload, rest)) => do
    Task.EAsync.ofAsync (Task.Async.ofIO
      (p.recordEvent (fun trace event => { trace with extraCloseRequest := some event }) id))
    match (← (capture (Runtime.Conn.send front hooks (c2EncodeServerFrame 0x8 payload)) :
        Task.EAsync IO.Error (Except IO.Error Unit))) with
    | .error error => p.failSetup s!"the peer could not answer the extra close frame: {error}"
    | .ok () => p.awaitNoFurtherFrame hooks id front rest

/-- Accept one connection, complete one Upgrade, read the client's close frame,
and answer it. The connection's end, not a clock value, is the final event. -/
partial def WsClosePeer.serve (p : WsClosePeer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let front ← Runtime.Listener.accept p.listener hooks
  let id := 1
  Task.EAsync.ofAsync (Task.Async.ofIO
    (p.recordEvent (fun trace event => { trace with accepted := some event }) id))
  match ← readFrontUpgrade hooks front ByteArray.empty 16 with
  | .error message => p.failSetup message
  | .ok head =>
    Task.EAsync.ofAsync (Task.Async.ofIO
      (p.recordEvent (fun trace event => { trace with upgrade := some event }) id))
    match head.header? "sec-websocket-key" with
    | none => p.failSetup "the Upgrade request carried no Sec-WebSocket-Key"
    | some key =>
      match (← (capture (Runtime.Conn.send front hooks (wss101 p.acceptKey key).toUTF8) :
          Task.EAsync IO.Error (Except IO.Error Unit))) with
      | .error error => p.failSetup s!"the peer could not send its 101 response: {error}"
      | .ok () => do
        Task.EAsync.ofAsync (Task.Async.ofIO
          (p.recordEvent (fun trace event => { trace with upgradeResponse := some event }) id))
        match ← can5NextFrame 0x8 front hooks ByteArray.empty 256 with
        | .error message => p.failSetup message
        | .ok none => c2SettleNow p.settle
        | .ok (some (payload, rest)) => do
          Task.EAsync.ofAsync (Task.Async.ofIO
            (p.recordEvent (fun trace event => { trace with closeRequest := some event }) id))
          match (← (capture (Runtime.Conn.send front hooks (c2EncodeServerFrame 0x8 payload)) :
              Task.EAsync IO.Error (Except IO.Error Unit))) with
          | .error error => p.failSetup s!"the peer could not answer the close frame: {error}"
          | .ok () => do
            Task.EAsync.ofAsync (Task.Async.ofIO
              (p.recordEvent (fun trace event => { trace with closeReply := some event }) id))
            p.awaitNoFurtherFrame hooks id front rest

/-! ### `CAN5` secure WebSocket — one Upgrade and one close-frame exchange -/

/-- What the `CAN5` secure-WebSocket peer observed on its one accepted
connection. The close-frame exchange comes from the decrypted stream; the
`close_notify` pair and the caller's plaintext application bytes come from the
child's separate, direction-aware protocol trace, so a second close frame would
show up as application bytes the single parsed frame does not account for. -/
structure WssCloseTrace where
  /-- The sole accepted connection. -/
  accepted : Option ConnectionEvent := none
  /-- The child's completed handshake. -/
  handshake : Option ConnectionEvent := none
  /-- The parsed Upgrade request. -/
  upgrade : Option ConnectionEvent := none
  /-- The `101` response the peer sent. -/
  upgradeResponse : Option ConnectionEvent := none
  /-- The client's close-frame request. -/
  closeRequest : Option ConnectionEvent := none
  /-- The peer's close-frame reply. -/
  closeReply : Option ConnectionEvent := none
  /-- Plaintext bytes of the Upgrade request the peer parsed. -/
  upgradeBytes : Nat := 0
  /-- Encoded bytes of the caller's masked close frame, header and mask included. -/
  closeRequestBytes : Nat := 0
  /-- The caller's `close_notify` as the child's protocol trace reported it. -/
  receivedCloseNotify : Option ConnectionEvent := none
  /-- The child's answering `close_notify`. -/
  sentCloseNotify : Option ConnectionEvent := none
  /-- How many `close_notify` alerts the trace reported in each direction. -/
  receivedCloseNotifyCount : Nat := 0
  sentCloseNotifyCount : Nat := 0
  /-- Whether the caller's `close_notify` follows its last application record. -/
  closeNotifyFollowsApplication : Bool := false
  /-- Plaintext application bytes the trace attributes to the caller. -/
  callerApplicationBytes : Nat := 0
  /-- Any trace event outside the single normal close exchange. -/
  anomalies : Array String := #[]
  /-- The bounded terminal event: the child's output ended after its sole
  connection. -/
  terminalEof : Option ConnectionEvent := none

private structure WssCloseState where
  events : Nat := 0
  trace : WssCloseTrace := {}
  failure : Option Failure := none

/-- A bound peer for one secure-WebSocket connection. -/
structure WssClosePeer where
  private listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  private cert : System.FilePath
  private key : System.FilePath
  /-- Where the child writes its protocol trace, apart from its stdout. -/
  private tracePath : System.FilePath
  /-- The accept-key derivation the peer answers the Upgrade with. -/
  private acceptKey : String → String
  private state : Std.Mutex WssCloseState
  private settle : Task.Join Unit
  private settleToken : Task.Cancel
  private children : Std.Mutex (Array (IO.Process.Child serverStdio))

/-- Bind a loopback listener for one secure-WebSocket connection. -/
def WssClosePeer.start (cert key : System.FilePath) (acceptKey : String → String) :
    IO WssClosePeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ChannelPeers: the CAN5 WSS listener was bound to an IPv6 address")
  let state ← Std.Mutex.new ({} : WssCloseState)
  let settle ← (Task.Join.new : IO (Task.Join Unit))
  let settleToken ← (Task.Cancel.new : IO Task.Cancel)
  let children ← Std.Mutex.new (#[] : Array (IO.Process.Child serverStdio))
  let tracePath := System.FilePath.mk (cert.toString ++ ".can5-wss-trace")
  return { listener, port, cert, key, tracePath, acceptKey, state, settle, settleToken, children }

/-- The peer's trace so far. -/
def WssClosePeer.trace (p : WssClosePeer) : IO WssCloseTrace :=
  p.state.atomically do return (← get).trace

/-- The peer's first setup failure, if any. -/
def WssClosePeer.failure (p : WssClosePeer) : IO (Option Failure) :=
  p.state.atomically do return (← get).failure

/-- The peer's settle cell. -/
def WssClosePeer.settled (p : WssClosePeer) : IO (Task.Task Unit) :=
  pure ⟨p.settle, p.settleToken⟩

/-- Stop every child this peer started. A child that has already exited — the
`-naccept 1` child does after its sole connection — is reaped rather than
signalled, so teardown does not race the child's own exit. -/
def WssClosePeer.shutdown (p : WssClosePeer) : IO Unit := do
  let children ← p.children.atomically do
    let cs ← get
    set (#[] : Array (IO.Process.Child serverStdio))
    return cs
  let mut failures : Array String := #[]
  for child in children do
    let exitCode ← (try child.tryWait catch _ => pure none)
    match exitCode with
    | some _ => pure ()
    | none =>
      try child.kill catch error => failures := failures.push (toString error)
  unless failures.isEmpty do
    throw (IO.userError
      s!"ChannelPeers: {failures.size} of the CAN5 WSS peer's children could not be killed: \
{failures.toList.foldl (fun acc failure => acc ++ "; " ++ failure) ""}")

private def WssClosePeer.recordEvent (p : WssClosePeer)
    (setter : WssCloseTrace → ConnectionEvent → WssCloseTrace) (id : Nat) : IO Unit :=
  p.state.atomically do
    let s ← get
    let event : ConnectionEvent := { id, order := s.events }
    set { s with events := s.events + 1, trace := setter s.trace event }

/-- Record the child's direction-aware close observation and the caller's
application-byte total. The alert events carry the trace's own record positions,
so their relative order is the order the child reported. -/
private def WssClosePeer.recordSummary (p : WssClosePeer) (id : Nat)
    (summary : TraceSummary) : IO Unit :=
  p.state.atomically do
    let s ← get
    let event (position : Option Nat) : Option ConnectionEvent :=
      position.map fun position => ({ id, order := position } : ConnectionEvent)
    let follows :=
      match summary.firstReceivedOrder, summary.lastReceivedApplicationOrder with
      | some alert, some application => decide (application < alert)
      | some _, none => true
      | none, _ => false
    set { s with events := s.events + 2,
                 trace := { s.trace with
                   receivedCloseNotify := event summary.firstReceivedOrder
                   sentCloseNotify := event summary.firstSentOrder
                   receivedCloseNotifyCount := summary.receivedCloseNotifies
                   sentCloseNotifyCount := summary.sentCloseNotifies
                   closeNotifyFollowsApplication := follows
                   callerApplicationBytes := summary.receivedApplicationBytes
                   anomalies := summary.anomalies } }

private def WssClosePeer.failSetup (p : WssClosePeer) (message : String) :
    Task.EAsync IO.Error Unit := do
  let recorded ← Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
    let s ← get
    if s.failure.isNone then
      set { s with failure := some { cause := .other, message } }
      return true
    else
      return false))
  if recorded then c2SettleNow p.settle else pure ()

/-- Start the traced child that serves this peer's sole connection. Its
protocol trace goes to `tracePath`; stdout stays the decrypted-data view. -/
private def WssClosePeer.startChild (p : WssClosePeer) :
    IO (Option (IO.Process.Child serverStdio)) := do
  try
    let child ← can5SpawnTracedChild p.cert p.key p.tracePath
    p.children.atomically do set ((← get).push child)
    return some child
  catch error => do
    let _ ← p.state.atomically do
      let s ← get
      if s.failure.isNone then
        set { s with failure := some { cause := .other, message :=
          s!"the peer could not start its TLS child: {error}" } }
        return true
      else
        return false
    return none

/-- Accept one connection, complete verified TLS and one Upgrade, read the
client's close frame, and write its answer through the child. -/
partial def WssClosePeer.serve (p : WssClosePeer) (hooks : Runtime.Hooks)
    (pool : Runtime.BlockingPool) (clock : Runtime.Clock) :
    Task.EAsync IO.Error Unit := do
  let front ← Runtime.Listener.accept p.listener hooks
  let id := 1
  Task.EAsync.ofAsync (Task.Async.ofIO
    (p.recordEvent (fun trace event => { trace with accepted := some event }) id))
  match ← Task.EAsync.ofAsync (Task.Async.ofIO p.startChild) with
  | none => c2SettleNow p.settle
  | some child =>
    match ← boundedBlocking pool hooks clock 20000
        "the CAN5 WSS child's announcement read"
        (c2ChildPort child.stdout ByteArray.empty) with
    | none => p.failSetup "the WSS child's announcement read did not finish within its bound"
    | some (.error message) => p.failSetup message
    | some (.ok (port, rest)) =>
      match (← (capture (liftTransport (LeanIn.Net.Tcp.connectHost "127.0.0.1" port)) :
          Task.EAsync IO.Error (Except IO.Error LeanIn.Net.Tcp.Client))) with
      | .error error => p.failSetup s!"the peer could not dial its TLS child: {error}"
      | .ok client =>
        match (← (capture (liftTransport (LeanIn.Net.Tcp.claim client)) :
            Task.EAsync IO.Error (Except IO.Error Runtime.Conn))) with
        | .error error =>
          p.failSetup s!"the peer's client to the TLS child could not be claimed: {error}"
        | .ok backend => do
          let ended ← Task.EAsync.ofAsync
            (Task.Async.ofIO (IO.mkRef (none : Option CallerEnd)))
          let _ ← Task.MonadAsync.spawn
            (reportBodyFailure (fun message => p.failSetup s!"connection {id}: {message}")
              (relayFront hooks front backend ended))
          let _ ← Task.MonadAsync.spawn
            (reportBodyFailure (fun message => p.failSetup s!"connection {id}: {message}")
              (relay hooks backend front))
          match ← boundedBlocking pool hooks clock 20000
              "the CAN5 WSS child's cipher-marker read"
              (c2ReadUntil child.stdout c2MarkerNeedle 262144 rest) with
          | none => p.failSetup "the WSS marker read did not finish within its bound"
          | some (.error message) => p.failSetup message
          | some (.ok (_, rest1)) => do
            Task.EAsync.ofAsync (Task.Async.ofIO
              (p.recordEvent (fun trace event => { trace with handshake := some event }) id))
            match ← boundedBlocking pool hooks clock 20000
                "the CAN5 WSS child's banner read"
                (c2ReadUntil child.stdout c2BannerNeedle 262144 rest1) with
            | none => p.failSetup "the WSS banner read did not finish within its bound"
            | some (.error message) => p.failSetup message
            | some (.ok (_, rest2)) =>
              match ← boundedBlocking pool hooks clock 20000
                  "the CAN5 WSS child's upgrade-head read"
                  (c2ReadHeadHandle child.stdout rest2 256) with
              | none => p.failSetup "the WSS upgrade-head read did not finish within its bound"
              | some (.error message) => p.failSetup message
              | some (.ok (headBytes, rest3)) =>
                match Http.H1.parseRequestHead upgradeRequestHeadLimits headBytes with
                | .error .headIncomplete => p.failSetup "the decrypted Upgrade head was incomplete"
                | .error error =>
                  p.failSetup s!"the decrypted Upgrade head did not parse: {repr error}"
                | .ok (head, _) =>
                  Task.EAsync.ofAsync (Task.Async.ofIO
                    (p.recordEvent (fun trace event =>
                      { trace with upgrade := some event, upgradeBytes := headBytes.size }) id))
                  match head.header? "sec-websocket-key" with
                  | none => p.failSetup "the Upgrade request carried no Sec-WebSocket-Key"
                  | some key =>
                    match ← Task.EAsync.ofAsync (Task.Async.ofIO
                        (writeChild101 child p.acceptKey key)) with
                    | .error message => p.failSetup message
                    | .ok () => do
                      Task.EAsync.ofAsync (Task.Async.ofIO
                        (p.recordEvent (fun trace event =>
                          { trace with upgradeResponse := some event }) id))
                      match ← boundedBlocking pool hooks clock 20000
                          "the CAN5 WSS child's close-frame read"
                          (can5ReadFrameHandle 0x8 child.stdout rest3 256) with
                      | none =>
                        p.failSetup
                          "the CAN5 WSS child's close-frame read did not finish within its bound"
                      | some (.error message) => p.failSetup message
                      | some (.ok (payload, _)) => do
                        if payload.size > 125 then
                          p.failSetup "the close frame carried more than a control payload"
                        else do
                          Task.EAsync.ofAsync (Task.Async.ofIO
                            (p.recordEvent (fun trace event =>
                              { trace with closeRequest := some event,
                                           closeRequestBytes := payload.size + 6 }) id))
                          match ← Task.EAsync.ofAsync (Task.Async.ofIO
                              (c2WriteChild child (c2EncodeServerFrame 0x8 payload))) with
                          | .error message => p.failSetup message
                          | .ok () => do
                            Task.EAsync.ofAsync (Task.Async.ofIO
                              (p.recordEvent (fun trace event =>
                                { trace with closeReply := some event }) id))
                            match ← boundedBlocking pool hooks clock 20000
                                "the CAN5 WSS child's bounded terminal EOF"
                                (can5DrainToEof child.stdout 4096) with
                            | none =>
                              p.failSetup "the WSS child did not reach its bounded terminal EOF"
                            | some (.error message) => p.failSetup message
                            | some (.ok ()) => do
                              Task.EAsync.ofAsync (Task.Async.ofIO
                                (p.recordEvent (fun trace event =>
                                  { trace with terminalEof := some event }) id))
                              match ← Task.EAsync.ofAsync
                                  (Task.Async.ofIO (can5ReadTraceSummary p.tracePath)) with
                              | .error message =>
                                p.failSetup
                                  s!"the WSS peer could not read its child's protocol trace: \
{message}"
                              | .ok summary => do
                                Task.EAsync.ofAsync (Task.Async.ofIO (p.recordSummary id summary))
                                c2SettleNow p.settle

/-! ## Controlled peers for the cancelable channel reads

Each `LBC1`/`LBC2`/`LBC4` scenario needs a peer that withholds its application
bytes until the scenario itself resolves a release handle at a stated virtual
instant. The peer establishes its carrier, records the exact payload it will
send, and sends nothing before that resolution, so a read that ends earlier
ended on the caller's own stop or deadline and left the payload for the next
public read.

The release is a `Task.Join` cell the scenario resolves through
`Runtime.HarnessClock.schedule`; the peer never waits on a clock of its own. The
one connection the scenario opens is served, and the peer's route body settles
once its payload is recorded so the scenario can read the trace, then keeps the
connection alive until the caller closes it. -/

/-- The carrier a cancelable-read peer serves. -/
inductive CancelRoute where
  /-- A plain TCP connection. -/
  | tcp
  /-- A direct-TLS connection with a plaintext `INFO` preface. -/
  | tls
  /-- A plain WebSocket connection. -/
  | ws
  /-- A verified TLS WebSocket connection. -/
  | wss
  deriving Repr, BEq

/-- What the peer observed, each event bound to the front connection and to the
order the peer learned it. `payloadBytes` is the exact array the peer sent, so a
caller's read is compared with what went on the wire rather than with a retyped
literal. -/
structure CancelTrace where
  /-- The accepted connection. -/
  accepted : Option ConnectionEvent := none
  /-- The plaintext `INFO` line sent on a direct-TLS connection. -/
  infoSent : Option ConnectionEvent := none
  /-- The exact plaintext `INFO` bytes the peer sent. -/
  infoBytes : ByteArray := ByteArray.empty
  /-- A child completed the pinned TLS handshake. -/
  handshake : Option ConnectionEvent := none
  /-- The peer parsed the WebSocket Upgrade request. -/
  upgrade : Option ConnectionEvent := none
  /-- The peer sent the `101` response. -/
  upgradeResponse : Option ConnectionEvent := none
  /-- The peer sent its Ping frame. -/
  pingSent : Option ConnectionEvent := none
  /-- The peer parsed the caller's Pong frame. -/
  pongReceived : Option ConnectionEvent := none
  /-- The exact Ping payload the peer sent. -/
  pingBytes : ByteArray := ByteArray.empty
  /-- The exact Pong payload the peer parsed. -/
  pongBytes : ByteArray := ByteArray.empty
  /-- The peer sent its application payload after the release. -/
  payloadSent : Option ConnectionEvent := none
  /-- The exact application payload the peer sent. -/
  payloadBytes : ByteArray := ByteArray.empty
  deriving BEq

/-- The peer's mutable record: the event ordinal, the trace and the first setup
failure. -/
private structure CancelState where
  events : Nat := 0
  trace : CancelTrace := {}
  failure : Option Failure := none

/-- A bound peer whose single accepted connection withholds its payload until
`releaseCell` is resolved. -/
structure CancelPeer where
  private listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  private route : CancelRoute
  private cert : Option (System.FilePath × System.FilePath)
  /-- The accept-key derivation the peer answers the Upgrade with. -/
  private acceptKey : String → String
  private payload : ByteArray
  /-- The Ping payload the peer sends before withholding its message, when the
  scenario asks for a Ping/Pong exchange. -/
  pingPayload : Option ByteArray
  /-- The release the scenario resolves at its stated virtual instant. -/
  releaseCell : Task.Join Unit
  private releaseToken : Task.Cancel
  private state : Std.Mutex CancelState
  private settle : Task.Join Unit
  private settleToken : Task.Cancel
  private children : Std.Mutex (Array (IO Unit))

/-- Bind a loopback listener for one accepted connection on `route`. A `tls` or
`wss` route needs the certificate and key its child presents. -/
def CancelPeer.start (route : CancelRoute) (cert : Option (System.FilePath × System.FilePath))
    (payload : ByteArray) (ping : Option ByteArray) (acceptKey : String → String) :
    IO CancelPeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ChannelPeers: the cancelable-read listener was bound to an IPv6 address")
  let state ← Std.Mutex.new ({} : CancelState)
  let settle ← (Task.Join.new : IO (Task.Join Unit))
  let settleToken ← (Task.Cancel.new : IO Task.Cancel)
  let releaseCell ← (Task.Join.new : IO (Task.Join Unit))
  let releaseToken ← (Task.Cancel.new : IO Task.Cancel)
  let children ← Std.Mutex.new (#[] : Array (IO Unit))
  return { listener, port, route, cert, acceptKey, payload, pingPayload := ping,
           releaseCell, releaseToken, state, settle, settleToken, children }

/-- The peer's trace so far. -/
def CancelPeer.trace (p : CancelPeer) : IO CancelTrace :=
  p.state.atomically do return (← get).trace

/-- The peer's first setup failure, if any. -/
def CancelPeer.failure (p : CancelPeer) : IO (Option Failure) :=
  p.state.atomically do return (← get).failure

/-- The peer's settle cell, resolved once its payload is recorded or a setup
failure is noticed. -/
def CancelPeer.settled (p : CancelPeer) : IO (Task.Task Unit) :=
  pure ⟨p.settle, p.settleToken⟩

/-- Kill every child this peer started. -/
def CancelPeer.shutdown (p : CancelPeer) : IO Unit := do
  let kills ← p.children.atomically do
    let ks ← get
    set (#[] : Array (IO Unit))
    return ks
  let mut failures : Array String := #[]
  for kill in kills do
    try kill catch error => failures := failures.push (toString error)
  unless failures.isEmpty do
    throw (IO.userError
      s!"ChannelPeers: {failures.size} of the cancelable-read peer's children could not be killed: \
{failures.toList.foldl (fun acc failure => acc ++ "; " ++ failure) ""}")

private def CancelPeer.recordEvent (p : CancelPeer)
    (setter : CancelTrace → ConnectionEvent → CancelTrace) (id : Nat) : IO Unit :=
  p.state.atomically do
    let s ← get
    set { s with events := s.events + 1,
                 trace := setter s.trace { id, order := s.events } }

private def CancelPeer.noteFailure (p : CancelPeer) (message : String) : IO Bool :=
  p.state.atomically do
    let s ← get
    if s.failure.isNone then
      set { s with failure := some { cause := .other, message } }
      return true
    else
      return false

/-- Await the scenario's release of this peer's payload. -/
private def CancelPeer.awaitRelease (p : CancelPeer) : Task.EAsync IO.Error Unit :=
  Task.EAsync.ofAsync (Task.Async.await ⟨p.releaseCell, p.releaseToken⟩)

/-- Run a blocking child-handle operation without a clock: the peer has no bound
of its own to arm, and the scenario's virtual clock must not advance a real
subprocess read to a timeout. -/
private def cancelChildRead {α : Type} (pool : Runtime.BlockingPool) (hooks : Runtime.Hooks)
    (operation : String) (act : IO α) : Task.EAsync IO.Error α := do
  match (← (capture (Runtime.spawnBlockingE pool hooks act) :
      Task.EAsync IO.Error (Except IO.Error α))) with
  | .ok value => pure value
  | .error error => throw (IO.userError s!"{operation}: {error}")

/-- Drain the caller's connection to its end, so the accepted handle outlives
the payload send and the caller's close is read rather than refused. -/
private partial def cancelDrainConn (front : Runtime.Conn) (hooks : Runtime.Hooks)
    (fuel : Nat) : Task.EAsync IO.Error Unit := do
  if fuel == 0 then pure ()
  else
    match (← (capture (Runtime.Conn.recv front hooks 65536) :
        Task.EAsync IO.Error (Except IO.Error (Option ByteArray)))) with
    | .ok none => pure ()
    | .ok (some _) => cancelDrainConn front hooks (fuel - 1)
    | .error _ => pure ()

/-- Start one child for `p` and keep it alive for the peer's lifetime. -/
private def cancelStartChild (p : CancelPeer) : Task.EAsync IO.Error (IO.Process.Child serverStdio) := do
  let some (cert, key) := p.cert
    | throw (IO.userError "the cancelable-read peer needs a certificate for a TLS route")
  let child ← Task.EAsync.ofAsync (Task.Async.ofIO (spawnChildWith cert key))
  Task.EAsync.ofAsync (Task.Async.ofIO
    (p.children.atomically do set ((← get).push child.kill)))
  pure child

/-- Unwrap a child operation's own `Except String` result on the peer's error
channel, naming the operation when the child reported a failure. -/
private def cancelChildStep {α : Type} (pool : Runtime.BlockingPool) (hooks : Runtime.Hooks)
    (operation : String) (act : IO (Except String α)) : Task.EAsync IO.Error α := do
  match (← cancelChildRead pool hooks operation act) with
  | .ok value => pure value
  | .error message => throw (IO.userError s!"{operation}: {message}")

/-- Write one frame to a TLS child's stdin, reporting its failure. -/
private def cancelChildSend (pool : Runtime.BlockingPool) (hooks : Runtime.Hooks)
    (child : IO.Process.Child serverStdio) (bytes : ByteArray) :
    Task.EAsync IO.Error Unit := do
  match (← cancelChildRead pool hooks "the TLS child's frame write"
      (c2WriteChild child bytes)) with
  | .ok () => pure ()
  | .error message => throw (IO.userError message)

/-- Learn the child's address, dial it, and claim the backend connection. -/
private def cancelDialChild (pool : Runtime.BlockingPool) (hooks : Runtime.Hooks)
    (child : IO.Process.Child serverStdio) :
    Task.EAsync IO.Error (Runtime.Conn × ByteArray) := do
  let (port, rest) ← cancelChildStep pool hooks "the TLS child's announcement read"
    (c2ChildPort child.stdout ByteArray.empty)
  let client ← liftTransport (LeanIn.Net.Tcp.connectHost "127.0.0.1" port)
  let backend ← liftTransport (LeanIn.Net.Tcp.claim client)
  pure (backend, rest)

/-- Relay the caller's socket to the child and back. A relay failure is the
peer's setup failure, reported once, never an observation. -/
private def cancelRelays (p : CancelPeer) (hooks : Runtime.Hooks)
    (front backend : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  let ended ← Task.EAsync.ofAsync (Task.Async.ofIO (IO.mkRef (none : Option CallerEnd)))
  let report (error : IO.Error) : Task.EAsync IO.Error Unit := do
    let recorded ← Task.EAsync.ofAsync (Task.Async.ofIO (p.noteFailure (toString error)))
    if recorded then c2SettleNow p.settle
  let _ ← Task.MonadAsync.spawn
    (reportBodyFailure report (relayFront hooks front backend ended))
  let _ ← Task.MonadAsync.spawn
    (reportBodyFailure report (relay hooks backend front))
  pure ()

/-- Read the child's handshake marker and banner, then record the handshake on
`id`. Returns the child-output bytes after the banner. -/
private def cancelHandshake (p : CancelPeer) (pool : Runtime.BlockingPool)
    (hooks : Runtime.Hooks) (child : IO.Process.Child serverStdio) (rest : ByteArray)
    (id : Nat) : Task.EAsync IO.Error ByteArray := do
  let (_, rest1) ← cancelChildStep pool hooks "the TLS child's cipher-marker read"
    (c2ReadUntil child.stdout c2MarkerNeedle 262144 rest)
  let (_, rest2) ← cancelChildStep pool hooks "the TLS child's banner read"
    (c2ReadUntil child.stdout c2BannerNeedle 262144 rest1)
  Task.EAsync.ofAsync (Task.Async.ofIO
    (p.recordEvent (fun trace event => { trace with handshake := some event }) id))
  pure rest2

/-- Send the final application payload: record it, settle, and leave the
connection open for the caller's close. -/
private def cancelSendPayload (p : CancelPeer) (send : Task.EAsync IO.Error Unit)
    (id : Nat) : Task.EAsync IO.Error Unit := do
  send
  Task.EAsync.ofAsync (Task.Async.ofIO
    (p.recordEvent (fun trace event =>
      { trace with payloadSent := some event, payloadBytes := p.payload }) id))
  c2SettleNow p.settle

/-- Serve one plain TCP connection: accept, withhold, release, send, settle. -/
private def CancelPeer.serveTcp (p : CancelPeer) (hooks : Runtime.Hooks) (id : Nat)
    (front : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  p.awaitRelease
  cancelSendPayload p (Runtime.Conn.send front hooks p.payload) id
  cancelDrainConn front hooks 64

/-- Serve one direct-TLS connection: send the plaintext `INFO`, complete the
handshake on the child, withhold, release, send, settle. -/
private def CancelPeer.serveTls (p : CancelPeer) (hooks : Runtime.Hooks)
    (pool : Runtime.BlockingPool) (id : Nat) (front : Runtime.Conn) :
    Task.EAsync IO.Error Unit := do
  match (← (capture (Runtime.Conn.send front hooks c2InfoLine) :
      Task.EAsync IO.Error (Except IO.Error Unit))) with
  | .error error => throw (IO.userError s!"the peer could not send its INFO line: {error}")
  | .ok () =>
    Task.EAsync.ofAsync (Task.Async.ofIO
      (p.recordEvent (fun trace event =>
        { trace with infoSent := some event, infoBytes := c2InfoLine }) id))
  let child ← cancelStartChild p
  let (backend, rest0) ← cancelDialChild pool hooks child
  cancelRelays p hooks front backend
  let _ ← cancelHandshake p pool hooks child rest0 id
  p.awaitRelease
  cancelChildSend pool hooks child p.payload
  cancelSendPayload p (pure ()) id

/-- The one valid `101` for the observed key, sent to the caller's socket. -/
private def cancelSend101 (acceptKey : String → String) (key : String)
    (send : ByteArray → Task.EAsync IO.Error Unit) :
    Task.EAsync IO.Error Unit :=
  send (wss101 acceptKey key).toUTF8

/-- Send a Ping frame to `id` and read the caller's Pong. `none` is the
connection ending before a complete Pong. -/
private def CancelPeer.pingPong (p : CancelPeer) (id : Nat)
    (send : ByteArray → Task.EAsync IO.Error Unit)
    (readPong : Task.EAsync IO.Error (Except String (Option (ByteArray × ByteArray)))) :
    Task.EAsync IO.Error ByteArray := do
  let some ping := p.pingPayload
    | throw (IO.userError "the peer has no Ping payload to send")
  send (c2EncodeServerFrame 0x9 ping)
  Task.EAsync.ofAsync (Task.Async.ofIO
    (p.recordEvent (fun trace event =>
      { trace with pingSent := some event, pingBytes := ping }) id))
  match ← readPong with
  | .error message => throw (IO.userError message)
  | .ok none => throw (IO.userError "the connection ended before the client's Pong")
  | .ok (some (payload, rest)) =>
    Task.EAsync.ofAsync (Task.Async.ofIO
      (p.recordEvent (fun trace event =>
        { trace with pongReceived := some event, pongBytes := payload }) id))
    pure rest

/-- Serve one plain WebSocket connection. -/
private def CancelPeer.serveWs (p : CancelPeer) (hooks : Runtime.Hooks) (id : Nat)
    (front : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  match ← readFrontUpgrade hooks front ByteArray.empty 16 with
  | .error message => throw (IO.userError message)
  | .ok head =>
    Task.EAsync.ofAsync (Task.Async.ofIO
      (p.recordEvent (fun trace event => { trace with upgrade := some event }) id))
    match head.header? "sec-websocket-key" with
    | none => throw (IO.userError "the Upgrade request carried no Sec-WebSocket-Key")
    | some key =>
      cancelSend101 p.acceptKey key (fun bytes => Runtime.Conn.send front hooks bytes)
      Task.EAsync.ofAsync (Task.Async.ofIO
        (p.recordEvent (fun trace event =>
          { trace with upgradeResponse := some event }) id))
      match p.pingPayload with
      | some _ =>
        let _ ← p.pingPong id (fun bytes => Runtime.Conn.send front hooks bytes)
          (can5NextFrame 0xA front hooks ByteArray.empty 256)
      | none => pure ()
      p.awaitRelease
      cancelSendPayload p (Runtime.Conn.send front hooks
        (c2EncodeServerFrame 0x2 p.payload)) id
      match ← can5NextFrame 0x8 front hooks ByteArray.empty 256 with
      | .ok (some (payload, _)) =>
        match (← (capture (Runtime.Conn.send front hooks
            (c2EncodeServerFrame 0x8 payload)) :
          Task.EAsync IO.Error (Except IO.Error Unit))) with
        | .error _ => pure ()
        | .ok () => pure ()
      | _ => pure ()

/-- Serve one verified WebSocket connection over a TLS child. -/
private def CancelPeer.serveWss (p : CancelPeer) (hooks : Runtime.Hooks)
    (pool : Runtime.BlockingPool) (id : Nat) (front : Runtime.Conn) :
    Task.EAsync IO.Error Unit := do
  let child ← cancelStartChild p
  let (backend, rest0) ← cancelDialChild pool hooks child
  cancelRelays p hooks front backend
  let rest2 ← cancelHandshake p pool hooks child rest0 id
  let (headBytes, rest3) ← cancelChildStep pool hooks "the decrypted Upgrade head read"
    (c2ReadHeadHandle child.stdout rest2 256)
  match Http.H1.parseRequestHead upgradeRequestHeadLimits headBytes with
  | .error .headIncomplete => throw (IO.userError "the decrypted Upgrade head was incomplete")
  | .error error =>
    throw (IO.userError s!"the decrypted Upgrade head did not parse: {repr error}")
  | .ok (head, _) =>
    Task.EAsync.ofAsync (Task.Async.ofIO
      (p.recordEvent (fun trace event => { trace with upgrade := some event }) id))
    match head.header? "sec-websocket-key" with
    | none => throw (IO.userError "the Upgrade request carried no Sec-WebSocket-Key")
    | some key =>
      cancelChildSend pool hooks child (wss101 p.acceptKey key).toUTF8
      Task.EAsync.ofAsync (Task.Async.ofIO
        (p.recordEvent (fun trace event =>
          { trace with upgradeResponse := some event }) id))
      let restAfterPong ←
        match p.pingPayload with
        | some _ =>
          let readPong : Task.EAsync IO.Error
              (Except String (Option (ByteArray × ByteArray))) := do
            match (← cancelChildRead pool hooks "the client's Pong frame"
                (can5ReadFrameHandle 0xA child.stdout rest3 256)) with
            | .ok frame => pure (.ok (some frame))
            | .error message => pure (.error message)
          p.pingPong id (fun bytes => cancelChildSend pool hooks child bytes) readPong
        | none => pure rest3
      p.awaitRelease
      cancelChildSend pool hooks child (c2EncodeServerFrame 0x2 p.payload)
      cancelSendPayload p (pure ()) id
      match (← cancelChildRead pool hooks "the client's close frame"
          (can5ReadFrameHandle 0x8 child.stdout restAfterPong 256)) with
      | .ok (payload, _) =>
        match (← cancelChildRead pool hooks "the close reply"
            (c2WriteChild child (c2EncodeServerFrame 0x8 payload))) with
        | _ => pure ()
      | .error _ => pure ()

/-- Serve the one accepted connection according to the peer's route. -/
private def CancelPeer.serveRoute (p : CancelPeer) (hooks : Runtime.Hooks)
    (pool : Runtime.BlockingPool) (id : Nat) (front : Runtime.Conn) :
    Task.EAsync IO.Error Unit :=
  match p.route with
  | .tcp => p.serveTcp hooks id front
  | .tls => p.serveTls hooks pool id front
  | .ws => p.serveWs hooks id front
  | .wss => p.serveWss hooks pool id front

/-- Accept one connection and serve it. A setup failure makes the trace final
with that failure, which the scenario reports rather than reading as data. -/
partial def CancelPeer.serve (p : CancelPeer) (hooks : Runtime.Hooks)
    (pool : Runtime.BlockingPool) : Task.EAsync IO.Error Unit := do
  let front ← Runtime.Listener.accept p.listener hooks
  let id := 1
  Task.EAsync.ofAsync (Task.Async.ofIO
    (p.recordEvent (fun trace event => { trace with accepted := some event }) id))
  match (← (capture (p.serveRoute hooks pool id front) :
      Task.EAsync IO.Error (Except IO.Error Unit))) with
  | .ok () => pure ()
  | .error error =>
    let recorded ← Task.EAsync.ofAsync (Task.Async.ofIO (p.noteFailure (toString error)))
    if recorded then c2SettleNow p.settle

/-! ## `ADM` — a route-aware peer for read-admission scenarios

The read-admission contracts need one accepted connection whose payloads are
released through separate gates and whose terminal event is withheld until the
scenario asks for it. `CancelPeer` withholds exactly one payload and has no
terminal action, so this companion peer reuses its carrier/child helpers and
adds the sequence, terminal and post-error sends the admission scenarios need.
It records every exact payload array before the corresponding send, so a
caller's collected bytes are compared with the peer's own record rather than
with a retyped literal.

The route mappings are the channel's own: TCP and direct TLS return collected
byte chunks, while the WebSocket routes deliver one whole binary message per
public read. A direct-TLS connection sends its plaintext `INFO` first and
relays the caller's socket to one pinned `openssl s_server` child; a verified
WebSocket does the same and runs the Upgrade inside the verified session. -/

/-- The carrier an admission peer serves. -/
inductive AdmissionRoute where
  /-- A plain TCP connection. -/
  | tcp
  /-- A direct-TLS connection with a plaintext `INFO` preface. -/
  | tls
  /-- A plain WebSocket connection. -/
  | ws
  /-- A verified TLS WebSocket connection. -/
  | wss
  deriving Repr, BEq

/-- How an admission peer ends the connection after its gated payloads. -/
inductive AdmissionTerminal where
  /-- Keep the connection open; the caller closes it. -/
  | none
  /-- End the stream cleanly: TCP write-side shutdown, TLS `close_notify`, or
  a WebSocket close frame. -/
  | eof
  /-- Fail the caller's read: TCP reset, TLS truncation, or a WebSocket text
  frame followed by the optional post-error binary message. -/
  | error
  /-- A direct-TLS HTTP responder: the caller's request releases the pinned
  `openssl s_server -www` response, which the child closes with `close_notify`. -/
  | www
  deriving Repr, BEq

private structure AdmissionStep where
  cell : Task.Join Unit
  token : Task.Cancel
  bytes : ByteArray

/-- What the peer observed, each event bound to the one accepted connection and
to the order the peer learned it. `payloads` holds every gated payload's exact
array, in send order, and is recorded before the send. -/
structure AdmissionTrace where
  /-- The accepted connection. -/
  accepted : Option ConnectionEvent := none
  /-- The plaintext `INFO` line sent on a direct-TLS connection. -/
  infoSent : Option ConnectionEvent := none
  /-- The exact plaintext `INFO` bytes the peer sent. -/
  infoBytes : ByteArray := ByteArray.empty
  /-- A child completed the pinned TLS handshake. -/
  handshake : Option ConnectionEvent := none
  /-- The peer parsed the WebSocket Upgrade request. -/
  upgrade : Option ConnectionEvent := none
  /-- The peer sent the `101` response. -/
  upgradeResponse : Option ConnectionEvent := none
  /-- The exact gated payload arrays, in send order. -/
  payloads : Array ByteArray := #[]
  /-- The peer sent its terminal event. -/
  terminal : Option ConnectionEvent := none
  /-- The peer sent the distinct binary message that follows a WebSocket text
  frame. -/
  postErrorSent : Option ConnectionEvent := none
  /-- The exact post-error binary payload the peer sent. -/
  postErrorBytes : ByteArray := ByteArray.empty
  deriving BEq

/-- The peer's mutable record: the event ordinal, the trace and the first setup
failure. -/
private structure AdmissionState where
  events : Nat := 0
  trace : AdmissionTrace := {}
  failure : Option Failure := none

/-- A bound peer whose one accepted connection releases gated payloads and then
performs its configured terminal action when the scenario resolves
`terminalCell`. -/
structure AdmissionPeer where
  private listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  private route : AdmissionRoute
  private cert : Option (System.FilePath × System.FilePath)
  /-- The accept-key derivation the peer answers the Upgrade with. -/
  private acceptKey : String → String
  private steps : Array AdmissionStep
  private terminal : AdmissionTerminal
  private postError : Option ByteArray
  private state : Std.Mutex AdmissionState
  private settle : Task.Join Unit
  private settleToken : Task.Cancel
  private terminalCell : Task.Join Unit
  private terminalToken : Task.Cancel
  private children : Std.Mutex (Array (IO Unit))
  private backend : Std.Mutex (Option Runtime.Conn)

/-- Bind a loopback listener for one accepted connection on `route`. Each array
in `payloads` is one gated payload; the scenario resolves that step's release.
`terminal` is performed only after the scenario resolves the terminal gate, and
`postError` is the binary message a WebSocket error route sends after its text
frame. A `tls` or `wss` route needs the certificate and key its child presents. -/
def AdmissionPeer.start (route : AdmissionRoute)
    (cert : Option (System.FilePath × System.FilePath))
    (payloads : Array ByteArray) (terminal : AdmissionTerminal)
    (postError : Option ByteArray) (acceptKey : String → String) : IO AdmissionPeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "AdmissionPeer: the loopback listener was bound to an IPv6 address")
  let mut steps := #[]
  for bytes in payloads do
    let cell ← (Task.Join.new : IO (Task.Join Unit))
    let token ← (Task.Cancel.new : IO Task.Cancel)
    steps := steps.push { cell, token, bytes }
  let state ← Std.Mutex.new ({} : AdmissionState)
  let settle ← (Task.Join.new : IO (Task.Join Unit))
  let settleToken ← (Task.Cancel.new : IO Task.Cancel)
  let terminalCell ← (Task.Join.new : IO (Task.Join Unit))
  let terminalToken ← (Task.Cancel.new : IO Task.Cancel)
  let children ← Std.Mutex.new (#[] : Array (IO Unit))
  let backend ← Std.Mutex.new (none : Option Runtime.Conn)
  return { listener, port, route, cert, acceptKey, steps, terminal, postError,
           state, settle, settleToken, terminalCell, terminalToken, children, backend }

/-- The peer's trace so far. -/
def AdmissionPeer.trace (p : AdmissionPeer) : IO AdmissionTrace :=
  p.state.atomically do return (← get).trace

/-- The peer's first setup failure, if any. -/
def AdmissionPeer.failure (p : AdmissionPeer) : IO (Option Failure) :=
  p.state.atomically do return (← get).failure

/-- The peer's settle cell, resolved once its gated payloads are recorded or its
terminal action has been performed, and on any setup failure. -/
def AdmissionPeer.settled (p : AdmissionPeer) : IO (Task.Task Unit) :=
  pure ⟨p.settle, p.settleToken⟩

/-- The release cell of gated payload `index`. -/
def AdmissionPeer.releaseCell (p : AdmissionPeer) (index : Nat) : IO (Task.Join Unit) := do
  if h : index < p.steps.size then
    return (p.steps[index]'h).cell
  else
    throw (IO.userError s!"AdmissionPeer: payload step {index} does not exist")

/-- The configured bytes of gated payload `index`, the array the peer records
before sending it. -/
def AdmissionPeer.payloadAt (p : AdmissionPeer) (index : Nat) : IO (Option ByteArray) := do
  if h : index < p.steps.size then
    return some (p.steps[index]'h).bytes
  else
    return none

/-- Release the peer's terminal action. -/
def AdmissionPeer.triggerTerminal (p : AdmissionPeer)
    (push : Task.Item → BaseIO Unit) : IO Unit :=
  Task.Join.resolve p.terminalCell push ()

/-- The number of gated payloads. -/
def AdmissionPeer.stepCount (p : AdmissionPeer) : Nat := p.steps.size

/-- Kill every child this peer started. -/
def AdmissionPeer.shutdown (p : AdmissionPeer) : IO Unit := do
  let kills ← p.children.atomically do
    let ks ← get
    set (#[] : Array (IO Unit))
    return ks
  let mut failures : Array String := #[]
  for kill in kills do
    try kill catch error => failures := failures.push (toString error)
  unless failures.isEmpty do
    throw (IO.userError
      s!"AdmissionPeer: {failures.size} of the peer's children could not be killed: \
{failures.toList.foldl (fun acc failure => acc ++ "; " ++ failure) ""}")

private def AdmissionPeer.recordEvent (p : AdmissionPeer)
    (setter : AdmissionTrace → ConnectionEvent → AdmissionTrace) (id : Nat) : IO Unit :=
  p.state.atomically do
    let s ← get
    set { s with events := s.events + 1,
                 trace := setter s.trace { id, order := s.events } }

private def AdmissionPeer.noteFailure (p : AdmissionPeer) (message : String) : IO Bool :=
  p.state.atomically do
    let s ← get
    if s.failure.isNone then
      set { s with failure := some { cause := .other, message } }
      return true
    else
      return false

private def AdmissionPeer.recordPayload (p : AdmissionPeer) (bytes : ByteArray) : IO Unit :=
  p.state.atomically do
    let s ← get
    set { s with trace := { s.trace with payloads := s.trace.payloads.push bytes } }

private def AdmissionPeer.settleNow (p : AdmissionPeer) : Task.EAsync IO.Error Unit :=
  c2SettleNow p.settle

/-- Await the scenario's terminal release. -/
private def AdmissionPeer.awaitTerminal (p : AdmissionPeer) : Task.EAsync IO.Error Unit :=
  Task.EAsync.ofAsync (Task.Async.await ⟨p.terminalCell, p.terminalToken⟩)

/-- Record the terminal action on the accepted connection. -/
private def AdmissionPeer.recordTerminal (p : AdmissionPeer) (id : Nat) :
    Task.EAsync IO.Error Unit :=
  Task.EAsync.ofAsync (Task.Async.ofIO
    (p.recordEvent (fun trace event => { trace with terminal := some event }) id))

/-- Send every gated payload, recording each exact array before the send. -/
private def AdmissionPeer.runSteps (p : AdmissionPeer)
    (send : ByteArray → Task.EAsync IO.Error Unit) : Task.EAsync IO.Error Unit := do
  for step in p.steps do
    Task.EAsync.ofAsync (Task.Async.await ⟨step.cell, step.token⟩)
    Task.EAsync.ofAsync (Task.Async.ofIO (p.recordPayload step.bytes))
    send step.bytes
  if p.steps.size > 0 then p.settleNow

/-- Settle after the terminal action when there were no gated payloads. -/
private def AdmissionPeer.settleAfterTerminal (p : AdmissionPeer) :
    Task.EAsync IO.Error Unit :=
  if p.steps.size == 0 then p.settleNow else pure ()

/-- Start one child for this peer and keep it alive for the peer's lifetime. -/
private def AdmissionPeer.startChild (p : AdmissionPeer) :
    Task.EAsync IO.Error (IO.Process.Child serverStdio) := do
  let some (cert, key) := p.cert
    | throw (IO.userError "AdmissionPeer: the route needs a certificate for its TLS child")
  let child ← Task.EAsync.ofAsync (Task.Async.ofIO (spawnChildWith cert key))
  Task.EAsync.ofAsync (Task.Async.ofIO
    (p.children.atomically do set ((← get).push child.kill)))
  pure child

/-- Relay the caller's socket to the child and back; a relay failure is setup. -/
private def AdmissionPeer.relays (p : AdmissionPeer) (hooks : Runtime.Hooks)
    (front backend : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  let ended ← Task.EAsync.ofAsync (Task.Async.ofIO (IO.mkRef (none : Option CallerEnd)))
  let report (error : IO.Error) : Task.EAsync IO.Error Unit := do
    let recorded ← Task.EAsync.ofAsync (Task.Async.ofIO (p.noteFailure (toString error)))
    if recorded then p.settleNow
  let _ ← Task.MonadAsync.spawn
    (reportBodyFailure report (relayFront hooks front backend ended))
  let _ ← Task.MonadAsync.spawn
    (reportBodyFailure report (relay hooks backend front))
  pure ()

/-- Read the child's handshake marker and banner, then record the handshake. -/
private def AdmissionPeer.handshake (p : AdmissionPeer) (pool : Runtime.BlockingPool)
    (hooks : Runtime.Hooks) (child : IO.Process.Child serverStdio) (rest : ByteArray)
    (id : Nat) : Task.EAsync IO.Error ByteArray := do
  let (_, rest1) ← cancelChildStep pool hooks "the TLS child's cipher-marker read"
    (c2ReadUntil child.stdout c2MarkerNeedle 262144 rest)
  let (_, rest2) ← cancelChildStep pool hooks "the TLS child's banner read"
    (c2ReadUntil child.stdout c2BannerNeedle 262144 rest1)
  Task.EAsync.ofAsync (Task.Async.ofIO
    (p.recordEvent (fun trace event => { trace with handshake := some event }) id))
  pure rest2

/-- Read until the caller has delivered `need` bytes, or its socket ends. -/
private partial def admissionDrainPrefix (front : Runtime.Conn) (hooks : Runtime.Hooks)
    (need seen : Nat) : Task.EAsync IO.Error Unit := do
  if seen >= need then pure ()
  else
    match (← (capture (Runtime.Conn.recv front hooks 65536) :
        Task.EAsync IO.Error (Except IO.Error (Option ByteArray)))) with
    | .error _ => pure ()
    | .ok none => pure ()
    | .ok (some bytes) => admissionDrainPrefix front hooks need (seen + bytes.size)

/-- Read the caller's WebSocket close frame and answer it, if one arrives. -/
private def admissionAnswerClose (front : Runtime.Conn) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  match ← can5NextFrame 0x8 front hooks ByteArray.empty 256 with
  | .ok (some (payload, _)) =>
    match (← (capture (Runtime.Conn.send front hooks (c2EncodeServerFrame 0x8 payload)) :
        Task.EAsync IO.Error (Except IO.Error Unit))) with
    | .error _ => pure ()
    | .ok () => pure ()
  | _ => pure ()

/-- Answer the caller's close frame on a verified-WebSocket child. -/
private def admissionAnswerCloseChild (pool : Runtime.BlockingPool) (hooks : Runtime.Hooks)
    (child : IO.Process.Child serverStdio) : Task.EAsync IO.Error Unit := do
  match (← cancelChildRead pool hooks "the caller's close frame"
      (can5ReadFrameHandle 0x8 child.stdout ByteArray.empty 256)) with
  | .ok (payload, _) =>
    match (← cancelChildRead pool hooks "the close reply"
        (c2WriteChild child (c2EncodeServerFrame 0x8 payload))) with
    | _ => pure ()
  | _ => pure ()

/-- Serve one plain TCP connection: gated payloads, then the configured
terminal action. -/
private def AdmissionPeer.serveTcp (p : AdmissionPeer) (hooks : Runtime.Hooks) (id : Nat)
    (front : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  p.runSteps (fun bytes => Runtime.Conn.send front hooks bytes)
  match p.terminal with
  | .none => pure ()
  | .www => pure ()
  | .eof =>
    p.awaitTerminal
    match (← (capture (Runtime.Conn.shutdown front hooks) :
        Task.EAsync IO.Error (Except IO.Error Unit))) with
    | .error error =>
      throw (IO.userError s!"the admission peer could not end its stream: {error}")
    | .ok () => pure ()
    p.recordTerminal id
  | .error =>
    p.awaitTerminal
    -- Leave a bounded remainder of the caller's data unread, then close
    -- without a shutdown, so the kernel answers with a reset rather than FIN.
    admissionDrainPrefix front hooks 4096 0
    match (← (capture (Runtime.Io.closeWait front) :
        Task.EAsync IO.Error (Except IO.Error Unit))) with
    | .error error =>
      throw (IO.userError s!"the admission peer could not reset the connection: {error}")
    | .ok () => pure ()
    p.recordTerminal id
  p.settleAfterTerminal
  if p.terminal != .error then cancelDrainConn front hooks 64

/-- Serve one direct-TLS HTTP-responder connection: `INFO`, one pinned
`openssl s_server -www` child, and the caller's request releasing the response
and `close_notify`. The child's `-trace` output supplies the handshake event and
its terminal EOF. -/
private def AdmissionPeer.serveTlsWww (p : AdmissionPeer) (hooks : Runtime.Hooks)
    (pool : Runtime.BlockingPool) (id : Nat) (front : Runtime.Conn) :
    Task.EAsync IO.Error Unit := do
  match (← (capture (Runtime.Conn.send front hooks c2InfoLine) :
      Task.EAsync IO.Error (Except IO.Error Unit))) with
  | .error error =>
    throw (IO.userError s!"the admission peer could not send its INFO line: {error}")
  | .ok () =>
    Task.EAsync.ofAsync (Task.Async.ofIO
      (p.recordEvent (fun trace event =>
        { trace with infoSent := some event, infoBytes := c2InfoLine }) id))
    let some (cert, key) := p.cert
      | throw (IO.userError "AdmissionPeer: the -www route needs a certificate")
    let child ← Task.EAsync.ofAsync (Task.Async.ofIO (spawnChildWww cert key))
    Task.EAsync.ofAsync (Task.Async.ofIO
      (p.children.atomically do set ((← get).push child.kill)))
    let (backend, rest0) ← cancelDialChild pool hooks child
    Task.EAsync.ofAsync (Task.Async.ofIO
      (p.backend.atomically do set (some backend)))
    let ended ← Task.EAsync.ofAsync
      (Task.Async.ofIO (IO.mkRef (none : Option CallerEnd)))
    let reportText (message : String) : Task.EAsync IO.Error Unit := do
      let recorded ← Task.EAsync.ofAsync (Task.Async.ofIO (p.noteFailure message))
      if recorded then p.settleNow
    let reportBody (error : IO.Error) : Task.EAsync IO.Error Unit :=
      reportText (toString error)
    let _ ← Task.MonadAsync.spawn
      (reportBodyFailure reportBody (relayFront hooks front backend ended))
    let _ ← Task.MonadAsync.spawn
      (relayReport reportText (relay hooks backend front))
    match (← cancelChildRead pool hooks "the -www child's handshake trace"
        (readWwwTrace child.stdout 4096 0)) with
    | .error message => throw (IO.userError message)
    | .ok () =>
      Task.EAsync.ofAsync (Task.Async.ofIO
        (p.recordEvent (fun trace event => { trace with handshake := some event }) id))
      -- The child's `-trace` output continues after the handshake; drain it so
      -- the child never blocks on a full stdout pipe.
      let _ ← Task.MonadAsync.spawn
        (cancelChildRead pool hooks "the -www trace drain"
          (can5DrainToEof child.stdout 1000000))
      p.awaitTerminal
      p.recordTerminal id
      p.settleAfterTerminal

/-- Serve one direct-TLS connection: `INFO`, one child, gated application
payloads through the child, then the configured terminal action. -/
private def AdmissionPeer.serveTlsOrdinary (p : AdmissionPeer) (hooks : Runtime.Hooks)
    (pool : Runtime.BlockingPool) (id : Nat) (front : Runtime.Conn) :
    Task.EAsync IO.Error Unit := do
  match (← (capture (Runtime.Conn.send front hooks c2InfoLine) :
      Task.EAsync IO.Error (Except IO.Error Unit))) with
  | .error error =>
    throw (IO.userError s!"the admission peer could not send its INFO line: {error}")
  | .ok () =>
    Task.EAsync.ofAsync (Task.Async.ofIO
      (p.recordEvent (fun trace event =>
        { trace with infoSent := some event, infoBytes := c2InfoLine }) id))
    let child ← p.startChild
    let (backend, rest0) ← cancelDialChild pool hooks child
    Task.EAsync.ofAsync (Task.Async.ofIO
      (p.backend.atomically do set (some backend)))
    p.relays hooks front backend
    let _ ← p.handshake pool hooks child rest0 id
    p.runSteps (fun bytes => cancelChildSend pool hooks child bytes)
    match p.terminal with
    | .none => pure ()
    | .www => pure ()
    | .eof =>
      p.awaitTerminal
      let backend? ← Task.EAsync.ofAsync (Task.Async.ofIO
        (p.backend.atomically do return (← get)))
      match backend? with
      | none => throw (IO.userError "the admission peer has no TLS backend to end")
      | some backend =>
        match (← (capture (Runtime.Conn.shutdown backend hooks) :
            Task.EAsync IO.Error (Except IO.Error Unit))) with
        | .error error =>
          throw (IO.userError s!"the admission peer could not end its TLS stream: {error}")
        | .ok () => pure ()
      p.recordTerminal id
    | .error =>
      p.awaitTerminal
      -- A transport end without `close_notify` is the TLS layer's truncation.
      match (← (capture (Runtime.Conn.shutdown front hooks) :
          Task.EAsync IO.Error (Except IO.Error Unit))) with
      | .error error =>
        throw (IO.userError s!"the admission peer could not truncate the TLS stream: {error}")
      | .ok () => pure ()
      p.recordTerminal id
    p.settleAfterTerminal

/-- Serve one plain WebSocket connection: Upgrade, gated binary messages, then
the configured terminal action. -/
private def AdmissionPeer.serveWs (p : AdmissionPeer) (hooks : Runtime.Hooks) (id : Nat)
    (front : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  match ← readFrontUpgrade hooks front ByteArray.empty 16 with
  | .error message => throw (IO.userError message)
  | .ok head =>
    Task.EAsync.ofAsync (Task.Async.ofIO
      (p.recordEvent (fun trace event => { trace with upgrade := some event }) id))
    match head.header? "sec-websocket-key" with
    | none => throw (IO.userError "the Upgrade request carried no Sec-WebSocket-Key")
    | some key =>
      Runtime.Conn.send front hooks (wss101 p.acceptKey key).toUTF8
      Task.EAsync.ofAsync (Task.Async.ofIO
        (p.recordEvent (fun trace event =>
          { trace with upgradeResponse := some event }) id))
      p.runSteps (fun bytes =>
        Runtime.Conn.send front hooks (c2EncodeServerFrame 0x2 bytes))
      match p.terminal with
      | .none => admissionAnswerClose front hooks
      | .www => pure ()
      | .eof =>
        p.awaitTerminal
        Runtime.Conn.send front hooks (c2EncodeServerFrame 0x8 ByteArray.empty)
        p.recordTerminal id
        p.settleAfterTerminal
        admissionAnswerClose front hooks
      | .error =>
        p.awaitTerminal
        Runtime.Conn.send front hooks (c2EncodeServerFrame 0x1 "L1C text".toUTF8)
        p.recordTerminal id
        match p.postError with
        | some bytes =>
          Runtime.Conn.send front hooks (c2EncodeServerFrame 0x2 bytes)
          Task.EAsync.ofAsync (Task.Async.ofIO
            (p.recordEvent (fun trace event =>
              { trace with postErrorSent := some event, postErrorBytes := bytes }) id))
        | none => pure ()
        p.settleAfterTerminal
        cancelDrainConn front hooks 64

/-- Serve one verified-WebSocket connection: `INFO`, one TLS child, the
Upgrade inside the verified session, gated binary messages, then the configured
terminal action. -/
private def AdmissionPeer.serveWss (p : AdmissionPeer) (hooks : Runtime.Hooks)
    (pool : Runtime.BlockingPool) (id : Nat) (front : Runtime.Conn) :
    Task.EAsync IO.Error Unit := do
  let child ← p.startChild
  let (backend, rest0) ← cancelDialChild pool hooks child
  Task.EAsync.ofAsync (Task.Async.ofIO
    (p.backend.atomically do set (some backend)))
  p.relays hooks front backend
  let rest2 ← p.handshake pool hooks child rest0 id
  let (headBytes, _rest3) ← cancelChildStep pool hooks "the decrypted Upgrade head read"
    (c2ReadHeadHandle child.stdout rest2 256)
  match Http.H1.parseRequestHead upgradeRequestHeadLimits headBytes with
  | .error .headIncomplete => throw (IO.userError "the decrypted Upgrade head was incomplete")
  | .error error =>
    throw (IO.userError s!"the decrypted Upgrade head did not parse: {repr error}")
  | .ok (head, _) =>
    Task.EAsync.ofAsync (Task.Async.ofIO
      (p.recordEvent (fun trace event => { trace with upgrade := some event }) id))
    match head.header? "sec-websocket-key" with
    | none => throw (IO.userError "the decrypted Upgrade carried no Sec-WebSocket-Key")
    | some key =>
      cancelChildSend pool hooks child (wss101 p.acceptKey key).toUTF8
      Task.EAsync.ofAsync (Task.Async.ofIO
        (p.recordEvent (fun trace event =>
          { trace with upgradeResponse := some event }) id))
      p.runSteps (fun bytes =>
        cancelChildSend pool hooks child (c2EncodeServerFrame 0x2 bytes))
      match p.terminal with
      | .none => admissionAnswerCloseChild pool hooks child
      | .www => pure ()
      | .eof =>
        p.awaitTerminal
        cancelChildSend pool hooks child (c2EncodeServerFrame 0x8 ByteArray.empty)
        p.recordTerminal id
        p.settleAfterTerminal
        admissionAnswerCloseChild pool hooks child
      | .error =>
        p.awaitTerminal
        cancelChildSend pool hooks child (c2EncodeServerFrame 0x1 "L1C text".toUTF8)
        p.recordTerminal id
        match p.postError with
        | some bytes =>
          cancelChildSend pool hooks child (c2EncodeServerFrame 0x2 bytes)
          Task.EAsync.ofAsync (Task.Async.ofIO
            (p.recordEvent (fun trace event =>
              { trace with postErrorSent := some event, postErrorBytes := bytes }) id))
        | none => pure ()
        p.settleAfterTerminal

/-- Serve one direct-TLS connection: the HTTP-responder mode when configured,
otherwise the gated-payload mode. -/
private def AdmissionPeer.serveTls (p : AdmissionPeer) (hooks : Runtime.Hooks)
    (pool : Runtime.BlockingPool) (id : Nat) (front : Runtime.Conn) :
    Task.EAsync IO.Error Unit :=
  if p.terminal == .www then p.serveTlsWww hooks pool id front
  else p.serveTlsOrdinary hooks pool id front

/-- Serve the one accepted connection according to the peer's route. -/
private def AdmissionPeer.serveRoute (p : AdmissionPeer) (hooks : Runtime.Hooks)
    (pool : Runtime.BlockingPool) (id : Nat) (front : Runtime.Conn) :
    Task.EAsync IO.Error Unit :=
  match p.route with
  | .tcp => p.serveTcp hooks id front
  | .tls => p.serveTls hooks pool id front
  | .ws => p.serveWs hooks id front
  | .wss => p.serveWss hooks pool id front

/-- Accept one connection and serve it. A setup failure makes the trace final
with that failure, which the scenario reports rather than reading as data. -/
partial def AdmissionPeer.serve (p : AdmissionPeer) (hooks : Runtime.Hooks)
    (pool : Runtime.BlockingPool) : Task.EAsync IO.Error Unit := do
  let front ← Runtime.Listener.accept p.listener hooks
  let id := 1
  Task.EAsync.ofAsync (Task.Async.ofIO
    (p.recordEvent (fun trace event => { trace with accepted := some event }) id))
  match (← (capture (p.serveRoute hooks pool id front) :
      Task.EAsync IO.Error (Except IO.Error Unit))) with
  | .ok () => pure ()
  | .error error =>
    let recorded ← Task.EAsync.ofAsync (Task.Async.ofIO (p.noteFailure (toString error)))
    if recorded then c2SettleNow p.settle

/-! ### `TCP3` — the complete stream one channel's owning carrier wrote -/

/-- What the `TCP3` peer observed on its one accepted connection: every byte it
read before the stream ended. -/
structure C7Trace where
  /-- The accepted connection's ID, `0` before a connection is accepted. -/
  acceptedId : Nat := 0
  /-- The complete byte stream the peer read on that connection. -/
  bytes : ByteArray := ByteArray.empty

private structure C7State where
  trace : C7Trace := {}

/-- A bound `TCP3` peer: it accepts one connection and reads it to the end, so
the observation is that connection's whole stream. A write the caller did not
make on the owning carrier still appears in the record, rather than being left
unread beyond a fixed-length prefix. -/
structure C7Peer where
  private listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  private state : Std.Mutex C7State
  private settle : Task.Join Unit
  private settleToken : Task.Cancel

/-- Bind a loopback listener for the `TCP3` observation. -/
def C7Peer.start : IO C7Peer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ChannelPeers: the TCP3 listener was bound to an IPv6 address")
  let state ← Std.Mutex.new ({} : C7State)
  let settle ← (Task.Join.new : IO (Task.Join Unit))
  let settleToken ← (Task.Cancel.new : IO Task.Cancel)
  return { listener, port, state, settle, settleToken }

/-- The peer's trace so far. -/
def C7Peer.trace (p : C7Peer) : IO C7Trace :=
  p.state.atomically do return (← get).trace

/-- The peer's settle cell: resolved once its read reached the end of the
stream. -/
def C7Peer.settled (p : C7Peer) : IO (Task.Task Unit) :=
  pure ⟨p.settle, p.settleToken⟩

/-- Read the connection to its end, accumulating every chunk. The fuel bound is
a setup guard: a stream longer than it records the bytes read so far, and the
scenario's own equality then fails on that record. -/
private partial def c7RecvAll (conn : Runtime.Conn) (hooks : Runtime.Hooks)
    (acc : ByteArray) (fuel : Nat) : Task.EAsync IO.Error ByteArray := do
  if fuel == 0 then return acc
  else
    match ← Runtime.Conn.recv conn hooks 65536 with
    | some bytes => c7RecvAll conn hooks (acc.append bytes) (fuel - 1)
    | none => return acc

/-- Accept one connection and read it to its end. -/
partial def C7Peer.serve (p : C7Peer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let front ← Runtime.Listener.accept p.listener hooks
  let id := 1
  Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
    let s ← get
    set { s with trace := { s.trace with acceptedId := id } }))
  let bytes ← c7RecvAll front hooks ByteArray.empty 4096
  Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
    let s ← get
    set { s with trace := { s.trace with bytes := bytes } }))
  c2SettleNow p.settle

/-! ## Loopback peers for the WebSocket adapter contracts

The adapter contracts drive the public `Nats.Transport.LeanIn.WebSocket`
entrypoints over real loopback TCP with a scripted RFC 6455 peer. The peer
performs the Upgrade handshake, sends the scripted server frames and parses
every masked client frame into `(fin, opcode, payload)` records. It never
injects a `LeanIn.Net.Transport`; its bytes travel on a real loopback socket.
-/

/-- Which server-side script one adapter peer follows after the Upgrade. -/
inductive WsAdapterScript where
  /-- Send one binary message, then a server Close carrying `closeCode` and
  `closeReason`. -/
  | binaryThenClose (message : ByteArray) (closeCode : Nat) (closeReason : String)
  /-- Send the given server frames, then read client frames until a Close,
  answer that Close, and settle. -/
  | sendThenAnswerClose (frames : Array (UInt8 × ByteArray))
  /-- Send no frames; read client frames until the connection ends, answering
  every Close frame, and settle only on end of stream. -/
  | withholdUntilClose
  /-- Send no frames; read and record every client frame, never answer a Close
  frame, and settle on end of stream. -/
  | withholdClose
  /-- Parse the Upgrade and answer it with `HTTP/1.1 400 Bad Request`. -/
  | rejectUpgrade
  /-- Answer the Upgrade and send a binary frame header announcing `announced`
  payload octets with no payload bytes. -/
  | oversizeMessage (announced : Nat)
  /-- Answer the Upgrade and send one non-final binary frame followed by
  `continuations` empty continuation frames. -/
  | overFragmented (continuations : Nat)

/-- What one adapter peer observed. `sentFrames` records every server frame the
peer wrote after the Upgrade, `clientFrames` every parsed masked client frame
with its FIN bit, opcode and unmasked payload, in arrival order. -/
structure WsAdapterTrace where
  acceptedId : Nat := 0
  requestTarget : String := ""
  upgradeRequested : Bool := false
  upgradeResponded : Bool := false
  upgradeRejected : Bool := false
  sentFrames : Array (UInt8 × ByteArray) := #[]
  sentCloseCode : Option Nat := none
  sentCloseReason : String := ""
  sentClose : Bool := false
  sentOversizeAnnouncement : Nat := 0
  sentFragmentCount : Nat := 0
  clientFrames : Array (Bool × UInt8 × ByteArray) := #[]
  clientCloseCount : Nat := 0
  clientEnded : Bool := false
  closeReplySent : Bool := false

private structure WsAdapterState where
  trace : WsAdapterTrace := {}
  failure : Option Failure := none

/-- A bound peer for one scripted WebSocket adapter scenario. -/
structure WsAdapterPeer where
  private listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  private script : WsAdapterScript
  private acceptKey : String → String
  private state : Std.Mutex WsAdapterState
  private settle : Task.Join Unit
  private settleToken : Task.Cancel

/-- Bind a loopback listener for one scripted adapter peer. -/
def WsAdapterPeer.start (script : WsAdapterScript)
    (acceptKey : String → String) : IO WsAdapterPeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ChannelPeers: the adapter peer listener was bound to an IPv6 address")
  let state ← Std.Mutex.new ({} : WsAdapterState)
  let settle ← (Task.Join.new : IO (Task.Join Unit))
  let settleToken ← (Task.Cancel.new : IO Task.Cancel)
  return { listener, port, script, acceptKey, state, settle, settleToken }

/-- The peer's trace so far. -/
def WsAdapterPeer.trace (p : WsAdapterPeer) : IO WsAdapterTrace :=
  p.state.atomically do return (← get).trace

/-- The peer's first setup failure, if any. -/
def WsAdapterPeer.failure (p : WsAdapterPeer) : IO (Option Failure) :=
  p.state.atomically do return (← get).failure

/-- The peer's settle cell. -/
def WsAdapterPeer.settled (p : WsAdapterPeer) : IO (Task.Task Unit) :=
  pure ⟨p.settle, p.settleToken⟩

/-- This peer starts no child; retire its listener. -/
def WsAdapterPeer.shutdown (p : WsAdapterPeer) : IO Unit := do
  try Runtime.Listener.close p.listener catch _ => pure ()

private def WsAdapterPeer.failSetup (p : WsAdapterPeer) (message : String) :
    Task.EAsync IO.Error Unit := do
  let recorded ← Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
    let s ← get
    if s.failure.isNone then
      set { s with failure := some { cause := .other, message } }
      return true
    else
      return false))
  if recorded then c2SettleNow p.settle else pure ()

private def WsAdapterPeer.recordClientFrame (p : WsAdapterPeer)
    (frame : Bool × UInt8 × ByteArray) : IO Unit :=
  match frame with
  | (fin, opcode, payload) =>
    p.state.atomically do
      let s ← get
      set { s with trace := { s.trace with
        clientFrames := s.trace.clientFrames.push (fin, opcode, payload),
        clientCloseCount := s.trace.clientCloseCount + (if opcode == 0x8 then 1 else 0) } }

private def WsAdapterPeer.recordSentFrame (p : WsAdapterPeer)
    (opcode : UInt8) (payload : ByteArray) : IO Unit :=
  p.state.atomically do
    let s ← get
    set { s with trace := { s.trace with
      sentFrames := s.trace.sentFrames.push (opcode, payload) } }

private def wsAdapterClosePayload (code : Nat) (reason : String) : ByteArray :=
  ((ByteArray.empty.push (UInt8.ofNat (code / 256))).push (UInt8.ofNat (code % 256)))
    ++ reason.toUTF8

/-- Encode one unmasked server frame with an explicit FIN bit. -/
private def wsAdapterFrame (fin : Bool) (opcode : UInt8) (payload : ByteArray) : ByteArray := Id.run do
  let n := payload.size
  let mut out := ByteArray.empty
  let first : UInt8 := (if fin then (0x80 : UInt8) else (0x00 : UInt8)) ||| opcode
  out := out.push first
  if n <= 125 then
    out := out.push n.toUInt8
  else if n <= 65535 then
    out := out.push 126
    out := out.push ((n >>> 8).toUInt8)
    out := out.push n.toUInt8
  else
    out := out.push 127
    for i in [0:8] do
      out := out.push ((n >>> (56 - i * 8)).toUInt8)
  return out.append payload

/-- Encode one server frame header with no payload, for a frame whose announced
length the peer withholds. -/
private def wsAdapterFrameHeader (fin : Bool) (opcode : UInt8) (length : Nat) : ByteArray := Id.run do
  let mut out := ByteArray.empty
  let first : UInt8 := (if fin then (0x80 : UInt8) else (0x00 : UInt8)) ||| opcode
  out := out.push first
  if length <= 125 then
    out := out.push length.toUInt8
  else if length <= 65535 then
    out := out.push 126
    out := out.push ((length >>> 8).toUInt8)
    out := out.push length.toUInt8
  else
    out := out.push 127
    for i in [0:8] do
      out := out.push ((length >>> (56 - i * 8)).toUInt8)
  return out

/-- Decode one complete masked client frame, or `none` while more bytes are
needed. Returns its FIN bit, opcode and unmasked payload with the remaining
bytes. -/
private def wsAdapterParseClientFrame (buf : ByteArray) :
    Except String (Option (((Bool × UInt8 × ByteArray) × ByteArray))) := do
  if buf.size < 2 then return none
  let b0 := buf.get! 0
  let b1 := buf.get! 1
  let fin := b0 &&& 0x80 != 0
  let opcode := b0 &&& 0x0F
  if b1 &&& 0x80 == 0 then throw "the client's frame was not masked"
  let len7 := b1 &&& 0x7F
  let mut off := 2
  let len : Nat ←
    if len7 < 126 then pure len7.toNat
    else if len7 == 126 then
      if buf.size < 4 then return none
      off := 4
      pure (((buf.get! 2).toNat <<< 8) ||| (buf.get! 3).toNat)
    else
      if buf.size < 10 then return none
      off := 10
      let mut n : Nat := 0
      for i in [0:8] do
        n := (n <<< 8) ||| (buf.get! (2 + i)).toNat
      pure n
  if buf.size < off + 4 + len then return none
  let mask := buf.extract off (off + 4)
  let payload := c2Unmask (buf.extract (off + 4) (off + 4 + len)) mask
  let rest := buf.extract (off + 4 + len) buf.size
  return some (((fin, opcode, payload), rest))

/-- Read one complete client frame from a runtime connection. `ok none` is the
connection ending with no complete frame; an error is malformed input. -/
private partial def wsAdapterNextFrame (conn : Runtime.Conn) (hooks : Runtime.Hooks)
    (acc : ByteArray) (fuel : Nat) :
    Task.EAsync IO.Error (Except String (Option (((Bool × UInt8 × ByteArray) × ByteArray)))) := do
  match wsAdapterParseClientFrame acc with
  | .error message => return .error message
  | .ok (some result) => return .ok (some result)
  | .ok none =>
    if fuel == 0 then
      return .error "the client's frame did not complete within its read budget"
    else
      match ← Runtime.Conn.recv conn hooks 65536 with
      | some bytes => wsAdapterNextFrame conn hooks (acc.append bytes) (fuel - 1)
      | none => return .ok none

private def WsAdapterPeer.sendServerFrame (p : WsAdapterPeer) (front : Runtime.Conn)
    (hooks : Runtime.Hooks) (fin : Bool) (opcode : UInt8) (payload : ByteArray) :
    Task.EAsync IO.Error Unit := do
  let bytes := wsAdapterFrame fin opcode payload
  match (← (capture (Runtime.Conn.send front hooks bytes) :
      Task.EAsync IO.Error (Except IO.Error Unit))) with
  | .error error =>
    throw (IO.userError s!"the WebSocket adapter peer could not send its frame: {error}")
  | .ok () => Task.EAsync.ofAsync (Task.Async.ofIO (p.recordSentFrame opcode payload))

/-- Keep the accepted connection open until the client ends it, discarding the
bytes. Used after a scripted response so a client's Close echo has a live peer. -/
private partial def wsAdapterDrainSilent (front : Runtime.Conn) (hooks : Runtime.Hooks)
    (acc : ByteArray) (fuel : Nat) : Task.EAsync IO.Error Unit := do
  if fuel == 0 then pure ()
  else
    match (← (capture (Runtime.Conn.recv front hooks 65536) :
        Task.EAsync IO.Error (Except IO.Error (Option ByteArray)))) with
    | .ok (some bytes) => wsAdapterDrainSilent front hooks (acc.append bytes) (fuel - 1)
    | _ => pure ()

/-- Read client frames until a Close frame arrives, record every frame, answer
the Close with its own payload, settle, and keep the connection open for the
client's release. -/
private partial def wsAdapterAnswerClose (p : WsAdapterPeer) (front : Runtime.Conn)
    (hooks : Runtime.Hooks) (acc : ByteArray) (fuel : Nat) :
    Task.EAsync IO.Error Unit := do
  match ← wsAdapterNextFrame front hooks acc fuel with
  | .error message => p.failSetup message
  | .ok none => p.failSetup "the client's connection ended before its close frame"
  | .ok (some ((fin, opcode, payload), rest)) => do
    Task.EAsync.ofAsync (Task.Async.ofIO (p.recordClientFrame (fin, opcode, payload)))
    if opcode == 0x8 then do
      match (← (capture (Runtime.Conn.send front hooks (c2EncodeServerFrame 0x8 payload)) :
          Task.EAsync IO.Error (Except IO.Error Unit))) with
      | .error error =>
        p.failSetup s!"the adapter peer could not answer the client's close frame: {error}"
      | .ok () => do
        Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
          let s ← get
          set { s with trace := { s.trace with closeReplySent := true } }))
        c2SettleNow p.settle
        let _ ← Task.MonadAsync.spawn (wsAdapterDrainSilent front hooks rest 256)
        pure ()
    else
      wsAdapterAnswerClose p front hooks rest fuel

/-- Read client frames until the connection ends, recording each one and
answering every Close frame, then settle on end of stream. -/
private partial def wsAdapterWithholdLoop (p : WsAdapterPeer) (front : Runtime.Conn)
    (hooks : Runtime.Hooks) (acc : ByteArray) (fuel : Nat) :
    Task.EAsync IO.Error Unit := do
  match ← wsAdapterNextFrame front hooks acc fuel with
  | .error message => p.failSetup message
  | .ok none => do
    Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
      let s ← get
      set { s with trace := { s.trace with clientEnded := true } }))
    c2SettleNow p.settle
  | .ok (some ((fin, opcode, payload), rest)) => do
    Task.EAsync.ofAsync (Task.Async.ofIO (p.recordClientFrame (fin, opcode, payload)))
    if opcode == 0x8 then
      match (← (capture (Runtime.Conn.send front hooks (c2EncodeServerFrame 0x8 payload)) :
          Task.EAsync IO.Error (Except IO.Error Unit))) with
      | .error error =>
        p.failSetup s!"the adapter peer could not answer the client's close frame: {error}"
      | .ok () => do
        Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
          let s ← get
          set { s with trace := { s.trace with closeReplySent := true } }))
        wsAdapterWithholdLoop p front hooks rest fuel
    else
      wsAdapterWithholdLoop p front hooks rest fuel

/-- Read client frames until the connection ends, recording every frame and
never answering a Close frame, then settle on end of stream. -/
private partial def wsAdapterWithholdCloseLoop (p : WsAdapterPeer) (front : Runtime.Conn)
    (hooks : Runtime.Hooks) (acc : ByteArray) (fuel : Nat) :
    Task.EAsync IO.Error Unit := do
  match ← wsAdapterNextFrame front hooks acc fuel with
  | .error message => p.failSetup message
  | .ok none => do
    Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
      let s ← get
      set { s with trace := { s.trace with clientEnded := true } }))
    c2SettleNow p.settle
  | .ok (some ((fin, opcode, payload), rest)) => do
    Task.EAsync.ofAsync (Task.Async.ofIO (p.recordClientFrame (fin, opcode, payload)))
    wsAdapterWithholdCloseLoop p front hooks rest fuel

/-- Serve one scripted connection. -/
partial def WsAdapterPeer.serve (p : WsAdapterPeer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let front ← Runtime.Listener.accept p.listener hooks
  Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
    let s ← get
    set { s with trace := { s.trace with acceptedId := 1 } }))
  match ← readFrontUpgrade hooks front ByteArray.empty 16 with
  | .error message => p.failSetup message
  | .ok head =>
    let target := requestTargetPath head
    Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
      let s ← get
      set { s with trace := { s.trace with
        requestTarget := target, upgradeRequested := true } }))
    match p.script with
    | .rejectUpgrade =>
      let response := "HTTP/1.1 400 Bad Request\r\nConnection: close\r\nContent-Length: 0\r\n\r\n".toUTF8
      match (← (capture (Runtime.Conn.send front hooks response) :
          Task.EAsync IO.Error (Except IO.Error Unit))) with
      | .error error =>
        p.failSetup s!"the adapter peer could not send its 400 response: {error}"
      | .ok () => do
        Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
          let s ← get
          set { s with trace := { s.trace with upgradeRejected := true } }))
        c2SettleNow p.settle
        let _ ← Task.MonadAsync.spawn (wsAdapterDrainSilent front hooks ByteArray.empty 64)
        pure ()
    | _ =>
      match head.header? "sec-websocket-key" with
      | none => p.failSetup "the Upgrade request carried no Sec-WebSocket-Key"
      | some key =>
        match (← (capture (Runtime.Conn.send front hooks (wss101 p.acceptKey key).toUTF8) :
            Task.EAsync IO.Error (Except IO.Error Unit))) with
        | .error error =>
          p.failSetup s!"the adapter peer could not send its 101 response: {error}"
        | .ok () => do
          Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
            let s ← get
            set { s with trace := { s.trace with upgradeResponded := true } }))
          match p.script with
          | .binaryThenClose message closeCode closeReason =>
            let closePayload := wsAdapterClosePayload closeCode closeReason
            p.sendServerFrame front hooks true 0x2 message
            p.sendServerFrame front hooks true 0x8 closePayload
            Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
              let s ← get
              set { s with trace := { s.trace with
                sentCloseCode := some closeCode,
                sentCloseReason := closeReason,
                sentClose := true } }))
            c2SettleNow p.settle
            let _ ← Task.MonadAsync.spawn (wsAdapterDrainSilent front hooks ByteArray.empty 256)
            pure ()
          | .sendThenAnswerClose frames =>
            for frame in frames do
              let (opcode, payload) := frame
              p.sendServerFrame front hooks true opcode payload
            wsAdapterAnswerClose p front hooks ByteArray.empty 4096
          | .withholdUntilClose =>
            wsAdapterWithholdLoop p front hooks ByteArray.empty 4096
          | .withholdClose =>
            wsAdapterWithholdCloseLoop p front hooks ByteArray.empty 4096
          | .rejectUpgrade => pure ()
          | .oversizeMessage announced =>
            let header := wsAdapterFrameHeader true 0x2 announced
            match (← (capture (Runtime.Conn.send front hooks header) :
                Task.EAsync IO.Error (Except IO.Error Unit))) with
            | .error error =>
              p.failSetup s!"the adapter peer could not send its oversize frame header: {error}"
            | .ok () => do
              Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
                let s ← get
                set { s with trace := { s.trace with sentOversizeAnnouncement := announced } }))
              c2SettleNow p.settle
              let _ ← Task.MonadAsync.spawn (wsAdapterDrainSilent front hooks ByteArray.empty 64)
              pure ()
          | .overFragmented continuations =>
            let mut octets : Array UInt8 := Array.mkEmpty (2 + 2 * continuations)
            octets := octets.push 0x02
            octets := octets.push 0x00
            for _ in [0:continuations] do
              octets := octets.push 0x00
              octets := octets.push 0x00
            let bytes := ByteArray.mk octets
            match (← (capture (Runtime.Conn.send front hooks bytes) :
                Task.EAsync IO.Error (Except IO.Error Unit))) with
            | .error error =>
              p.failSetup s!"the adapter peer could not send its fragment frames: {error}"
            | .ok () => do
              Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
                let s ← get
                set { s with trace := { s.trace with sentFragmentCount := continuations + 1 } }))
              c2SettleNow p.settle
              let _ ← Task.MonadAsync.spawn (wsAdapterDrainSilent front hooks ByteArray.empty 64)
              pure ()

/-! ### A single-connection TLS peer that refuses the client's trust -/

private structure WssRefusalState where
  accepted : Bool := false
  callerEnded : Bool := false
  failure : Option Failure := none

/-- A loopback TLS server presenting one certificate an untrusted client refuses
before any Upgrade. It settles once the caller closes the connection. -/
structure WssRefusalPeer where
  private listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  private cert : System.FilePath
  private key : System.FilePath
  private state : Std.Mutex WssRefusalState
  private settle : Task.Join Unit
  private settleToken : Task.Cancel
  private children : Std.Mutex (Array (IO Unit))

/-- Bind a loopback listener serving `cert`/`key` over TLS. -/
def WssRefusalPeer.start (cert key : System.FilePath) : IO WssRefusalPeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ChannelPeers: the TLS refusal peer was bound to an IPv6 address")
  let state ← Std.Mutex.new ({} : WssRefusalState)
  let settle ← (Task.Join.new : IO (Task.Join Unit))
  let settleToken ← (Task.Cancel.new : IO Task.Cancel)
  let children ← Std.Mutex.new (#[] : Array (IO Unit))
  return { listener, port, cert, key, state, settle, settleToken, children }

/-- The peer's first setup failure, if any. -/
def WssRefusalPeer.failure (p : WssRefusalPeer) : IO (Option Failure) :=
  p.state.atomically do return (← get).failure

/-- The peer's settle cell. -/
def WssRefusalPeer.settled (p : WssRefusalPeer) : IO (Task.Task Unit) :=
  pure ⟨p.settle, p.settleToken⟩

/-- Kill every child this peer started. -/
def WssRefusalPeer.shutdown (p : WssRefusalPeer) : IO Unit := do
  let kills ← p.children.atomically do
    let ks ← get
    set (#[] : Array (IO Unit))
    return ks
  let mut failures : Array String := #[]
  for kill in kills do
    try kill catch error => failures := failures.push (toString error)
  try Runtime.Listener.close p.listener catch _ => pure ()
  unless failures.isEmpty do
    throw (IO.userError
      s!"WssRefusalPeer: {failures.size} of its children could not be killed")

/-- Accept one TLS connection, spawn the pinned `openssl s_server` child, relay
both directions, and settle when the caller ends the socket. -/
partial def WssRefusalPeer.serve (p : WssRefusalPeer) (hooks : Runtime.Hooks)
    (pool : Runtime.BlockingPool) : Task.EAsync IO.Error Unit := do
  match (← (capture (do
      let front ← Runtime.Listener.accept p.listener hooks
      Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
        let s ← get
        set { s with accepted := true }))
      let child ← Task.EAsync.ofAsync (Task.Async.ofIO (spawnChildWith p.cert p.key))
      Task.EAsync.ofAsync (Task.Async.ofIO
        (p.children.atomically do set ((← get).push child.kill)))
      let (backend, _) ← cancelDialChild pool hooks child
      let ended ← Task.EAsync.ofAsync (Task.Async.ofIO (IO.mkRef (none : Option CallerEnd)))
      let _ ← Task.MonadAsync.spawn (relay hooks backend front)
      let _ ← relayFront hooks front backend ended
      Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
        let s ← get
        set { s with callerEnded := true }))
      c2SettleNow p.settle) : Task.EAsync IO.Error (Except IO.Error Unit))) with
  | .ok () => pure ()
  | .error error => do
    let recorded ← Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
      let s ← get
      if s.failure.isNone then
        set { s with failure := some { cause := .other, message := toString error } }
        return true
      else
        return false))
    if recorded then c2SettleNow p.settle

/-! ## A direct-TLS mTLS peer over `sc_tls`'s server session

The reload and credential-refusal contracts need a loopback direct-TLS peer
that requires a client certificate, records the verified peer subject per
accepted connection, records whether any TLS byte arrived after the plaintext
greeting, and answers application chunks with a fixed reply. Every accepted
connection gets its own `Tls.Server.Session`; one shared `Tls.Server.Context`
holds the server certificate, the client trust anchor and the required-client
certificate policy. -/

/-- The plaintext direct-TLS greeting this peer sends before its TLS session
starts. -/
def tlsServerPeerInfoLine : ByteArray := c2InfoLine

/-- One accepted connection's observed state. -/
structure TlsServerConnection where
  /-- The in-run accepted connection ID. -/
  id : Nat
  /-- Bytes received after the plaintext greeting. -/
  bytesReceived : Nat := 0
  /-- Whether the server-side handshake completed. -/
  handshakeCompleted : Bool := false
  /-- The verified client subject reported by the session, when a client
  certificate was required and verified. -/
  peerSubject : Option String := none
  /-- Plaintext application chunks the peer received. -/
  appRequests : Array ByteArray := #[]
  /-- Fixed replies the peer produced. -/
  appReplies : Array ByteArray := #[]
  /-- Whether the connection handler finished. -/
  finished : Bool := false
  /-- A handler-side diagnostic, when the handler failed. -/
  failure : Option String := none
  deriving Inhabited

private structure TlsServerState where
  nextId : Nat := 1
  conns : Array TlsServerConnection := #[]
  failure : Option String := none
  useSecondContext : Bool := false
  deriving Inhabited

/-- A bound direct-TLS peer that requires and verifies a client certificate. -/
structure TlsServerPeer where
  private listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  /-- The fixed reply the peer writes for each application chunk. -/
  reply : ByteArray
  private context : _root_.Tls.Server.Context
  private context2 : Option _root_.Tls.Server.Context
  private state : Std.Mutex TlsServerState

private def mkServerTlsContext (serverCert serverKey clientCa : System.FilePath) :
    IO _root_.Tls.Server.Context := do
  match ← _root_.Tls.Server.Context.new {
      serverCertFile := serverCert.toString
      serverKeyFile := serverKey.toString
      caFile := some clientCa.toString
      requireClientCert := true
      alpn := #[]
      alpnPolicy := .allowNone } with
  | .error error =>
    throw (IO.userError
      s!"ChannelPeers: the TLS server peer context was refused: {repr error}")
  | .ok context => pure context

private def bindServerPeerListener : IO (Runtime.Listener × UInt16) := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError
        "ChannelPeers: the TLS server peer was bound to an IPv6 address")
  pure (listener, port)

/-- Bind a loopback listener and build one server context requiring a client
certificate trusted through `clientCa`. -/
def TlsServerPeer.start (serverCert serverKey clientCa : System.FilePath)
    (reply : ByteArray) : IO TlsServerPeer := do
  let (listener, port) ← bindServerPeerListener
  let context ← mkServerTlsContext serverCert serverKey clientCa
  let state ← Std.Mutex.new ({} : TlsServerState)
  return { listener, port, reply, context, context2 := none, state }

/-- Bind a loopback listener and two server contexts, both requiring a client
certificate trusted through `clientCa`; the driver selects which context serves
the next accepted connection. -/
def TlsServerPeer.startWithSecond (serverCert1 serverKey1 serverCert2 serverKey2
    clientCa : System.FilePath) (reply : ByteArray) : IO TlsServerPeer := do
  let (listener, port) ← bindServerPeerListener
  let context ← mkServerTlsContext serverCert1 serverKey1 clientCa
  let context2 ← mkServerTlsContext serverCert2 serverKey2 clientCa
  let state ← Std.Mutex.new ({} : TlsServerState)
  return { listener, port, reply, context, context2 := some context2, state }

/-- Select the second server context for connections accepted afterwards. -/
def TlsServerPeer.selectSecondContext (p : TlsServerPeer) (use : Bool) : IO Unit :=
  p.state.atomically do
    set { (← get) with useSecondContext := use }

/-- Every accepted connection's state so far, in accept order. -/
def TlsServerPeer.trace (p : TlsServerPeer) :
    IO (Array TlsServerConnection) :=
  p.state.atomically do return (← get).conns

/-- How many connections the listener accepted. -/
def TlsServerPeer.acceptedCount (p : TlsServerPeer) : IO Nat :=
  p.state.atomically do return (← get).nextId - 1

/-- The peer's first peer-level setup failure, if any. -/
def TlsServerPeer.failure (p : TlsServerPeer) : IO (Option String) :=
  p.state.atomically do return (← get).failure

/-- Free the shared server context. The runtime stops the accept task and its
accepted-connection handlers when the scenario finishes. -/
def TlsServerPeer.shutdown (p : TlsServerPeer) : IO Unit := do
  try p.context.free catch _ => pure ()
  match p.context2 with
  | some context => try context.free catch _ => pure ()
  | none => pure ()

private def tlsServerIO {α : Type} (act : IO α) : Task.EAsync IO.Error α :=
  Task.EAsync.ofAsync (Task.Async.ofIO act)

private def TlsServerPeer.addConnection (p : TlsServerPeer) : IO Nat :=
  p.state.atomically do
    let s ← get
    let id := s.nextId
    set { s with nextId := id + 1, conns := s.conns.push { id := id } }
    return id

private def TlsServerPeer.updateConn (p : TlsServerPeer) (id : Nat)
    (update : TlsServerConnection → TlsServerConnection) : IO Unit :=
  p.state.atomically do
    let s ← get
    set { s with conns := s.conns.map (fun (conn : TlsServerConnection) =>
      if conn.id == id then update conn else conn) }

private def TlsServerPeer.noteFailure (p : TlsServerPeer) (message : String) :
    IO Unit :=
  p.state.atomically do
    let s ← get
    if s.failure.isNone then set { s with failure := some message } else pure ()

private partial def tlsServerFlush (front : Runtime.Conn) (hooks : Runtime.Hooks)
    (session : _root_.Tls.Server.Session) (fuel : Nat) :
    Task.EAsync IO.Error Unit := do
  if fuel == 0 then
    throw (IO.userError
      "the TLS server peer did not finish draining its session output")
  else
    let bytes ← tlsServerIO (_root_.Tls.Server.Session.takeOutput session)
    if bytes.isEmpty then pure ()
    else do
      Runtime.Conn.send front hooks bytes
      tlsServerFlush front hooks session (fuel - 1)

private partial def tlsServerHandshake (p : TlsServerPeer) (id : Nat)
    (front : Runtime.Conn) (hooks : Runtime.Hooks)
    (session : _root_.Tls.Server.Session) (fuel : Nat) :
    Task.EAsync IO.Error Bool := do
  if fuel == 0 then return false
  else
    match ← tlsServerIO (_root_.Tls.Server.Session.handshake session) with
    | .error error =>
        tlsServerIO (p.updateConn id (fun conn =>
          { conn with failure := some s!"handshake refused: {repr error}" }))
        tlsServerFlush front hooks session 64
        return false
    | .ok step =>
        tlsServerFlush front hooks session 64
        match step with
        | .complete => return true
        | .wantOutput => tlsServerHandshake p id front hooks session (fuel - 1)
        | .wantInput =>
            match ← Runtime.Conn.recv front hooks 65536 with
            | none => return false
            | some bytes => do
                tlsServerIO (p.updateConn id (fun conn =>
                  { conn with bytesReceived := conn.bytesReceived + bytes.size }))
                match ← tlsServerIO (_root_.Tls.Server.Session.feed session bytes) with
                | .error error =>
                    tlsServerIO (p.updateConn id (fun conn =>
                      { conn with failure := some s!"handshake feed refused: {repr error}" }))
                    return false
                | .ok () => tlsServerHandshake p id front hooks session (fuel - 1)

private partial def tlsServerWriteReply (front : Runtime.Conn) (hooks : Runtime.Hooks)
    (session : _root_.Tls.Server.Session) (bytes : ByteArray) (offset : USize)
    (fuel : Nat) : Task.EAsync IO.Error Unit := do
  if offset.toNat >= bytes.size then do
    tlsServerFlush front hooks session 64
    pure ()
  else if fuel == 0 then
    throw (IO.userError "the TLS server peer could not encrypt its reply")
  else
    match ← tlsServerIO (_root_.Tls.Server.Session.write session bytes offset) with
    | .error error =>
        throw (IO.userError s!"the TLS server peer write failed: {repr error}")
    | .ok (.written count) =>
        tlsServerFlush front hooks session 64
        if count.toNat == 0 then
          throw (IO.userError "the TLS server peer accepted no reply byte")
        else
          tlsServerWriteReply front hooks session bytes (offset + count) (fuel - 1)
    | .ok .wantWrite =>
        tlsServerFlush front hooks session 64
        tlsServerWriteReply front hooks session bytes offset (fuel - 1)
    | .ok .wantRead =>
        throw (IO.userError
          "the TLS server peer needed inbound data to encrypt its reply")

private partial def tlsServerAppLoop (p : TlsServerPeer) (id : Nat)
    (front : Runtime.Conn) (hooks : Runtime.Hooks)
    (session : _root_.Tls.Server.Session) (fuel : Nat) :
    Task.EAsync IO.Error Unit := do
  if fuel == 0 then
    tlsServerIO (p.updateConn id (fun conn =>
      { conn with failure := some "the application loop ran out of read budget" }))
  else
    match ← tlsServerIO (_root_.Tls.Server.Session.read session 65536) with
    | .error error =>
        tlsServerIO (p.updateConn id (fun conn =>
          { conn with failure := some s!"read refused: {repr error}" }))
    | .ok .eof => pure ()
    | .ok .wantWrite =>
        tlsServerFlush front hooks session 64
        tlsServerAppLoop p id front hooks session (fuel - 1)
    | .ok .wantRead =>
        match ← Runtime.Conn.recv front hooks 65536 with
        | none => tlsServerIO (_root_.Tls.Server.Session.inputEof session)
        | some bytes => do
            tlsServerIO (p.updateConn id (fun conn =>
              { conn with bytesReceived := conn.bytesReceived + bytes.size }))
            match ← tlsServerIO (_root_.Tls.Server.Session.feed session bytes) with
            | .error error =>
                tlsServerIO (p.updateConn id (fun conn =>
                  { conn with failure := some s!"application feed refused: {repr error}" }))
            | .ok () => tlsServerAppLoop p id front hooks session (fuel - 1)
    | .ok (.data bytes) =>
        if bytes.isEmpty then
          tlsServerAppLoop p id front hooks session (fuel - 1)
        else do
          tlsServerIO (p.updateConn id (fun conn =>
            { conn with appRequests := conn.appRequests.push bytes }))
          tlsServerWriteReply front hooks session p.reply 0 64
          tlsServerIO (p.updateConn id (fun conn =>
            { conn with appReplies := conn.appReplies.push p.reply }))
          tlsServerAppLoop p id front hooks session (fuel - 1)

private def tlsServerHandler (p : TlsServerPeer) (id : Nat) (front : Runtime.Conn)
    (hooks : Runtime.Hooks) : Task.EAsync IO.Error Unit := do
  Runtime.Conn.send front hooks tlsServerPeerInfoLine
  let useSecond ← tlsServerIO (p.state.atomically do
    let s ← get
    return s.useSecondContext)
  let context := if useSecond then
    match p.context2 with
    | some second => second
    | none => p.context
  else p.context
  match ← tlsServerIO (_root_.Tls.Server.Session.new context) with
  | .error error =>
      tlsServerIO (p.updateConn id (fun conn =>
        { conn with finished := true,
                     failure := some s!"session allocation refused: {repr error}" }))
  | .ok session => do
      match ← tlsServerHandshake p id front hooks session 256 with
      | false => do
          tlsServerIO (_root_.Tls.Server.Session.free session)
          tlsServerIO (p.updateConn id (fun conn => { conn with finished := true }))
      | true => do
          let subject ← tlsServerIO (_root_.Tls.Server.Session.peerSubject? session)
          tlsServerIO (p.updateConn id (fun conn =>
            { conn with handshakeCompleted := true, peerSubject := subject }))
          tlsServerAppLoop p id front hooks session 1024
          tlsServerIO (_root_.Tls.Server.Session.free session)
          tlsServerIO (p.updateConn id (fun conn => { conn with finished := true }))

/-- Serve accepted connections until the runtime stops, one handler per
accepted connection so several can stay live at once. -/
partial def TlsServerPeer.serve (p : TlsServerPeer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let front ← Runtime.Listener.accept p.listener hooks
  let id ← tlsServerIO p.addConnection
  let _ ← Task.MonadAsync.spawn
    (reportBodyFailure
      (fun error => tlsServerIO (p.updateConn id (fun conn =>
        { conn with finished := true, failure := some (toString error) })))
      (tlsServerHandler p id front hooks))
  p.serve hooks

/-! ## A secure WebSocket peer that records the decrypted Upgrade `Host`

The WSS server-name contract needs a controlled secure peer that accepts the
TLS session with a run-generated certificate, parses the decrypted HTTP Upgrade
request, records the `Host` authority and target, and answers the Upgrade with
`101` so the public `Channel.connect` returns. Every accepted connection gets
its own `Tls.Server.Session`; one shared server context holds the certificate
and accepts without a client certificate. -/

/-- What the secure Upgrade peer observed. -/
structure WssUpgradeHostTrace where
  /-- The accepted connection's in-run ordinal. -/
  acceptedId : Nat := 0
  /-- Whether the server-side TLS handshake completed. -/
  handshakeCompleted : Bool := false
  /-- Whether the decrypted Upgrade request head parsed. -/
  upgradeRequested : Bool := false
  /-- The `Host` authority of the parsed Upgrade request, when present. -/
  hostAuthority : Option String := none
  /-- The origin-form request target of the parsed Upgrade request. -/
  target : Option String := none
  /-- Whether the peer sent its `101` response. -/
  upgradeResponseSent : Bool := false
  /-- A handler-side diagnostic, when the handler failed. -/
  failure : Option String := none
  deriving Inhabited, Repr, BEq

/-- A bound secure WebSocket peer that records each accepted connection's
handshake, Upgrade request and `Host` authority. -/
structure WssUpgradeHostPeer where
  private listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  private context : _root_.Tls.Server.Context
  /-- The accept-key derivation the peer answers the Upgrade with. -/
  private acceptKey : String → String
  private state : Std.Mutex WssUpgradeHostTrace

/-- Bind a loopback listener whose TLS session presents `cert`/`key` but does
not require a client certificate. -/
def WssUpgradeHostPeer.start (cert key : System.FilePath)
    (acceptKey : String → String) : IO WssUpgradeHostPeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError
        "ChannelPeers: the secure Upgrade peer was bound to an IPv6 address")
  match ← _root_.Tls.Server.Context.new {
      serverCertFile := cert.toString
      serverKeyFile := key.toString
      caFile := none
      requireClientCert := false
      alpn := #["http/1.1"]
      alpnPolicy := .allowNone } with
  | .error error =>
    throw (IO.userError
      s!"ChannelPeers: the secure Upgrade peer context was refused: {repr error}")
  | .ok context =>
    let state ← Std.Mutex.new ({} : WssUpgradeHostTrace)
    return { listener, port, context, acceptKey, state }

/-- The peer's observation so far. -/
def WssUpgradeHostPeer.trace (p : WssUpgradeHostPeer) : IO WssUpgradeHostTrace :=
  p.state.atomically do return (← get)

/-- How many connections the peer accepted. -/
def WssUpgradeHostPeer.acceptedCount (p : WssUpgradeHostPeer) : IO Nat :=
  p.state.atomically do return (← get).acceptedId

/-- The peer's first handler-side failure, if any. -/
def WssUpgradeHostPeer.failure (p : WssUpgradeHostPeer) : IO (Option String) :=
  p.state.atomically do return (← get).failure

/-- Free the shared server context. -/
def WssUpgradeHostPeer.shutdown (p : WssUpgradeHostPeer) : IO Unit := do
  try p.context.free catch _ => pure ()

private def WssUpgradeHostPeer.update (p : WssUpgradeHostPeer)
    (change : WssUpgradeHostTrace → WssUpgradeHostTrace) : IO Unit :=
  p.state.atomically do set (change (← get))

private def wssHostIO {α : Type} (act : IO α) : Task.EAsync IO.Error α :=
  tlsServerIO act

private partial def wssHostHandshake (p : WssUpgradeHostPeer)
    (front : Runtime.Conn) (hooks : Runtime.Hooks)
    (session : _root_.Tls.Server.Session) (fuel : Nat) :
    Task.EAsync IO.Error Bool := do
  if fuel == 0 then return false
  else
    match ← wssHostIO (_root_.Tls.Server.Session.handshake session) with
    | .error error =>
        wssHostIO (p.update (fun t =>
          { t with failure := some s!"handshake refused: {repr error}" }))
        tlsServerFlush front hooks session 64
        return false
    | .ok step =>
        tlsServerFlush front hooks session 64
        match step with
        | .complete =>
            wssHostIO (p.update (fun t => { t with handshakeCompleted := true }))
            return true
        | .wantOutput => wssHostHandshake p front hooks session (fuel - 1)
        | .wantInput =>
            match ← Runtime.Conn.recv front hooks 65536 with
            | none => return false
            | some bytes =>
                match ← wssHostIO (_root_.Tls.Server.Session.feed session bytes) with
                | .error error =>
                    wssHostIO (p.update (fun t =>
                      { t with failure := some s!"handshake feed refused: {repr error}" }))
                    return false
                | .ok () => wssHostHandshake p front hooks session (fuel - 1)

private partial def wssHostReadHead (p : WssUpgradeHostPeer)
    (front : Runtime.Conn) (hooks : Runtime.Hooks)
    (session : _root_.Tls.Server.Session) (buffer : ByteArray) (fuel : Nat) :
    Task.EAsync IO.Error (Except String (ByteArray × ByteArray)) := do
  match c2ByteIndexOf buffer "\r\n\r\n".toUTF8 with
  | some index =>
    let stop := index + 4
    pure (.ok (buffer.extract 0 stop, buffer.extract stop buffer.size))
  | none =>
    if fuel == 0 then
      pure (.error "the peer did not receive a complete Upgrade head")
    else
      match ← wssHostIO (_root_.Tls.Server.Session.read session 65536) with
      | .error error => pure (.error s!"the session read was refused: {repr error}")
      | .ok .eof => pure (.error "the caller ended before a complete Upgrade head")
      | .ok .wantWrite =>
          tlsServerFlush front hooks session 64
          wssHostReadHead p front hooks session buffer (fuel - 1)
      | .ok .wantRead =>
          match ← Runtime.Conn.recv front hooks 65536 with
          | none => pure (.error "the transport ended before a complete Upgrade head")
          | some bytes =>
              match ← wssHostIO (_root_.Tls.Server.Session.feed session bytes) with
              | .error error =>
                  pure (.error s!"the session feed was refused: {repr error}")
              | .ok () => wssHostReadHead p front hooks session buffer (fuel - 1)
      | .ok (.data bytes) =>
          wssHostReadHead p front hooks session (buffer ++ bytes) (fuel - 1)

private partial def wssHostDrain (front : Runtime.Conn) (hooks : Runtime.Hooks)
    (session : _root_.Tls.Server.Session) (fuel : Nat) :
    Task.EAsync IO.Error Unit := do
  if fuel == 0 then pure ()
  else
    match ← wssHostIO (_root_.Tls.Server.Session.read session 65536) with
    | .error _ => pure ()
    | .ok .eof => pure ()
    | .ok .wantWrite =>
        tlsServerFlush front hooks session 64
        wssHostDrain front hooks session (fuel - 1)
    | .ok .wantRead =>
        match ← Runtime.Conn.recv front hooks 65536 with
        | none =>
            wssHostIO (_root_.Tls.Server.Session.inputEof session)
            pure ()
        | some bytes =>
            match ← wssHostIO (_root_.Tls.Server.Session.feed session bytes) with
            | .error _ => pure ()
            | .ok () => wssHostDrain front hooks session (fuel - 1)
    | .ok (.data _) => wssHostDrain front hooks session (fuel - 1)

private def wssHostHandler (p : WssUpgradeHostPeer) (front : Runtime.Conn)
    (hooks : Runtime.Hooks) : Task.EAsync IO.Error Unit := do
  wssHostIO (p.update (fun t => { t with acceptedId := t.acceptedId + 1 }))
  match ← wssHostIO (_root_.Tls.Server.Session.new p.context) with
  | .error error =>
      wssHostIO (p.update (fun t =>
        { t with failure := some s!"session allocation refused: {repr error}" }))
  | .ok session => do
      let completed ← wssHostHandshake p front hooks session 256
      if completed then do
        match ← wssHostReadHead p front hooks session ByteArray.empty 256 with
        | .error message =>
            wssHostIO (p.update (fun t => { t with failure := some message }))
        | .ok (headBytes, _rest) =>
            match parseWssHead headBytes with
            | .error message =>
                wssHostIO (p.update (fun t => { t with failure := some message }))
            | .ok head =>
                wssHostIO (p.update (fun t =>
                  { t with upgradeRequested := true,
                           hostAuthority := head.header? "host",
                           target := some head.target }))
                match head.header? "sec-websocket-key" with
                | none =>
                    wssHostIO (p.update (fun t =>
                      { t with failure := some "the upgrade request carried no Sec-WebSocket-Key" }))
                | some key =>
                    let response := (wss101 p.acceptKey key).toUTF8
                    match ← (capture (tlsServerWriteReply front hooks session
                        response 0 64) :
                        Task.EAsync IO.Error (Except IO.Error Unit)) with
                    | .error error =>
                        wssHostIO (p.update (fun t =>
                          { t with failure := some s!"the 101 write failed: {error}" }))
                    | .ok () =>
                        wssHostIO (p.update (fun t =>
                          { t with upgradeResponseSent := true }))
                        wssHostDrain front hooks session 1024
      else pure ()
      wssHostIO (_root_.Tls.Server.Session.free session)

/-- Serve accepted connections until the runtime stops, one handler per
accepted connection. -/
partial def WssUpgradeHostPeer.serve (p : WssUpgradeHostPeer)
    (hooks : Runtime.Hooks) : Task.EAsync IO.Error Unit := do
  let front ← Runtime.Listener.accept p.listener hooks
  let _ ← Task.MonadAsync.spawn
    (reportBodyFailure
      (fun error => wssHostIO (p.update (fun t =>
        { t with failure := some (toString error) })))
      (wssHostHandler p front hooks))
  p.serve hooks

end NatsTransportLeanInTest.ChannelPeers
