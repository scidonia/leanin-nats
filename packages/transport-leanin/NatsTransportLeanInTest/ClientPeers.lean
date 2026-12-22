module

public import LeanIn.Net.Tcp
public import LeanIn.Runtime.Blocking
public import LeanIn.Runtime.Net
public import LeanIn.Runtime.Time

public section
/-!
# The controlled loopback peers of the client contracts

The client's startup contract needs a listener whose behaviour the run chooses: a
server that accepts a TCP connection and sends nothing at all, so the only way
the caller's start can end is its own connect deadline. Each peer here binds its
own loopback `Runtime.Listener` and records what it observed about every
accepted socket on one shared record: how many connections were accepted, how
many of those sockets ended, and the last read failure when a socket ended that
way rather than at end of stream.

**No greeting is ever sent.** The peer writes nothing on an accepted socket, so
a client that waits for a NATS greeting must time out; a client that connects
without ever reading leaves the socket open and the peer's read parked. The
peer's own read is how closure is observed: a socket the client closed reports
end of stream or a reset, and either is the socket being gone.

**Settle is an event, not a poll.** The first socket the peer sees end resolves
one settle cell; a caller awaits that cell instead of sampling a clock. The
counters stay readable after the socket ended, so a caller can bind "this
connection was accepted" to "this connection closed" on the same record.

**A bound belongs to the caller.** The peer itself never times out; the client
contract that awaits its settle cell races that wait against its own clock, so a
peer left live is a caller defect rather than a peer failure.

**Two ways to run a peer.** A scenario that drives one loop itself starts the
peer from its body and calls `serve` there. A scenario that keeps the run and
the peer on separate loops starts the peer on a fresh loop of its own instead:
the peer root binds and serves there, `serveUntil` waits for the run's release,
and only a data-only view crosses back — the bound port, the ordered log and
the events as `IO.Promise` cells. On release the peer root closes its listener,
resolves any event still pending, awaits the handlers it accepted and runs its
own cleanup before its loop is released, so no listener, connection or child
outlives it.
-/

namespace NatsTransportLeanInTest.ClientPeers

open LeanIn

/-- What a silent peer observed across its accepted connections.

`accepted` counts every accepted socket, `closed` counts those whose peer side
ended, and `lastError` records the read failure of a socket that ended with one,
so a caller can tell a clean end from a reset while both remain "closed". -/
structure Observation where
  /-- How many connections the listener accepted. -/
  accepted : Nat := 0
  /-- How many accepted sockets the peer saw end. -/
  closed : Nat := 0
  /-- The last read failure a socket ended with, when it was not a clean end. -/
  lastError : Option String := none
  deriving Repr, BEq

/-- A bound peer that accepts connections and never sends a byte. -/
structure SilentPeer where
  listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  state : Std.Mutex Observation
  closedCell : Task.Join Unit
  closedToken : Task.Cancel

/-- Bind a loopback listener on an ephemeral port. Nothing is served until
`serve` runs. -/
def SilentPeer.start : IO SilentPeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ClientPeers: the loopback listener was bound to an IPv6 address")
  let state ← Std.Mutex.new ({} : Observation)
  let closedCell ← (Task.Join.new : IO (Task.Join Unit))
  let closedToken ← (Task.Cancel.new : IO Task.Cancel)
  return { listener, port, state, closedCell, closedToken }

/-- The peer's observation so far. -/
def SilentPeer.observation (p : SilentPeer) : IO Observation :=
  p.state.atomically do return (← get)

/-- The cell resolved when the first accepted socket ends. Awaiting it is an
event wait: no clock value and no polling. -/
def SilentPeer.settled (p : SilentPeer) : IO (Task.Task Unit) :=
  pure ⟨p.closedCell, p.closedToken⟩

/-- Count one accepted socket. -/
private def recordAccepted (p : SilentPeer) : IO Unit :=
  p.state.atomically do
    let s ← get
    set { s with accepted := s.accepted + 1 }

/-- Note one ended socket, and say whether this call is the one that ended it
first. -/
private def recordClosed (p : SilentPeer) (error : Option String) : IO Bool :=
  p.state.atomically do
    let s ← get
    let first := s.closed == 0
    set { s with closed := s.closed + 1, lastError := error }
    return first

/-- Resolve the peer's settle cell on this step's own route. -/
private def settleClosed (p : SilentPeer) : Task.EAsync IO.Error Unit := do
  let push ← Task.EAsync.ofAsync Task.Async.push
  Task.EAsync.ofAsync (Task.Async.ofIO (Task.Join.resolveFirst p.closedCell push ()))

/-- Reveal a computation's failure as its `Except` value. -/
private def captureAs {ε α : Type} (a : Task.EAsync ε α) :
    Task.EAsync ε (Except ε α) :=
  ⟨fun k ctx => a.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-- Read an accepted socket until its peer side ends, keeping the read failure
when there was one rather than assuming end of stream. -/
private partial def readUntilEnd (hooks : Runtime.Hooks) (conn : Runtime.Conn) :
    Task.EAsync IO.Error (Option String) := do
  match (← captureAs (Runtime.Conn.recv conn hooks 65536)) with
  | .ok none => pure none
  | .ok (some _) => readUntilEnd hooks conn
  | .error error => pure (some (toString error))

/-- Serve one accepted socket: read it until it ends, then note that this
connection is gone and settle the peer's cell the first time one is. -/
private def serveConnection (p : SilentPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  let readEnd ← readUntilEnd hooks conn
  let first ← Task.EAsync.ofAsync (Task.Async.ofIO (recordClosed p readEnd))
  if first then settleClosed p

/-- **Serve until the runtime stops.** One accept at a time, each body spawned so
the next accept can happen while the previous socket is still open. Accepting
after the runtime loop is stopped is never reached because the loop itself is
stopped. -/
partial def SilentPeer.serve (p : SilentPeer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let conn ← Runtime.Listener.accept p.listener hooks
  Task.EAsync.ofAsync (Task.Async.ofIO (recordAccepted p))
  let _ ← Task.MonadAsync.spawn (serveConnection p hooks conn)
  p.serve hooks

/-! ## The PONG-gated handshake peers

The startup contract binds the peer's parsed `CONNECT` and `PING` to the same
public `Connection.startOn` return on its worker executor, so the peer that answers
the handshake has to be
controlled: it sends the greeting, parses the two commands, and withholds the
`PONG` until the driver has observed that `start` is still parked. The plain
peer speaks TCP; the direct-TLS peer sends its plaintext greeting and then
relays the socket to a pinned `openssl s_server` child, reading the child's
stdout as the decrypted command stream and writing the `PONG` back through the
child's stdin.

Every event is appended to one ordered log at the site the peer learned it, so
the caller reads the order rather than timestamps. The `PONG` is recorded only
after the transport send completed: `Runtime.Conn.send` returning on TCP, and,
on TLS, the relay's send of the last byte of the complete application-data
record that carries the child's response — the relay follows the child's TLS
record framing across reads instead of treating one read as one record. -/

/-- One peer's ordered event log. -/
structure EventLog where
  entries : Std.Mutex (List String)

private def EventLog.new : IO EventLog := do
  let entries ← Std.Mutex.new ([] : List String)
  return ⟨entries⟩

def EventLog.note (log : EventLog) (name : String) : IO Unit :=
  log.entries.atomically do
    set ((← get) ++ [name])

def EventLog.read (log : EventLog) : IO (List String) :=
  log.entries.atomically do return (← get)

/-- One event's cell and its cancellation token, so a caller can await the
event as a handle instead of sampling a clock. -/
structure Signal where
  cell : Task.Join Unit
  token : Task.Cancel

private def Signal.new : IO Signal := do
  let cell ← (Task.Join.new : IO (Task.Join Unit))
  let token ← (Task.Cancel.new : IO Task.Cancel)
  return ⟨cell, token⟩

private def Signal.handle (s : Signal) : Task.Task Unit := ⟨s.cell, s.token⟩

private def Signal.fire (s : Signal) : Task.EAsync IO.Error Unit := do
  let push ← Task.EAsync.ofAsync Task.Async.push
  Task.EAsync.ofAsync (Task.Async.ofIO (Task.Join.resolveFirst s.cell push ()))

private def peerLiftIO {ε : Type} {α : Type} (act : IO α) : Task.EAsync ε α :=
  Task.EAsync.ofAsync (Task.Async.ofIO act)

/-- One event a computation on another loop waits for: the computation that
observed it resolves it, and the peer's teardown resolves any still pending so
no waiter outlives the peer. Only the first resolution has an effect. -/
abbrev EventPromise := IO.Promise (Except IO.Error Unit)

private def EventPromise.new : IO EventPromise :=
  (IO.Promise.new : IO EventPromise)

/-- Resolve one event from the computation that observed it. -/
private def EventPromise.resolve (event : EventPromise) : Task.EAsync IO.Error Unit :=
  peerLiftIO (IO.Promise.resolve (.ok ()) event)

/-- Resolve one event with a cancellation cause, so a handler parked on it can
finish its teardown instead of outliving the peer. -/
private def EventPromise.cancel (event : EventPromise) : IO Unit :=
  IO.Promise.resolve
    (.error (IO.userError "the peer stopped before the event was signalled")) event

/-- Finish a controlled peer's serving on the peer's own loop: wait for the
run's release, stop the listener's accept side on this owner's route and close
the listener while cancellation-resolving every event the run may still await,
retain the accept loop's result, then cancel and await every accepted
connection handler, and run the peer's own child/pool cleanup last, so nothing a
handler uses is stopped underneath it.

The accept loop's failure is the deliberate stop when `acceptWasStopped` reports
one; otherwise its original `IO.Error` is rethrown unchanged after the cleanup
has run, ahead of every secondary teardown diagnostic. The abort, close, handler,
drain and cleanup failures are retained and reported together only when no
unexpected accept failure takes precedence, so a teardown failure can never skip
the release work or replace the accept cause. The run resolves the release
through this executor's shared route, so this peer's loop is the only loop that
touches its handles. -/
private def finishPeerServing (listener : Runtime.Listener)
    (conns : Task.Registry (Except IO.Error Unit))
    (events : List EventPromise) (serve : Task.EAsync IO.Error Unit)
    (stop : Task.Join Unit) (cleanup : IO Unit := pure ())
    (beforeCancel : IO Unit := pure ()) :
    Task.EAsync IO.Error Unit := do
  let accept ← Task.MonadAsync.spawn serve
  let stopToken ← peerLiftIO (Task.Cancel.new : IO Task.Cancel)
  Task.EAsync.ofAsync (Task.Async.await (show Task.Task Unit from ⟨stop, stopToken⟩))
  let beforeCancelFailure ←
    try
      peerLiftIO beforeCancel
      pure (none : Option IO.Error)
    catch error => pure (some error)
  -- The owner's abort sets `acceptStopped` and fails a parked accept through
  -- this owner's route; the close then retires the native listener.
  let abortFailure ←
    try
      peerLiftIO (Runtime.Listener.abortAccept listener)
      pure (none : Option IO.Error)
    catch error => pure (some error)
  let closeFailure ←
    try
      peerLiftIO (Runtime.Listener.close listener)
      pure (none : Option IO.Error)
    catch error => pure (some error)
  for event in events do
    peerLiftIO event.cancel
  let acceptResult ← Task.EAsync.ofAsync (Task.Async.await accept)
  let wasStopped ← peerLiftIO (Runtime.Io.Listener.acceptWasStopped listener)
  let acceptFailure : Option IO.Error :=
    match acceptResult with
    | .error error => if wasStopped then none else some error
    | .ok () => none
  let handlersFailure ←
    try
      let push ← Task.EAsync.ofAsync Task.Async.push
      let handlers ← peerLiftIO (conns.state.atomically do return (← get))
      for handler in handlers do
        peerLiftIO (Task.Task.cancel handler push
          (.error (IO.userError "the peer stopped before the connection ended")))
      pure (none : Option IO.Error)
    catch error => pure (some error)
  let drainFailure ←
    try
      Task.EAsync.ofAsync (Task.Registry.drain conns)
      pure (none : Option IO.Error)
    catch error => pure (some error)
  let cleanupFailure ←
    try
      peerLiftIO cleanup
      pure (none : Option IO.Error)
    catch error => pure (some error)
  match acceptFailure with
  | some error => throw error
  | none => do
    let failures : List String :=
      (match beforeCancelFailure with
       | some error => [s!"the peer's stop wake failed: {error}"]
       | none => []) ++
      (match abortFailure with
       | some error => [s!"the listener's accept abort failed: {error}"]
       | none => []) ++
      (match closeFailure with
       | some error => [s!"the listener close failed: {error}"]
       | none => []) ++
      (match handlersFailure with
       | some error => [s!"the connection handlers could not be cancelled: {error}"]
       | none => []) ++
      (match drainFailure with
       | some error => [s!"the connection handlers could not be drained: {error}"]
       | none => []) ++
      (match cleanupFailure with
       | some error => [s!"the peer's cleanup failed: {error}"]
       | none => [])
    unless failures.isEmpty do
      throw (IO.userError (String.intercalate "; " failures))

private def peerInfoLine : ByteArray :=
  "INFO {\"server_id\":\"transport-leanin-client-peer\"}\r\n".toUTF8

private def peerPongLine : ByteArray := "PONG\r\n".toUTF8

/-- The acknowledgement the TLS child is asked to forward. `openssl s_server`
treats the first byte of each stdin chunk as an interactive command, and `P` is
its clear-text probe, so a bare `PONG` never reaches the session; a leading
`+OK` control frame is not a command byte, is a no-op to the session, and lets
the same chunk carry the withheld `PONG` as its acknowledgement. -/
private def tlsPongLine : ByteArray := "+OK\r\nPONG\r\n".toUTF8

/-- The part of one controlled peer the run reads while the peer root serves it
on its own loop: the bound port, the ordered event log and the events it
publishes. It holds no listener, connection, child or serving closure, so the
run observes the peer without owning anything only the peer's loop may touch. -/
structure PeerView where
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  /-- The ordered event log so far. -/
  log : EventLog
  /-- The cell resolved when the peer parsed the caller's `PING`. -/
  pinged : EventPromise
  /-- The cell resolved when the run releases the withheld `PONG`. -/
  gate : EventPromise

/-! ### The plaintext peer -/

/-- A loopback peer that sends one `INFO`, parses the caller's `CONNECT` and
`PING`, and withholds the `PONG` until released. -/
structure PongPeer where
  listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  log : EventLog
  pinged : EventPromise
  gate : EventPromise
  /-- The accepted connection handlers, awaited when the peer stops. -/
  conns : Task.Registry (Except IO.Error Unit)

/-- Bind a loopback listener. Nothing is served until `serve` runs. A failure
after the bind closes the listener again, so a startup failure leaves nothing
bound behind. -/
def PongPeer.start : IO PongPeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  try
    let port ← match ← Runtime.Listener.sockName listener with
      | .v4 addr => pure addr.port
      | .v6 _ =>
        throw (IO.userError "ClientPeers: the PONG peer was bound to an IPv6 address")
    return { listener, port, log := ← EventLog.new,
             pinged := ← EventPromise.new, gate := ← EventPromise.new,
             conns := ← Task.Registry.new }
  catch error => do
    Runtime.Listener.close listener
    throw error

/-- Handle every complete command line the caller has sent. -/
private partial def PongPeer.handleLines (p : PongPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) : List String → Task.EAsync IO.Error Unit
  | [] => pure ()
  | line :: rest =>
    if line.startsWith "CONNECT " then do
      peerLiftIO (p.log.note "CONNECT parsed")
      PongPeer.handleLines p hooks conn rest
    else if line == "PING" then do
      peerLiftIO (p.log.note "PING parsed")
      p.pinged.resolve
      Runtime.Leaf.awaitPromiseE hooks p.gate
      match ← captureAs (Runtime.Conn.send conn hooks peerPongLine) with
      | .ok () => peerLiftIO (p.log.note "PONG send completed")
      | .error _ => pure ()
      PongPeer.handleLines p hooks conn rest
    else PongPeer.handleLines p hooks conn rest

/-- Read the caller's bytes, splitting them into command lines. -/
private partial def PongPeer.readCommands (p : PongPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (buffer : String) : Task.EAsync IO.Error Unit := do
  match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
  | .error _ => pure ()
  | .ok none => pure ()
  | .ok (some bytes) => do
    let text := buffer ++ (String.fromUTF8? bytes).getD ""
    let parts := text.splitOn "\r\n"
    let rest := parts.getLast!
    PongPeer.handleLines p hooks conn parts.dropLast
    PongPeer.readCommands p hooks conn rest

/-- **Serve until the runtime stops.** One accept at a time, each body spawned so
the next accept can happen while the previous connection is still open. -/
partial def PongPeer.serve (p : PongPeer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let conn ← Runtime.Listener.accept p.listener hooks
  let handler ← Task.MonadAsync.spawn (do
    match ← captureAs (Runtime.Conn.send conn hooks peerInfoLine) with
    | .error _ => pure ()
    | .ok () => PongPeer.readCommands p hooks conn "")
  peerLiftIO (Task.Registry.add p.conns handler)
  PongPeer.serve p hooks

def PongPeer.view (p : PongPeer) : PeerView :=
  { port := p.port, log := p.log, pinged := p.pinged, gate := p.gate }

/-- Serve the plaintext peer until the run releases it. -/
def PongPeer.serveUntil (p : PongPeer) (hooks : Runtime.Hooks) (stop : Task.Join Unit) :
    Task.EAsync IO.Error Unit :=
  finishPeerServing p.listener p.conns [p.pinged, p.gate] (p.serve hooks) stop

/-! ### The direct-TLS peer -/

/-- The child's stdio: its stdin and stdout are pipes the peer owns, and its
stderr is discarded so a failed handshake cannot interleave with the decrypted
command stream. -/
private def childStdio : IO.Process.StdioConfig :=
  { stdin := .piped, stdout := .piped, stderr := .null }

/-- The stdio a secure TLS child is given. Its stdin is the FIFO the spawning
shell redirects, so the child keeps polling its socket instead of stopping on an
end-of-input stream; its stdout is the decrypted application stream; its stderr
is discarded. -/
def wssChildStdio : IO.Process.StdioConfig :=
  { stdin := .null, stdout := .piped, stderr := .null }

/-- The port in the child's `ACCEPT 127.0.0.1:<port>` line, or why it never
arrived. -/
private partial def readAcceptPort (h : IO.FS.Handle) : Nat → IO (Except String UInt16)
  | 0 => pure (.error "the TLS child printed no ACCEPT line")
  | fuel + 1 => do
      let raw ← h.getLine
      let line := raw.trimAscii.toString
      if raw.isEmpty then
        pure (.error "the TLS child's output ended before an ACCEPT line")
      else if let some rest := line.dropPrefix? "ACCEPT 127.0.0.1:" then
        match rest.toNat? with
        | some port =>
          if port < 65536 then pure (.ok port.toUInt16)
          else pure (.error s!"the TLS child announced an impossible port {port}")
        | none => pure (.error s!"the TLS child announced an unparsable address {line}")
      else readAcceptPort h fuel

/-- One line of the child's stdout, trimmed, or `none` at its end. -/
private def childLine (h : IO.FS.Handle) : IO (Option String) := do
  try
    let raw ← h.getLine
    if raw.isEmpty then pure none else pure (some (raw.trimAscii.toString))
  catch _ => pure none

/-- Re-expose a transport failure on the peer's own error channel. -/
private def netErrorText : LeanIn.Net.Error → String
  | .connect message => s!"connect: {message}"
  | .dns message => s!"dns: {message}"
  | .deadline => "deadline"
  | .cancelled => "cancelled"
  | .busy => "busy"
  | .closed => "closed"
  | .io message => s!"io: {message}"

private def peerLiftTransport {α : Type} (a : Task.EAsync LeanIn.Net.Error α) :
    Task.EAsync IO.Error α :=
  ⟨fun k ctx => a.step (fun result ctx' => k (match result with
    | .ok value => .ok value
    | .error error => .error (.userError (netErrorText error))) ctx') ctx⟩

/-- A loopback peer that sends one plaintext `INFO`, relays the socket to a
pinned `openssl s_server` child, parses the decrypted `CONNECT` and `PING`, and
withholds the `PONG` until released. -/
structure TlsPongPeer where
  listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  cert : System.FilePath
  key : System.FilePath
  log : EventLog
  pinged : EventPromise
  gate : EventPromise
  pool : Runtime.BlockingPool
  children : Std.Mutex (Array (IO Unit))
  /-- The accepted connection handlers and the relays they own, awaited when the
  peer stops. -/
  conns : Task.Registry (Except IO.Error Unit)
  /-- Set once the withheld response has been written to the child, so the relay
  may account the application data it forwards; cleared when the relay records
  the response as forwarded. -/
  pongPending : IO.Ref Bool

/-- Report one diagnostic line on stderr, best-effort. The write's own
`IO.Error` is the only failure dropped here: the caller is about to rethrow the
startup failure that stopped it, so a failing diagnostic write can never replace
that error. -/
private def logDiagnostic (message : String) : IO Unit := do
  try
    IO.eprintln message
  catch _ => pure ()

/-- Attempt one startup teardown step and report its failure as a diagnostic
naming the resource it was releasing. The startup failure remains the error the
caller sees, so a cleanup failure can never replace it. -/
private def startupCleanup (resource : String) (act : IO Unit) : IO Unit := do
  try
    act
  catch error =>
    logDiagnostic s!"ClientPeers: {resource} failed after a startup failure: {error}"

/-- Build the TLS peer once its listener and pool exist. A failure here shuts
the pool down and rethrows that failure; `TlsPongPeer.start` closes the listener
after it, so a startup failure releases both allocations and still reports the
failure that stopped it. -/
private def TlsPongPeer.assemble (listener : Runtime.Listener) (port : UInt16)
    (cert key : System.FilePath) (pool : Runtime.BlockingPool) : IO TlsPongPeer := do
  try
    let children ← Std.Mutex.new (#[] : Array (IO Unit))
    let pongPending ← IO.mkRef false
    return { listener, port, cert, key, log := ← EventLog.new,
             pinged := ← EventPromise.new, gate := ← EventPromise.new,
             pool, children, conns := ← Task.Registry.new, pongPending }
  catch error => do
    startupCleanup "the blocking pool shutdown" (Runtime.BlockingPool.shutdown pool)
    throw error

/-- Bind a loopback listener and its blocking pool. Nothing is served until
`serve` runs. A failure after either allocation releases both: the pool is shut
down and the listener is closed again, and the failure that stopped startup is
the one reported, so a startup failure leaves nothing behind. -/
def TlsPongPeer.start (cert key : System.FilePath) : IO TlsPongPeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  try
    let port ← match ← Runtime.Listener.sockName listener with
      | .v4 addr => pure addr.port
      | .v6 _ =>
        throw (IO.userError "ClientPeers: the TLS PONG peer was bound to an IPv6 address")
    let pool ← Runtime.BlockingPool.new 4
    TlsPongPeer.assemble listener port cert key pool
  catch error => do
    startupCleanup "the listener close" (Runtime.Listener.close listener)
    throw error

/-- Run a blocking pipe action on the pool, bounded by the live clock. The bound
is the subprocess bound; it never becomes an observation. -/
private def TlsPongPeer.bounded (p : TlsPongPeer) (hooks : Runtime.Hooks)
    (clock : Runtime.Clock) (milliseconds : Nat) (operation : String) (act : IO α) :
    Task.EAsync IO.Error (Option α) := do
  let job := Runtime.spawnBlockingE p.pool hooks act
  match ← Task.EAsync.ofAsync (Runtime.Time.withTimeout clock
      (Std.Time.Millisecond.Offset.ofNat milliseconds) job) with
  | none => pure none
  | some (.ok value) => pure (some value)
  | some (.error error) => throw (IO.userError s!"{operation}: {error}")

/-- Start the pinned `openssl s_server` child for this peer. -/
private def TlsPongPeer.startChild (p : TlsPongPeer) :
    IO (Option (IO.Process.Child childStdio)) := do
  try
    let child ← IO.Process.spawn {
      cmd := "openssl"
      args := #["s_server", "-accept", "127.0.0.1:0", "-tls1_3",
                "-ciphersuites", "TLS_AES_256_GCM_SHA384",
                "-cert", p.cert.toString, "-key", p.key.toString]
      stdin := .piped
      stdout := .piped
      stderr := .null }
    p.children.atomically do set ((← get).push child.kill)
    return some child
  catch _ => return none

/-- Kill every child and stop the peer's blocking pool. -/
def TlsPongPeer.shutdown (p : TlsPongPeer) : IO Unit := do
  let kills ← p.children.atomically do
    let ks ← get
    set (#[] : Array (IO Unit))
    return ks
  for kill in kills do
    try kill catch _ => pure ()
  Runtime.BlockingPool.shutdown p.pool

/-- Forward the caller's bytes to the child, and end the child's input when the
caller's socket ends. -/
private partial def relayForward (hooks : Runtime.Hooks)
    (front backend : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  match ← captureAs (Runtime.Conn.recv front hooks 65536) with
  | .error _ => pure ()
  | .ok none =>
    try Runtime.Conn.shutdown backend hooks catch _ => pure ()
  | .ok (some bytes) =>
    match ← captureAs (Runtime.Conn.send backend hooks bytes) with
    | .error _ => pure ()
    | .ok () => relayForward hooks front backend

/-- The largest protected record TLS 1.3 permits: the `2^14` plaintext bound
plus the 256-byte allowance the record layer adds for the ciphertext. -/
private def tlsMaxRecordLength : Nat := 16384 + 256

/-- The child's outbound TLS 1.3 records as the relay forwards them.

The child is pinned to TLS 1.3 with `TLS_AES_256_GCM_SHA384`, so a protected
record's length field counts its plaintext plus one inner content-type byte
plus the 16-byte tag. After the handshake TLS 1.3 also hides handshake
messages (session tickets, key updates) behind outer content type `0x17`, so a
`0x17` record is not by itself application data: only records whose header the
relay parsed after the `PONG` release are candidates, and a candidate whose
length cannot fit the known response is excluded as well. The encrypted
handshake records the child produced around the handshake are therefore
forwarded but never mistaken for the response, even when the relay parses one
of their headers late. `recordArmed` carries that per-record decision from the
header parse to the record's completion, so a record that began before the
release stays excluded when its tail arrives after it.

`header` holds fewer than five bytes of the next record header, and `body`
counts the bytes still owed by the record the last complete header described,
so a chunk boundary anywhere inside a record is accounted without assuming one
read is one record or that one record is one read. `application` is the
plaintext covered by the counted complete records; `complete` is set once that
equals the known `tlsPongLine` response, and `anomaly` names the first framing
that is not a TLS 1.3 record or that cannot fit the response. -/
private structure RecordFraming where
  header : ByteArray := ByteArray.empty
  body : Nat := 0
  contentType : UInt8 := 0
  recordLength : Nat := 0
  /-- Whether the response already existed when this record's header arrived. -/
  recordArmed : Bool := false
  application : Nat := 0
  complete : Bool := false
  anomaly : Option String := none

/-- Close the record just consumed. TLS 1.3 hides encrypted handshake records
and application data behind the same outer content type, so a `0x17` record is
counted only when its header arrived after the `PONG` release, and only when it
still fits within the known response. A pre-release record is handshake
ciphertext, so it is forwarded but not counted, because its inner content type
is not visible to the relay. An armed record whose plaintext would carry the
count past `tlsPongLine` cannot be the response either, so it is left uncounted
and named as a framing anomaly rather than dropped silently. The marker is set
when the counted plaintext exactly equals `tlsPongLine`. This relies on the
child sending no other protected record between the release and the response:
the fixture writes only the response line to its stdin, and a spontaneous key
update would be indistinguishable without decryption. -/
private def RecordFraming.finishRecord (f : RecordFraming) : RecordFraming :=
  if f.complete || !f.recordArmed || f.contentType != 0x17 then f
  else
    let plain := f.recordLength - 17
    if f.application + plain > tlsPongLine.size then
      let reason :=
        s!"armed record of {plain} plaintext bytes exceeds the {tlsPongLine.size}-byte response"
      { f with anomaly := some reason }
    else
      let application := f.application + plain
      { f with application := application,
               complete := application == tlsPongLine.size }

/-- Consume the bytes of one forwarded chunk, continuing the framing across
chunk boundaries; `index` is the first byte not yet consumed. A stream that
leaves TLS 1.3's record shape, or an armed record that cannot fit the known
response, stops being accounted and says why, but it is still forwarded,
because the relay's first duty is the caller's socket. -/
private partial def RecordFraming.feedFrom (f : RecordFraming) (bytes : ByteArray)
    (index : Nat) (armed : Bool) : RecordFraming :=
  if f.anomaly.isSome || index >= bytes.size then f
  else if f.body > 0 then
    let take := min f.body (bytes.size - index)
    let f' := { f with body := f.body - take }
    RecordFraming.feedFrom (if f'.body == 0 then f'.finishRecord else f')
      bytes (index + take) armed
  else if f.header.size < 5 then
    RecordFraming.feedFrom { f with header := f.header.push (bytes.get! index) }
      bytes (index + 1) armed
  else
    let contentType := f.header.get! 0
    let major := f.header.get! 1
    let minor := f.header.get! 2
    let recordLength := (f.header.get! 3).toNat * 256 + (f.header.get! 4).toNat
    if contentType != 0x14 && contentType != 0x15 && contentType != 0x16
        && contentType != 0x17 then
      { f with anomaly := some (s!"record type {contentType.toNat} is not a TLS 1.3 content type") }
    else if major != 0x03 || minor != 0x03 then
      let reason :=
        s!"record version {major.toNat}.{minor.toNat} is not the TLS 1.3 legacy version"
      { f with anomaly := some reason }
    else if recordLength > tlsMaxRecordLength then
      { f with anomaly := some (s!"record length {recordLength} exceeds the TLS 1.3 bound") }
    else if contentType == 0x17 && recordLength < 17 then
      let reason :=
        s!"application-data record length {recordLength} leaves no plaintext room"
      { f with anomaly := some reason }
    else
      let f' := { f with header := ByteArray.empty, contentType := contentType,
                          recordLength := recordLength, body := recordLength,
                          recordArmed := armed }
      RecordFraming.feedFrom
        (if recordLength == 0 then f'.finishRecord else f')
        bytes index armed

/-- Account one successfully forwarded chunk. -/
private def RecordFraming.feed (f : RecordFraming) (bytes : ByteArray) (armed : Bool) :
    RecordFraming :=
  RecordFraming.feedFrom f bytes 0 armed

/-- Forward the child's response bytes to the caller. The withheld `PONG` is
recorded only once the send that completed the response's record returned: the
relay follows the child's TLS record framing across reads, so a read that
carries only part of the response's ciphertext, or several records at once,
neither marks the response early nor misses it. TLS 1.3 puts encrypted handshake
records behind the same outer content type as application data, so only records
whose header arrived after the release are counted; the handshake records the
child produced before the injected response are forwarded and ignored. -/
private partial def TlsPongPeer.relayBackward (p : TlsPongPeer) (hooks : Runtime.Hooks)
    (front backend : Runtime.Conn) (framing : RecordFraming) :
    Task.EAsync IO.Error Unit := do
  match ← captureAs (Runtime.Conn.recv backend hooks 65536) with
  | .error _ => pure ()
  | .ok none => pure ()
  | .ok (some bytes) =>
    match ← captureAs (Runtime.Conn.send front hooks bytes) with
    | .error _ => pure ()
    | .ok () => do
      let armed ← peerLiftIO (p.pongPending.get)
      let advanced := framing.feed bytes armed
      if !framing.complete && advanced.complete then do
        peerLiftIO (p.pongPending.set false)
        peerLiftIO (p.log.note "PONG forwarded")
      if framing.anomaly.isNone then
        match advanced.anomaly with
        | some reason =>
          peerLiftIO (p.log.note s!"TLS response framing unexpected: {reason}")
        | none => pure ()
      TlsPongPeer.relayBackward p hooks front backend advanced

/-- Write the withheld `PONG` through the child's stdin. A child that has already
gone away is the caller's close, not a peer defect. -/
private def TlsPongPeer.writePong (p : TlsPongPeer) (hooks : Runtime.Hooks)
    (clock : Runtime.Clock) (child : IO.Process.Child childStdio) :
    Task.EAsync IO.Error Unit := do
  try
    match ← p.bounded hooks clock 20000 "the TLS child's PONG write" (do
        child.stdin.write tlsPongLine
        child.stdin.flush) with
    | _ => pure ()
  catch _ => pure ()

/-- Read the child's decrypted command stream: the handshake marker, then the
caller's `CONNECT` and `PING`. After the `PING` the reader waits for the gate,
writes the withheld `PONG`, and stops; the relay records its forwarding. -/
private partial def TlsPongPeer.scanChild (p : TlsPongPeer) (hooks : Runtime.Hooks)
    (clock : Runtime.Clock) (child : IO.Process.Child childStdio) (handshakeSeen : Bool) :
    Task.EAsync IO.Error Unit := do
  match ← p.bounded hooks clock 20000 "the TLS child's line" (childLine child.stdout) with
  | none => pure ()
  | some none => pure ()
  | some (some line) =>
    if line.isEmpty then
      TlsPongPeer.scanChild p hooks clock child handshakeSeen
    else if !handshakeSeen then
      if line.startsWith "CIPHER is " then do
        peerLiftIO (p.log.note "TLS complete")
        TlsPongPeer.scanChild p hooks clock child true
      else
        TlsPongPeer.scanChild p hooks clock child false
    else if line.startsWith "CONNECT " then do
      peerLiftIO (p.log.note "CONNECT parsed")
      TlsPongPeer.scanChild p hooks clock child handshakeSeen
    else if line == "PING" then do
      peerLiftIO (p.log.note "PING parsed")
      p.pinged.resolve
      Runtime.Leaf.awaitPromiseE hooks p.gate
      peerLiftIO (p.pongPending.set true)
      TlsPongPeer.writePong p hooks clock child
    else
      TlsPongPeer.scanChild p hooks clock child handshakeSeen

/-- Serve one accepted connection: greet it in plaintext, start the TLS child,
dial it, relay both directions, and read the decrypted command stream. -/
private def TlsPongPeer.serveConnection (p : TlsPongPeer) (hooks : Runtime.Hooks)
    (clock : Runtime.Clock) (front : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  match ← captureAs (Runtime.Conn.send front hooks peerInfoLine) with
  | .error _ => pure ()
  | .ok () =>
    match ← peerLiftIO (p.startChild) with
    | none => pure ()
    | some child =>
      match ← p.bounded hooks clock 20000 "the TLS child's announcement read"
          (readAcceptPort child.stdout 64) with
      | none => pure ()
      | some (.error _) => pure ()
      | some (.ok port) =>
        match ← captureAs (peerLiftTransport (LeanIn.Net.Tcp.connectHost "127.0.0.1" port)) with
        | .error _ => pure ()
        | .ok client =>
          match ← captureAs (peerLiftTransport (LeanIn.Net.Tcp.claim client)) with
          | .error _ => pure ()
          | .ok backend => do
            let forward ← Task.MonadAsync.spawn (relayForward hooks front backend)
            let backward ← Task.MonadAsync.spawn (p.relayBackward hooks front backend {})
            peerLiftIO (Task.Registry.add p.conns forward)
            peerLiftIO (Task.Registry.add p.conns backward)
            p.scanChild hooks clock child false

/-- **Serve until the runtime stops.** -/
partial def TlsPongPeer.serve (p : TlsPongPeer) (hooks : Runtime.Hooks)
    (clock : Runtime.Clock) : Task.EAsync IO.Error Unit := do
  let front ← Runtime.Listener.accept p.listener hooks
  let handler ← Task.MonadAsync.spawn (p.serveConnection hooks clock front)
  peerLiftIO (Task.Registry.add p.conns handler)
  TlsPongPeer.serve p hooks clock

def TlsPongPeer.view (p : TlsPongPeer) : PeerView :=
  { port := p.port, log := p.log, pinged := p.pinged, gate := p.gate }

/-- Serve the TLS peer until the run releases it, then stop its children and
blocking pool after the handlers that use them have finished. -/
def TlsPongPeer.serveUntil (p : TlsPongPeer) (hooks : Runtime.Hooks) (stop : Task.Join Unit) :
    Task.EAsync IO.Error Unit :=
  finishPeerServing p.listener p.conns [p.pinged, p.gate]
    (p.serve hooks (Runtime.Clock.live hooks)) stop p.shutdown

/-! ## The ordering peer

The ordering contract holds one session transition open at a chosen point and
asks the peer to send the transition's two inputs as two complete frames. The
peer answers the startup handshake, then sends exactly two `PING` frames when
the driver asks, and parses the caller's later `PONG` and `PUB` commands in the
order they arrive, logging each as a value rather than as bytes. -/

/-- The two complete `PING` frames the peer sends on request: twelve bytes. -/
private def c4ServerPings : ByteArray := "PING\r\nPING\r\n".toUTF8

/-- The first complete command line of `buffer` and the bytes after it. A
buffer with no `\r\n` is a partial line and reports `none`. -/
private def splitLine (buffer : String) : Option (String × String) :=
  match buffer.splitOn "\r\n" with
  | [_] => none
  | first :: rest => some (first, String.intercalate "\r\n" rest)
  | [] => none

/-- The subject and declared payload length of a `PUB` command line, with the
reply subject when the line names one. -/
private def pubHeader? (line : String) : Option (String × Nat) :=
  match line.splitOn " " with
  | ["PUB", subject, sizeText] =>
    match sizeText.toNat? with
    | some size => some (subject, size)
    | none => none
  | ["PUB", subject, _, sizeText] =>
    match sizeText.toNat? with
    | some size => some (subject, size)
    | none => none
  | _ => none

/-- A peer that greets and completes the handshake, sends two `PING` frames on
request, and logs the caller's later `PONG` and `PUB` commands in order. -/
structure C4Peer where
  listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  log : EventLog
  /-- The request for the transition's two `PING` frames. -/
  pings : Signal

/-- Bind a loopback listener. Nothing is served until `serve` runs. -/
def C4Peer.start : IO C4Peer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ClientPeers: the ordering peer was bound to an IPv6 address")
  return { listener, port, log := ← EventLog.new, pings := ← Signal.new }

/-- The peer's ordered event log so far. -/
def C4Peer.events (p : C4Peer) : IO (List String) := p.log.read

/-- Ask the peer to send its two complete `PING` frames. -/
def C4Peer.sendPings (p : C4Peer) : Task.EAsync IO.Error Unit := p.pings.fire

/-- Consume every complete command the caller's bytes hold. A `PUB` whose
declared payload has not arrived in full leaves the buffer for the next read. -/
private partial def C4Peer.consume (p : C4Peer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (handshake : Bool) (buffer : String) :
    Task.EAsync IO.Error (Bool × String) := do
  match splitLine buffer with
  | none => pure (handshake, buffer)
  | some (line, rest) =>
    if line.startsWith "CONNECT " then do
      peerLiftIO (p.log.note "CONNECT parsed")
      C4Peer.consume p hooks conn handshake rest
    else if line == "PING" then
      if handshake then
        C4Peer.consume p hooks conn handshake rest
      else do
        peerLiftIO (p.log.note "PING parsed")
        match ← captureAs (Runtime.Conn.send conn hooks peerPongLine) with
        | .ok () => peerLiftIO (p.log.note "startup PONG sent")
        | .error _ => pure ()
        C4Peer.consume p hooks conn true rest
    else if line == "PONG" then do
      peerLiftIO (p.log.note "PONG")
      C4Peer.consume p hooks conn handshake rest
    else
      match pubHeader? line with
      | some (subject, size) =>
        if rest.length < size + 2 then pure (handshake, buffer)
        else if (String.ofList (rest.toList.drop size)).take 2 != "\r\n" then do
          peerLiftIO (p.log.note s!"PUB {subject} framing unexpected")
          C4Peer.consume p hooks conn handshake
            (String.ofList (rest.toList.drop (size + 2)))
        else do
          peerLiftIO (p.log.note s!"PUB {subject} {String.ofList (rest.toList.take size)}")
          C4Peer.consume p hooks conn handshake
            (String.ofList (rest.toList.drop (size + 2)))
      | none => C4Peer.consume p hooks conn handshake rest

/-- Read the caller's bytes and consume the commands they complete. -/
private partial def C4Peer.readCommands (p : C4Peer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (handshake : Bool) (buffer : String) :
    Task.EAsync IO.Error Unit := do
  match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
  | .error _ => pure ()
  | .ok none => pure ()
  | .ok (some bytes) => do
    let text := buffer ++ (String.fromUTF8? bytes).getD ""
    let (handshake, rest) ← C4Peer.consume p hooks conn handshake text
    C4Peer.readCommands p hooks conn handshake rest

/-- **Serve until the runtime stops.** Greet the caller, arm the two-frame
request, and consume the caller's commands. -/
partial def C4Peer.serve (p : C4Peer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let conn ← Runtime.Listener.accept p.listener hooks
  let _ ← Task.MonadAsync.spawn (do
    match ← captureAs (Runtime.Conn.send conn hooks peerInfoLine) with
    | .error _ => pure ()
    | .ok () => do
      let _ ← Task.MonadAsync.spawn (do
        Task.EAsync.ofAsync (Task.Async.await p.pings.handle)
        match ← captureAs (Runtime.Conn.send conn hooks c4ServerPings) with
        | _ => pure ())
      C4Peer.readCommands p hooks conn false "")
  C4Peer.serve p hooks

/-! ## The unsubscribe-lifecycle peer

The lifecycle contract needs a peer that sends a queued message and then waits
for the caller's acknowledgement before the caller unsubscribes, so the message
provably reached its mailbox before the withdrawal. The peer parses the three
`SUB`s, sends the queued target's message and a `PING`, and on the `PONG` logs
that the delivery completed. After the caller's two `UNSUB`s it sends the
control message and a `PING`; on request it sends one stale message for the
withdrawn queued subscription. -/

/-- The queued target's subject. -/
def c6QueuedSubject : String := "l2.s2.c6.queued"

/-- The empty target's subject. -/
def c6EmptySubject : String := "l2.s2.c6.empty"

/-- The control subscription's subject. -/
def c6ControlSubject : String := "l2.s2.c6.control"

/-- The message the queued target received before its unsubscribe. -/
def c6QueuedPayload : ByteArray := "queued-one".toUTF8

/-- The message the still-live control subscription receives. -/
def c6ControlPayload : ByteArray := "control-one".toUTF8

/-- The later frame a server would send for the withdrawn sid. -/
def c6StalePayload : ByteArray := "stale-after-unsubscribe".toUTF8

/-- A `MSG` frame with the payload carried whole. -/
private def serverMsg (subject sid : String) (payload : ByteArray) : ByteArray :=
  (s!"MSG {subject} {sid} {payload.size}\r\n").toUTF8 ++ payload ++ "\r\n".toUTF8

/-- One server `PING` frame. -/
private def peerPingLine : ByteArray := "PING\r\n".toUTF8

/-- What the lifecycle peer has learned about the caller's subscriptions. -/
private structure C6PeerState where
  subs : List (String × String) := []
  queuedSent : Bool := false
  queuedAcked : Bool := false
  unsubs : Nat := 0
  controlSent : Bool := false
  controlAcked : Bool := false

/-- The sid the peer parsed for a subject, when the caller subscribed it. -/
private def sidOf (subs : List (String × String)) (subject : String) : Option String :=
  (subs.find? (fun pair => pair.1 == subject)).map (fun pair => pair.2)

/-- A peer that sends the queued, control and stale messages at the points the
lifecycle contract observes. -/
structure C6Peer where
  listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  log : EventLog
  /-- The sid the caller's queued subscription was allocated. -/
  queuedSid : Std.Mutex (Option String)
  /-- The request for the later frame on the withdrawn sid. -/
  stale : Signal

/-- Bind a loopback listener. Nothing is served until `serve` runs. -/
def C6Peer.start : IO C6Peer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ClientPeers: the lifecycle peer was bound to an IPv6 address")
  return { listener, port, log := ← EventLog.new,
           queuedSid := ← Std.Mutex.new none, stale := ← Signal.new }

/-- The peer's ordered event log so far. -/
def C6Peer.events (p : C6Peer) : IO (List String) := p.log.read

/-- Ask the peer to send its later frame on the withdrawn queued sid. -/
def C6Peer.sendStale (p : C6Peer) : Task.EAsync IO.Error Unit := p.stale.fire

/-- Handle every complete command the caller has sent. -/
private partial def C6Peer.handleLines (p : C6Peer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (state : C6PeerState) : List String →
    Task.EAsync IO.Error C6PeerState
  | [] => pure state
  | line :: rest =>
    if line.startsWith "CONNECT " then do
      peerLiftIO (p.log.note "CONNECT parsed")
      C6Peer.handleLines p hooks conn state rest
    else if line == "PING" then do
      peerLiftIO (p.log.note "PING parsed")
      match ← captureAs (Runtime.Conn.send conn hooks peerPongLine) with
      | _ => pure ()
      C6Peer.handleLines p hooks conn state rest
    else if line == "PONG" then do
      peerLiftIO (p.log.note "PONG parsed")
      let queuedNow := state.queuedSent && !state.queuedAcked
      let controlNow := !queuedNow && state.controlSent && !state.controlAcked
      if queuedNow then peerLiftIO (p.log.note "queued delivered")
      else if controlNow then peerLiftIO (p.log.note "control delivered")
      else pure ()
      let state :=
        if queuedNow then { state with queuedAcked := true }
        else if controlNow then { state with controlAcked := true }
        else state
      C6Peer.handleLines p hooks conn state rest
    else if line.startsWith "SUB " then
      match line.splitOn " " with
      | ["SUB", subject, sid] => do
        let subs := state.subs ++ [(subject, sid)]
        if subject == c6QueuedSubject then do
          peerLiftIO (p.queuedSid.atomically do set (some sid))
        if subs.length == 3 && !state.queuedSent then
          match sidOf subs c6QueuedSubject with
          | some queuedSid => do
            peerLiftIO (p.log.note "queued MSG sent")
            match ← captureAs (Runtime.Conn.send conn hooks
                (serverMsg c6QueuedSubject queuedSid c6QueuedPayload ++ peerPingLine)) with
            | _ => pure ()
            C6Peer.handleLines p hooks conn
              { state with subs, queuedSent := true } rest
          | none => C6Peer.handleLines p hooks conn { state with subs } rest
        else C6Peer.handleLines p hooks conn { state with subs } rest
      | _ => C6Peer.handleLines p hooks conn state rest
    else if line.startsWith "UNSUB " then
      let unsubs := state.unsubs + 1
      if unsubs >= 2 && !state.controlSent then
        match sidOf state.subs c6ControlSubject with
        | some controlSid => do
          peerLiftIO (p.log.note "control MSG sent")
          match ← captureAs (Runtime.Conn.send conn hooks
              (serverMsg c6ControlSubject controlSid c6ControlPayload ++ peerPingLine)) with
          | _ => pure ()
          C6Peer.handleLines p hooks conn
            { state with unsubs, controlSent := true } rest
        | none => C6Peer.handleLines p hooks conn { state with unsubs } rest
      else C6Peer.handleLines p hooks conn { state with unsubs } rest
    else C6Peer.handleLines p hooks conn state rest

/-- Read the caller's bytes and handle the commands they hold. -/
private partial def C6Peer.readCommands (p : C6Peer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (state : C6PeerState) (buffer : String) :
    Task.EAsync IO.Error Unit := do
  match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
  | .error _ => pure ()
  | .ok none => pure ()
  | .ok (some bytes) => do
    let text := buffer ++ (String.fromUTF8? bytes).getD ""
    let parts := text.splitOn "\r\n"
    let rest := parts.getLast!
    let state ← C6Peer.handleLines p hooks conn state parts.dropLast
    C6Peer.readCommands p hooks conn state rest

/-- Send the later frame on the withdrawn queued sid when the driver asks. The
completion marker is recorded only when the transport send returned success, so
a failed send is a fixture/setup failure the caller can tell apart from the
contract's own observation. -/
private partial def C6Peer.sendStaleWhenAsked (p : C6Peer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  Task.EAsync.ofAsync (Task.Async.await p.stale.handle)
  match ← peerLiftIO (p.queuedSid.atomically do return (← get)) with
  | some sid =>
    match ← captureAs (Runtime.Conn.send conn hooks
        (serverMsg c6QueuedSubject sid c6StalePayload)) with
    | .ok () => peerLiftIO (p.log.note "stale MSG sent")
    | .error _ => peerLiftIO (p.log.note "stale MSG failed")
  | none => peerLiftIO (p.log.note "stale MSG failed")

/-- **Serve until the runtime stops.** Greet the caller and handle its
commands; the later withdrawn-sid frame waits for the driver's request. -/
partial def C6Peer.serve (p : C6Peer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let conn ← Runtime.Listener.accept p.listener hooks
  let _ ← Task.MonadAsync.spawn (do
    match ← captureAs (Runtime.Conn.send conn hooks peerInfoLine) with
    | .error _ => pure ()
    | .ok () => do
      let _ ← Task.MonadAsync.spawn (C6Peer.sendStaleWhenAsked p hooks conn)
      C6Peer.readCommands p hooks conn {} "")
  C6Peer.serve p hooks

/-! ## The event peer

The event contract hands the caller a recoverable report in the server's own
words and then one nonempty message that the core's zero byte cap has to report
as a queue-pressure event. The peer answers the handshake, sends the report,
and on the caller's `SUB` sends exactly one `MSG` on the subscription the
caller just made. -/

/-- The recoverable report's exact text, after the wire strips its quotes. -/
def c14ReportText : String := "Invalid Subject: fixture"

/-- The one nonempty payload that cannot fit the subscription's zero byte cap. -/
def c14PressurePayload : ByteArray := "pressure".toUTF8

/-- The subject the pressure subscription is made on. -/
def c14PressureSubject : String := "l2.s2.c14.pressure"

/-- What the event peer has sent. -/
private structure C14PeerState where
  handshook : Bool := false
  pressureSent : Bool := false

/-- A peer that sends one recoverable report after the handshake and one
nonempty message after the caller's subscribe. -/
structure C14Peer where
  listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  log : EventLog

/-- Bind a loopback listener. Nothing is served until `serve` runs. -/
def C14Peer.start : IO C14Peer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ClientPeers: the event peer was bound to an IPv6 address")
  return { listener, port, log := ← EventLog.new }

/-- The peer's ordered event log so far. -/
def C14Peer.events (p : C14Peer) : IO (List String) := p.log.read

/-- The report frame the peer sends once the handshake is answered. -/
private def c14ReportFrame : ByteArray :=
  "-ERR 'Invalid Subject: fixture'\r\n".toUTF8

/-- Handle every complete command the caller has sent. -/
private partial def C14Peer.handleLines (p : C14Peer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (state : C14PeerState) : List String →
    Task.EAsync IO.Error C14PeerState
  | [] => pure state
  | line :: rest =>
    if line.startsWith "CONNECT " then do
      peerLiftIO (p.log.note "CONNECT parsed")
      C14Peer.handleLines p hooks conn state rest
    else if line == "PING" then
      if state.handshook then
        C14Peer.handleLines p hooks conn state rest
      else do
        peerLiftIO (p.log.note "PING parsed")
        match ← captureAs (Runtime.Conn.send conn hooks peerPongLine) with
        | _ => pure ()
        peerLiftIO (p.log.note "startup PONG sent")
        match ← captureAs (Runtime.Conn.send conn hooks c14ReportFrame) with
        | .ok () => peerLiftIO (p.log.note "report sent")
        | .error _ => pure ()
        C14Peer.handleLines p hooks conn { state with handshook := true } rest
    else if line.startsWith "SUB " then
      match line.splitOn " " with
      | ["SUB", subject, sid] =>
        if !state.pressureSent && subject == c14PressureSubject then do
          match ← captureAs (Runtime.Conn.send conn hooks
              (serverMsg subject sid c14PressurePayload)) with
          | _ => pure ()
          peerLiftIO (p.log.note "pressure MSG sent")
          C14Peer.handleLines p hooks conn { state with pressureSent := true } rest
        else C14Peer.handleLines p hooks conn state rest
      | _ => C14Peer.handleLines p hooks conn state rest
    else C14Peer.handleLines p hooks conn state rest

/-- Read the caller's bytes and handle the commands they hold. -/
private partial def C14Peer.readCommands (p : C14Peer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (state : C14PeerState) (buffer : String) :
    Task.EAsync IO.Error Unit := do
  match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
  | .error _ => pure ()
  | .ok none => pure ()
  | .ok (some bytes) => do
    let text := buffer ++ (String.fromUTF8? bytes).getD ""
    let parts := text.splitOn "\r\n"
    let rest := parts.getLast!
    let state ← C14Peer.handleLines p hooks conn state parts.dropLast
    C14Peer.readCommands p hooks conn state rest

/-- **Serve until the runtime stops.** -/
partial def C14Peer.serve (p : C14Peer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let conn ← Runtime.Listener.accept p.listener hooks
  let _ ← Task.MonadAsync.spawn (do
    match ← captureAs (Runtime.Conn.send conn hooks peerInfoLine) with
    | .error _ => pure ()
    | .ok () => C14Peer.readCommands p hooks conn {} "")
  C14Peer.serve p hooks

/-! ## The request/flush/drain lifecycle peer

The request, flush, drain and close contracts need one peer that completes the
handshake, withholds every reply and every later `PONG` until the run asks for
it, and records the exact commands it parsed and the connection's end. Requests
are recognised by pairing the caller's inbox `SUB` with the `PUB` whose reply
field names that inbox, so each request's payload, reply inbox and sid are one
record. A control queue lets the run release one reply or one numbered `PONG`
without polling a clock. -/

/-- Text of a byte payload the fixture sent or parsed. -/
private def bytesText (bytes : ByteArray) : String :=
  (String.fromUTF8? bytes).getD ""

/-- One request the peer parsed: its caller payload, reply inbox and sid. -/
structure S3Request where
  payload : String
  inbox : String
  sid : String
  deriving Repr, BEq

/-- What the lifecycle peer has learned and what it still withholds. -/
structure S3PeerState where
  /-- The caller's subscriptions by subject and sid. -/
  subs : List (String × String) := []
  /-- The requests parsed from a paired `SUB` and reply-bearing `PUB`. -/
  requests : List S3Request := []
  /-- The non-startup `PING` numbers whose `PONG` is still withheld. -/
  pendingPings : List Nat := []
  /-- How many non-startup `PING`s have been parsed. -/
  pingCount : Nat := 0
  /-- Whether the startup `PING` has been answered. -/
  handshake : Bool := false

/-- One send the run asks the peer to perform. -/
inductive S3Control where
  /-- Send one `MSG` to the parsed inbox with this body. -/
  | reply (inbox : String) (payload : ByteArray)
  /-- Send the `PONG` for this non-startup `PING` number. -/
  | pong (index : Nat)
  /-- Send the acknowledgement for the first non-startup `PING` and one
  malformed frame as the exact thirteen bytes `PONG\r\nBOGUS\r\n`. -/
  | batchTerminal

/-- The thirteen bytes that acknowledge the first pending flush and then carry
a malformed frame in the same send. -/
private def c11BatchFrame : ByteArray := "PONG\r\nBOGUS\r\n".toUTF8

/-- A loopback peer that parses the lifecycle caller's commands, withholds every
reply and later `PONG` until the run enqueues a control, and records the
connection's end. -/
structure S3Peer where
  listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  log : EventLog
  state : Std.Mutex S3PeerState
  control : Std.Mutex (List S3Control)
  wake : LeanIn.Task.Sync.Semaphore
  sendGate : LeanIn.Task.Sync.Mutex
  /-- One cell per allocated request observation, in parse order, holding the
  request's payload, reply inbox and sid. -/
  requestCells : Std.Mutex (List
    (Task.Join (String × String × String) × Task.Cancel))

/-- Bind a loopback listener and allocate `observedRequests` request cells.
Nothing is served until `serve` runs. -/
private def S3Peer.begin (observedRequests : Nat) : IO S3Peer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ClientPeers: the S3 peer was bound to an IPv6 address")
  let wake ← LeanIn.Task.Sync.Semaphore.new 0
  let sendGate ← LeanIn.Task.Sync.Mutex.new
  let cells ← (List.range observedRequests).mapM fun _ => do
    let cell ← (Task.Join.new : IO (Task.Join (String × String × String)))
    let token ← (Task.Cancel.new : IO Task.Cancel)
    return (cell, token)
  return { listener, port, log := ← EventLog.new,
           state := ← Std.Mutex.new ({} : S3PeerState),
           control := ← Std.Mutex.new ([] : List S3Control), wake, sendGate,
           requestCells := ← Std.Mutex.new cells }

/-- Bind a loopback listener. Nothing is served until `serve` runs. -/
def S3Peer.start : IO S3Peer := S3Peer.begin 0

/-- Bind a loopback listener that also publishes its first `observedRequests`
parsed requests as event cells, so a contract binds a parsed request without
sampling a clock. Nothing is served until `serve` runs. -/
def S3Peer.startObserving (observedRequests : Nat) : IO S3Peer :=
  S3Peer.begin observedRequests

/-- The peer's ordered event log so far. -/
def S3Peer.events (p : S3Peer) : IO (List String) := p.log.read

/-- The event cell that settles when the peer parses the request at this
1-based position, with its payload, reply inbox and sid. Awaiting it is an
event wait: no clock value and no polling. -/
def S3Peer.requestParsed (p : S3Peer) (index : Nat) :
    IO (Task.Task (String × String × String)) := do
  let cells ← p.requestCells.atomically do return (← get)
  -- `index` is 1-based, so zero names no observation: `Nat` subtraction
  -- saturates, and `index - 1` alone would select the first cell for it.
  match (if index == 0 then none else cells.toArray[index - 1]?) with
  | some (cell, token) => pure ⟨cell, token⟩
  | none =>
    throw (IO.userError
      s!"ClientPeers: request observation {index} was not allocated")

/-- Wake the peer's control loop once. -/
private def s3Wake (p : S3Peer) : Task.Async Unit :=
  ⟨fun k ctx => do
    LeanIn.Task.Sync.Semaphore.release p.wake ctx.resume
    k () ctx⟩

/-- Enqueue one send and wake the control loop. -/
private def S3Peer.enqueue (p : S3Peer) (control : S3Control) :
    Task.EAsync IO.Error Unit := do
  Task.EAsync.ofAsync (Task.Async.ofIO (p.control.atomically do
    set ((← get) ++ [control])))
  Task.EAsync.ofAsync (s3Wake p)

/-- Send one reply to the parsed inbox on the next control turn. -/
def S3Peer.sendReply (p : S3Peer) (inbox : String) (payload : ByteArray) :
    Task.EAsync IO.Error Unit :=
  p.enqueue (.reply inbox payload)

/-- Release the `PONG` for one non-startup `PING` number. -/
def S3Peer.sendPong (p : S3Peer) (index : Nat) : Task.EAsync IO.Error Unit :=
  p.enqueue (.pong index)

/-- Send the exact thirteen-byte acknowledgement-plus-malformed batch. -/
def S3Peer.sendBatchTerminal (p : S3Peer) : Task.EAsync IO.Error Unit :=
  p.enqueue .batchTerminal

/-- Run a send under the peer's one-writer gate. -/
private def s3Gated {α : Type} (gate : LeanIn.Task.Sync.Mutex)
    (computation : Task.EAsync IO.Error α) : Task.EAsync IO.Error α :=
  ⟨fun k ctx =>
    (LeanIn.Task.Sync.Mutex.lock gate).step (fun () ctx' =>
      computation.step (fun result ctx'' => do
        LeanIn.Task.Sync.Mutex.unlock gate ctx''.resume
        k result ctx'') ctx') ctx⟩

/-- Send one whole frame under the peer's send gate. -/
private def S3Peer.sendFrame (p : S3Peer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (bytes : ByteArray) : Task.EAsync IO.Error Unit :=
  s3Gated p.sendGate do
    match ← captureAs (Runtime.Conn.send conn hooks bytes) with
    | .ok () => pure ()
    | .error error => throw error

/-- Take one queued control, if any. -/
private def S3Peer.takeControl (p : S3Peer) : IO (Option S3Control) :=
  p.control.atomically do
    match ← get with
    | [] => pure none
    | control :: rest =>
      set rest
      pure (some control)

/-- Perform one control: reply on the parsed inbox, or release one numbered
`PONG`. Failures are recorded in the log rather than raised, so a peer whose
socket the caller already closed does not turn a scenario observation into a
setup failure. -/
private partial def S3Peer.controlLoop (p : S3Peer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  Task.EAsync.ofAsync (LeanIn.Task.Sync.Semaphore.acquire p.wake)
  match ← Task.EAsync.ofAsync (Task.Async.ofIO (p.takeControl)) with
  | none => pure ()
  | some (.reply inbox payload) => do
    let sid? ← Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
      let state ← get
      pure ((state.subs.find? (fun pair => pair.1 == inbox)).map (fun pair => pair.2))))
    match sid? with
    | some sid =>
      match ← captureAs (p.sendFrame hooks conn (serverMsg inbox sid payload)) with
      | .ok () => Task.EAsync.ofAsync (Task.Async.ofIO (p.log.note
          s!"MSG sent {inbox} {bytesText payload}"))
      | .error _ => Task.EAsync.ofAsync (Task.Async.ofIO (p.log.note
          s!"MSG failed {inbox}"))
    | none => Task.EAsync.ofAsync (Task.Async.ofIO (p.log.note
        s!"MSG failed {inbox}"))
    S3Peer.controlLoop p hooks conn
  | some (.pong index) => do
    let present ← Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
      let state ← get
      if state.pendingPings.contains index then
        set { state with pendingPings := state.pendingPings.filter (fun n => n != index) }
        pure true
      else pure false))
    if present then
      match ← captureAs (p.sendFrame hooks conn peerPongLine) with
      | .ok () => Task.EAsync.ofAsync (Task.Async.ofIO (p.log.note s!"PONG sent {index}"))
      | .error _ => Task.EAsync.ofAsync (Task.Async.ofIO (p.log.note s!"PONG failed {index}"))
    else
      Task.EAsync.ofAsync (Task.Async.ofIO (p.log.note s!"PONG skipped {index}"))
    S3Peer.controlLoop p hooks conn
  | some .batchTerminal => do
    -- The first acknowledgement leaves the pending set; the malformed frame
    -- that follows only ends the session.
    Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
      let state ← get
      set { state with pendingPings := state.pendingPings.filter (fun n => n != 1) }))
    match ← captureAs (p.sendFrame hooks conn c11BatchFrame) with
    | .ok () => Task.EAsync.ofAsync (Task.Async.ofIO (p.log.note
        s!"batch PONG+BOGUS sent {c11BatchFrame.size}"))
    | .error _ => Task.EAsync.ofAsync (Task.Async.ofIO (p.log.note "batch PONG+BOGUS failed"))
    S3Peer.controlLoop p hooks conn

/-- The subject and declared length of a `PUB`/`HPUB` header line, with the
reply subject when the frame names one. -/
private def pubFrameHeader? (line : String) : Option (String × Option String × Nat) :=
  match line.splitOn " " with
  | ["PUB", subject, sizeText] =>
    match sizeText.toNat? with
    | some size => some (subject, none, size)
    | none => none
  | ["PUB", subject, reply, sizeText] =>
    match sizeText.toNat? with
    | some size => some (subject, some reply, size)
    | none => none
  | _ => none

/-- Note one parsed line and answer only the startup `PING`. Later `PING`s are
numbered and withheld until the run releases that number. -/
private def S3Peer.handleLine (p : S3Peer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (line : String) : Task.EAsync IO.Error Unit := do
  if line.startsWith "CONNECT " then
    Task.EAsync.ofAsync (Task.Async.ofIO (p.log.note "CONNECT parsed"))
  else if line == "PING" then do
    let handshake ← Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
      return (← get).handshake))
    if !handshake then do
      Task.EAsync.ofAsync (Task.Async.ofIO (p.log.note "startup PING parsed"))
      match ← captureAs (p.sendFrame hooks conn peerPongLine) with
      | .ok () => Task.EAsync.ofAsync (Task.Async.ofIO (p.log.note "startup PONG sent"))
      | .error _ => pure ()
      Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
        let state ← get
        set { state with handshake := true }))
    else do
      let number ← Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
        let state ← get
        let number := state.pingCount + 1
        set { state with
                pingCount := number
                pendingPings := state.pendingPings ++ [number] }
        pure number))
      Task.EAsync.ofAsync (Task.Async.ofIO (p.log.note s!"PING parsed {number}"))
  else if line == "PONG" then
    Task.EAsync.ofAsync (Task.Async.ofIO (p.log.note "PONG parsed"))
  else if line.startsWith "SUB " then
    match line.splitOn " " with
    | ["SUB", subject, sid] => do
      Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
        let state ← get
        set { state with subs := state.subs ++ [(subject, sid)] }))
      Task.EAsync.ofAsync (Task.Async.ofIO (p.log.note s!"SUB {subject} {sid}"))
    | _ => pure ()
  else if line.startsWith "UNSUB " then
    Task.EAsync.ofAsync (Task.Async.ofIO (p.log.note line))
  else
    pure ()

/-- Record one complete publish, pairing a reply-bearing `PUB` with the `SUB`
that named the same inbox. -/
private def S3Peer.handlePub (p : S3Peer) (subject : String)
    (reply? : Option String) (payload : String) : Task.EAsync IO.Error Unit := do
  Task.EAsync.ofAsync (Task.Async.ofIO (p.log.note
    s!"PUB {subject} {reply?.getD "-"} {payload}"))
  match reply? with
  | none => pure ()
  | some inbox =>
    let sid? ← Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
      let state ← get
      pure ((state.subs.find? (fun pair => pair.1 == inbox)).map (fun pair => pair.2))))
    match sid? with
    | some sid => do
      Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
        let state ← get
        set { state with requests := state.requests ++
          [({ payload := payload, inbox := inbox, sid := sid } : S3Request)] }))
      Task.EAsync.ofAsync (Task.Async.ofIO (p.log.note
        s!"REQ {payload} {inbox} {sid}"))
      let index ← Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
        return (← get).requests.length))
      let cells ← Task.EAsync.ofAsync
        (Task.Async.ofIO (p.requestCells.atomically do return (← get)))
      match cells.toArray[index - 1]? with
      | some (cell, _) => do
        let push ← Task.EAsync.ofAsync Task.Async.push
        Task.EAsync.ofAsync (Task.Join.resolveFirst cell push (payload, inbox, sid))
      | none => pure ()
    | none =>
      Task.EAsync.ofAsync (Task.Async.ofIO (p.log.note
        s!"REQ missing-sub {payload} {inbox}"))

/-- Consume every complete command and publish payload the buffer holds,
keeping the incomplete tail for the next read. -/
private partial def S3Peer.consume (p : S3Peer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (buffer : String) : Task.EAsync IO.Error String := do
  match splitLine buffer with
  | none => pure buffer
  | some (line, rest) =>
    match pubFrameHeader? line with
    | some (subject, reply?, size) =>
      if rest.length < size + 2 then pure buffer
      else do
        let payload := String.ofList (rest.toList.take size)
        let after := String.ofList (rest.toList.drop (size + 2))
        S3Peer.handlePub p subject reply? payload
        S3Peer.consume p hooks conn after
    | none => do
      S3Peer.handleLine p hooks conn line
      S3Peer.consume p hooks conn rest

/-- Read the caller's bytes until the connection ends, noting the end. -/
private partial def S3Peer.readCommands (p : S3Peer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (buffer : String) : Task.EAsync IO.Error Unit := do
  match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
  | .error error => do
    Task.EAsync.ofAsync (Task.Async.ofIO (p.log.note s!"read error {error}"))
    Task.EAsync.fail error
  | .ok none => Task.EAsync.ofAsync (Task.Async.ofIO (p.log.note "EOF observed"))
  | .ok (some bytes) => do
    let rest ← S3Peer.consume p hooks conn (buffer ++ bytesText bytes)
    S3Peer.readCommands p hooks conn rest

/-- Greet one accepted socket, start its control loop, and parse its commands. -/
private def S3Peer.serveConnection (p : S3Peer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  match ← captureAs (Runtime.Conn.send conn hooks peerInfoLine) with
  | .error _ => pure ()
  | .ok () => do
    let _ ← Task.MonadAsync.spawn (S3Peer.controlLoop p hooks conn)
    S3Peer.readCommands p hooks conn ""

/-- **Serve until the runtime stops.** One accept at a time, each body spawned so
the next accept can happen while the previous connection is still open. -/
partial def S3Peer.serve (p : S3Peer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let conn ← Runtime.Listener.accept p.listener hooks
  let _ ← Task.MonadAsync.spawn (S3Peer.serveConnection p hooks conn)
  S3Peer.serve p hooks

/-! ## A peer served on a carrier loop of its own

The released-loop client scenario releases the loop its client was started on
and then publishes on that client from a fresh loop. The peer that completed
the handshake must keep its accepted socket served across both, so this peer
runs its listener and its connection body on a carrier loop of its own:
`start` spawns one dedicated `Runtime.run` program that binds the loopback
listener on that program's own loop, reports the bound port, and serves until
its executor stops. The caller's loops never drive this peer's loop. -/

/-- A loopback peer whose serving program runs on its own carrier loop, with
the bound port handed back once the listener exists. -/
structure ReleasedLoopPeer where
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  /-- The executor the peer's serving program is driven on. -/
  executor : Runtime.Executor 1024
  /-- The release cell whose resolution ends the peer's accept loop. -/
  stopCell : Task.Join Unit
  /-- The dedicated serving task, so a scenario can await the loop's end. -/
  serving : _root_.Task (Except IO.Error (Except IO.Error Unit))
  /-- The ordered events this peer recorded. -/
  log : EventLog

/-- Note one event on the peer's log from a computation step. -/
private def releasedNote (log : EventLog) (name : String) : Task.EAsync IO.Error Unit :=
  peerLiftIO (log.note name)

/-- Read on the peer's own loop, bounded so the connection body can observe its
executor's stop; `none` is the bound expiring with no bytes. The bound is the
body's stop watchdog, never an observation the scenario's `Then` reads. -/
private def releasedBoundedRecv (clock : Runtime.Clock) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) : Task.EAsync IO.Error (Option (Option ByteArray)) := do
  match ← Task.EAsync.ofAsync
      (Runtime.Time.withTimeout clock (Std.Time.Millisecond.Offset.ofNat 20)
        (Runtime.Conn.recv conn hooks 4096)) with
  | none => pure none
  | some (.ok bytes) => pure (some bytes)
  | some (.error error) => throw error

/-- Parse every complete command line the buffer holds, answering the handshake
`PING`, and return the incomplete tail and whether the handshake was answered. -/
private partial def releasedParseLines (log : EventLog) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (buffer : String) (answered : Bool) :
    Task.EAsync IO.Error (String × Bool) := do
  match splitLine buffer with
  | none => pure (buffer, answered)
  | some (line, rest) =>
    if line.startsWith "CONNECT " then do
      releasedNote log "CONNECT parsed"
      releasedParseLines log hooks conn rest answered
    else if line == "PING" then do
      releasedNote log "PING parsed"
      match ← captureAs (Runtime.Conn.send conn hooks peerPongLine) with
      | .ok () => releasedNote log "PONG sent"
      | .error error => releasedNote log s!"PONG failed {error}"
      releasedParseLines log hooks conn rest true
    else if line == "PONG" then do
      releasedNote log "PONG parsed"
      releasedParseLines log hooks conn rest answered
    else if line.startsWith "SUB " || line.startsWith "UNSUB " ||
        line.startsWith "PUB " || line.startsWith "HPUB " then do
      releasedNote log s!"command parsed {line}"
      releasedParseLines log hooks conn rest answered
    else
      releasedParseLines log hooks conn rest answered

/-- Hold the accepted socket open after the handshake until the peer's executor
stops, discarding anything further the caller sends. -/
private partial def releasedHold (log : EventLog) (executor : Runtime.Executor 1024)
    (clock : Runtime.Clock) (hooks : Runtime.Hooks) (conn : Runtime.Conn) :
    Task.EAsync IO.Error Unit := do
  if ← peerLiftIO (executor.isStopping : IO Bool) then
    releasedNote log "stop observed"
  else
    match ← releasedBoundedRecv clock hooks conn with
    | none => releasedHold log executor clock hooks conn
    | some none => releasedNote log "EOF observed"
    | some (some _) => releasedHold log executor clock hooks conn

/-- Read until the caller's handshake `PING` is answered, then hold the socket
open until the peer stops. -/
private partial def releasedHandshake (log : EventLog) (executor : Runtime.Executor 1024)
    (clock : Runtime.Clock) (hooks : Runtime.Hooks) (conn : Runtime.Conn)
    (buffer : String) (answered : Bool) : Task.EAsync IO.Error Unit := do
  if answered then
    releasedHold log executor clock hooks conn
  else
    match ← releasedBoundedRecv clock hooks conn with
    | none => releasedHandshake log executor clock hooks conn buffer answered
    | some none => releasedNote log "EOF before the handshake"
    | some (some bytes) =>
      match ← releasedParseLines log hooks conn (buffer ++ bytesText bytes) answered with
      | (rest, answered') =>
        releasedHandshake log executor clock hooks conn rest answered'

/-- Greet one accepted socket, answer its handshake, and hold it open until the
peer is stopped. -/
private def releasedServeConnection (log : EventLog) (executor : Runtime.Executor 1024)
    (clock : Runtime.Clock) (hooks : Runtime.Hooks) (conn : Runtime.Conn) :
    Task.EAsync IO.Error Unit := do
  match ← captureAs (Runtime.Conn.send conn hooks peerInfoLine) with
  | .error error => releasedNote log s!"INFO failed {error}"
  | .ok () => do
    releasedNote log "INFO sent"
    releasedHandshake log executor clock hooks conn "" false

/-- Accept one connection on the peer's own loop and retain its handler. -/
private partial def releasedPeerAcceptLoop (log : EventLog)
    (executor : Runtime.Executor 1024) (clock : Runtime.Clock)
    (hooks : Runtime.Hooks) (listener : Runtime.Listener)
    (conns : Task.Registry (Except IO.Error Unit)) : Task.EAsync IO.Error Unit := do
  let conn ← Runtime.Listener.accept listener hooks
  let handler ← Task.MonadAsync.spawn
    (Runtime.Conn.serveBody (releasedServeConnection log executor clock hooks) conn)
  peerLiftIO (Task.Registry.add conns handler)
  releasedPeerAcceptLoop log executor clock hooks listener conns
/-- The peer's serving program: bind its listener on this program's own loop,
publish the port, and serve until the release cell resolves. Readiness carries a
port only after the bind and the address inspection both succeeded; a failure in
either stays on the serving task, which is where the startup wait reads it. -/
private def releasedServeProgram (log : EventLog) (executor : Runtime.Executor 1024)
    (ready : IO.Promise (Except IO.Error UInt16)) (stop : Task.Join Unit) :
    Task.EAsync IO.Error Unit := do
  let listener ← peerLiftIO (Runtime.Listener.bind (Runtime.loopback 0))
  let port ← peerLiftIO do
    match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError
        "ClientPeers: the released-loop peer was bound to an IPv6 address")
  peerLiftIO (IO.Promise.resolve (.ok port) ready)
  let hooks ← peerLiftIO Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let conns ← (peerLiftIO (Task.Registry.new :
    IO (Task.Registry (Except IO.Error Unit))) : Task.EAsync IO.Error _)
  finishPeerServing listener conns []
    (releasedPeerAcceptLoop log executor clock hooks listener conns) stop

/-- Await the peer's startup and return the port it published. Readiness and the
serving task race, and whichever ends first decides the result. Readiness
resolving with a port means the listener is bound and served, so the caller
continues with that port. Readiness resolving with an error is reported with
that cause. When the serving task ends first — its bind or address inspection
failed, or it returned before publishing a port — a readiness wait would never
end, so this stops the executor, awaits the task's cleanup, and reports the
cause it carried instead of a port. -/
def ReleasedLoopPeer.awaitStartup (executor : Runtime.Executor 1024)
    (ready : IO.Promise (Except IO.Error UInt16))
    (serving : _root_.Task (Except IO.Error (Except IO.Error Unit))) : IO UInt16 := do
  let readiness : _root_.Task (Sum (Option (Except IO.Error UInt16))
      (Except IO.Error (Except IO.Error Unit))) :=
    _root_.Task.map (fun result => Sum.inl result) (IO.Promise.result? ready)
  let ending : _root_.Task (Sum (Option (Except IO.Error UInt16))
      (Except IO.Error (Except IO.Error Unit))) :=
    _root_.Task.map (fun result => Sum.inr result) serving
  match ← IO.waitAny' [readiness, ending] with
  | (Sum.inl (some (.ok port)), _) => pure port
  | (Sum.inl (some (.error error)), _) =>
    throw (IO.userError
      s!"ClientPeers: the released-loop peer reported no port: {error}")
  | (Sum.inl none, _) =>
    throw (IO.userError
      "ClientPeers: the released-loop peer's readiness ended without a port")
  | (Sum.inr _, _) => do
    executor.stop
    let cause ←
      match ← IO.wait serving with
      | .ok (.error error) => pure s!"{error}"
      | .ok (.ok ()) => pure "the serving task ended before it published a port"
      | .error error => pure s!"{error}"
    throw (IO.userError
      s!"ClientPeers: the released-loop peer stopped before its port was ready: {cause}")

/-- Start the peer on a dedicated carrier loop and return once its listener is
bound. The serving task runs on its own thread and carrier loop, driven through
`Runtime.runOn`, so the scenario's caller loops never drive the peer's loop and
vice versa; the root's shared route stays admitted by the driven lane when the
executor stops. A startup failure is the serving task's own cause, reported
rather than manufactured into a port. -/
def ReleasedLoopPeer.start : IO ReleasedLoopPeer := do
  let log ← EventLog.new
  let ready ←
    (IO.Promise.new : IO (IO.Promise (Except IO.Error UInt16)))
  let stopCell ← (Task.Join.new : IO (Task.Join Unit))
  let executor : Runtime.Executor 1024 ←
    Sched.Executor.new LeanIn.Task.Item 1024 4
  let serving ← IO.asTask
    (Runtime.withCarrierLoop fun lp =>
      Runtime.runOn lp executor (releasedServeProgram log executor ready stopCell))
    _root_.Task.Priority.dedicated
  let port ← ReleasedLoopPeer.awaitStartup executor ready serving
  pure ({ port := port, executor := executor, stopCell := stopCell, serving := serving, log := log } :
    ReleasedLoopPeer)

/-- The peer's ordered events so far. -/
def ReleasedLoopPeer.events (p : ReleasedLoopPeer) : IO (List String) := p.log.read

/-- Stop the peer's serving loop and await its end. The release cell ends the
accept loop on the peer's own route, and `finishPeerServing` aborts the
listener's accept side, closes the listener, cancels any still-running
connection handler and drains the handlers inside the serving program before the
carrier loop is released. -/
def ReleasedLoopPeer.stop (p : ReleasedLoopPeer) : IO Unit := do
  Task.Join.resolve p.stopCell (Runtime.sharedPush p.executor) ()
  match ← IO.wait p.serving with
  | .ok (.ok ()) => pure ()
  | .ok (.error error) =>
    throw (IO.userError s!"ClientPeers: the released-loop peer failed: {error}")
  | .error error =>
    throw (IO.userError s!"ClientPeers: the released-loop peer task failed: {error}")

/-! ## The transport-failure peers

The transport-failure contracts need peers that stop reading while a publish is
still on the wire and then close the socket, so the client's next read or write
fails on a connection that still had unread data. `Runtime.Io.closeWait` closes
the accepted connection without shutting its write side down and without the
`Conn.serve` wrapper, which is what leaves the peer's receive buffer dirty and
makes the kernel answer with a reset rather than a clean end of stream. -/

/-- A NATS greeting line that announces the server's payload limit. -/
def s4Info (maxPayload : Nat) : ByteArray :=
  ("INFO {\"server_id\":\"transport-leanin-client-peer\",\"max_payload\":" ++
    toString maxPayload ++ "}\r\n").toUTF8

/-- Reserve an OS-selected loopback port and close the listener, leaving a
refused port behind. The listener is closed rather than the loop being stopped:
the same runtime loop still serves the scenario's peers and resolves after the
reservation. -/
def reserveClosedLoopbackPort : IO UInt16 := do
  -- A carrier loop's accept side is stopped for the whole loop when a listener
  -- is closed, so the reservation binds and closes on a fresh carrier loop in a
  -- dedicated task; the caller's loop keeps its accept side for the peer it
  -- binds next. The fresh loop applies the queued close with one drive before
  -- it is released, so the port is retired when this returns.
  let reservation ← IO.asTask
    (Runtime.withCarrierLoop fun _ => do
      let listener ← Runtime.Listener.bind (Runtime.loopback 0)
      let port ← match ← Runtime.Listener.sockName listener with
        | .v4 addr => pure addr.port
        | .v6 _ =>
          throw (IO.userError "ClientPeers: the reserved listener was bound to an IPv6 address")
      Runtime.Listener.close listener
      let _ ← Runtime.Io.driveOnce true
      pure port)
    _root_.Task.Priority.dedicated
  match ← IO.wait reservation with
  | .ok port => pure port
  | .error error => throw error

/-- A peer that completes the handshake, reads a PUB header and a bounded prefix
of its payload, leaves the declared remainder unread, and truncates the
connection with `Runtime.Io.closeWait` once the run releases it. -/
structure ResetPeer where
  listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  log : EventLog
  /-- The release the run fires once the public publish is in the state it
  wants to observe. -/
  trigger : Signal
  /-- The subject whose PUB leaves an unread remainder. -/
  subject : String
  /-- The greeting this peer sends. -/
  info : ByteArray

/-- Bind a loopback listener. Nothing is served until `serve` runs. -/
def ResetPeer.start (subject : String) (info : ByteArray) : IO ResetPeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ClientPeers: the reset peer was bound to an IPv6 address")
  return { listener, port, log := ← EventLog.new, trigger := ← Signal.new,
           subject, info }

/-- The peer's ordered event log so far. -/
def ResetPeer.events (p : ResetPeer) : IO (List String) := p.log.read

/-- Release the peer's truncation. -/
def ResetPeer.release (p : ResetPeer) : Task.EAsync IO.Error Unit := p.trigger.fire

/-- The bounded prefix a reset peer consumes before it stops reading. -/
private def resetPrefix : Nat := 4096

/-- Read up to the bounded prefix, log the declared remainder, wait for the
run's release, and close the accepted connection without a shutdown. -/
private partial def ResetPeer.finishAfterPrefix (p : ResetPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (size : Nat) (head : String) : Task.EAsync IO.Error Unit := do
  if head.length < resetPrefix then
    match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
    | .error _ => pure ()
    | .ok none => pure ()
    | .ok (some bytes) =>
      ResetPeer.finishAfterPrefix p hooks conn size (head ++ bytesText bytes)
  else do
    let consumed := min resetPrefix head.length
    let remaining := size - min size consumed
    peerLiftIO (p.log.note s!"PUB {p.subject} {size} unread={remaining}")
    Task.EAsync.ofAsync (Task.Async.await p.trigger.handle)
    match ← captureAs (Runtime.Io.closeWait conn) with
    | .ok () => peerLiftIO (p.log.note "close completed")
    | .error _ => peerLiftIO (p.log.note "close failed")

/-- Read the caller's commands, answering the startup `PING` and leaving the
trigger PUB's payload mostly unread. -/
private partial def ResetPeer.readLoop (p : ResetPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (buffer : String) : Task.EAsync IO.Error Unit := do
  match splitLine buffer with
  | none =>
    match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
    | .error _ => pure ()
    | .ok none => pure ()
    | .ok (some bytes) => ResetPeer.readLoop p hooks conn (buffer ++ bytesText bytes)
  | some (line, rest) =>
    if line.startsWith "CONNECT " then do
      peerLiftIO (p.log.note "CONNECT parsed")
      ResetPeer.readLoop p hooks conn rest
    else if line == "PING" then do
      match ← captureAs (Runtime.Conn.send conn hooks peerPongLine) with
      | .ok () => peerLiftIO (p.log.note "PONG sent")
      | .error _ => pure ()
      ResetPeer.readLoop p hooks conn rest
    else
      match pubFrameHeader? line with
      | some (subject, _, size) =>
        if subject == p.subject then
          ResetPeer.finishAfterPrefix p hooks conn size rest
        else if rest.length < size + 2 then
          match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
          | .error _ => pure ()
          | .ok none => pure ()
          | .ok (some bytes) =>
            ResetPeer.readLoop p hooks conn (buffer ++ bytesText bytes)
        else do
          peerLiftIO (p.log.note s!"PUB {subject} {String.ofList (rest.toList.take size)}")
          ResetPeer.readLoop p hooks conn (String.ofList (rest.toList.drop (size + 2)))
      | none => ResetPeer.readLoop p hooks conn rest

/-- Serve one accepted socket. -/
private def ResetPeer.serveConnection (p : ResetPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  match ← captureAs (Runtime.Conn.send conn hooks p.info) with
  | .error _ => pure ()
  | .ok () => do
    peerLiftIO (p.log.note "INFO sent")
    ResetPeer.readLoop p hooks conn ""

/-- **Serve until the runtime stops.** -/
partial def ResetPeer.serve (p : ResetPeer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let conn ← Runtime.Listener.accept p.listener hooks
  let _ ← Task.MonadAsync.spawn (ResetPeer.serveConnection p hooks conn)
  ResetPeer.serve p hooks

/-! ## The raw-byte CONNECT detector

The TLS establishment contract has to distinguish a plaintext `CONNECT` on a
raw byte stream from a `CONNECT` the TLS child decrypted. One detector is used
by both the direct-TLS relay and the plaintext control peer, so an absence in
one case and a presence in the other are observations of the same rule rather
than two different checks. -/

/-- Note a plaintext `CONNECT` in one raw byte chunk, once per stream. -/
def noteRawConnect (seen : Std.Mutex Bool) (log : EventLog) (bytes : ByteArray) :
    IO Unit := do
  if (bytesText bytes).contains "CONNECT " then do
    let already ← seen.atomically do
      let state ← get
      if state then pure true else do set true; pure false
    if !already then log.note "raw CONNECT"

/-! ## The direct-TLS observation peer

The TLS establishment and truncation contracts need a peer that speaks the
direct-TLS preface: it sends the plaintext `INFO` itself and then relays the same
socket to one pinned `openssl s_server` child. The child's decrypted stream
carries the caller's `CONNECT` and `PING`, which this peer answers itself, and
the peer retains the accepted front socket so a truncation can close it without
sending TLS `close_notify`. -/

/-- The startup failure a direct-TLS peer's second connection exhibits. -/
inductive TlsStartErrorMode where
  /-- Half-close the raw front write side after the startup `PING`, without a
  TLS `close_notify`, while the peer's own read stays armed. -/
  | rawHalfCloseAfterPing
  deriving Repr, BEq

/-- A loopback peer that sends a plaintext `INFO`, relays the socket to a pinned
`openssl s_server` child, answers the caller's handshake, and keeps the accepted
front socket for a possible truncation. -/
structure TlsPeer where
  listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  cert : System.FilePath
  key : System.FilePath
  info : ByteArray
  log : EventLog
  pool : Runtime.BlockingPool
  children : Std.Mutex (Array (IO Unit))
  /-- How many connections the listener accepted. -/
  accepts : Std.Mutex Nat
  /-- The accepted front sockets, in accept order. -/
  fronts : Std.Mutex (List Runtime.Conn)
  /-- The run's request to truncate every retained front socket. -/
  truncate : Signal
  /-- Whether a plaintext `CONNECT` was ever observed on the raw front stream. -/
  rawConnect : Std.Mutex Bool
  /-- The startup failure this peer's later connections exhibit, when it is
  serving a start-error contract rather than an established one. -/
  startError : Option TlsStartErrorMode := none

/-- Bind the same direct-TLS peer on a chosen local port. A port of `0` asks the
OS for one; any other port rebinds the port a previous pass used after that
pass's listener was retired, so the caller's endpoint stays identical. -/
def TlsPeer.startAt (port : UInt16) (cert key : System.FilePath)
    (info : ByteArray) : IO TlsPeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback port)
  let boundPort ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ClientPeers: the TLS observation peer was bound to an IPv6 address")
  let pool ← Runtime.BlockingPool.new 4
  let children ← Std.Mutex.new (#[] : Array (IO Unit))
  return { listener, port := boundPort, cert, key, info, log := ← EventLog.new, pool,
           children, accepts := ← Std.Mutex.new 0, fronts := ← Std.Mutex.new [],
           truncate := ← Signal.new, rawConnect := ← Std.Mutex.new false,
           startError := none }

/-- Bind a loopback listener and its blocking pool. Nothing is served until
`serve` runs. -/
def TlsPeer.start (cert key : System.FilePath) (info : ByteArray) : IO TlsPeer :=
  TlsPeer.startAt 0 cert key info

/-- Bind a direct-TLS peer whose first connection is the healthy control and
whose second half-closes the raw front write side after the startup `PING`. -/
def TlsPeer.startForStartError (cert key : System.FilePath) (info : ByteArray) :
    IO TlsPeer := do
  let peer ← TlsPeer.startAt 0 cert key info
  return { peer with startError := some .rawHalfCloseAfterPing }

/-- The peer's ordered event log so far. -/
def TlsPeer.events (p : TlsPeer) : IO (List String) := p.log.read

/-- How many connections the peer accepted. -/
def TlsPeer.acceptedCount (p : TlsPeer) : IO Nat := p.accepts.atomically do return (← get)

/-- Whether a plaintext `CONNECT` was observed on the raw front stream. -/
def TlsPeer.rawConnectSeen (p : TlsPeer) : IO Bool :=
  p.rawConnect.atomically do return (← get)

/-- Ask the peer to truncate every retained front socket. -/
def TlsPeer.truncateNow (p : TlsPeer) : Task.EAsync IO.Error Unit := p.truncate.fire

/-- Run a blocking pipe action on the pool, bounded by the live clock. -/
private def TlsPeer.bounded (p : TlsPeer) (hooks : Runtime.Hooks)
    (clock : Runtime.Clock) (milliseconds : Nat) (operation : String) (act : IO α) :
    Task.EAsync IO.Error (Option α) := do
  let job := Runtime.spawnBlockingE p.pool hooks act
  match ← Task.EAsync.ofAsync (Runtime.Time.withTimeout clock
      (Std.Time.Millisecond.Offset.ofNat milliseconds) job) with
  | none => pure none
  | some (.ok value) => pure (some value)
  | some (.error error) => throw (IO.userError s!"{operation}: {error}")

/-- Start the pinned `openssl s_server` child for this peer. -/
private def TlsPeer.startChild (p : TlsPeer) :
    IO (Option (IO.Process.Child childStdio)) := do
  try
    let child ← IO.Process.spawn {
      cmd := "openssl"
      args := #["s_server", "-accept", "127.0.0.1:0", "-tls1_3",
                "-ciphersuites", "TLS_AES_256_GCM_SHA384",
                "-cert", p.cert.toString, "-key", p.key.toString]
      stdin := .piped
      stdout := .piped
      stderr := .null }
    p.children.atomically do set ((← get).push child.kill)
    return some child
  catch _ => return none

/-- Kill every child and stop the peer's blocking pool. -/
def TlsPeer.shutdown (p : TlsPeer) : IO Unit := do
  let kills ← p.children.atomically do
    let ks ← get
    set (#[] : Array (IO Unit))
    return ks
  for kill in kills do
    try kill catch _ => pure ()
  Runtime.BlockingPool.shutdown p.pool

/-- Forward the caller's raw bytes to the child, noting any plaintext `CONNECT`
before the TLS layer would have encrypted it. -/
private partial def TlsPeer.relayForward (p : TlsPeer) (hooks : Runtime.Hooks)
    (front backend : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  match ← captureAs (Runtime.Conn.recv front hooks 65536) with
  | .error error => do
    peerLiftIO (p.log.note s!"read error {error}")
    Task.EAsync.fail error
  | .ok none =>
    if p.startError.isSome then peerLiftIO (p.log.note "EOF observed")
    try Runtime.Conn.shutdown backend hooks catch _ => pure ()
  | .ok (some bytes) =>
    peerLiftIO (noteRawConnect p.rawConnect p.log bytes)
    match ← captureAs (Runtime.Conn.send backend hooks bytes) with
    | .error _ => pure ()
    | .ok () => TlsPeer.relayForward p hooks front backend

/-- Forward the child's TLS bytes to the caller. -/
private partial def TlsPeer.relayBackward (p : TlsPeer) (hooks : Runtime.Hooks)
    (front backend : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  match ← captureAs (Runtime.Conn.recv backend hooks 65536) with
  | .error _ => pure ()
  | .ok none => pure ()
  | .ok (some bytes) =>
    match ← captureAs (Runtime.Conn.send front hooks bytes) with
    | .error _ => pure ()
    | .ok () => TlsPeer.relayBackward p hooks front backend

/-- Read the child's decrypted stream: the handshake marker, then the caller's
`CONNECT` and `PING`. The withheld `PONG` is written when the `PING` arrives, so
the caller's public start completes. -/
private partial def TlsPeer.scanChild (p : TlsPeer) (hooks : Runtime.Hooks)
    (clock : Runtime.Clock) (front : Runtime.Conn)
    (child : IO.Process.Child childStdio) (handshakeSeen withholdPong : Bool) :
    Task.EAsync IO.Error Unit := do
  match ← p.bounded hooks clock 20000 "the TLS child's line" (childLine child.stdout) with
  | none => pure ()
  | some none => pure ()
  | some (some line) =>
    if line.isEmpty then
      TlsPeer.scanChild p hooks clock front child handshakeSeen withholdPong
    else if !handshakeSeen then
      if line.startsWith "CIPHER is " then do
        peerLiftIO (p.log.note "TLS complete")
        TlsPeer.scanChild p hooks clock front child true withholdPong
      else
        TlsPeer.scanChild p hooks clock front child false withholdPong
    else if line.startsWith "CONNECT " then do
      peerLiftIO (p.log.note "CONNECT parsed")
      TlsPeer.scanChild p hooks clock front child handshakeSeen withholdPong
    else if line == "PING" then do
      peerLiftIO (p.log.note "PING parsed")
      if withholdPong then do
        match ← captureAs (Runtime.Conn.shutdown front hooks) with
        | .ok () => peerLiftIO (p.log.note "FIN completed")
        | .error _ => peerLiftIO (p.log.note "FIN failed")
        peerLiftIO (p.log.note "recv armed")
      else do
        match ← p.bounded hooks clock 20000 "the TLS child's PONG write" (do
            child.stdin.write tlsPongLine
            child.stdin.flush) with
        | _ => pure ()
        peerLiftIO (p.log.note "PONG forwarded")
        TlsPeer.scanChild p hooks clock front child handshakeSeen withholdPong
    else
      TlsPeer.scanChild p hooks clock front child handshakeSeen withholdPong

/-- Serve one accepted connection: greet it in plaintext, start the TLS child,
dial it, relay both directions, and read the decrypted command stream. The
first connection answers the startup `PING`; a start-error peer's later
connections half-close the front write side instead. -/
private def TlsPeer.serveConnection (p : TlsPeer) (hooks : Runtime.Hooks)
    (clock : Runtime.Clock) (front : Runtime.Conn) (index : Nat) :
    Task.EAsync IO.Error Unit := do
  match ← captureAs (Runtime.Conn.send front hooks p.info) with
  | .error _ => pure ()
  | .ok () => do
    peerLiftIO (p.log.note "INFO sent")
    match ← peerLiftIO (p.startChild) with
    | none => pure ()
    | some child =>
      match ← p.bounded hooks clock 20000 "the TLS child's announcement read"
          (readAcceptPort child.stdout 64) with
      | none => pure ()
      | some (.error _) => pure ()
      | some (.ok port) =>
        match ← captureAs (peerLiftTransport (LeanIn.Net.Tcp.connectHost "127.0.0.1" port)) with
        | .error _ => pure ()
        | .ok client =>
          match ← captureAs (peerLiftTransport (LeanIn.Net.Tcp.claim client)) with
          | .error _ => pure ()
          | .ok backend => do
            let _ ← Task.MonadAsync.spawn (TlsPeer.relayForward p hooks front backend)
            let _ ← Task.MonadAsync.spawn (TlsPeer.relayBackward p hooks front backend)
            TlsPeer.scanChild p hooks clock front child false
              (p.startError.isSome && index != 1)

/-- **Serve until the runtime stops.** One accept at a time, naming each
accepted connection and retaining its front socket. -/
partial def TlsPeer.serve (p : TlsPeer) (hooks : Runtime.Hooks)
    (clock : Runtime.Clock) : Task.EAsync IO.Error Unit := do
  let front ← Runtime.Listener.accept p.listener hooks
  let n ← peerLiftIO (p.accepts.atomically do
    let n := (← get) + 1
    set n
    return n)
  peerLiftIO (p.log.note s!"accepted {n}")
  peerLiftIO (p.fronts.atomically do set ((← get) ++ [front]))
  let _ ← Task.MonadAsync.spawn (TlsPeer.serveConnection p hooks clock front n)
  TlsPeer.serve p hooks clock

/-- Wait for the run's truncation request and close every retained front socket
without sending TLS `close_notify`. -/
def TlsPeer.watchTruncate (p : TlsPeer) : Task.EAsync IO.Error Unit := do
  Task.EAsync.ofAsync (Task.Async.await p.truncate.handle)
  let fronts ← peerLiftIO (p.fronts.atomically do return (← get))
  for front in fronts do
    match ← captureAs (Runtime.Io.closeWait front) with
    | .ok () => peerLiftIO (p.log.note "front closed")
    | .error _ => peerLiftIO (p.log.note "front close failed")

/-! ## The protocol-terminal peer

The malformed-frame contracts need a peer that completes the handshake, sends
one malformed server frame on the run's request, and keeps reading so the
client's end of stream is observed after the terminal result. -/

/-- The malformed frame the protocol-terminal peer sends. -/
private def bogusFrame : ByteArray := "BOGUS\r\n".toUTF8

/-- A peer that completes the handshake, sends one malformed frame on request,
and keeps reading until the client's end of stream. -/
structure ProtocolPeer where
  listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  log : EventLog
  /-- The run's request for the malformed frame. -/
  bogus : EventPromise
  /-- How many connections the listener accepted. -/
  accepts : Std.Mutex Nat
  /-- The accepted connection handlers, awaited when the peer stops. -/
  conns : Task.Registry (Except IO.Error Unit)

/-- The part of the protocol peer the run reads while the peer root serves it on
its own loop: the bound port, the ordered log and the malformed-frame request. -/
structure ProtocolPeerView where
  port : UInt16
  /-- The ordered event log so far. -/
  log : EventLog
  /-- The cell the run resolves to request the malformed frame. -/
  bogus : EventPromise

/-- Bind a loopback listener. Nothing is served until `serve` runs. A failure
after the bind closes the listener again, so a startup failure leaves nothing
bound behind. -/
def ProtocolPeer.start : IO ProtocolPeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  try
    let port ← match ← Runtime.Listener.sockName listener with
      | .v4 addr => pure addr.port
      | .v6 _ =>
        throw (IO.userError "ClientPeers: the protocol peer was bound to an IPv6 address")
    return { listener, port, log := ← EventLog.new, bogus := ← EventPromise.new,
             accepts := ← Std.Mutex.new 0, conns := ← Task.Registry.new }
  catch error => do
    Runtime.Listener.close listener
    throw error

/-- The peer's ordered event log so far. -/
def ProtocolPeer.events (p : ProtocolPeer) : IO (List String) := p.log.read

/-- Append one caller-side event to the peer's log, so the run's own observation
sits in the same order as the peer's. -/
def ProtocolPeer.note (p : ProtocolPeer) (name : String) : IO Unit := p.log.note name

def ProtocolPeer.view (p : ProtocolPeer) : ProtocolPeerView :=
  { port := p.port, log := p.log, bogus := p.bogus }

/-- Ask the peer to send its malformed frame. -/
def ProtocolPeer.sendBogus (p : ProtocolPeer) : Task.EAsync IO.Error Unit :=
  p.bogus.resolve

/-- Read the caller's commands until the connection ends, noting the end. -/
private partial def ProtocolPeer.readLoop (p : ProtocolPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (buffer : String) : Task.EAsync IO.Error Unit := do
  match splitLine buffer with
  | none =>
    match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
    | .error error => do
      peerLiftIO (p.log.note s!"read error {error}")
      Task.EAsync.fail error
    | .ok none => peerLiftIO (p.log.note "EOF observed")
    | .ok (some bytes) =>
      ProtocolPeer.readLoop p hooks conn (buffer ++ bytesText bytes)
  | some (line, rest) =>
    if line.startsWith "CONNECT " then do
      peerLiftIO (p.log.note "CONNECT parsed")
      ProtocolPeer.readLoop p hooks conn rest
    else if line == "PING" then do
      match ← captureAs (Runtime.Conn.send conn hooks peerPongLine) with
      | .ok () => peerLiftIO (p.log.note "PONG sent")
      | .error _ => pure ()
      ProtocolPeer.readLoop p hooks conn rest
    else
      match pubFrameHeader? line with
      | some (subject, _, size) =>
        if rest.length < size + 2 then
          match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
          | .error error => do
            peerLiftIO (p.log.note s!"read error {error}")
            Task.EAsync.fail error
          | .ok none => peerLiftIO (p.log.note "EOF observed")
          | .ok (some bytes) =>
            ProtocolPeer.readLoop p hooks conn (buffer ++ bytesText bytes)
        else do
          peerLiftIO (p.log.note s!"PUB {subject} {String.ofList (rest.toList.take size)}")
          ProtocolPeer.readLoop p hooks conn (String.ofList (rest.toList.drop (size + 2)))
      | none =>
        if line.startsWith "SUB " then do
          peerLiftIO (p.log.note line)
          ProtocolPeer.readLoop p hooks conn rest
        else ProtocolPeer.readLoop p hooks conn rest

/-- Send the malformed frame once the run asks, and record that the send
completed. -/
private def ProtocolPeer.sendBogusWhenAsked (p : ProtocolPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  Runtime.Leaf.awaitPromiseE hooks p.bogus
  match ← captureAs (Runtime.Conn.send conn hooks bogusFrame) with
  | .ok () => peerLiftIO (p.log.note "BOGUS sent")
  | .error _ => peerLiftIO (p.log.note "BOGUS send failed")

/-- **Serve until the runtime stops.** -/
partial def ProtocolPeer.serve (p : ProtocolPeer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let conn ← Runtime.Listener.accept p.listener hooks
  let index ← peerLiftIO (p.accepts.atomically do
    let index := (← get) + 1
    set index
    return index)
  peerLiftIO (p.log.note s!"accepted {index}")
  let handler ← Task.MonadAsync.spawn (do
    match ← captureAs (Runtime.Conn.send conn hooks peerInfoLine) with
    | .error _ => pure ()
    | .ok () => do
      peerLiftIO (p.log.note "INFO sent")
      let sent ← Task.MonadAsync.spawn (ProtocolPeer.sendBogusWhenAsked p hooks conn)
      peerLiftIO (Task.Registry.add p.conns sent)
      ProtocolPeer.readLoop p hooks conn "")
  peerLiftIO (Task.Registry.add p.conns handler)
  ProtocolPeer.serve p hooks

/-- Serve the protocol peer until the run releases it. -/
def ProtocolPeer.serveUntil (p : ProtocolPeer) (hooks : Runtime.Hooks) (stop : Task.Join Unit) :
    Task.EAsync IO.Error Unit :=
  finishPeerServing p.listener p.conns [p.bogus] (p.serve hooks) stop

/-! ## The half-close peer

The peer-close and post-terminal-refusal contracts need a peer that sends a FIN
with `Runtime.Conn.shutdown` and then arms one `Runtime.Conn.recv` on the same
socket. The pinned shim leaves the handle open after a shutdown, so that read is
how the client's end of stream is observed; the peer records the FIN, the
arming, any bytes that arrive before the end, and the end itself in one ordered
log. -/

/-- A peer that answers the startup handshake, optionally parses one control
PUB, and then sends a FIN and arms one read for the client's end. -/
structure HalfClosePeer where
  listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  log : EventLog
  info : ByteArray
  /-- The control PUB after which the peer stops reading, or `none` to stop
  after the startup handshake. -/
  stopAfter : Option String
  /-- The run's request to shut the write side down. -/
  finish : EventPromise
  /-- The accepted connection handlers, awaited when the peer stops. -/
  conns : Task.Registry (Except IO.Error Unit)

/-- The part of the half-close peer the run reads while the peer root serves it
on its own loop: the bound port, the ordered log and the FIN request. -/
structure HalfClosePeerView where
  port : UInt16
  /-- The ordered event log so far. -/
  log : EventLog
  /-- The cell the run resolves to shut the write side down. -/
  finish : EventPromise

/-- Bind a loopback listener. Nothing is served until `serve` runs. A failure
after the bind closes the listener again, so a startup failure leaves nothing
bound behind. -/
def HalfClosePeer.start (info : ByteArray) (stopAfter : Option String) :
    IO HalfClosePeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  try
    let port ← match ← Runtime.Listener.sockName listener with
      | .v4 addr => pure addr.port
      | .v6 _ =>
        throw (IO.userError "ClientPeers: the half-close peer was bound to an IPv6 address")
    return { listener, port, log := ← EventLog.new, info, stopAfter,
             finish := ← EventPromise.new, conns := ← Task.Registry.new }
  catch error => do
    Runtime.Listener.close listener
    throw error

/-- The peer's ordered event log so far. -/
def HalfClosePeer.events (p : HalfClosePeer) : IO (List String) := p.log.read

/-- Append one caller-side event to the peer's log. -/
def HalfClosePeer.note (p : HalfClosePeer) (name : String) : IO Unit := p.log.note name

def HalfClosePeer.view (p : HalfClosePeer) : HalfClosePeerView :=
  { port := p.port, log := p.log, finish := p.finish }

/-- Ask the peer to shut its write side down and arm its read. -/
def HalfClosePeer.finishNow (p : HalfClosePeer) : Task.EAsync IO.Error Unit :=
  p.finish.resolve

/-- Read after the FIN until the client's end, recording any bytes that arrive
first. -/
private partial def HalfClosePeer.collect (p : HalfClosePeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
  | .error error => do
    peerLiftIO (p.log.note s!"client read error {error}")
    Task.EAsync.fail error
  | .ok none => peerLiftIO (p.log.note "client EOF observed")
  | .ok (some bytes) => do
    peerLiftIO (p.log.note s!"post-terminal bytes {bytesText bytes}")
    HalfClosePeer.collect p hooks conn

/-- Shut the write side down, arm the read, and collect until the client ends. -/
private def HalfClosePeer.finishAndArm (p : HalfClosePeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  Runtime.Leaf.awaitPromiseE hooks p.finish
  match ← captureAs (Runtime.Conn.shutdown conn hooks) with
  | .ok () => peerLiftIO (p.log.note "FIN completed")
  | .error _ => peerLiftIO (p.log.note "FIN failed")
  peerLiftIO (p.log.note "recv armed")
  HalfClosePeer.collect p hooks conn

/-- Read the caller's commands until the handshake or named PUB, then finish. -/
private partial def HalfClosePeer.readLoop (p : HalfClosePeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (handshake : Bool) (buffer : String) :
    Task.EAsync IO.Error Unit := do
  match splitLine buffer with
  | none =>
    match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
    | .error _ => pure ()
    | .ok none => pure ()
    | .ok (some bytes) =>
      HalfClosePeer.readLoop p hooks conn handshake (buffer ++ bytesText bytes)
  | some (line, rest) =>
    if line.startsWith "CONNECT " then do
      peerLiftIO (p.log.note "CONNECT parsed")
      HalfClosePeer.readLoop p hooks conn handshake rest
    else if line == "PING" then
      if handshake then
        HalfClosePeer.readLoop p hooks conn handshake rest
      else do
        match ← captureAs (Runtime.Conn.send conn hooks peerPongLine) with
        | .ok () => peerLiftIO (p.log.note "PONG sent")
        | .error _ => pure ()
        match p.stopAfter with
        | none => HalfClosePeer.finishAndArm p hooks conn
        | some _ => HalfClosePeer.readLoop p hooks conn true rest
    else
      match pubFrameHeader? line with
      | some (subject, _, size) =>
        if rest.length < size + 2 then
          match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
          | .error _ => pure ()
          | .ok none => pure ()
          | .ok (some bytes) =>
            HalfClosePeer.readLoop p hooks conn handshake (buffer ++ bytesText bytes)
        else do
          let payload := String.ofList (rest.toList.take size)
          let after := String.ofList (rest.toList.drop (size + 2))
          peerLiftIO (p.log.note s!"PUB {subject} {payload}")
          match p.stopAfter with
          | some target =>
            if subject == target then HalfClosePeer.finishAndArm p hooks conn
            else HalfClosePeer.readLoop p hooks conn handshake after
          | none => HalfClosePeer.readLoop p hooks conn handshake after
      | none => HalfClosePeer.readLoop p hooks conn handshake rest

/-- Serve one accepted socket. -/
private def HalfClosePeer.serveConnection (p : HalfClosePeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  match ← captureAs (Runtime.Conn.send conn hooks p.info) with
  | .error _ => pure ()
  | .ok () => do
    peerLiftIO (p.log.note "INFO sent")
    HalfClosePeer.readLoop p hooks conn false ""

/-- **Serve until the runtime stops.** -/
partial def HalfClosePeer.serve (p : HalfClosePeer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let conn ← Runtime.Listener.accept p.listener hooks
  let handler ← Task.MonadAsync.spawn (HalfClosePeer.serveConnection p hooks conn)
  peerLiftIO (Task.Registry.add p.conns handler)
  HalfClosePeer.serve p hooks

/-- Serve the half-close peer until the run releases it. -/
def HalfClosePeer.serveUntil (p : HalfClosePeer) (hooks : Runtime.Hooks)
    (stop : Task.Join Unit) : Task.EAsync IO.Error Unit :=
  finishPeerServing p.listener p.conns [p.finish] (p.serve hooks) stop

/-! ## The start-error peer

The `Connection.startOn` worker-connection cleanup contracts need a peer that serves a healthy
start/close as the positive control on its first connection and one natural
startup failure on its second. Both connections report the client's end with
the same `EOF observed` entry, so the control and the failed start are read
through one detector. The failure is either a greeting end before `INFO`, or a
parsed `CONNECT` and startup `PING` followed by a write-half-close that never
answers the `PING`; in both cases the peer keeps its own read armed. -/

/-- Which natural startup failure the peer's second connection exhibits. -/
inductive StartErrorMode where
  /-- Half-close the write side before sending `INFO`. -/
  | greetingEof
  /-- Send `INFO`, parse `CONNECT` and the startup `PING`, then half-close
  without answering the `PING`. -/
  | withholdStartupPong
  deriving Repr, BEq

/-- A loopback peer that serves a healthy control start on its first connection
and one named startup failure on its second. -/
structure StartErrorPeer where
  listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  log : EventLog
  mode : StartErrorMode
  /-- How many connections the listener accepted. -/
  accepts : Std.Mutex Nat

/-- Bind a loopback listener. Nothing is served until `serve` runs. -/
def StartErrorPeer.start (mode : StartErrorMode) : IO StartErrorPeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ClientPeers: the start-error peer was bound to an IPv6 address")
  return { listener, port, log := ← EventLog.new, mode,
           accepts := ← Std.Mutex.new 0 }

/-- The peer's ordered event log so far. -/
def StartErrorPeer.events (p : StartErrorPeer) : IO (List String) := p.log.read

/-- How many connections the peer accepted. -/
def StartErrorPeer.acceptedCount (p : StartErrorPeer) : IO Nat :=
  p.accepts.atomically do return (← get)

/-- Read the accepted socket until the client ends, noting the end exactly
once. -/
private partial def StartErrorPeer.collectUntilEnd (p : StartErrorPeer)
    (hooks : Runtime.Hooks) (conn : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
  | .error error => do
    peerLiftIO (p.log.note s!"read error {error}")
    Task.EAsync.fail error
  | .ok none => peerLiftIO (p.log.note "EOF observed")
  | .ok (some _) => StartErrorPeer.collectUntilEnd p hooks conn

/-- Half-close the write side, arm the read, and collect until the client ends. -/
private def StartErrorPeer.halfCloseAndArm (p : StartErrorPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  match ← captureAs (Runtime.Conn.shutdown conn hooks) with
  | .ok () => peerLiftIO (p.log.note "FIN completed")
  | .error _ => peerLiftIO (p.log.note "FIN failed")
  peerLiftIO (p.log.note "recv armed")
  StartErrorPeer.collectUntilEnd p hooks conn

/-- Answer the control connection's startup `PING` and read until it ends. -/
private partial def StartErrorPeer.readControl (p : StartErrorPeer)
    (hooks : Runtime.Hooks) (conn : Runtime.Conn) (buffer : String) :
    Task.EAsync IO.Error Unit := do
  match splitLine buffer with
  | none =>
    match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
    | .error error => do
      peerLiftIO (p.log.note s!"read error {error}")
      Task.EAsync.fail error
    | .ok none => peerLiftIO (p.log.note "EOF observed")
    | .ok (some bytes) =>
      StartErrorPeer.readControl p hooks conn (buffer ++ bytesText bytes)
  | some (line, rest) =>
    if line.startsWith "CONNECT " then do
      peerLiftIO (p.log.note "CONNECT parsed")
      StartErrorPeer.readControl p hooks conn rest
    else if line == "PING" then do
      peerLiftIO (p.log.note "PING parsed")
      match ← captureAs (Runtime.Conn.send conn hooks peerPongLine) with
      | .ok () => peerLiftIO (p.log.note "PONG sent")
      | .error _ => pure ()
      StartErrorPeer.readControl p hooks conn rest
    else StartErrorPeer.readControl p hooks conn rest

/-- Parse the greeting and startup `PING` of the failing connection, then
half-close without answering it. -/
private partial def StartErrorPeer.readUntilStartupPing (p : StartErrorPeer)
    (hooks : Runtime.Hooks) (conn : Runtime.Conn) (buffer : String) :
    Task.EAsync IO.Error Unit := do
  match splitLine buffer with
  | none =>
    match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
    | .error error => do
      peerLiftIO (p.log.note s!"read error {error}")
      Task.EAsync.fail error
    | .ok none => peerLiftIO (p.log.note "client ended before PING")
    | .ok (some bytes) =>
      StartErrorPeer.readUntilStartupPing p hooks conn (buffer ++ bytesText bytes)
  | some (line, rest) =>
    if line.startsWith "CONNECT " then do
      peerLiftIO (p.log.note "CONNECT parsed")
      StartErrorPeer.readUntilStartupPing p hooks conn rest
    else if line == "PING" then do
      peerLiftIO (p.log.note "PING parsed")
      StartErrorPeer.halfCloseAndArm p hooks conn
    else StartErrorPeer.readUntilStartupPing p hooks conn rest

/-- Serve one connection: the first is the healthy control, the second is the
peer's named startup failure. -/
private def StartErrorPeer.serveConnection (p : StartErrorPeer)
    (hooks : Runtime.Hooks) (conn : Runtime.Conn) (index : Nat) :
    Task.EAsync IO.Error Unit := do
  if index == 1 then do
    match ← captureAs (Runtime.Conn.send conn hooks peerInfoLine) with
    | .error _ => pure ()
    | .ok () => do
      peerLiftIO (p.log.note "INFO sent")
      StartErrorPeer.readControl p hooks conn ""
  else
    match p.mode with
    | .greetingEof => StartErrorPeer.halfCloseAndArm p hooks conn
    | .withholdStartupPong => do
      match ← captureAs (Runtime.Conn.send conn hooks peerInfoLine) with
      | .error _ => pure ()
      | .ok () => do
        peerLiftIO (p.log.note "INFO sent")
        StartErrorPeer.readUntilStartupPing p hooks conn ""

/-- **Serve until the runtime stops.** One accept at a time, each body spawned
so the next accept can happen while the previous connection is still open. -/
partial def StartErrorPeer.serve (p : StartErrorPeer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let conn ← Runtime.Listener.accept p.listener hooks
  let index ← peerLiftIO (p.accepts.atomically do
    let index := (← get) + 1
    set index
    return index)
  peerLiftIO (p.log.note s!"accepted {index}")
  let _ ← Task.MonadAsync.spawn (StartErrorPeer.serveConnection p hooks conn index)
  StartErrorPeer.serve p hooks

/-! ## The command-effect transport peer

The transport-cause contract parks a subscription reader, needs one positive
control message, and then resets the connection while a public publish is still
pending. This peer parses the SUB, sends that one message, stops reading at the
next PUB header, and closes the accepted connection with `Runtime.Io.closeWait`
only after the run releases it. -/

/-- A peer that sends one control message after the caller's SUB and resets the
connection after the caller's next PUB header. -/
structure TransportCausePeer where
  listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  log : EventLog
  info : ByteArray
  subject : String
  controlPayload : ByteArray
  /-- The run's request to reset the connection. -/
  trigger : Signal

/-- Bind a loopback listener. Nothing is served until `serve` runs. -/
def TransportCausePeer.start (subject : String) (controlPayload : ByteArray)
    (info : ByteArray) : IO TransportCausePeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ClientPeers: the transport-cause peer was bound to an IPv6 address")
  return { listener, port, log := ← EventLog.new, info, subject, controlPayload,
           trigger := ← Signal.new }

/-- The peer's ordered event log so far. -/
def TransportCausePeer.events (p : TransportCausePeer) : IO (List String) := p.log.read

/-- Release the peer's reset. -/
def TransportCausePeer.release (p : TransportCausePeer) : Task.EAsync IO.Error Unit :=
  p.trigger.fire

/-- Wait for the run's release, then close the accepted connection without a
shutdown. -/
private def TransportCausePeer.resetWhenAsked (p : TransportCausePeer)
    (conn : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  Task.EAsync.ofAsync (Task.Async.await p.trigger.handle)
  match ← captureAs (Runtime.Io.closeWait conn) with
  | .ok () => peerLiftIO (p.log.note "close completed")
  | .error _ => peerLiftIO (p.log.note "close failed")

/-- Read the caller's commands until the handshake and the SUB, then until the
next PUB header. -/
private partial def TransportCausePeer.readLoop (p : TransportCausePeer)
    (hooks : Runtime.Hooks) (conn : Runtime.Conn) (buffer : String) :
    Task.EAsync IO.Error Unit := do
  match splitLine buffer with
  | none =>
    match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
    | .error _ => pure ()
    | .ok none => pure ()
    | .ok (some bytes) =>
      TransportCausePeer.readLoop p hooks conn (buffer ++ bytesText bytes)
  | some (line, rest) =>
    if line.startsWith "CONNECT " then do
      peerLiftIO (p.log.note "CONNECT parsed")
      TransportCausePeer.readLoop p hooks conn rest
    else if line == "PING" then do
      match ← captureAs (Runtime.Conn.send conn hooks peerPongLine) with
      | .ok () => peerLiftIO (p.log.note "PONG sent")
      | .error _ => pure ()
      TransportCausePeer.readLoop p hooks conn rest
    else if line.startsWith "SUB " then
      match line.splitOn " " with
      | ["SUB", subject, sid] => do
        peerLiftIO (p.log.note s!"SUB {subject} {sid}")
        match ← captureAs (Runtime.Conn.send conn hooks
            (serverMsg subject sid p.controlPayload)) with
        | .ok () => peerLiftIO (p.log.note "control MSG sent")
        | .error _ => peerLiftIO (p.log.note "control MSG failed")
        TransportCausePeer.readLoop p hooks conn rest
      | _ => TransportCausePeer.readLoop p hooks conn rest
    else
      match pubFrameHeader? line with
      | some (subject, _, size) => do
        peerLiftIO (p.log.note s!"PUB header {subject} {size}")
        TransportCausePeer.resetWhenAsked p conn
      | none => TransportCausePeer.readLoop p hooks conn rest

/-- Serve one accepted socket. -/
private def TransportCausePeer.serveConnection (p : TransportCausePeer)
    (hooks : Runtime.Hooks) (conn : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  match ← captureAs (Runtime.Conn.send conn hooks p.info) with
  | .error _ => pure ()
  | .ok () => do
    peerLiftIO (p.log.note "INFO sent")
    TransportCausePeer.readLoop p hooks conn ""

/-- **Serve until the runtime stops.** -/
partial def TransportCausePeer.serve (p : TransportCausePeer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let conn ← Runtime.Listener.accept p.listener hooks
  let _ ← Task.MonadAsync.spawn (TransportCausePeer.serveConnection p hooks conn)
  TransportCausePeer.serve p hooks

/-! ## The plaintext raw-CONNECT control peer

The TLS establishment absence relation is only meaningful with a same-run
affirmative control: a plain TCP `nats://` caller whose raw bytes carry the
`CONNECT` line. This peer applies the same `noteRawConnect` detector to its raw
reads and answers the startup handshake, so the control's own start succeeds and
its detector records the plaintext line. -/

/-- A plain TCP peer that applies the shared raw-byte CONNECT detector and
answers the NATS handshake. -/
structure RawConnectPeer where
  listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  log : EventLog
  /-- Whether the shared detector saw a plaintext `CONNECT`. -/
  rawConnect : Std.Mutex Bool

/-- Bind the plain TCP control peer on a chosen local port, so a sequential pass
can reuse the endpoint a previous listener pass used. -/
def RawConnectPeer.startAt (port : UInt16) : IO RawConnectPeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback port)
  let boundPort ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ClientPeers: the raw-CONNECT peer was bound to an IPv6 address")
  return { listener, port := boundPort, log := ← EventLog.new,
           rawConnect := ← Std.Mutex.new false }

/-- Bind a loopback listener. Nothing is served until `serve` runs. -/
def RawConnectPeer.start : IO RawConnectPeer := RawConnectPeer.startAt 0

/-- The peer's ordered event log so far. -/
def RawConnectPeer.events (p : RawConnectPeer) : IO (List String) := p.log.read

/-- Whether the shared raw-byte detector saw a plaintext `CONNECT`. -/
def RawConnectPeer.rawConnectSeen (p : RawConnectPeer) : IO Bool :=
  p.rawConnect.atomically do return (← get)

/-- Answer the commands in one read. -/
private partial def RawConnectPeer.handleLines (p : RawConnectPeer)
    (hooks : Runtime.Hooks) (conn : Runtime.Conn) : List String →
    Task.EAsync IO.Error Unit
  | [] => pure ()
  | line :: rest =>
    if line.startsWith "CONNECT " then do
      peerLiftIO (p.log.note "CONNECT parsed")
      RawConnectPeer.handleLines p hooks conn rest
    else if line == "PING" then do
      match ← captureAs (Runtime.Conn.send conn hooks peerPongLine) with
      | .ok () => peerLiftIO (p.log.note "PONG sent")
      | .error _ => pure ()
      RawConnectPeer.handleLines p hooks conn rest
    else
      RawConnectPeer.handleLines p hooks conn rest

/-- Read the caller's raw bytes, applying the shared CONNECT detector before
splitting them into command lines. -/
private partial def RawConnectPeer.readLoop (p : RawConnectPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (buffer : String) : Task.EAsync IO.Error Unit := do
  match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
  | .error _ => pure ()
  | .ok none => pure ()
  | .ok (some bytes) => do
    peerLiftIO (noteRawConnect p.rawConnect p.log bytes)
    let text := buffer ++ bytesText bytes
    let parts := text.splitOn "\r\n"
    let rest := parts.getLast!
    RawConnectPeer.handleLines p hooks conn parts.dropLast
    RawConnectPeer.readLoop p hooks conn rest

/-- Serve one accepted socket. -/
private def RawConnectPeer.serveConnection (p : RawConnectPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  match ← captureAs (Runtime.Conn.send conn hooks peerInfoLine) with
  | .error _ => pure ()
  | .ok () => do
    peerLiftIO (p.log.note "INFO sent")
    RawConnectPeer.readLoop p hooks conn ""

/-- **Serve until the runtime stops.** -/
partial def RawConnectPeer.serve (p : RawConnectPeer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let conn ← Runtime.Listener.accept p.listener hooks
  let _ ← Task.MonadAsync.spawn (RawConnectPeer.serveConnection p hooks conn)
  RawConnectPeer.serve p hooks

/-! ## The public WebSocket-route peers

The `ws://` and `wss://` client contracts drive the public client against a peer
whose frame sequence the run chooses: one binary message carrying a `MSG`, one
text frame, one message split into two fragments, one ping whose pong is read
back, a public close whose socket end the peer observes (that relation promises
no Close frame or close handshake), a refused Upgrade, or an Upgrade whose
greeting is withheld. The plaintext peers bind a loopback `Runtime.Listener` and
speak RFC 6455 themselves; the secure peers relay the accepted socket to one
pinned `openssl s_server` child, whose decrypted stream carries the same frames.
The peers are fixtures: leanin-nats's production client still delegates framing to
LeanIn and owns no RFC 6455 code.

**A peer records only what it parsed.** Every event is appended to the peer's
ordered log at the site it was learned, and the frame and command values the
contract compares are stored on the peer's state, so a driver assertion can
bind the application's result to the peer's own bytes rather than to text the
driver composed.

**No bound is an observation.** Reads are bounded by the peer's subprocess
bound and the driver's own safety bound; neither is asserted as behavior.
-/

/-- One server frame: unmasked, with the shortest length encoding. -/
private def wsServerFrame (opcode : UInt8) (fin : Bool) (payload : ByteArray) :
    ByteArray :=
  Id.run do
    let n := payload.size
    let mut out := ByteArray.empty
    out := out.push ((if fin then 0x80 else 0x00) ||| opcode)
    if n ≤ 125 then
      out := out.push n.toUInt8
    else if n ≤ 65535 then
      out := out.push 126
      out := out.push ((n >>> 8).toUInt8)
      out := out.push n.toUInt8
    else
      out := out.push 127
      for i in [0:8] do
        out := out.push ((n >>> (56 - i * 8)).toUInt8)
    return out ++ payload

/-- One client frame as the peer decoded it. -/
structure WsClientFrame where
  /-- Whether this frame ends its message. -/
  fin : Bool
  /-- The frame's opcode. -/
  opcode : UInt8
  /-- The frame's unmasked payload. -/
  payload : ByteArray
  deriving BEq

/-- Decode one masked client frame, or `none` while the header or payload is
still incomplete. -/
private def wsDecodeFrame (input : ByteArray) :
    Except String (Option (WsClientFrame × ByteArray)) := do
  if input.size < 2 then return none
  let b0 := input[0]!
  let b1 := input[1]!
  if b0 &&& 0x70 != 0 then throw "a frame has non-zero RSV bits"
  let fin := b0 &&& 0x80 != 0
  let opcode := b0 &&& 0x0F
  if b1 &&& 0x80 == 0 then throw "a client frame is not masked"
  let len7 := b1 &&& 0x7F
  let mut off := 2
  let len : Nat ←
    if len7 < 126 then pure len7.toNat
    else if len7 == 126 then
      if input.size < 4 then return none
      off := 4
      pure ((input[2]!.toNat <<< 8) ||| input[3]!.toNat)
    else
      if input.size < 10 then return none
      off := 10
      let mut n : Nat := 0
      for i in [0:8] do
        n := (n <<< 8) ||| input[2 + i]!.toNat
      pure n
  if input.size < off + 4 + len then return none
  let mask := input.extract off (off + 4)
  let body := input.extract (off + 4) (off + 4 + len)
  let payload := Id.run do
    let mut out := ByteArray.empty
    for i in [0:len] do
      out := out.push (body[i]! ^^^ mask[i % 4]!)
    return out
  return some ({ fin, opcode, payload }, input.extract (off + 4 + len) input.size)

/-- The end of an HTTP head in a byte buffer: the index just past the blank
line, when the head is complete. -/
private def wsHeadEnd? (buffer : ByteArray) : Option Nat :=
  Id.run do
    if buffer.size < 4 then return none
    let mut i := 0
    while i + 4 ≤ buffer.size do
      if buffer.get! i == 13 && buffer.get! (i + 1) == 10 &&
          buffer.get! (i + 2) == 13 && buffer.get! (i + 3) == 10 then
        return some (i + 4)
      i := i + 1
    return none

/-- One header field of an HTTP head, matched case-insensitively by name. -/
private def wsHeaderField (head : String) (name : String) : Option String :=
  let needle := name.toLower ++ ":"
  (head.splitOn "\r\n").findSome? fun line =>
    if line.toLower.startsWith needle then
      some ((String.ofList (line.toList.drop needle.length)).trimAscii.toString)
    else none

/-- The one valid `101` response for the observed random key, derived with the
accept-key function the caller supplies. -/
private def ws101Response (acceptKey : String → String) (key : String) : ByteArray :=
  let accept := acceptKey key
  ("HTTP/1.1 101 Switching Protocols\r\n" ++
    "Upgrade: websocket\r\n" ++
    "Connection: Upgrade\r\n" ++
    s!"Sec-WebSocket-Accept: {accept}\r\n\r\n").toUTF8

/-- A deterministic Upgrade refusal: a non-101 status with no body. -/
private def wsRefusalResponse : ByteArray :=
  "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".toUTF8

/-- The greeting a plaintext WebSocket peer sends inside one binary message. -/
private def wsInfoLine : ByteArray :=
  "INFO {\"server_id\":\"transport-leanin-ws-peer\"}\r\n".toUTF8

/-- The fixed ping payload the ping/pong contract sends and reads back. -/
def wsPingPayload : ByteArray := ByteArray.mk #[0xDE, 0xAD, 0xBE, 0xEF]

/-- The payload the binary-delivery contract's `MSG` carries: it includes bytes
that are neither printable ASCII nor valid UTF-8 on their own. -/
def wsBinaryPayload : ByteArray := ByteArray.mk #[0x00, 0xFF, 0x7F, 0x41, 0xC3]

/-- The subject the binary- and text-frame contracts use. -/
def wsFrameSubject : String := "l3.ws.frame"

/-- The subject the fragmented-message contract subscribes on. -/
def wsFragmentedSubject : String := "l3.ws.fragmented"

/-- The payload the fragmented-message contract's `MSG` carries; it includes
bytes that are not valid UTF-8 on their own. The serialized NATS `MSG` is
split in its header across WebSocket fragments. -/
def wsFragmentedPayload : ByteArray :=
  ByteArray.mk #[0x00, 0xFF, 0x66, 0x72, 0x61, 0x67, 0x80]

/-- What one plaintext WebSocket peer was asked to do. -/
inductive WsPeerMode where
  /-- Deliver a binary `MSG` after the caller's `SUB`. -/
  | binaryDelivery
  /-- Deliver a text frame whose body would parse as a `MSG`. -/
  | textRefusal
  /-- Deliver one `MSG` as an initial binary fragment plus its continuation. -/
  | fragmentedMsg
  /-- Send one ping and read back the client's pong. -/
  | pingPong
  /-- Refuse the HTTP Upgrade. -/
  | refuseUpgrade
  /-- Complete the Upgrade and withhold the greeting. -/
  | withholdInfo
  /-- Parse the Upgrade request, hold its `101` response until the driver
  releases it, then withhold the greeting. -/
  | heldUpgrade
  deriving Repr, BEq

/-- What one plaintext WebSocket peer parsed. -/
structure WsPeerState where
  /-- The sid the caller's `SUB` named, when one was parsed. -/
  subSubject : Option String := none
  /-- The sid the caller's `SUB` named. -/
  subSid : Option String := none
  /-- The subject of the `MSG` this peer delivered, when it delivered one. -/
  deliveredSubject : Option String := none
  /-- The payload of the `MSG` this peer delivered, when it delivered one. -/
  deliveredPayload : Option ByteArray := none
  /-- Whether a binary frame carrying the `MSG` was written. -/
  binarySent : Bool := false
  /-- Whether a text frame carrying a `MSG` body was written. -/
  textSent : Bool := false
  /-- Whether the application `MSG` was written as an initial binary fragment
  plus a continuation. -/
  fragmentedMsgSent : Bool := false
  /-- The payload of the ping this peer sent. -/
  pingSent : ByteArray := ByteArray.empty
  /-- The payload of the client's pong, once read. -/
  pongReceived : Option ByteArray := none
  /-- Whether the client's Close was parsed. -/
  closeSeen : Bool := false
  /-- Whether the client's connection end was observed. -/
  endSeen : Bool := false
  /-- The commands the client sent, in parsed order. -/
  commands : List String := []

/-- A controlled loopback WebSocket peer. -/
structure WsPeer where
  listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  mode : WsPeerMode
  /-- The accept-key derivation the peer answers the Upgrade with. -/
  acceptKey : String → String
  log : EventLog
  state : Std.Mutex WsPeerState
  /-- The gate that releases a held Upgrade's `101` response. -/
  upgrade : Signal

/-- Bind a loopback listener for one mode. Nothing is served until `serve`. -/
def WsPeer.start (mode : WsPeerMode) (acceptKey : String → String) : IO WsPeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ClientPeers: the WebSocket peer was bound to an IPv6 address")
  return { listener, port, mode, acceptKey, log := ← EventLog.new,
           state := ← Std.Mutex.new {}, upgrade := ← Signal.new }

/-- The peer's ordered event log so far. -/
def WsPeer.events (p : WsPeer) : IO (List String) := p.log.read

/-- The peer's parsed state so far. -/
def WsPeer.observation (p : WsPeer) : IO WsPeerState :=
  p.state.atomically do return (← get)

/-- Release a held Upgrade so the peer answers it. Idempotent: the first release
wins and a later one is ignored, so a cleanup path may fire it unconditionally. -/
def WsPeer.releaseUpgrade (p : WsPeer) : Task.EAsync IO.Error Unit := p.upgrade.fire

/-- Read one complete HTTP head from a plaintext socket. -/
private partial def wsReadPlainHead (hooks : Runtime.Hooks) (conn : Runtime.Conn)
    (buffer : ByteArray) (fuel : Nat) :
    Task.EAsync IO.Error (Except String (ByteArray × ByteArray)) := do
  match wsHeadEnd? buffer with
  | some stop => pure (.ok (buffer.extract 0 stop, buffer.extract stop buffer.size))
  | none =>
    if fuel == 0 then pure (.error "the upgrade head did not complete within its budget")
    else
      match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
      | .error error => pure (.error s!"the upgrade head read failed: {error}")
      | .ok none => pure (.error "the socket ended before a complete upgrade head")
      | .ok (some bytes) => wsReadPlainHead hooks conn (buffer ++ bytes) (fuel - 1)

/-- Send one binary message carrying the greeting, when the mode sends one. -/
private def WsPeer.sendInfo (p : WsPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  match ← captureAs (Runtime.Conn.send conn hooks
      (wsServerFrame 0x2 true wsInfoLine)) with
  | .ok () => peerLiftIO (p.log.note "INFO sent")
  | .error _ => pure ()

/-- Send the ping the ping/pong contract reads back, once. -/
private def WsPeer.maybeSendPing (p : WsPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  if p.mode == .pingPong then
    let already ← Task.EAsync.ofAsync (Task.Async.ofIO (p.state.atomically do
      let s ← get
      if s.pingSent.isEmpty then do
        set { s with pingSent := wsPingPayload }
        pure false
      else pure true))
    unless already do
      match ← captureAs (Runtime.Conn.send conn hooks
          (wsServerFrame 0x9 true wsPingPayload)) with
      | .ok () => peerLiftIO (p.log.note "ping frame sent")
      | .error _ => pure ()
  else pure ()

/-- Deliver the mode's one message when the caller's `SUB` has been parsed. -/
private def WsPeer.deliverOnSubscribe (p : WsPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (subject sid : String) : Task.EAsync IO.Error Unit := do
  match p.mode with
  | .binaryDelivery => do
    let frame := wsServerFrame 0x2 true (serverMsg subject sid wsBinaryPayload)
    match ← captureAs (Runtime.Conn.send conn hooks frame) with
    | .ok () => do
      peerLiftIO (p.state.atomically do
        let s ← get
        set { s with binarySent := true, deliveredSubject := some subject,
                       deliveredPayload := some wsBinaryPayload })
      peerLiftIO (p.log.note "binary MSG sent")
    | .error _ => pure ()
  | .textRefusal => do
    -- The positive control: a valid binary `MSG` on the same subscription,
    -- recorded before the text frame that must not be parsed as a value.
    let control := wsServerFrame 0x2 true (serverMsg subject sid wsBinaryPayload)
    match ← captureAs (Runtime.Conn.send conn hooks control) with
    | .ok () => do
      peerLiftIO (p.state.atomically do
        let s ← get
        set { s with binarySent := true, deliveredSubject := some subject,
                       deliveredPayload := some wsBinaryPayload })
      peerLiftIO (p.log.note "binary MSG sent")
      let frame := wsServerFrame 0x1 true (serverMsg subject sid wsInfoLine)
      match ← captureAs (Runtime.Conn.send conn hooks frame) with
      | .ok () => do
        peerLiftIO (p.state.atomically do
          let s ← get
          set { s with textSent := true })
        peerLiftIO (p.log.note "text frame sent")
      | .error _ => pure ()
    | .error _ => pure ()
  | .fragmentedMsg => do
    -- One `MSG`, written as an initial binary fragment that ends inside the
    -- message followed by the continuation that finishes it.
    let message := serverMsg subject sid wsFragmentedPayload
    let cut := message.size / 2
    match ← captureAs (Runtime.Conn.send conn hooks
        (wsServerFrame 0x2 false (message.extract 0 cut))) with
    | .error _ => pure ()
    | .ok () => do
      peerLiftIO (p.log.note "MSG first binary fragment sent")
      match ← captureAs (Runtime.Conn.send conn hooks
          (wsServerFrame 0x0 true (message.extract cut message.size))) with
      | .error _ => pure ()
      | .ok () => do
        peerLiftIO (p.state.atomically do
          let s ← get
          set { s with fragmentedMsgSent := true, deliveredSubject := some subject,
                         deliveredPayload := some wsFragmentedPayload })
        peerLiftIO (p.log.note "MSG continuation fragment sent")
  | _ => pure ()

/-- Handle every complete command line the caller has sent. -/
private partial def WsPeer.consume (p : WsPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (buffer : String) : Task.EAsync IO.Error String := do
  match splitLine buffer with
  | none => pure buffer
  | some (line, rest) =>
    if line.startsWith "CONNECT " then do
      peerLiftIO (p.log.note "CONNECT parsed")
      peerLiftIO (p.state.atomically do
        let s ← get
        set { s with commands := s.commands ++ ["CONNECT"] })
      WsPeer.consume p hooks conn rest
    else if line == "PING" then do
      peerLiftIO (p.log.note "PING parsed")
      match ← captureAs (Runtime.Conn.send conn hooks
          (wsServerFrame 0x2 true peerPongLine)) with
      | .ok () => peerLiftIO (p.log.note "PONG sent")
      | .error _ => pure ()
      WsPeer.maybeSendPing p hooks conn
      WsPeer.consume p hooks conn rest
    else if line.startsWith "SUB " then
      match line.splitOn " " with
      | ["SUB", subject, sid] => do
        peerLiftIO (p.log.note s!"SUB {subject} {sid}")
        peerLiftIO (p.state.atomically do
          let s ← get
          set { s with subSubject := some subject, subSid := some sid })
        WsPeer.deliverOnSubscribe p hooks conn subject sid
        WsPeer.consume p hooks conn rest
      | _ => WsPeer.consume p hooks conn rest
    else
      match pubHeader? line with
      | some (subject, size) =>
        if rest.length < size + 2 then pure buffer
        else do
          let payload := String.ofList (rest.toList.take size)
          peerLiftIO (p.log.note s!"PUB {subject} {payload}")
          peerLiftIO (p.state.atomically do
            let s ← get
            set { s with commands := s.commands ++ [s!"PUB {subject} {payload}"] })
          WsPeer.consume p hooks conn (String.ofList (rest.toList.drop (size + 2)))
      | none => WsPeer.consume p hooks conn rest

/-- Read and handle the caller's frames until the socket ends. -/
private partial def WsPeer.serveFrames (p : WsPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (pending : IO.Ref ByteArray) (commands : IO.Ref String) :
    Task.EAsync IO.Error Unit := do
  let buffer ← Task.EAsync.ofAsync (Task.Async.ofIO pending.get)
  match wsDecodeFrame buffer with
  | .error message => peerLiftIO (p.log.note s!"frame decode failed: {message}")
  | .ok (some (frame, rest)) => do
    peerLiftIO (pending.set rest)
    match frame.opcode with
    | 0x8 => do
      peerLiftIO (p.log.note "close observed")
      peerLiftIO (p.state.atomically do
        let s ← get
        set { s with closeSeen := true })
      match ← captureAs (Runtime.Conn.send conn hooks
          (wsServerFrame 0x8 true frame.payload)) with
      | .ok () => peerLiftIO (p.log.note "close answered")
      | .error _ => pure ()
      WsPeer.serveFrames p hooks conn pending commands
    | 0x9 => do
      peerLiftIO (p.log.note "ping frame received")
      match ← captureAs (Runtime.Conn.send conn hooks
          (wsServerFrame 0xA true frame.payload)) with
      | .ok () => pure ()
      | .error _ => pure ()
      WsPeer.serveFrames p hooks conn pending commands
    | 0xA => do
      peerLiftIO (p.state.atomically do
        let s ← get
        set { s with pongReceived := some frame.payload })
      peerLiftIO (p.log.note "pong frame received")
      WsPeer.serveFrames p hooks conn pending commands
    | _ => do
      let text := bytesText frame.payload
      let current ← Task.EAsync.ofAsync (Task.Async.ofIO commands.get)
      let remaining ← WsPeer.consume p hooks conn (current ++ text)
      peerLiftIO (commands.set remaining)
      WsPeer.serveFrames p hooks conn pending commands
  | .ok none =>
    match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
    | .error error => peerLiftIO (p.log.note s!"read failed: {error}")
    | .ok none => do
      peerLiftIO (p.log.note "connection ended")
      peerLiftIO (p.state.atomically do
        let s ← get
        set { s with endSeen := true })
    | .ok (some bytes) => do
      peerLiftIO (pending.set (buffer ++ bytes))
      WsPeer.serveFrames p hooks conn pending commands

/-- Serve one accepted plaintext socket: answer or refuse the Upgrade, then run
the mode's frame sequence. -/
private def WsPeer.serveConnection (p : WsPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  match ← wsReadPlainHead hooks conn ByteArray.empty 64 with
  | .error message => peerLiftIO (p.log.note s!"upgrade head failed: {message}")
  | .ok (head, restHead) =>
    match wsHeaderField (bytesText head) "sec-websocket-key" with
    | none => peerLiftIO (p.log.note "upgrade request carried no key")
    | some key => do
      peerLiftIO (p.log.note "upgrade request parsed")
      if p.mode == .refuseUpgrade then do
        match ← captureAs (Runtime.Conn.send conn hooks wsRefusalResponse) with
        | .ok () => peerLiftIO (p.log.note "upgrade refused")
        | .error _ => pure ()
        try Runtime.Conn.shutdown conn hooks catch _ => pure ()
      else do
        if p.mode == .heldUpgrade then do
          peerLiftIO (p.log.note "upgrade held")
          Task.EAsync.ofAsync (Task.Async.await p.upgrade.handle)
        match ← captureAs (Runtime.Conn.send conn hooks (ws101Response p.acceptKey key)) with
        | .error _ => pure ()
        | .ok () => do
          peerLiftIO (p.log.note "upgrade complete")
          let pending ← Task.EAsync.ofAsync (Task.Async.ofIO (IO.mkRef restHead))
          let commands ← Task.EAsync.ofAsync (Task.Async.ofIO (IO.mkRef ""))
          match p.mode with
          | .withholdInfo =>
            WsPeer.serveFrames p hooks conn pending commands
          | .heldUpgrade =>
            WsPeer.serveFrames p hooks conn pending commands
          | _ => do
            WsPeer.sendInfo p hooks conn
            WsPeer.serveFrames p hooks conn pending commands

/-- **Serve until the runtime stops.** -/
partial def WsPeer.serve (p : WsPeer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let conn ← Runtime.Listener.accept p.listener hooks
  let _ ← Task.MonadAsync.spawn (WsPeer.serveConnection p hooks conn)
  WsPeer.serve p hooks

/-! ### The secure WebSocket peer

The `wss://` contracts whose peer must decide the frames cannot use the real
broker. This peer starts one pinned `openssl s_server` child on a loopback port
the OS chooses and reports that port as its endpoint, so the caller's TLS
connection terminates in the pinned child. The peer speaks the plaintext
WebSocket stream the child writes to its stdout and reads from its stdin: a
refusal answers the Upgrade head with a non-101 status; an established peer
answers the head, sends the greeting as one binary message, and answers the
handshake; a cut kills the child, which closes the caller's TLS connection
without a `close_notify`. -/

/-- What one secure WebSocket peer was asked to do. -/
inductive WssPeerMode where
  /-- Complete TLS and refuse the WebSocket Upgrade. -/
  | refuseUpgrade
  /-- Complete TLS and Upgrade, then withhold the greeting. -/
  | withholdInfo
  /-- Complete TLS and parse the Upgrade request, hold its `101` response until
  the driver releases it, then withhold the greeting. -/
  | heldUpgrade
  /-- Complete the handshake, then cut the caller's connection on request. -/
  | establishedCut
  deriving Repr, BEq

/-- The state a secure peer records. -/
structure WssPeerState where
  /-- Whether the child completed its TLS handshake. -/
  tlsComplete : Bool := false
  /-- Whether the decrypted Upgrade request was parsed and answered. -/
  upgradeComplete : Bool := false
  /-- Whether the greeting was written. -/
  infoSent : Bool := false
  /-- Whether the caller's `CONNECT` was parsed. -/
  connectParsed : Bool := false
  /-- Whether the caller's handshake `PING` was parsed. -/
  pingParsed : Bool := false
  /-- Whether the handshake `PONG` was written. -/
  pongSent : Bool := false
  /-- Whether the caller's Close was answered. -/
  closeAnswered : Bool := false
  /-- Whether the caller's connection was cut. -/
  cutPerformed : Bool := false
  /-- Whether the caller's end of the TLS session was observed. -/
  endSeen : Bool := false
  /-- The commands the caller sent, in parsed order. -/
  commands : List String := []

/-- A secure loopback WebSocket peer over a pinned `openssl s_server` child. -/
structure WssPeer where
  listener : Runtime.Listener
  /-- The loopback port the caller's endpoint names. -/
  port : UInt16
  /-- The loopback port the TLS child listens on. -/
  childPort : UInt16
  cert : System.FilePath
  key : System.FilePath
  mode : WssPeerMode
  /-- The accept-key derivation the peer answers the Upgrade with. -/
  acceptKey : String → String
  log : EventLog
  pool : Runtime.BlockingPool
  child : IO.Process.Child wssChildStdio
  childAlive : IO.Ref Bool
  /-- The open writer end that keeps the child's stdin a live, pollable stream. -/
  keep : IO.FS.Handle
  fifoDir : System.FilePath
  fronts : Std.Mutex (List Runtime.Conn)
  cut : Signal
  state : Std.Mutex WssPeerState
  /-- The gate that releases a held Upgrade's `101` response. -/
  upgrade : Signal

/-- Start the pinned TLS child on a reserved loopback port and bind the front
listener the caller dials. The child's stdin is a FIFO held open by this peer,
which keeps the child polling its socket; its quiet stdout carries exactly the
decrypted application stream, and `-naccept 1` ends it once the relayed session
is over. -/
def WssPeer.start (mode : WssPeerMode) (cert key : System.FilePath)
    (acceptKey : String → String) : IO WssPeer := do
  let childPort ← reserveClosedLoopbackPort
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ClientPeers: the secure WebSocket peer was bound to an IPv6 address")
  let fifoDir ← IO.FS.createTempDir
  let fifo := fifoDir / "stdin"
  let made ← IO.Process.output { cmd := "mkfifo", args := #[fifo.toString] }
  if made.exitCode != 0 then
    throw (IO.userError s!"ClientPeers: mkfifo exited {made.exitCode}: {made.stderr.trimAscii}")
  let keep ← IO.FS.Handle.mk fifo .readWrite
  let command :=
    "exec openssl s_server -quiet -naccept 1 -accept " ++
      s!"127.0.0.1:{childPort} -tls1_3 -ciphersuites TLS_AES_256_GCM_SHA384 " ++
      s!"-cert '{cert}' -key '{key}' < '{fifo}'"
  let child ← (IO.Process.spawn {
    cmd := "bash"
    args := #["-c", command]
    stdin := .null
    stdout := .piped
    stderr := .null } : IO (IO.Process.Child wssChildStdio))
  return { listener, port, childPort, cert, key, mode, acceptKey,
           log := ← EventLog.new,
           pool := ← Runtime.BlockingPool.new 4, child,
           childAlive := ← IO.mkRef true, keep, fifoDir,
           fronts := ← Std.Mutex.new [],
           cut := ← Signal.new, state := ← Std.Mutex.new {},
           upgrade := ← Signal.new }

/-- The peer's ordered event log so far. -/
def WssPeer.events (p : WssPeer) : IO (List String) := p.log.read

/-- The peer's parsed state so far. -/
def WssPeer.observation (p : WssPeer) : IO WssPeerState :=
  p.state.atomically do return (← get)

/-- Ask the peer to cut the caller's connection without a TLS `close_notify`. -/
def WssPeer.cutNow (p : WssPeer) : Task.EAsync IO.Error Unit := p.cut.fire

/-- Release a held Upgrade so the peer answers it. Idempotent: the first release
wins and a later one is ignored, so a cleanup path may fire it unconditionally. -/
def WssPeer.releaseUpgrade (p : WssPeer) : Task.EAsync IO.Error Unit := p.upgrade.fire

/-- Run a blocking child-pipe action on the pool under the live clock. The
bound is the peer's subprocess bound; it is never an observation. -/
private def WssPeer.bounded (p : WssPeer) (hooks : Runtime.Hooks)
    (clock : Runtime.Clock) (milliseconds : Nat) (operation : String) (act : IO α) :
    Task.EAsync IO.Error (Option α) := do
  let job := Runtime.spawnBlockingE p.pool hooks act
  match ← Task.EAsync.ofAsync (Runtime.Time.withTimeout clock
      (Std.Time.Millisecond.Offset.ofNat milliseconds) job) with
  | none => pure none
  | some (.ok value) => pure (some value)
  | some (.error error) => throw (IO.userError s!"{operation}: {error}")

/-- Run one bounded child-pipe write. A write that does not finish within the
bound is a failure rather than a completed step, so its caller records success
only after this returns. -/
private def WssPeer.boundedWrite (p : WssPeer) (hooks : Runtime.Hooks)
    (clock : Runtime.Clock) (milliseconds : Nat) (operation : String) (act : IO Unit) :
    Task.EAsync IO.Error Unit := do
  match ← p.bounded hooks clock milliseconds operation act with
  | some () => pure ()
  | none =>
    throw (IO.userError s!"WssPeer.serveDecrypted: {operation} did not finish within \
{milliseconds} ms")

/-- Kill the TLS child once. Its exit closes the caller's accepted connection
without a TLS `close_notify`. The child is marked dead only once a `tryWait`
or a `wait` confirms it exited, so the FIFO and directory are removed only
after the process is reaped. A kill that races with the child's own exit is
tolerated when a fresh `tryWait` confirms the exit; every other failure is
reported rather than suppressed. -/
private def WssPeer.killChild (p : WssPeer) : IO Unit := do
  if ← p.childAlive.get then do
    match ← p.child.tryWait with
    | some _ => p.childAlive.set false
    | none => do
      let killed ←
        try
          p.child.kill
          pure true
        catch error => do
          match ← p.child.tryWait with
          | some _ =>
            p.childAlive.set false
            pure false
          | none =>
            throw (IO.userError s!"ClientPeers: cannot kill the secure WebSocket child \
(pid {p.child.pid}) during cleanup: {error}")
      if killed then do
        IO.sleep 100
        match ← p.child.tryWait with
        | some _ => p.childAlive.set false
        | none => do
          let forced ←
            try
              let output ←
                IO.Process.output { cmd := "kill", args := #["-9", toString p.child.pid] }
              pure (some output)
            catch error => do
              match ← p.child.tryWait with
              | some _ => pure none
              | none =>
                throw (IO.userError s!"ClientPeers: cannot force-kill the secure WebSocket \
child (pid {p.child.pid}) during cleanup: {error}")
          match forced with
          | none => p.childAlive.set false
          | some signal =>
            if signal.exitCode == 0 then do
              let _ ← p.child.wait
              p.childAlive.set false
            else
              match ← p.child.tryWait with
              | some _ => p.childAlive.set false
              | none =>
                throw (IO.userError s!"ClientPeers: force-killing the secure WebSocket child \
(pid {p.child.pid}) during cleanup exited {signal.exitCode}: {signal.stderr.trimAscii}")

/-- Kill the child, stop the peer's blocking pool, and remove the FIFO
directory. An already removed FIFO or directory is the only tolerated removal
failure; every other filesystem error is reported with its path. -/
def WssPeer.shutdown (p : WssPeer) : IO Unit := do
  p.killChild
  Runtime.BlockingPool.shutdown p.pool
  let fifo := p.fifoDir / "stdin"
  try
    IO.FS.removeFile fifo
  catch error =>
    match error with
    | .noFileOrDirectory .. => pure ()
    | _ =>
      throw (IO.userError s!"ClientPeers: cannot remove the secure WebSocket FIFO \
{fifo} during cleanup: {error}")
  try
    IO.FS.removeDirAll p.fifoDir
  catch error =>
    match error with
    | .noFileOrDirectory .. => pure ()
    | _ =>
      throw (IO.userError s!"ClientPeers: cannot remove the secure WebSocket temporary \
directory {p.fifoDir} during cleanup: {error}")

/-- Connect the relay to the TLS child, retrying until the child is listening. -/
private partial def WssPeer.dialChild (p : WssPeer) (hooks : Runtime.Hooks)
    (clock : Runtime.Clock) (attempts : Nat) :
    Task.EAsync IO.Error (Option Runtime.Conn) := do
  if attempts == 0 then pure none
  else
    match ← captureAs (peerLiftTransport
        (LeanIn.Net.Tcp.connectHost "127.0.0.1" p.childPort)) with
    | .error _ => do
      Task.EAsync.ofAsync
        (Runtime.Time.sleep clock (Std.Time.Millisecond.Offset.ofNat 10))
      WssPeer.dialChild p hooks clock (attempts - 1)
    | .ok client =>
      match ← captureAs (peerLiftTransport (LeanIn.Net.Tcp.claim client)) with
      | .error _ => pure none
      | .ok backend => pure (some backend)

/-- One complete TLS record of the front's ciphertext, with the rest. -/
private def tlsRecordSplit? (buffer : ByteArray) : Option (ByteArray × ByteArray) :=
  if buffer.size < 5 then none
  else
    let length := (buffer.get! 3).toNat * 256 + (buffer.get! 4).toNat
    if buffer.size < 5 + length then none
    else some (buffer.extract 0 (5 + length), buffer.extract (5 + length) buffer.size)

/-- How long the relay pauses between the client's ciphertext records. It keeps
the client's Finished and its first application record from arriving in one
read, which a `select`-driven TLS child would otherwise never replay on its
stdout. The pause is fixture pacing, never an observation. -/
private def wssPaceMs : Nat := 100

/-- Send the complete records in `buffer` one at a time, pausing between them,
and return the incomplete tail. -/
private partial def wsPacedSend (hooks : Runtime.Hooks) (clock : Runtime.Clock)
    (sink : Runtime.Conn) (buffer : ByteArray) : Task.EAsync IO.Error ByteArray := do
  match tlsRecordSplit? buffer with
  | none => pure buffer
  | some (record, rest) =>
    match ← captureAs (Runtime.Conn.send sink hooks record) with
    | .error error => throw error
    | .ok () => do
      Task.EAsync.ofAsync
        (Runtime.Time.sleep clock (Std.Time.Millisecond.Offset.ofNat wssPaceMs))
      wsPacedSend hooks clock sink rest

/-- Forward the caller's ciphertext to the child, one record at a time. -/
private partial def wsPacedForward (hooks : Runtime.Hooks) (clock : Runtime.Clock)
    (source sink : Runtime.Conn) (pending : ByteArray) : Task.EAsync IO.Error Unit := do
  let rest ← wsPacedSend hooks clock sink pending
  match ← captureAs (Runtime.Conn.recv source hooks 65536) with
  | .error _ => pure ()
  | .ok none =>
    try Runtime.Conn.shutdown sink hooks catch _ => pure ()
  | .ok (some bytes) => wsPacedForward hooks clock source sink (rest ++ bytes)

/-- Forward one socket's bytes to the other without pacing. -/
private partial def wsForward (hooks : Runtime.Hooks) (source sink : Runtime.Conn) :
    Task.EAsync IO.Error Unit := do
  match ← captureAs (Runtime.Conn.recv source hooks 65536) with
  | .error _ => pure ()
  | .ok none =>
    try Runtime.Conn.shutdown sink hooks catch _ => pure ()
  | .ok (some bytes) =>
    match ← captureAs (Runtime.Conn.send sink hooks bytes) with
    | .error _ => pure ()
    | .ok () => wsForward hooks source sink

/-- Read one whole decrypted HTTP head, keeping the bytes after it. The read asks
for one byte at a time so it returns as soon as a byte is available; a larger
read would wait for its whole count on a pipe. -/
private partial def wsReadChildHead (h : IO.FS.Handle) (buffer : ByteArray) :
    IO (Except String (ByteArray × ByteArray)) := do
  match wsHeadEnd? buffer with
  | some stop => pure (.ok (buffer.extract 0 stop, buffer.extract stop buffer.size))
  | none =>
    let byte ← h.read 1
    if byte.isEmpty then pure (.error "the child output ended before the upgrade head")
    else wsReadChildHead h (buffer ++ byte)

/-- Write bytes to the child's plaintext side through the FIFO this peer holds
open. -/
private def wsWriteChild (keep : IO.FS.Handle) (bytes : ByteArray) : IO Unit := do
  keep.write bytes
  keep.flush

/-- Handle the caller's decrypted command text for a secure peer. -/
private partial def WssPeer.consumeChild (p : WssPeer) (hooks : Runtime.Hooks)
    (clock : Runtime.Clock) (child : IO.Process.Child wssChildStdio)
    (carry : String) (text : String) : Task.EAsync IO.Error String := do
  let buffer := carry ++ text
  match splitLine buffer with
  | none => pure buffer
  | some (line, rest) =>
    if line.startsWith "CONNECT " then do
      peerLiftIO (p.log.note "CONNECT parsed")
      peerLiftIO (p.state.atomically do
        let s ← get
        set { s with connectParsed := true, commands := s.commands ++ ["CONNECT"] })
      WssPeer.consumeChild p hooks clock child rest ""
    else if line == "PING" then do
      peerLiftIO (p.log.note "PING parsed")
      peerLiftIO (p.state.atomically do
        let s ← get
        set { s with pingParsed := true })
      p.boundedWrite hooks clock 20000 "the handshake PONG write"
        (wsWriteChild p.keep (wsServerFrame 0x2 true peerPongLine))
      peerLiftIO (p.log.note "PONG sent")
      peerLiftIO (p.state.atomically do
        let s ← get
        set { s with pongSent := true })
      WssPeer.consumeChild p hooks clock child rest ""
    else WssPeer.consumeChild p hooks clock child rest ""

/-- Answer the child's decrypted stream for `withholdInfo`, `heldUpgrade`, and
`establishedCut`. -/
private partial def WssPeer.serveChildFrames (p : WssPeer) (hooks : Runtime.Hooks)
    (clock : Runtime.Clock) (child : IO.Process.Child wssChildStdio)
    (pending : IO.Ref ByteArray) (commands : IO.Ref String) :
    Task.EAsync IO.Error Unit := do
  let buffer ← Task.EAsync.ofAsync (Task.Async.ofIO pending.get)
  if (bytesText buffer).contains "SSL SESSION PARAMETERS" then do
    peerLiftIO (p.log.note "connection ended")
    peerLiftIO (p.state.atomically do
      let s ← get
      set { s with endSeen := true })
  else
    match wsDecodeFrame buffer with
    | .error message => peerLiftIO (p.log.note s!"frame decode failed: {message}")
    | .ok (some (frame, rest)) => do
      peerLiftIO (pending.set rest)
      match frame.opcode with
      | 0x8 => do
        peerLiftIO (p.log.note "close observed")
        p.boundedWrite hooks clock 20000 "the close answer write"
          (wsWriteChild p.keep (wsServerFrame 0x8 true frame.payload))
        peerLiftIO (p.log.note "close answered")
        peerLiftIO (p.state.atomically do
          let s ← get
          set { s with closeAnswered := true })
      | 0x9 => do
        p.boundedWrite hooks clock 20000 "the pong frame write"
          (wsWriteChild p.keep (wsServerFrame 0xA true frame.payload))
        WssPeer.serveChildFrames p hooks clock child pending commands
      | 0xA => WssPeer.serveChildFrames p hooks clock child pending commands
      | _ => do
        let text := bytesText frame.payload
        let current ← Task.EAsync.ofAsync (Task.Async.ofIO commands.get)
        let remaining ← p.consumeChild hooks clock child current text
        peerLiftIO (commands.set remaining)
        WssPeer.serveChildFrames p hooks clock child pending commands
    | .ok none =>
      match ← p.bounded hooks clock 20000 "the TLS child's byte"
          (child.stdout.read 1) with
      | none => peerLiftIO (p.log.note "the TLS child's read did not finish within its bound")
      | some chunk =>
        if chunk.isEmpty then do
          peerLiftIO (p.log.note "TLS child output ended")
          peerLiftIO (p.state.atomically do
            let s ← get
            set { s with endSeen := true })
        else if (bytesText chunk).contains "SSL SESSION PARAMETERS" then do
          peerLiftIO (p.log.note "connection ended")
          peerLiftIO (p.state.atomically do
            let s ← get
            set { s with endSeen := true })
        else do
          peerLiftIO (pending.set (buffer ++ chunk))
          WssPeer.serveChildFrames p hooks clock child pending commands

/-- Watch for the run's cut request and kill the TLS child, closing the
caller's connection without a `close_notify`. A front that cannot be closed is
reported with its failure, and the cut is recorded only once every front
closed. -/
private def WssPeer.watchCut (p : WssPeer) : Task.EAsync IO.Error Unit := do
  Task.EAsync.ofAsync (Task.Async.await p.cut.handle)
  peerLiftIO (p.killChild)
  let fronts ← peerLiftIO (p.fronts.atomically do return (← get))
  if fronts.isEmpty then
    throw (IO.userError "WssPeer.watchCut: no accepted front connection was available to close")
  for front in fronts do
    match ← captureAs (Runtime.Io.closeWait front) with
    | .ok () => pure ()
    | .error error =>
      throw (IO.userError s!"WssPeer.watchCut: closing the accepted front connection \
failed: {error}")
  peerLiftIO (p.log.note "front closed")
  peerLiftIO (p.state.atomically do
    let s ← get
    set { s with cutPerformed := true })

/-- Answer the child's decrypted Upgrade head and run the mode's frames. -/
private def WssPeer.serveDecrypted (p : WssPeer) (hooks : Runtime.Hooks)
    (clock : Runtime.Clock) : Task.EAsync IO.Error Unit := do
  match ← p.bounded hooks clock 20000 "the upgrade head read"
      (wsReadChildHead p.child.stdout ByteArray.empty) with
  | none => peerLiftIO (p.log.note "upgrade head read did not finish")
  | some (.error message) => peerLiftIO (p.log.note message)
  | some (.ok (head, restHead)) =>
    peerLiftIO (p.log.note "TLS complete")
    peerLiftIO (p.state.atomically do
      let s ← get
      set { s with tlsComplete := true })
    match wsHeaderField (bytesText head) "sec-websocket-key" with
    | none => peerLiftIO (p.log.note "upgrade request carried no key")
    | some key =>
      peerLiftIO (p.log.note "upgrade request parsed")
      if p.mode == .refuseUpgrade then do
        p.boundedWrite hooks clock 20000 "the refusal write"
          (wsWriteChild p.keep wsRefusalResponse)
        peerLiftIO (p.log.note "upgrade refused")
      else do
        if p.mode == .heldUpgrade then do
          peerLiftIO (p.log.note "upgrade held")
          Task.EAsync.ofAsync (Task.Async.await p.upgrade.handle)
        p.boundedWrite hooks clock 20000 "the 101 write"
          (wsWriteChild p.keep (ws101Response p.acceptKey key))
        peerLiftIO (p.log.note "upgrade complete")
        peerLiftIO (p.state.atomically do
          let s ← get
          set { s with upgradeComplete := true })
        let pending ← Task.EAsync.ofAsync
          (Task.Async.ofIO (IO.mkRef restHead))
        let commands ← Task.EAsync.ofAsync
          (Task.Async.ofIO (IO.mkRef ""))
        if p.mode == .withholdInfo || p.mode == .heldUpgrade then
          WssPeer.serveChildFrames p hooks clock p.child pending commands
        else do
          p.boundedWrite hooks clock 20000 "the greeting write"
            (wsWriteChild p.keep (wsServerFrame 0x2 true wsInfoLine))
          peerLiftIO (p.log.note "INFO sent")
          peerLiftIO (p.state.atomically do
            let s ← get
            set { s with infoSent := true })
          let _ ← Task.MonadAsync.spawn (p.watchCut)
          WssPeer.serveChildFrames p hooks clock p.child pending commands

/-- Serve one accepted caller connection: relay its ciphertext to the TLS child
and read the child's decrypted Upgrade, answering or refusing it, then run the
mode's frames. -/
private def WssPeer.serveConnection (p : WssPeer) (hooks : Runtime.Hooks)
    (clock : Runtime.Clock) (front : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  match ← p.dialChild hooks clock 500 with
  | none => peerLiftIO (p.log.note "the relay could not dial the TLS child")
  | some backend => do
    let _ ← Task.MonadAsync.spawn
      (wsPacedForward hooks clock front backend ByteArray.empty)
    let _ ← Task.MonadAsync.spawn (wsForward hooks backend front)
    WssPeer.serveDecrypted p hooks clock

/-- **Serve until the runtime stops.** -/
partial def WssPeer.serve (p : WssPeer) (hooks : Runtime.Hooks)
    (clock : Runtime.Clock) : Task.EAsync IO.Error Unit := do
  let front ← Runtime.Listener.accept p.listener hooks
  peerLiftIO (p.fronts.atomically do set ((← get) ++ [front]))
  let _ ← Task.MonadAsync.spawn (p.serveConnection hooks clock front)
  WssPeer.serve p hooks clock

/-! ### The immediate TLS-alert peer

The invalid-handshake contract needs a peer that begins a real TLS endpoint and
then refuses it: it reads the client's TLS record header and answers one fatal
alert. That makes the failure immediate rather than a stall, and the recorded
header is the control that the client really began TLS on this connection. -/

/-- A `fatal alert` record carrying `handshake_failure (40)`. -/
private def tlsAlertRecord : ByteArray :=
  ByteArray.mk #[0x15, 0x03, 0x03, 0x00, 0x02, 0x02, 0x28]

/-- A loopback peer that reads one TLS record header and answers one fatal
alert. -/
structure TlsAlertPeer where
  listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  log : EventLog
  hello : Std.Mutex ByteArray

/-- Bind a loopback listener for the alert peer. -/
def TlsAlertPeer.start : IO TlsAlertPeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ClientPeers: the TLS alert peer was bound to an IPv6 address")
  return { listener, port, log := ← EventLog.new, hello := ← Std.Mutex.new ByteArray.empty }

/-- The peer's ordered event log so far. -/
def TlsAlertPeer.events (p : TlsAlertPeer) : IO (List String) := p.log.read

/-- The TLS record header the peer read, when it read one. -/
def TlsAlertPeer.helloBytes (p : TlsAlertPeer) : IO ByteArray :=
  p.hello.atomically do return (← get)

/-- Read the client's TLS record header, answer one fatal alert, and close. -/
private partial def TlsAlertPeer.serveConnection (p : TlsAlertPeer)
    (hooks : Runtime.Hooks) (conn : Runtime.Conn) (buffer : ByteArray) (fuel : Nat) :
    Task.EAsync IO.Error Unit := do
  if buffer.size ≥ 5 then do
    peerLiftIO (p.hello.atomically do set buffer)
    peerLiftIO (p.log.note "client hello header")
    match ← captureAs (Runtime.Conn.send conn hooks tlsAlertRecord) with
    | .ok () => peerLiftIO (p.log.note "alert sent")
    | .error _ => pure ()
    try Runtime.Conn.shutdown conn hooks catch _ => pure ()
  else if fuel == 0 then
    peerLiftIO (p.log.note "no client hello")
  else
    match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
    | .error _ => pure ()
    | .ok none => pure ()
    | .ok (some bytes) =>
      TlsAlertPeer.serveConnection p hooks conn (buffer ++ bytes) (fuel - 1)

/-- **Serve until the runtime stops.** -/
partial def TlsAlertPeer.serve (p : TlsAlertPeer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let conn ← Runtime.Listener.accept p.listener hooks
  let _ ← Task.MonadAsync.spawn (TlsAlertPeer.serveConnection p hooks conn ByteArray.empty 64)
  TlsAlertPeer.serve p hooks

/-! ### The reconnect/replay peer

The `L5` contract drives one public client through an established loss and one
replacement. One listener per case dispatches three scripted sessions on the
same retained endpoint: the initial session greets, answers the handshake and
the first flush, then withholds the next `PONG` and closes after the second
flush's `PING`; the first replacement is accepted and ended before its
greeting; the later replacement greets, parses the replay and answers the
queued flush.

Every parsed command is recorded with its accepted connection, so the contract
binds the retained `SUB` and the replayed `PUB` to the later replacement and
requires the failed replacement to have sent none. The fixtures reuse this
module's loopback, certificate, relay, frame and command helpers; no broker or
non-loopback service is involved, and the only time source the client reads is
the contract's own `Connection.Testing.RecoveryClock`. -/

/-- One NATS command a reconnect peer parsed, tagged with its connection. -/
structure ReconnectCommand where
  /-- The zero-based accepted connection the command arrived on. -/
  connection : Nat
  /-- The command name, or `OTHER` for a line this fixture does not model. -/
  kind : String
  /-- The subject a `SUB` or `PUB` named. -/
  subject : Option String := none
  /-- The sid a `SUB` named. -/
  sid : Option String := none
  /-- The payload a `PUB` carried. -/
  payload : Option ByteArray := none
  deriving BEq

/-- What a reconnect peer observed across its accepted connections. -/
structure ReconnectObservation where
  /-- How many connections the listener accepted. -/
  accepted : Nat := 0
  /-- Every parsed command, in arrival order across connections. -/
  commands : List ReconnectCommand := []
  /-- Whether the initial session withheld a `PONG` and closed the carrier. -/
  dropped : Bool := false

/-- The four carriers the reconnect contract drives. -/
inductive ReconnectScheme where
  | tcp
  | tls
  | ws
  | wss
  deriving Repr, BEq

/-- One loopback listener with a scripted reconnect dialogue. -/
structure ReconnectPeer where
  scheme : ReconnectScheme
  listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  cert : System.FilePath
  key : System.FilePath
  /-- The accept-key derivation the WebSocket peers answer the Upgrade with. -/
  acceptKey : String → String
  log : EventLog
  state : Std.Mutex ReconnectObservation
  pool : Runtime.BlockingPool
  children : Std.Mutex (Array (IO Unit))
  /-- The loopback ports reserved for this case's secure-WebSocket children. -/
  reserved : Std.Mutex (List UInt16)

private def ReconnectPeer.startAt (scheme : ReconnectScheme)
    (cert key : System.FilePath) (acceptKey : String → String) : IO ReconnectPeer := do
  -- The secure-WebSocket children need ports reserved before this peer binds the
  -- listener it serves. A reservation made on a carrier loop is pumped so its
  -- closed handle is released before the next bind; on the default context the
  -- next native bind retires the previous one.
  let reserved ←
    if scheme == .wss then do
      let first ← reserveClosedLoopbackPort
      let second ← reserveClosedLoopbackPort
      let third ← reserveClosedLoopbackPort
      pure [first, second, third]
    else pure ([] : List UInt16)
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ClientPeers: the reconnect peer was bound to an IPv6 address")
  return { scheme, listener, port, cert, key, acceptKey, log := ← EventLog.new,
           state := ← Std.Mutex.new {}, pool := ← Runtime.BlockingPool.new 4,
           children := ← Std.Mutex.new (#[] : Array (IO Unit)),
           reserved := ← Std.Mutex.new reserved }

/-- Bind a plaintext reconnect listener. Nothing is served until `serve`. -/
def ReconnectPeer.startTcp (acceptKey : String → String) : IO ReconnectPeer :=
  ReconnectPeer.startAt .tcp "" "" acceptKey

/-- Bind a direct-TLS reconnect listener. Nothing is served until `serve`. -/
def ReconnectPeer.startTls (cert key : System.FilePath) (acceptKey : String → String) :
    IO ReconnectPeer :=
  ReconnectPeer.startAt .tls cert key acceptKey

/-- Bind a plaintext WebSocket reconnect listener. -/
def ReconnectPeer.startWs (acceptKey : String → String) : IO ReconnectPeer :=
  ReconnectPeer.startAt .ws "" "" acceptKey

/-- Bind a secure WebSocket reconnect listener. -/
def ReconnectPeer.startWss (cert key : System.FilePath) (acceptKey : String → String) :
    IO ReconnectPeer :=
  ReconnectPeer.startAt .wss cert key acceptKey

/-- The peer's ordered event log so far. -/
def ReconnectPeer.events (p : ReconnectPeer) : IO (List String) := p.log.read

/-- Append one fixture event to the peer's log. -/
def ReconnectPeer.note (p : ReconnectPeer) (name : String) : IO Unit := p.log.note name

/-- The peer's parsed observation so far. -/
def ReconnectPeer.observation (p : ReconnectPeer) : IO ReconnectObservation :=
  p.state.atomically do return (← get)

private def ReconnectPeer.recordAccepted (p : ReconnectPeer) : IO Unit :=
  p.state.atomically do
    let s ← get
    set { s with accepted := s.accepted + 1 }

private def ReconnectPeer.record (p : ReconnectPeer) (command : ReconnectCommand) :
    IO Unit :=
  p.state.atomically do
    let s ← get
    set { s with commands := s.commands ++ [command] }

private def ReconnectPeer.registerChild (p : ReconnectPeer) (kill : IO Unit) : IO Unit :=
  p.children.atomically do set ((← get).push kill)

/-- Kill every child and stop the peer's blocking pool. -/
def ReconnectPeer.shutdown (p : ReconnectPeer) : IO Unit := do
  let kills ← p.children.atomically do
    let ks ← get
    set (#[] : Array (IO Unit))
    return ks
  for kill in kills do
    try kill catch _ => pure ()
  Runtime.BlockingPool.shutdown p.pool

/-- Run one bounded blocking-pool action for a child-pipe read or write. -/
private def ReconnectPeer.boundedIO (p : ReconnectPeer) (hooks : Runtime.Hooks)
    (clock : Runtime.Clock) (milliseconds : Nat) (operation : String) (act : IO α) :
    Task.EAsync IO.Error (Option α) := do
  let job := Runtime.spawnBlockingE p.pool hooks act
  match ← Task.EAsync.ofAsync (Runtime.Time.withTimeout clock
      (Std.Time.Millisecond.Offset.ofNat milliseconds) job) with
  | none => pure none
  | some (.ok value) => pure (some value)
  | some (.error error) => throw (IO.userError s!"{operation}: {error}")

/-- Write one frame or line to a child's plaintext side under a bound. -/
private def ReconnectPeer.childWrite (p : ReconnectPeer) (hooks : Runtime.Hooks)
    (clock : Runtime.Clock) (h : IO.FS.Handle) (bytes : ByteArray) :
    Task.EAsync IO.Error Unit := do
  match ← p.boundedIO hooks clock 20000 "the reconnect child write" (do
      h.write bytes
      h.flush) with
  | some () => pure ()
  | none =>
    throw (IO.userError "ReconnectPeer: the child write did not finish within 20000 ms")

/-- Close an accepted carrier abruptly and ignore the end's own failure, which
is the client side already being gone. -/
private def reconnectClose (conn : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  let _ ← captureAs (Runtime.Io.closeWait conn)
  pure ()

/-- Forward a decrypted child stream back to the caller. -/
private partial def reconnectRelayBackward (hooks : Runtime.Hooks)
    (front backend : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  match ← captureAs (Runtime.Conn.recv backend hooks 65536) with
  | .error _ => pure ()
  | .ok none => pure ()
  | .ok (some bytes) =>
    match ← captureAs (Runtime.Conn.send front hooks bytes) with
    | .error _ => pure ()
    | .ok () => reconnectRelayBackward hooks front backend

/-- Dial a child's announced loopback port, retrying until it listens. -/
private partial def reconnectDialChild (hooks : Runtime.Hooks) (clock : Runtime.Clock)
    (port : UInt16) (attempts : Nat) : Task.EAsync IO.Error (Option Runtime.Conn) := do
  if attempts == 0 then pure none
  else
    match ← captureAs (peerLiftTransport
        (LeanIn.Net.Tcp.connectHost "127.0.0.1" port)) with
    | .error _ => do
      Task.EAsync.ofAsync
        (Runtime.Time.sleep clock (Std.Time.Millisecond.Offset.ofNat 10))
      reconnectDialChild hooks clock port (attempts - 1)
    | .ok client =>
      match ← captureAs (peerLiftTransport (LeanIn.Net.Tcp.claim client)) with
      | .error _ => pure none
      | .ok backend => pure (some backend)

/-- The `PONG` line a plaintext or direct-TLS peer answers a caller `PING` with. -/
private def reconnectPongLine : ByteArray := peerPongLine

/-- The frame a WebSocket peer answers a caller `PING` with. -/
private def reconnectPongFrame : ByteArray := wsServerFrame 0x2 true peerPongLine

/-- Consume complete command text, recording every command and answering the
scripted `PING` count.

`index` is the accepted connection; on the initial connection the first two
`PING`s are the handshake and the first flush and the third is the second
flush, whose withheld `PONG` is followed by the scripted close. `respond`
writes one `PONG`; `abort` ends the carrier. The result is the unconsumed text,
the `PUB` header whose payload is still owed, the answered `PING` count and
whether the script ended the connection. -/
private partial def reconnectConsume (p : ReconnectPeer) (index : Nat)
    (buffer : String) (pending : Option (String × Nat)) (pings : Nat)
    (respond abort : Task.EAsync IO.Error Unit) :
    Task.EAsync IO.Error (String × Option (String × Nat) × Nat × Bool) := do
  match pending with
  | some (subject, size) =>
    if buffer.length < size + 2 then
      pure (buffer, some (subject, size), pings, false)
    else
      let payload := String.ofList (buffer.toList.take size)
      let rest := String.ofList (buffer.toList.drop (size + 2))
      peerLiftIO (p.record { connection := index, kind := "PUB", subject := some subject,
                             payload := some payload.toUTF8 })
      reconnectConsume p index rest none pings respond abort
  | none =>
    match splitLine buffer with
    | none => pure (buffer, none, pings, false)
    | some (line, rest) =>
      if line.startsWith "CONNECT " then do
        peerLiftIO (p.record { connection := index, kind := "CONNECT" })
        reconnectConsume p index rest none pings respond abort
      else if line.startsWith "SUB " then do
        match line.splitOn " " with
        | ["SUB", subject, sid] =>
          peerLiftIO (p.record { connection := index, kind := "SUB",
                                 subject := some subject, sid := some sid })
          reconnectConsume p index rest none pings respond abort
        | ["SUB", subject, _, sid] =>
          peerLiftIO (p.record { connection := index, kind := "SUB",
                                 subject := some subject, sid := some sid })
          reconnectConsume p index rest none pings respond abort
        | _ =>
          peerLiftIO (p.record { connection := index, kind := "SUB" })
          reconnectConsume p index rest none pings respond abort
      else if line == "PING" then do
        peerLiftIO (p.record { connection := index, kind := "PING" })
        if index == 0 && pings == 2 then do
          peerLiftIO (p.state.atomically do
            let s ← get
            set { s with dropped := true })
          abort
          pure (rest, none, pings, true)
        else do
          respond
          reconnectConsume p index rest none (pings + 1) respond abort
      else if line == "PONG" then do
        peerLiftIO (p.record { connection := index, kind := "PONG" })
        reconnectConsume p index rest none pings respond abort
      else if line.startsWith "PUB " then
        match pubHeader? line with
        | some (subject, size) =>
          reconnectConsume p index rest (some (subject, size)) pings respond abort
        | none =>
          reconnectConsume p index rest none pings respond abort
      else
        reconnectConsume p index rest none pings respond abort

/-! #### The plaintext reconnect session -/

private partial def reconnectTcpRead (p : ReconnectPeer) (hooks : Runtime.Hooks)
    (index : Nat) (conn : Runtime.Conn) (buffer : String)
    (pending : Option (String × Nat)) (pings : Nat) : Task.EAsync IO.Error Unit := do
  let respond : Task.EAsync IO.Error Unit := do
    let _ ← captureAs (Runtime.Conn.send conn hooks reconnectPongLine)
    pure ()
  let abort : Task.EAsync IO.Error Unit := reconnectClose conn
  match ← reconnectConsume p index buffer pending pings respond abort with
  | (rest, pending', pings', aborted) =>
    if aborted then pure ()
    else
      match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
      | .error _ => pure ()
      | .ok none => pure ()
      | .ok (some bytes) =>
        reconnectTcpRead p hooks index conn
          (rest ++ (String.fromUTF8? bytes).getD "") pending' pings'

private def reconnectTcpServe (p : ReconnectPeer) (hooks : Runtime.Hooks)
    (index : Nat) (conn : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  if index == 1 then do
    peerLiftIO (p.note s!"connection {index} accepted and ended before the greeting")
    reconnectClose conn
  else do
    match ← captureAs (Runtime.Conn.send conn hooks peerInfoLine) with
    | .error _ => reconnectClose conn
    | .ok () =>
      peerLiftIO (p.note s!"connection {index} greeted")
      reconnectTcpRead p hooks index conn "" none 0

/-! #### The direct-TLS reconnect session -/

/-- Start one pinned TLS server child for this accepted connection. -/
private def ReconnectPeer.startTlsChild (p : ReconnectPeer) :
    IO (Option (IO.Process.Child childStdio)) := do
  try
    let child ← IO.Process.spawn {
      cmd := "openssl"
      args := #["s_server", "-accept", "127.0.0.1:0", "-tls1_3",
                "-ciphersuites", "TLS_AES_256_GCM_SHA384",
                "-cert", p.cert.toString, "-key", p.key.toString]
      stdin := .piped
      stdout := .piped
      stderr := .null }
    p.registerChild (do try child.kill catch _ => pure ())
    return some child
  catch error => do
    p.note s!"the TLS child could not start: {error}"
    return none

private partial def reconnectTlsRead (p : ReconnectPeer) (hooks : Runtime.Hooks)
    (clock : Runtime.Clock) (index : Nat) (front : Runtime.Conn)
    (child : IO.Process.Child childStdio) (buffer : String)
    (pending : Option (String × Nat)) (pings : Nat) : Task.EAsync IO.Error Unit := do
  let kill : IO Unit := do try child.kill catch _ => pure ()
  let respond : Task.EAsync IO.Error Unit :=
    p.childWrite hooks clock child.stdin tlsPongLine
  let abort : Task.EAsync IO.Error Unit := do
    reconnectClose front
    peerLiftIO kill
  match ← p.boundedIO hooks clock 20000 "the TLS child's line" (childLine child.stdout) with
  | none => peerLiftIO kill
  | some none => peerLiftIO kill
  | some (some line) =>
    let text := buffer ++ line ++ "\r\n"
    match ← reconnectConsume p index text pending pings respond abort with
    | (rest, pending', pings', aborted) =>
      if aborted then pure ()
      else reconnectTlsRead p hooks clock index front child rest pending' pings'

private def reconnectTlsServe (p : ReconnectPeer) (hooks : Runtime.Hooks)
    (clock : Runtime.Clock) (index : Nat) (front : Runtime.Conn) :
    Task.EAsync IO.Error Unit := do
  if index == 1 then do
    peerLiftIO (p.note s!"connection {index} accepted and ended before the greeting")
    reconnectClose front
  else do
    match ← captureAs (Runtime.Conn.send front hooks peerInfoLine) with
    | .error _ => reconnectClose front
    | .ok () =>
      match ← peerLiftIO (p.startTlsChild) with
      | none =>
        peerLiftIO (p.note "the TLS child could not start")
        reconnectClose front
      | some child =>
        match ← p.boundedIO hooks clock 20000 "the TLS child's announcement"
            (readAcceptPort child.stdout 64) with
        | none => do
          peerLiftIO (do try child.kill catch _ => pure ())
          reconnectClose front
        | some (.error message) => do
          peerLiftIO (p.note message)
          peerLiftIO (do try child.kill catch _ => pure ())
          reconnectClose front
        | some (.ok port) =>
          peerLiftIO (p.note s!"connection {index} TLS child announced {port}")
          match ← reconnectDialChild hooks clock port 100 with
          | none => do
            peerLiftIO (p.note "the TLS relay could not dial the child")
            peerLiftIO (do try child.kill catch _ => pure ())
            reconnectClose front
          | some backend => do
            let _ ← Task.MonadAsync.spawn
              (relayForward hooks front backend)
            let _ ← Task.MonadAsync.spawn
              (reconnectRelayBackward hooks front backend)
            peerLiftIO (p.note s!"connection {index} greeted")
            reconnectTlsRead p hooks clock index front child "" none 0

/-! #### The plaintext WebSocket reconnect session -/

private partial def reconnectWsFrames (p : ReconnectPeer) (hooks : Runtime.Hooks)
    (index : Nat) (conn : Runtime.Conn) (pending : IO.Ref ByteArray)
    (commands : IO.Ref String) (pendingPub : Option (String × Nat)) (pings : Nat) :
    Task.EAsync IO.Error Unit := do
  let buffer ← Task.EAsync.ofAsync (Task.Async.ofIO pending.get)
  match wsDecodeFrame buffer with
  | .error message => do
    peerLiftIO (p.note s!"frame decode failed: {message}")
    reconnectClose conn
  | .ok none =>
    match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
    | .error _ => reconnectClose conn
    | .ok none => reconnectClose conn
    | .ok (some bytes) => do
      peerLiftIO (pending.set (buffer ++ bytes))
      reconnectWsFrames p hooks index conn pending commands pendingPub pings
  | .ok (some (frame, rest)) => do
    peerLiftIO (pending.set rest)
    match frame.opcode with
    | 0x8 => do
      peerLiftIO (p.note "close frame observed")
      let _ ← captureAs (Runtime.Conn.send conn hooks
        (wsServerFrame 0x8 true frame.payload))
      reconnectClose conn
    | 0x9 => do
      let _ ← captureAs (Runtime.Conn.send conn hooks
        (wsServerFrame 0xA true frame.payload))
      reconnectWsFrames p hooks index conn pending commands pendingPub pings
    | 0xA =>
      reconnectWsFrames p hooks index conn pending commands pendingPub pings
    | _ => do
      let current ← Task.EAsync.ofAsync (Task.Async.ofIO commands.get)
      let respond : Task.EAsync IO.Error Unit := do
        let _ ← captureAs (Runtime.Conn.send conn hooks reconnectPongFrame)
        pure ()
      let abort : Task.EAsync IO.Error Unit := reconnectClose conn
      match ← reconnectConsume p index (current ++ bytesText frame.payload)
          pendingPub pings respond abort with
      | (remaining, pending', pings', aborted) => do
        peerLiftIO (commands.set remaining)
        if aborted then pure ()
        else reconnectWsFrames p hooks index conn pending commands pending' pings'

private def reconnectWsServe (p : ReconnectPeer) (hooks : Runtime.Hooks)
    (index : Nat) (conn : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  match ← wsReadPlainHead hooks conn ByteArray.empty 64 with
  | .error message => do
    peerLiftIO (p.note s!"upgrade head failed: {message}")
    reconnectClose conn
  | .ok (head, restHead) =>
    match wsHeaderField (bytesText head) "sec-websocket-key" with
    | none => do
      peerLiftIO (p.note "upgrade request carried no key")
      reconnectClose conn
    | some key => do
      match ← captureAs (Runtime.Conn.send conn hooks (ws101Response p.acceptKey key)) with
      | .error _ => reconnectClose conn
      | .ok () => do
        if index == 1 then do
          peerLiftIO (p.note s!"connection {index} upgraded and ended before the greeting")
          reconnectClose conn
        else do
          let _ ← captureAs (Runtime.Conn.send conn hooks
            (wsServerFrame 0x2 true wsInfoLine))
          peerLiftIO (p.note s!"connection {index} greeted")
          let pending ← Task.EAsync.ofAsync (Task.Async.ofIO (IO.mkRef restHead))
          let commands ← Task.EAsync.ofAsync (Task.Async.ofIO (IO.mkRef ""))
          reconnectWsFrames p hooks index conn pending commands none 0

/-! #### The secure WebSocket reconnect session -/

/-- One per-connection TLS child, its FIFO writer and its cleanup. -/
private structure WssReconnectChild where
  child : IO.Process.Child wssChildStdio
  keep : IO.FS.Handle
  /-- The loopback port the child watches. -/
  port : UInt16
  /-- Kill the child and remove its FIFO and directory. -/
  kill : IO Unit

/-- Start one pinned TLS server child for this accepted connection, on a port
the OS chooses, with the run-generated certificate. -/
private def ReconnectPeer.startWssChild (p : ReconnectPeer) :
    IO (Option WssReconnectChild) := do
  try
    let reservedPort ← p.reserved.atomically do
      let ports ← get
      match ports with
      | port :: rest => do
        set rest
        return some port
      | [] => return none
    let childPort ← match reservedPort with
      | some port => pure port
      | none => throw (IO.userError "ClientPeers: no reserved child port was left")
    let fifoDir ← IO.FS.createTempDir
    let fifo := fifoDir / "stdin"
    let made ← IO.Process.output { cmd := "mkfifo", args := #[fifo.toString] }
    if made.exitCode != 0 then
      throw (IO.userError s!"ClientPeers: mkfifo exited {made.exitCode}")
    let keep ← IO.FS.Handle.mk fifo .readWrite
    let command :=
      "exec openssl s_server -quiet -naccept 1 -accept " ++
        s!"127.0.0.1:{childPort} -tls1_3 -ciphersuites TLS_AES_256_GCM_SHA384 " ++
        s!"-cert '{p.cert}' -key '{p.key}' < '{fifo}'"
    let child ← (IO.Process.spawn {
      cmd := "bash"
      args := #["-c", command]
      stdin := .null
      stdout := .piped
      stderr := .null } : IO (IO.Process.Child wssChildStdio))
    let kill : IO Unit := do
      try child.kill catch _ => pure ()
      try IO.FS.removeFile fifo catch _ => pure ()
      try IO.FS.removeDirAll fifoDir catch _ => pure ()
    p.registerChild kill
    return some { child, keep, port := childPort, kill }
  catch error => do
    p.note s!"the secure WebSocket child could not start: {error}"
    return none

private partial def reconnectWssFrames (p : ReconnectPeer) (hooks : Runtime.Hooks)
    (clock : Runtime.Clock) (index : Nat) (front : Runtime.Conn)
    (wc : WssReconnectChild) (pending : IO.Ref ByteArray) (commands : IO.Ref String)
    (pendingPub : Option (String × Nat)) (pings : Nat) : Task.EAsync IO.Error Unit := do
  let abortNow : Task.EAsync IO.Error Unit := do
    reconnectClose front
    peerLiftIO wc.kill
  let buffer ← Task.EAsync.ofAsync (Task.Async.ofIO pending.get)
  match wsDecodeFrame buffer with
  | .error message => do
    peerLiftIO (p.note s!"frame decode failed: {message}")
    abortNow
  | .ok none =>
    match ← p.boundedIO hooks clock 20000 "the TLS child's byte"
        (wc.child.stdout.read 1) with
    | none => abortNow
    | some chunk =>
      if chunk.isEmpty then abortNow
      else do
        peerLiftIO (pending.set (buffer ++ chunk))
        reconnectWssFrames p hooks clock index front wc pending commands pendingPub pings
  | .ok (some (frame, rest)) => do
    peerLiftIO (pending.set rest)
    match frame.opcode with
    | 0x8 => do
      peerLiftIO (p.note "close frame observed")
      p.childWrite hooks clock wc.keep
        (wsServerFrame 0x8 true frame.payload)
      abortNow
    | 0x9 => do
      p.childWrite hooks clock wc.keep (wsServerFrame 0xA true frame.payload)
      reconnectWssFrames p hooks clock index front wc pending commands pendingPub pings
    | 0xA =>
      reconnectWssFrames p hooks clock index front wc pending commands pendingPub pings
    | _ => do
      let current ← Task.EAsync.ofAsync (Task.Async.ofIO commands.get)
      let respond : Task.EAsync IO.Error Unit :=
        p.childWrite hooks clock wc.keep reconnectPongFrame
      match ← reconnectConsume p index (current ++ bytesText frame.payload)
          pendingPub pings respond abortNow with
      | (remaining, pending', pings', aborted) => do
        peerLiftIO (commands.set remaining)
        if aborted then pure ()
        else
          reconnectWssFrames p hooks clock index front wc pending commands pending' pings'

private def reconnectWssServe (p : ReconnectPeer) (hooks : Runtime.Hooks)
    (clock : Runtime.Clock) (index : Nat) (front : Runtime.Conn) :
    Task.EAsync IO.Error Unit := do
  match ← peerLiftIO (p.startWssChild) with
  | none => do
    peerLiftIO (p.note "the secure WebSocket child could not start")
    reconnectClose front
  | some wc =>
    match ← reconnectDialChild hooks clock wc.port 100 with
    | none => do
      peerLiftIO wc.kill
      reconnectClose front
    | some backend => do
      let _ ← Task.MonadAsync.spawn
        (wsPacedForward hooks clock front backend ByteArray.empty)
      let _ ← Task.MonadAsync.spawn (wsForward hooks backend front)
      match ← p.boundedIO hooks clock 20000 "the upgrade head read"
          (wsReadChildHead wc.child.stdout ByteArray.empty) with
      | none => do
        peerLiftIO (p.note "the upgrade head read did not finish")
        peerLiftIO wc.kill
        reconnectClose front
      | some (.error message) => do
        peerLiftIO (p.note message)
        peerLiftIO wc.kill
        reconnectClose front
      | some (.ok (head, restHead)) =>
        match wsHeaderField (bytesText head) "sec-websocket-key" with
        | none => do
          peerLiftIO (p.note "upgrade request carried no key")
          peerLiftIO wc.kill
          reconnectClose front
        | some key => do
          p.childWrite hooks clock wc.keep (ws101Response p.acceptKey key)
          if index == 1 then do
            peerLiftIO (p.note s!"connection {index} upgraded and ended before the greeting")
            peerLiftIO wc.kill
            reconnectClose front
          else do
            p.childWrite hooks clock wc.keep (wsServerFrame 0x2 true wsInfoLine)
            peerLiftIO (p.note s!"connection {index} greeted")
            let pending ← Task.EAsync.ofAsync (Task.Async.ofIO (IO.mkRef restHead))
            let commands ← Task.EAsync.ofAsync (Task.Async.ofIO (IO.mkRef ""))
            reconnectWssFrames p hooks clock index front wc pending commands none 0

/-! #### The shared accept loop -/

private partial def ReconnectPeer.serveFrom (p : ReconnectPeer) (hooks : Runtime.Hooks)
    (clock : Runtime.Clock) (index : Nat) : Task.EAsync IO.Error Unit := do
  let conn ← Runtime.Listener.accept p.listener hooks
  peerLiftIO (p.recordAccepted)
  peerLiftIO (p.note s!"connection {index} accepted")
  let _ ← Task.MonadAsync.spawn
    (match p.scheme with
     | .tcp => reconnectTcpServe p hooks index conn
     | .tls => reconnectTlsServe p hooks clock index conn
     | .ws => reconnectWsServe p hooks index conn
     | .wss => reconnectWssServe p hooks clock index conn)
  ReconnectPeer.serveFrom p hooks clock (index + 1)

/-- **Serve until the runtime stops.** One accept at a time; each scripted
session runs on its own task so the next accept is already pending. -/
partial def ReconnectPeer.serve (p : ReconnectPeer) (hooks : Runtime.Hooks)
    (clock : Runtime.Clock) : Task.EAsync IO.Error Unit :=
  ReconnectPeer.serveFrom p hooks clock 0

/-! ### The worker-carrier reconnect peer

One loopback listener for the worker-lane reconnect and carrier contracts. It
accepts several connections, greets each one with the fixed `INFO` (or withholds
a replacement's greeting behind a driver gate), parses the connection-tagged
NATS commands, answers `PING` with `PONG`, and records when the client ends an
accepted connection. The initial connection withholds the third `PING`'s `PONG`
and drops the connection; later connections serve the replay and the final
flush. The direct-TLS and secure-WebSocket peers terminate TLS in pinned
`openssl s_server` children started with a run-generated certificate, and a
secure-WebSocket replacement holds its greeting until the driver releases it. -/

inductive WorkerCarrierScheme where
  | tcp
  | tls
  | wss
  deriving Repr, BEq

/-- One NATS command the worker-carrier peer parsed, tagged with its connection. -/
structure WorkerCarrierCommand where
  /-- The zero-based accepted connection the command arrived on. -/
  connection : Nat
  /-- The command name. -/
  kind : String
  /-- The subject a `SUB` or `PUB` named. -/
  subject : Option String := none
  /-- The sid a `SUB` or `UNSUB` named. -/
  sid : Option String := none
  /-- The payload a `PUB` carried. -/
  payload : Option ByteArray := none
  deriving BEq

/-- What the worker-carrier peer observed across its accepted connections. -/
structure WorkerCarrierObservation where
  /-- How many connections the listener accepted. -/
  accepted : Nat := 0
  /-- Every parsed command, in arrival order across connections. -/
  commands : List WorkerCarrierCommand := []
  /-- Whether the initial session withheld a `PONG` and dropped the carrier. -/
  dropped : Bool := false
  /-- The connections whose TLS handshake completed. -/
  tlsCompleted : List Nat := []
  /-- The connections that received the peer's greeting. -/
  greeted : List Nat := []
  /-- The connections whose client end was observed. -/
  eofConnections : List Nat := []

/-- One loopback listener for a worker-lane reconnect or carrier contract. -/
structure WorkerCarrierPeer where
  scheme : WorkerCarrierScheme
  /-- Whether a replacement's greeting waits for the driver's gate. -/
  holdReplacementGreeting : Bool
  listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  cert : System.FilePath
  key : System.FilePath
  /-- The accept-key derivation the WebSocket peer answers the Upgrade with. -/
  acceptKey : String → String
  log : EventLog
  state : Std.Mutex WorkerCarrierObservation
  pool : Runtime.BlockingPool
  children : Std.Mutex (Array (IO Unit))
  /-- The loopback ports reserved for this peer's secure-WebSocket children. -/
  reserved : Std.Mutex (List UInt16)
  /-- The gate that releases a held replacement greeting. -/
  greetingGate : EventPromise
  /-- The accepted connection handlers and relays, drained when the peer stops. -/
  conns : Task.Registry (Except IO.Error Unit)

/-- The data-only view of the worker-carrier peer's run. -/
structure WorkerCarrierPeerView where
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  log : EventLog
  state : Std.Mutex WorkerCarrierObservation
  /-- The gate that releases a held replacement greeting. -/
  greetingGate : EventPromise

/-- Bind one worker-carrier listener. Nothing is served until `serve` runs. -/
def WorkerCarrierPeer.startAt (scheme : WorkerCarrierScheme)
    (holdReplacementGreeting : Bool) (cert key : System.FilePath)
    (acceptKey : String → String) : IO WorkerCarrierPeer := do
  let reserved ←
    if scheme == .wss then do
      let first ← reserveClosedLoopbackPort
      let second ← reserveClosedLoopbackPort
      let third ← reserveClosedLoopbackPort
      let fourth ← reserveClosedLoopbackPort
      pure [first, second, third, fourth]
    else pure ([] : List UInt16)
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ClientPeers: the worker-carrier peer was bound to an IPv6 address")
  return { scheme, holdReplacementGreeting, listener, port, cert, key, acceptKey,
           log := ← EventLog.new, state := ← Std.Mutex.new {},
           pool := ← Runtime.BlockingPool.new 4,
           children := ← Std.Mutex.new (#[] : Array (IO Unit)),
           reserved := ← Std.Mutex.new reserved,
           greetingGate := ← EventPromise.new,
           conns := ← Task.Registry.new }

/-- Bind a plaintext worker-carrier reconnect listener. -/
def WorkerCarrierPeer.startTcp (holdReplacementGreeting : Bool)
    (acceptKey : String → String) : IO WorkerCarrierPeer :=
  WorkerCarrierPeer.startAt .tcp holdReplacementGreeting "" "" acceptKey

/-- Bind a direct-TLS worker-carrier listener. -/
def WorkerCarrierPeer.startTls (holdReplacementGreeting : Bool)
    (cert key : System.FilePath) (acceptKey : String → String) : IO WorkerCarrierPeer :=
  WorkerCarrierPeer.startAt .tls holdReplacementGreeting cert key acceptKey

/-- Bind a secure-WebSocket worker-carrier listener. -/
def WorkerCarrierPeer.startWss (holdReplacementGreeting : Bool)
    (cert key : System.FilePath) (acceptKey : String → String) : IO WorkerCarrierPeer :=
  WorkerCarrierPeer.startAt .wss holdReplacementGreeting cert key acceptKey

/-- The peer's ordered event log so far. -/
def WorkerCarrierPeer.events (p : WorkerCarrierPeer) : IO (List String) := p.log.read

/-- The peer's parsed observation so far. -/
def WorkerCarrierPeer.observation (p : WorkerCarrierPeer) : IO WorkerCarrierObservation :=
  p.state.atomically do return (← get)

/-- The view the run reads while the peer serves on its own loop. -/
def WorkerCarrierPeer.view (p : WorkerCarrierPeer) : WorkerCarrierPeerView :=
  { port := p.port, log := p.log, state := p.state, greetingGate := p.greetingGate }

/-- The view's ordered event log so far. -/
def WorkerCarrierPeerView.events (p : WorkerCarrierPeerView) : IO (List String) :=
  p.log.read

/-- The view's parsed observation so far. -/
def WorkerCarrierPeerView.observation (p : WorkerCarrierPeerView) :
    IO WorkerCarrierObservation :=
  p.state.atomically do return (← get)

/-- Release a held replacement greeting. Only the first release has an effect. -/
def WorkerCarrierPeerView.releaseGreeting (p : WorkerCarrierPeerView) : IO Unit :=
  IO.Promise.resolve (.ok ()) p.greetingGate

private def WorkerCarrierPeer.registerChild (p : WorkerCarrierPeer) (kill : IO Unit) :
    IO Unit :=
  p.children.atomically do set ((← get).push kill)

/-- Kill every child and stop the peer's blocking pool. -/
def WorkerCarrierPeer.shutdown (p : WorkerCarrierPeer) : IO Unit := do
  let kills ← p.children.atomically do
    let ks ← get
    set (#[] : Array (IO Unit))
    return ks
  for kill in kills do
    try kill catch _ => pure ()
  Runtime.BlockingPool.shutdown p.pool

private def WorkerCarrierPeer.recordAccepted (p : WorkerCarrierPeer) : IO Nat := do
  p.state.atomically do
    let s ← get
    let index := s.accepted
    set { s with accepted := s.accepted + 1 }
    return index

private def WorkerCarrierPeer.noteCommand (p : WorkerCarrierPeer)
    (command : WorkerCarrierCommand) : IO Unit := do
  p.state.atomically do
    let s ← get
    set { s with commands := s.commands ++ [command] }

private def WorkerCarrierPeer.markGreeted (p : WorkerCarrierPeer) (index : Nat) :
    IO Unit := do
  p.state.atomically do
    let s ← get
    if s.greeted.contains index then pure ()
    else set { s with greeted := s.greeted ++ [index] }

private def WorkerCarrierPeer.markTlsComplete (p : WorkerCarrierPeer) (index : Nat) :
    IO Unit := do
  p.state.atomically do
    let s ← get
    if s.tlsCompleted.contains index then pure ()
    else set { s with tlsCompleted := s.tlsCompleted ++ [index] }

private def WorkerCarrierPeer.markDropped (p : WorkerCarrierPeer) : IO Unit := do
  p.state.atomically do
    let s ← get
    set { s with dropped := true }

private def WorkerCarrierPeer.markEof (p : WorkerCarrierPeer) (index : Nat) :
    IO Unit := do
  let first ← p.state.atomically do
    let s ← get
    if s.eofConnections.contains index then pure false
    else
      set { s with eofConnections := s.eofConnections ++ [index] }
      pure true
  if first then p.log.note "EOF observed"

/-- Record the client end of an accepted connection unless the peer is dropping it. -/
private def WorkerCarrierPeer.recordEof (p : WorkerCarrierPeer) (index : Nat)
    (suppress : IO.Ref Bool) : IO Unit := do
  if !(← suppress.get) then p.markEof index

private partial def workerCarrierConsume (p : WorkerCarrierPeer) (index : Nat)
    (buffer : String) (pending : Option (String × Nat)) (pings : Nat)
    (respond abort : Task.EAsync IO.Error Unit) :
    Task.EAsync IO.Error (String × Option (String × Nat) × Nat × Bool) := do
  match pending with
  | some (subject, size) =>
    if buffer.length < size + 2 then
      pure (buffer, some (subject, size), pings, false)
    else
      let payload := String.ofList (buffer.toList.take size)
      let rest := String.ofList (buffer.toList.drop (size + 2))
      peerLiftIO (p.noteCommand { connection := index, kind := "PUB",
                                  subject := some subject,
                                  payload := some payload.toUTF8 })
      workerCarrierConsume p index rest none pings respond abort
  | none =>
    match splitLine buffer with
    | none => pure (buffer, none, pings, false)
    | some (line, rest) =>
      if line.startsWith "CONNECT " then do
        peerLiftIO (p.noteCommand { connection := index, kind := "CONNECT" })
        workerCarrierConsume p index rest none pings respond abort
      else if line.startsWith "SUB " then do
        match line.splitOn " " with
        | ["SUB", subject, sid] =>
          peerLiftIO (p.noteCommand { connection := index, kind := "SUB",
                                      subject := some subject, sid := some sid })
        | ["SUB", subject, _, sid] =>
          peerLiftIO (p.noteCommand { connection := index, kind := "SUB",
                                      subject := some subject, sid := some sid })
        | _ => peerLiftIO (p.noteCommand { connection := index, kind := "SUB" })
        workerCarrierConsume p index rest none pings respond abort
      else if line.startsWith "UNSUB " then do
        match line.splitOn " " with
        | ["UNSUB", sid] =>
          peerLiftIO (p.noteCommand { connection := index, kind := "UNSUB",
                                      sid := some sid })
        | ["UNSUB", sid, _] =>
          peerLiftIO (p.noteCommand { connection := index, kind := "UNSUB",
                                      sid := some sid })
        | _ => peerLiftIO (p.noteCommand { connection := index, kind := "UNSUB" })
        workerCarrierConsume p index rest none pings respond abort
      else if line == "PING" then do
        peerLiftIO (p.noteCommand { connection := index, kind := "PING" })
        if index == 0 && pings == 2 then do
          peerLiftIO (p.markDropped)
          peerLiftIO (p.log.note s!"connection {index} dropped")
          abort
          pure (rest, none, pings, true)
        else do
          respond
          workerCarrierConsume p index rest none (pings + 1) respond abort
      else if line == "PONG" then do
        peerLiftIO (p.noteCommand { connection := index, kind := "PONG" })
        workerCarrierConsume p index rest none pings respond abort
      else if line.startsWith "PUB " then
        match pubHeader? line with
        | some (subject, size) =>
          workerCarrierConsume p index rest (some (subject, size)) pings respond abort
        | none =>
          workerCarrierConsume p index rest none pings respond abort
      else
        workerCarrierConsume p index rest none pings respond abort

/-! #### The plaintext worker-carrier session -/

private partial def workerCarrierTcpRead (p : WorkerCarrierPeer) (hooks : Runtime.Hooks)
    (index : Nat) (conn : Runtime.Conn) (suppress : IO.Ref Bool) (buffer : String)
    (pending : Option (String × Nat)) (pings : Nat) : Task.EAsync IO.Error Unit := do
  let respond : Task.EAsync IO.Error Unit := do
    let _ ← captureAs (Runtime.Conn.send conn hooks peerPongLine)
    pure ()
  let abort : Task.EAsync IO.Error Unit := do
    peerLiftIO (suppress.set true)
    reconnectClose conn
  match ← workerCarrierConsume p index buffer pending pings respond abort with
  | (rest, pending', pings', aborted) =>
    if aborted then pure ()
    else
      match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
      | .error _ => peerLiftIO (p.recordEof index suppress)
      | .ok none => peerLiftIO (p.recordEof index suppress)
      | .ok (some bytes) =>
        workerCarrierTcpRead p hooks index conn suppress
          (rest ++ (String.fromUTF8? bytes).getD "") pending' pings'

private def workerCarrierTcpServe (p : WorkerCarrierPeer) (hooks : Runtime.Hooks)
    (index : Nat) (conn : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  let suppress ← peerLiftIO (IO.mkRef false)
  if p.holdReplacementGreeting && index == 1 then
    Runtime.Leaf.awaitPromiseE hooks p.greetingGate
  match ← captureAs (Runtime.Conn.send conn hooks peerInfoLine) with
  | .error _ => pure ()
  | .ok () => do
    peerLiftIO (p.markGreeted index)
    peerLiftIO (p.log.note s!"connection {index} greeted")
    workerCarrierTcpRead p hooks index conn suppress "" none 0

/-! #### The direct-TLS worker-carrier session -/

/-- Forward the caller's bytes to the TLS child and note the caller's end unless
the peer is dropping the connection itself. -/
private partial def workerCarrierRelayForward (p : WorkerCarrierPeer)
    (hooks : Runtime.Hooks) (index : Nat) (suppress : IO.Ref Bool)
    (front backend : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  match ← captureAs (Runtime.Conn.recv front hooks 65536) with
  | .error _ => peerLiftIO (p.recordEof index suppress)
  | .ok none => do
    peerLiftIO (p.recordEof index suppress)
    try Runtime.Conn.shutdown backend hooks catch _ => pure ()
  | .ok (some bytes) =>
    match ← captureAs (Runtime.Conn.send backend hooks bytes) with
    | .error _ => pure ()
    | .ok () => workerCarrierRelayForward p hooks index suppress front backend

private def workerCarrierStartTlsChild (p : WorkerCarrierPeer) :
    IO (Option (IO.Process.Child childStdio)) := do
  try
    let child ← IO.Process.spawn {
      cmd := "openssl"
      args := #["s_server", "-accept", "127.0.0.1:0", "-tls1_3",
                "-ciphersuites", "TLS_AES_256_GCM_SHA384",
                "-cert", p.cert.toString, "-key", p.key.toString]
      stdin := .piped
      stdout := .piped
      stderr := .null }
    p.registerChild (do try child.kill catch _ => pure ())
    return some child
  catch error => do
    p.log.note s!"the TLS child could not start: {error}"
    return none

/-- Run one bounded blocking-pool action for a child pipe under the live clock. -/
private def taskBound (p : WorkerCarrierPeer) (hooks : Runtime.Hooks)
    (clock : Runtime.Clock) (milliseconds : Nat) (operation : String) (act : IO α) :
    Task.EAsync IO.Error (Option α) := do
  let job := Runtime.spawnBlockingE p.pool hooks act
  match ← Task.EAsync.ofAsync (Runtime.Time.withTimeout clock
      (Std.Time.Millisecond.Offset.ofNat milliseconds) job) with
  | none => pure none
  | some (.ok value) => pure (some value)
  | some (.error error) => throw (IO.userError s!"{operation}: {error}")

private partial def workerCarrierTlsRead (p : WorkerCarrierPeer)
    (hooks : Runtime.Hooks) (clock : Runtime.Clock) (index : Nat)
    (front : Runtime.Conn) (child : IO.Process.Child childStdio)
    (suppress : IO.Ref Bool) (buffer : String) (pending : Option (String × Nat))
    (pings : Nat) : Task.EAsync IO.Error Unit := do
  let kill : IO Unit := do try child.kill catch _ => pure ()
  let respond : Task.EAsync IO.Error Unit := do
    match ← taskBound p hooks clock 20000 "the TLS child's PONG write" (do
        child.stdin.write tlsPongLine
        child.stdin.flush) with
    | _ => pure ()
  let abort : Task.EAsync IO.Error Unit := do
    peerLiftIO (suppress.set true)
    reconnectClose front
    peerLiftIO kill
  match ← taskBound p hooks clock 20000 "the TLS child's line" (childLine child.stdout) with
  | none => peerLiftIO kill
  | some none => do
    peerLiftIO kill
    peerLiftIO (p.recordEof index suppress)
  | some (some line) =>
    if line.startsWith "CIPHER is " then
      peerLiftIO (p.markTlsComplete index)
    let text := buffer ++ line ++ "\r\n"
    match ← workerCarrierConsume p index text pending pings respond abort with
    | (rest, pending', pings', aborted) =>
      if aborted then pure ()
      else workerCarrierTlsRead p hooks clock index front child suppress rest pending' pings'

private def workerCarrierTlsServe (p : WorkerCarrierPeer) (hooks : Runtime.Hooks)
    (clock : Runtime.Clock) (index : Nat) (front : Runtime.Conn) :
    Task.EAsync IO.Error Unit := do
  let suppress ← peerLiftIO (IO.mkRef false)
  if p.holdReplacementGreeting && index == 1 then
    Runtime.Leaf.awaitPromiseE hooks p.greetingGate
  match ← captureAs (Runtime.Conn.send front hooks peerInfoLine) with
  | .error _ => reconnectClose front
  | .ok () => do
    peerLiftIO (p.markGreeted index)
    peerLiftIO (p.log.note s!"connection {index} greeted")
    match ← peerLiftIO (workerCarrierStartTlsChild p) with
    | none => reconnectClose front
    | some child =>
      match ← taskBound p hooks clock 20000 "the TLS child's announcement"
          (readAcceptPort child.stdout 64) with
      | none => do
        peerLiftIO (do try child.kill catch _ => pure ())
        reconnectClose front
      | some (.error _) => do
        peerLiftIO (do try child.kill catch _ => pure ())
        reconnectClose front
      | some (.ok port) =>
        match ← reconnectDialChild hooks clock port 100 with
        | none => do
          peerLiftIO (do try child.kill catch _ => pure ())
          reconnectClose front
        | some backend => do
          let forward ← Task.MonadAsync.spawn
            (workerCarrierRelayForward p hooks index suppress front backend)
          let backward ← Task.MonadAsync.spawn
            (reconnectRelayBackward hooks front backend)
          peerLiftIO (Task.Registry.add p.conns forward)
          peerLiftIO (Task.Registry.add p.conns backward)
          workerCarrierTlsRead p hooks clock index front child suppress "" none 0

/-! #### The secure-WebSocket worker-carrier session -/

private structure WorkerCarrierWssChild where
  child : IO.Process.Child wssChildStdio
  keep : IO.FS.Handle
  port : UInt16
  kill : IO Unit

private def WorkerCarrierPeer.startWssChild (p : WorkerCarrierPeer) :
    IO (Option WorkerCarrierWssChild) := do
  try
    let reservedPort ← p.reserved.atomically do
      let ports ← get
      match ports with
      | port :: rest => do
        set rest
        return some port
      | [] => return none
    let childPort ← match reservedPort with
      | some port => pure port
      | none => throw (IO.userError "ClientPeers: no reserved child port was left")
    let fifoDir ← IO.FS.createTempDir
    let fifo := fifoDir / "stdin"
    let made ← IO.Process.output { cmd := "mkfifo", args := #[fifo.toString] }
    if made.exitCode != 0 then
      throw (IO.userError s!"ClientPeers: mkfifo exited {made.exitCode}")
    let keep ← IO.FS.Handle.mk fifo .readWrite
    let command :=
      "exec openssl s_server -quiet -naccept 1 -accept " ++
        s!"127.0.0.1:{childPort} -tls1_3 -ciphersuites TLS_AES_256_GCM_SHA384 " ++
        s!"-cert '{p.cert}' -key '{p.key}' < '{fifo}'"
    let child ← (IO.Process.spawn {
      cmd := "bash"
      args := #["-c", command]
      stdin := .null
      stdout := .piped
      stderr := .null } : IO (IO.Process.Child wssChildStdio))
    let kill : IO Unit := do
      try child.kill catch _ => pure ()
      try IO.FS.removeFile fifo catch _ => pure ()
      try IO.FS.removeDirAll fifoDir catch _ => pure ()
    p.registerChild kill
    return some { child, keep, port := childPort, kill }
  catch error => do
    p.log.note s!"the secure WebSocket child could not start: {error}"
    return none

private partial def workerCarrierWssForward (p : WorkerCarrierPeer)
    (hooks : Runtime.Hooks) (clock : Runtime.Clock) (index : Nat)
    (suppress : IO.Ref Bool) (source sink : Runtime.Conn) (pending : ByteArray) :
    Task.EAsync IO.Error Unit := do
  let rest ← wsPacedSend hooks clock sink pending
  match ← captureAs (Runtime.Conn.recv source hooks 65536) with
  | .error _ => peerLiftIO (p.recordEof index suppress)
  | .ok none => do
    peerLiftIO (p.recordEof index suppress)
    try Runtime.Conn.shutdown sink hooks catch _ => pure ()
  | .ok (some bytes) =>
    workerCarrierWssForward p hooks clock index suppress source sink (rest ++ bytes)

private partial def workerCarrierWssFrames (p : WorkerCarrierPeer)
    (hooks : Runtime.Hooks) (clock : Runtime.Clock) (index : Nat)
    (front : Runtime.Conn) (wc : WorkerCarrierWssChild) (suppress : IO.Ref Bool)
    (pending : IO.Ref ByteArray) (commands : IO.Ref String)
    (pendingPub : Option (String × Nat)) (pings : Nat) : Task.EAsync IO.Error Unit := do
  let abortNow : Task.EAsync IO.Error Unit := do
    peerLiftIO (suppress.set true)
    reconnectClose front
    peerLiftIO wc.kill
  let buffer ← Task.EAsync.ofAsync (Task.Async.ofIO pending.get)
  match wsDecodeFrame buffer with
  | .error message => do
    peerLiftIO (p.log.note s!"frame decode failed: {message}")
    abortNow
  | .ok none =>
    match ← taskBound p hooks clock 20000 "the TLS child's byte"
        (wc.child.stdout.read 1) with
    | none => abortNow
    | some chunk =>
      if chunk.isEmpty then do
        peerLiftIO (p.recordEof index suppress)
        reconnectClose front
        peerLiftIO wc.kill
      else do
        peerLiftIO (pending.set (buffer ++ chunk))
        workerCarrierWssFrames p hooks clock index front wc suppress pending commands
          pendingPub pings
  | .ok (some (frame, rest)) => do
    peerLiftIO (pending.set rest)
    match frame.opcode with
    | 0x8 => do
      peerLiftIO (p.log.note "close frame observed")
      match ← taskBound p hooks clock 20000 "the close answer write"
          (do wc.keep.write (wsServerFrame 0x8 true frame.payload); wc.keep.flush) with
      | _ => pure ()
      workerCarrierWssFrames p hooks clock index front wc suppress pending commands
        pendingPub pings
    | 0x9 => do
      match ← taskBound p hooks clock 20000 "the pong frame write"
          (do wc.keep.write (wsServerFrame 0xA true frame.payload); wc.keep.flush) with
      | _ => pure ()
      workerCarrierWssFrames p hooks clock index front wc suppress pending commands
        pendingPub pings
    | 0xA =>
      workerCarrierWssFrames p hooks clock index front wc suppress pending commands
        pendingPub pings
    | _ => do
      let current ← Task.EAsync.ofAsync (Task.Async.ofIO commands.get)
      let respond : Task.EAsync IO.Error Unit := do
        match ← taskBound p hooks clock 20000 "the PONG frame write"
            (do wc.keep.write reconnectPongFrame; wc.keep.flush) with
        | _ => pure ()
      match ← workerCarrierConsume p index (current ++ bytesText frame.payload)
          pendingPub pings respond abortNow with
      | (remaining, pending', pings', aborted) => do
        peerLiftIO (commands.set remaining)
        if aborted then pure ()
        else
          workerCarrierWssFrames p hooks clock index front wc suppress pending commands
            pending' pings'

private def workerCarrierWssServe (p : WorkerCarrierPeer) (hooks : Runtime.Hooks)
    (clock : Runtime.Clock) (index : Nat) (front : Runtime.Conn) :
    Task.EAsync IO.Error Unit := do
  let suppress ← peerLiftIO (IO.mkRef false)
  match ← peerLiftIO (p.startWssChild) with
  | none => do
    peerLiftIO (p.log.note "the secure WebSocket child could not start")
    reconnectClose front
  | some wc =>
    match ← reconnectDialChild hooks clock wc.port 100 with
    | none => do
      peerLiftIO wc.kill
      reconnectClose front
    | some backend => do
      let forward ← Task.MonadAsync.spawn
        (workerCarrierWssForward p hooks clock index suppress front backend ByteArray.empty)
      let backward ← Task.MonadAsync.spawn (wsForward hooks backend front)
      peerLiftIO (Task.Registry.add p.conns forward)
      peerLiftIO (Task.Registry.add p.conns backward)
      match ← taskBound p hooks clock 20000 "the upgrade head read"
          (wsReadChildHead wc.child.stdout ByteArray.empty) with
      | none => do
        peerLiftIO wc.kill
        reconnectClose front
      | some (.error message) => do
        peerLiftIO (p.log.note message)
        peerLiftIO wc.kill
        reconnectClose front
      | some (.ok (head, restHead)) =>
        peerLiftIO (p.markTlsComplete index)
        peerLiftIO (p.log.note s!"connection {index} TLS complete")
        match wsHeaderField (bytesText head) "sec-websocket-key" with
        | none => do
          peerLiftIO (p.log.note "upgrade request carried no key")
          peerLiftIO wc.kill
          reconnectClose front
        | some key =>
          match ← taskBound p hooks clock 20000 "the 101 write"
              (do wc.keep.write (ws101Response p.acceptKey key); wc.keep.flush) with
          | _ => pure ()
          if p.holdReplacementGreeting && index == 1 then
            Runtime.Leaf.awaitPromiseE hooks p.greetingGate
          match ← taskBound p hooks clock 20000 "the greeting write"
              (do wc.keep.write (wsServerFrame 0x2 true wsInfoLine); wc.keep.flush) with
          | _ => pure ()
          peerLiftIO (p.markGreeted index)
          peerLiftIO (p.log.note s!"connection {index} greeted")
          let pending ← Task.EAsync.ofAsync (Task.Async.ofIO (IO.mkRef restHead))
          let commands ← Task.EAsync.ofAsync (Task.Async.ofIO (IO.mkRef ""))
          workerCarrierWssFrames p hooks clock index front wc suppress pending commands
            none 0

private partial def WorkerCarrierPeer.serveFrom (p : WorkerCarrierPeer)
    (hooks : Runtime.Hooks) (clock : Runtime.Clock) (index : Nat) :
    Task.EAsync IO.Error Unit := do
  let conn ← Runtime.Listener.accept p.listener hooks
  let acceptedIndex ← peerLiftIO (p.recordAccepted)
  peerLiftIO (p.log.note s!"connection {acceptedIndex} accepted")
  let handler ← Task.MonadAsync.spawn
    (match p.scheme with
     | .tcp => workerCarrierTcpServe p hooks acceptedIndex conn
     | .tls => workerCarrierTlsServe p hooks clock acceptedIndex conn
     | .wss => workerCarrierWssServe p hooks clock acceptedIndex conn)
  peerLiftIO (Task.Registry.add p.conns handler)
  WorkerCarrierPeer.serveFrom p hooks clock (index + 1)

/-- **Serve until the runtime stops.** One accept at a time; each connection's
body is spawned so the next accept is already pending while it is open. -/
partial def WorkerCarrierPeer.serve (p : WorkerCarrierPeer) (hooks : Runtime.Hooks)
    (clock : Runtime.Clock) : Task.EAsync IO.Error Unit :=
  WorkerCarrierPeer.serveFrom p hooks clock 0

/-- Serve the worker-carrier peer until the run releases it. -/
def WorkerCarrierPeer.serveUntil (p : WorkerCarrierPeer) (hooks : Runtime.Hooks)
    (stop : Task.Join Unit) : Task.EAsync IO.Error Unit :=
  finishPeerServing p.listener p.conns [p.greetingGate]
    (p.serve hooks (Runtime.Clock.live hooks)) stop p.shutdown

/-! ### The reconnect-controls peer

The `L6` and `L7` contract drives one public client through the initial-retry
controls and the retry budget's exhaustion on a plaintext `tcp` endpoint. One
loopback listener per scenario numbers every accepted connection in acceptance
order and speaks that connection's scripted dialogue:

- the `L6` listener serves three rows the driver selects in order. The opt-in
  row's first attempt ends before its greeting and its replacement greets and
  answers the caller's `PING`s; the default row's attempt ends before its
  greeting; the terminal-auth row greets with `auth_required` and drains.
- the `L7` listener greets its initial session, answers the handshake and one
  caller flush, then withholds the next flush's `PONG` and closes. Both
  replacements are accepted and withheld from a greeting until the client's own
  deadline closes them.

Every parsed `CONNECT` and `PING` is recorded with its accepted connection, and
the cumulative accept counter is the positive detector the scenarios assert
against. The fixture reuses this module's loopback, close and line helpers; no
broker or non-loopback service is involved. -/

/-- One NATS command a reconnect-controls peer parsed, tagged with its connection. -/
structure PolicyCommand where
  /-- The zero-based accepted connection the command arrived on. -/
  connection : Nat
  /-- The command name this fixture models. -/
  kind : String
  deriving BEq

/-- What a reconnect-controls peer observed across its accepted connections. -/
structure PolicyObservation where
  /-- How many connections the listener accepted, across every row. -/
  accepted : Nat := 0
  /-- Every parsed command, in arrival order across connections. -/
  commands : List PolicyCommand := []
  /-- Whether the initial `L7` session withheld a `PONG` and closed the carrier. -/
  dropped : Bool := false

/-- The scripted accept dialogues a reconnect-controls peer can speak. -/
inductive PolicyScript where
  /-- The `L6` initial-retry controls, selected row by row by the driver. -/
  | initialRetry
  /-- The `L7` established loss followed by two withheld replacements. -/
  | deadlineExhaustion
  deriving BEq

/-- What one accepted connection speaks. -/
private inductive PolicyDialogue where
  /-- Accept and end the socket before any greeting. -/
  | endBeforeGreeting
  /-- Greet and answer every caller `PING`. -/
  | greetAndServe
  /-- Greet with `auth_required` and drain until the caller ends. -/
  | authThenDrain
  /-- Accept without a greeting and drain until the caller's deadline ends it. -/
  | withholdGreeting

/-- One loopback listener with a scripted reconnect-controls dialogue. -/
structure PolicyPeer where
  script : PolicyScript
  listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  log : EventLog
  state : Std.Mutex PolicyObservation
  /-- The `L6` row the driver is currently driving. -/
  row : IO.Ref Nat
  /-- How many connections the current `L6` row has had accepted. -/
  rowCount : IO.Ref Nat

/-- Bind a loopback listener for one scripted dialogue. Nothing is served until
`serve` runs. -/
def PolicyPeer.start (script : PolicyScript) : IO PolicyPeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ClientPeers: the reconnect-controls peer was bound to an IPv6 address")
  return { script, listener, port, log := ← EventLog.new,
           state := ← Std.Mutex.new {}, row := ← IO.mkRef 0,
           rowCount := ← IO.mkRef 0 }

/-- The peer's ordered event log so far. -/
def PolicyPeer.events (p : PolicyPeer) : IO (List String) := p.log.read

/-- Append one fixture event to the peer's log. -/
def PolicyPeer.note (p : PolicyPeer) (name : String) : IO Unit := p.log.note name

/-- The peer's parsed observation so far. -/
def PolicyPeer.observation (p : PolicyPeer) : IO PolicyObservation :=
  p.state.atomically do return (← get)

/-- How many connections the peer has accepted so far. -/
def PolicyPeer.accepted (p : PolicyPeer) : IO Nat := p.state.atomically do
  return (← get).accepted

/-- Select the `L6` row the next accepted connection belongs to. -/
def PolicyPeer.selectRow (p : PolicyPeer) (row : Nat) : IO Unit := do
  p.row.set row
  p.rowCount.set 0

/-- Count one accepted connection, reporting the count before it. -/
private def PolicyPeer.recordAccepted (p : PolicyPeer) : IO Nat :=
  p.state.atomically do
    let s ← get
    set { s with accepted := s.accepted + 1 }
    return s.accepted

private def PolicyPeer.record (p : PolicyPeer) (command : PolicyCommand) : IO Unit :=
  p.state.atomically do
    let s ← get
    set { s with commands := s.commands ++ [command] }

/-- Close an accepted carrier abruptly, ignoring the end's own failure, which is
the client side already being gone. -/
private def policyClose (conn : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  let _ ← captureAs (Runtime.Io.closeWait conn)
  pure ()

/-- The greeting an authentication-required listener sends. -/
private def policyAuthInfoLine : ByteArray :=
  "INFO {\"auth_required\":true}\r\n".toUTF8

/-- Read an accepted socket until its peer side ends. -/
private partial def policyDrain (hooks : Runtime.Hooks) (conn : Runtime.Conn) :
    Task.EAsync IO.Error Unit := do
  match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
  | .error _ => pure ()
  | .ok none => pure ()
  | .ok (some _) => policyDrain hooks conn

/-- Answer one caller `PING`. -/
private def policyPong (hooks : Runtime.Hooks) (conn : Runtime.Conn) :
    Task.EAsync IO.Error Unit := do
  let _ ← captureAs (Runtime.Conn.send conn hooks peerPongLine)
  pure ()

/-- Consume complete command lines, recording each and answering the scripted
`PING`s.

`answered` is the number of `PING`s already answered on this connection. The
`L7` initial session answers its handshake `PING` and the first caller flush,
then withholds the next flush's `PONG` and closes. The `L6` replacement answers
every caller `PING`. -/
private partial def policyRead (p : PolicyPeer) (hooks : Runtime.Hooks)
    (index : Nat) (conn : Runtime.Conn) (buffer : String) (answered : Nat) :
    Task.EAsync IO.Error Unit := do
  match splitLine buffer with
  | none =>
    match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
    | .error _ => pure ()
    | .ok none => pure ()
    | .ok (some bytes) =>
      policyRead p hooks index conn (buffer ++ (String.fromUTF8? bytes).getD "") answered
  | some (line, rest) =>
    if line.startsWith "CONNECT " then do
      peerLiftIO (p.record { connection := index, kind := "CONNECT" })
      policyRead p hooks index conn rest answered
    else if line == "PING" then do
      peerLiftIO (p.record { connection := index, kind := "PING" })
      if p.script == .initialRetry then do
        policyPong hooks conn
        policyRead p hooks index conn rest (answered + 1)
      else if answered < 2 then do
        policyPong hooks conn
        policyRead p hooks index conn rest (answered + 1)
      else do
        peerLiftIO (p.state.atomically do
          let s ← get
          set { s with dropped := true })
        policyClose conn
    else
      policyRead p hooks index conn rest answered

/-- The dialogue one accepted connection speaks. -/
private def policyDialogue (p : PolicyPeer) (row rowIndex : Nat) : PolicyDialogue :=
  match p.script with
  | .initialRetry =>
    match row with
    | 0 => if rowIndex == 0 then .endBeforeGreeting else .greetAndServe
    | 1 => .endBeforeGreeting
    | 2 => if rowIndex == 0 then .authThenDrain else .endBeforeGreeting
    | _ => .endBeforeGreeting
  | .deadlineExhaustion =>
    if rowIndex == 0 then .greetAndServe else .withholdGreeting

/-- Serve one accepted connection with its scripted dialogue. -/
private def policyServe (p : PolicyPeer) (hooks : Runtime.Hooks)
    (dialogue : PolicyDialogue) (index : Nat) (conn : Runtime.Conn) :
    Task.EAsync IO.Error Unit := do
  match dialogue with
  | .endBeforeGreeting => do
    peerLiftIO (p.note s!"connection {index} accepted and ended before the greeting")
    policyClose conn
  | .greetAndServe => do
    match ← captureAs (Runtime.Conn.send conn hooks peerInfoLine) with
    | .error _ => policyClose conn
    | .ok () => do
      peerLiftIO (p.note s!"connection {index} greeted")
      policyRead p hooks index conn "" 0
  | .authThenDrain => do
    match ← captureAs (Runtime.Conn.send conn hooks policyAuthInfoLine) with
    | .error _ => policyClose conn
    | .ok () => do
      peerLiftIO (p.note s!"connection {index} greeted with auth_required")
      policyDrain hooks conn
  | .withholdGreeting => do
    peerLiftIO (p.note s!"connection {index} accepted and withheld its greeting")
    policyDrain hooks conn

/-- **Serve until the runtime stops.** One accept at a time; each scripted
session runs on its own task so the next accept is already pending. -/
private partial def PolicyPeer.serveFrom (p : PolicyPeer) (hooks : Runtime.Hooks)
    (index : Nat) : Task.EAsync IO.Error Unit := do
  let conn ← Runtime.Listener.accept p.listener hooks
  let _ ← peerLiftIO (p.recordAccepted)
  peerLiftIO (p.note s!"connection {index} accepted")
  let row ← Task.EAsync.ofAsync (Task.Async.ofIO p.row.get)
  let rowIndex ← Task.EAsync.ofAsync (Task.Async.ofIO
    (p.rowCount.modifyGet fun count => (count, count + 1)))
  let dialogue := policyDialogue p row rowIndex
  let _ ← Task.MonadAsync.spawn (policyServe p hooks dialogue index conn)
  PolicyPeer.serveFrom p hooks (index + 1)

/-- **Serve until the runtime stops.** -/
partial def PolicyPeer.serve (p : PolicyPeer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit :=
  PolicyPeer.serveFrom p hooks 0

/-! ## The plaintext-tail peer and the byte relay

The direct-TLS client contracts need two more fixtures: a plain loopback peer
that sends one `INFO` line followed by a plaintext suffix in one send, and a
byte relay in front of a real TLS listener that can withhold the listener's
bytes so a pending flush stays parked while the broker is terminated. -/

/-- The plaintext greeting the tail peer sends. -/
private def tlsTailInfoLine : ByteArray :=
  "INFO {\"max_payload\":1048576,\"tls_required\":false}\r\n".toUTF8

/-- The plaintext protocol suffix sent after the greeting in the same write. -/
private def tlsTailSuffix : ByteArray := "PUB tls.tail 4\r\nabcd\r\n".toUTF8

/-- A loopback peer that sends one plaintext `INFO` followed by a plaintext tail
in one send and records what the caller sent back. -/
structure TlsTailPeer where
  listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  log : EventLog
  /-- How many connections the peer accepted. -/
  accepted : Std.Mutex Nat
  /-- Whether the peer's one combined send completed. -/
  sent : Std.Mutex Bool
  /-- Every byte the caller sent on the accepted connection. -/
  received : Std.Mutex ByteArray

/-- Bind a loopback listener. Nothing is served until `serve` runs. -/
def TlsTailPeer.start : IO TlsTailPeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ClientPeers: the tail peer was bound to an IPv6 address")
  return { listener, port, log := ← EventLog.new,
           accepted := ← Std.Mutex.new 0, sent := ← Std.Mutex.new false,
           received := ← Std.Mutex.new ByteArray.empty }

/-- How many connections the peer accepted. -/
def TlsTailPeer.acceptedCount (p : TlsTailPeer) : IO Nat :=
  p.accepted.atomically do return (← get)

/-- Whether the peer sent its combined greeting-and-tail buffer. -/
def TlsTailPeer.sentTail (p : TlsTailPeer) : IO Bool :=
  p.sent.atomically do return (← get)

/-- Every byte the peer read back from the caller. -/
def TlsTailPeer.receivedBytes (p : TlsTailPeer) : IO ByteArray :=
  p.received.atomically do return (← get)

/-- Read and retain the caller's bytes until the socket ends. -/
private partial def TlsTailPeer.drain (p : TlsTailPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
  | .error _ => pure ()
  | .ok none => pure ()
  | .ok (some bytes) => do
    peerLiftIO (p.received.atomically do set ((← get) ++ bytes))
    p.drain hooks conn

/-- Serve one accepted connection: send the greeting and suffix together, then
drain the caller's response. -/
private def TlsTailPeer.serveConnection (p : TlsTailPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  peerLiftIO (p.accepted.atomically do set ((← get) + 1))
  let combined := tlsTailInfoLine ++ tlsTailSuffix
  match ← captureAs (Runtime.Conn.send conn hooks combined) with
  | .error _ => pure ()
  | .ok () => do
    peerLiftIO (p.log.note "tail sent")
    peerLiftIO (p.sent.atomically do set true)
    p.drain hooks conn

/-- **Serve until the runtime stops.** -/
partial def TlsTailPeer.serve (p : TlsTailPeer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let conn ← Runtime.Listener.accept p.listener hooks
  let _ ← Task.MonadAsync.spawn (p.serveConnection hooks conn)
  p.serve hooks

/-- A loopback byte relay between a caller and a TLS listener. It parses
nothing and copies bytes both ways; `hold` makes it withhold the listener's
bytes so a pending flush cannot receive its `PONG`. -/
structure TlsRelay where
  listener : Runtime.Listener
  /-- The loopback port the caller connects to. -/
  port : UInt16
  brokerPort : UInt16
  holding : Std.Mutex Bool
  fronts : Std.Mutex (List Runtime.Conn)

/-- Start a relay in front of the listener on `brokerPort`. -/
def TlsRelay.start (brokerPort : UInt16) : IO TlsRelay := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ClientPeers: the relay was bound to an IPv6 address")
  return { listener, port, brokerPort,
           holding := ← Std.Mutex.new false,
           fronts := ← Std.Mutex.new ([] : List Runtime.Conn) }

/-- Withhold every byte the listener sends from now on. -/
def TlsRelay.hold (p : TlsRelay) : IO Unit :=
  p.holding.atomically do set true

/-- Close every retained front connection without a TLS `close_notify`. -/
def TlsRelay.cutNow (p : TlsRelay) : Task.EAsync IO.Error Unit := do
  let fronts ← Task.EAsync.ofAsync (Task.Async.ofIO
    (p.fronts.atomically do return (← get)))
  for front in fronts do
    match ← captureAs (Runtime.Io.closeWait front) with
    | .ok () => pure ()
    | .error _ => pure ()

/-- Forward the caller's bytes to the listener. -/
private partial def TlsRelay.forward (p : TlsRelay) (hooks : Runtime.Hooks)
    (front backend : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  match ← captureAs (Runtime.Conn.recv front hooks 65536) with
  | .error _ =>
    try Runtime.Conn.shutdown backend hooks catch _ => pure ()
  | .ok none =>
    try Runtime.Conn.shutdown backend hooks catch _ => pure ()
  | .ok (some bytes) =>
    match ← captureAs (Runtime.Conn.send backend hooks bytes) with
    | .error _ =>
      try Runtime.Conn.shutdown backend hooks catch _ => pure ()
    | .ok () => p.forward hooks front backend

/-- Forward the listener's bytes to the caller, dropping them while holding. -/
private partial def TlsRelay.backward (p : TlsRelay) (hooks : Runtime.Hooks)
    (front backend : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  match ← captureAs (Runtime.Conn.recv backend hooks 65536) with
  | .error _ =>
    try Runtime.Conn.shutdown front hooks catch _ => pure ()
  | .ok none =>
    try Runtime.Conn.shutdown front hooks catch _ => pure ()
  | .ok (some bytes) => do
    let held ← Task.EAsync.ofAsync (Task.Async.ofIO
      (p.holding.atomically do return (← get)))
    if !held then
      match ← captureAs (Runtime.Conn.send front hooks bytes) with
      | .error _ => pure ()
      | .ok () => pure ()
    p.backward hooks front backend

/-- Serve one accepted connection by relaying it to the broker. -/
private def TlsRelay.serveConnection (p : TlsRelay) (hooks : Runtime.Hooks)
    (front : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  match ← captureAs (Runtime.Io.connect (Runtime.loopback p.brokerPort) 5000) with
  | .error _ =>
    try Runtime.Conn.shutdown front hooks catch _ => pure ()
  | .ok backend => do
    let _ ← Task.MonadAsync.spawn (p.forward hooks front backend)
    p.backward hooks front backend

/-- **Serve until the runtime stops.** -/
partial def TlsRelay.serve (p : TlsRelay) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let front ← Runtime.Listener.accept p.listener hooks
  let _ ← Task.EAsync.ofAsync (Task.Async.ofIO
    (p.fronts.atomically do set ((← get) ++ [front])))
  let _ ← Task.MonadAsync.spawn (p.serveConnection hooks front)
  p.serve hooks

/-! ## The worker-lane peer

A plaintext loopback peer for the worker identity and handle-pinning contracts.
It accepts several concurrent connections, greets each with the fixed `INFO`
line, parses `CONNECT`, `PING`, `PUB`, `SUB` and `UNSUB`, answers every `PING`
with `PONG`, can send one scripted `MSG` frame on a named connection when the
harness requests it, and records each connection's end when its read side
observes end of stream or a read failure. Every event is appended to one
ordered list tagged with the zero-based accepted connection it belongs to, at
the moment the peer learned it. -/

/-- One event the worker peer learned, bound to its accepted connection. -/
structure WorkerEvent where
  /-- The zero-based accepted connection the event belongs to. -/
  connection : Nat
  /-- The event kind: `accepted`, `greeted`, a parsed NATS command, `MSG`, or
  `ended`. -/
  kind : String
  /-- The subject a `SUB` or `PUB` named. -/
  subject : Option String := none
  /-- The sid a `SUB`, `UNSUB` or `MSG` named. -/
  sid : Option String := none
  /-- The payload text a `PUB` or sent `MSG` carried, or the read failure text
  for an `ended` event. -/
  payload : Option String := none
  deriving Repr, BEq

/-- What the worker peer observed across its accepted connections. -/
structure WorkerObservation where
  /-- How many connections the listener accepted. -/
  accepted : Nat := 0
  /-- The ordered connection-tagged event list. -/
  events : List WorkerEvent := []
  deriving Repr

/-- One scripted message the run asked the worker peer to send. -/
structure WorkerPeerRequest where
  /-- The accepted connection the message is sent on. -/
  connection : Nat
  /-- The subject the `MSG` names. -/
  subject : String
  /-- The sid the `MSG` names. -/
  sid : String
  /-- The message payload. -/
  payload : ByteArray
  /-- Resolved once the peer's transport send completed or failed. -/
  completion : IO.Promise (Except IO.Error Unit)

/-- The scripted-message queue, its wake cell and the observable event state
shared between the peer's loop and the run's view. -/
structure WorkerPeerMailbox where
  requests : List WorkerPeerRequest := []
  wake : EventPromise

/-- The peer's shared state: its parsed observation and message mailbox. -/
structure WorkerPeerControl where
  state : Std.Mutex WorkerObservation
  mailbox : Std.Mutex WorkerPeerMailbox

/-- One loopback listener that accepts several concurrent connections. -/
structure WorkerPeer where
  listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  log : EventLog
  control : WorkerPeerControl
  /-- The accepted connection handlers, awaited when the peer stops. -/
  conns : Task.Registry (Except IO.Error Unit)

/-- The data-only view of the worker peer's run. -/
structure WorkerPeerView where
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  log : EventLog
  control : WorkerPeerControl

/-- Bind a loopback listener on an ephemeral port. Nothing is served until
`serve` runs. -/
def WorkerPeer.start : IO WorkerPeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ClientPeers: the worker peer was bound to an IPv6 address")
  let wake ← EventPromise.new
  let control : WorkerPeerControl :=
    { state := ← Std.Mutex.new {},
      mailbox := ← Std.Mutex.new { requests := [], wake := wake } }
  return { listener, port, log := ← EventLog.new, control,
           conns := ← Task.Registry.new }

/-- The peer's parsed observation so far. -/
def WorkerPeer.observation (p : WorkerPeer) : IO WorkerObservation :=
  p.control.state.atomically do return (← get)

/-- The peer's ordered event log so far. -/
def WorkerPeer.events (p : WorkerPeer) : IO (List String) := p.log.read

/-- The view the run reads while the peer serves on its own loop. -/
def WorkerPeer.view (p : WorkerPeer) : WorkerPeerView :=
  { port := p.port, log := p.log, control := p.control }

/-- The view's parsed observation so far. -/
def WorkerPeerView.observation (p : WorkerPeerView) : IO WorkerObservation :=
  p.control.state.atomically do return (← get)

/-- The view's ordered event log so far. -/
def WorkerPeerView.events (p : WorkerPeerView) : IO (List String) := p.log.read

/-- How many connections the peer accepted so far. -/
def WorkerPeerView.acceptedCount (p : WorkerPeerView) : IO Nat :=
  p.control.state.atomically do return (← get).accepted

/-- Ask the peer to send one scripted `MSG` frame on `connection` and await the
peer's transport-send completion. Any number of requests may be queued. -/
def WorkerPeerView.requestMessage (p : WorkerPeerView) (connection : Nat)
    (subject sid : String) (payload : ByteArray) : IO Unit := do
  let completion ← IO.Promise.new (α := Except IO.Error Unit)
  let request : WorkerPeerRequest :=
    { connection := connection, subject := subject, sid := sid, payload := payload,
      completion := completion }
  let freshWake ← EventPromise.new
  let previousWake ← p.control.mailbox.atomically do
    let box ← get
    set { box with requests := box.requests ++ [request], wake := freshWake }
    return box.wake
  IO.Promise.resolve (.ok ()) previousWake
  match ← IO.wait completion.result? with
  | some (.ok ()) => pure ()
  | some (.error error) => throw error
  | none =>
    throw (IO.userError "ClientPeers: the worker peer did not complete its scripted MSG send")

/-- Resolve the mailbox wake cell and fail every pending scripted send, so no
sender handler or waiting run outlives the peer's teardown. -/
def WorkerPeerControl.cancelWake (c : WorkerPeerControl) : IO Unit := do
  let (wake, pending) ← c.mailbox.atomically do
    let box ← get
    set { box with requests := [] }
    pure (box.wake, box.requests)
  for request in pending do
    IO.Promise.resolve
      (.error (IO.userError "the peer stopped before the scripted message was sent"))
      request.completion
  wake.cancel

private def WorkerPeer.recordAccepted (p : WorkerPeer) : IO Nat := do
  p.control.state.atomically do
    let s ← get
    let index := s.accepted
    let event : WorkerEvent := { connection := index, kind := "accepted" }
    set { s with accepted := s.accepted + 1, events := s.events ++ [event] }
    return index

private def WorkerPeer.record (p : WorkerPeer) (connection : Nat) (kind : String)
    (subject : Option String := none) (sid : Option String := none)
    (payload : Option String := none) : IO Unit := do
  p.control.state.atomically do
    let s ← get
    let event : WorkerEvent :=
      { connection := connection, kind := kind, subject := subject, sid := sid,
        payload := payload }
    set { s with events := s.events ++ [event] }

private def workerPayloadText (payload : ByteArray) : String :=
  (String.fromUTF8? payload).getD ""

private partial def workerConsume (p : WorkerPeer) (index : Nat) (conn : Runtime.Conn)
    (hooks : Runtime.Hooks) (buffer : String)
    (pending : Option (String × Nat)) :
    Task.EAsync IO.Error (String × Option (String × Nat)) := do
  match pending with
  | some (subject, size) =>
    if buffer.length < size + 2 then
      pure (buffer, some (subject, size))
    else
      let payload := String.ofList (buffer.toList.take size)
      let rest := String.ofList (buffer.toList.drop (size + 2))
      peerLiftIO (WorkerPeer.record p index "PUB" (some subject) none (some payload))
      workerConsume p index conn hooks rest none
  | none =>
    match splitLine buffer with
    | none => pure (buffer, none)
    | some (line, rest) =>
      if line.startsWith "CONNECT " then do
        peerLiftIO (WorkerPeer.record p index "CONNECT")
        workerConsume p index conn hooks rest none
      else if line == "PING" then do
        peerLiftIO (WorkerPeer.record p index "PING")
        let _ ← captureAs (Runtime.Conn.send conn hooks peerPongLine)
        workerConsume p index conn hooks rest none
      else if line == "PONG" then do
        peerLiftIO (WorkerPeer.record p index "PONG")
        workerConsume p index conn hooks rest none
      else if line.startsWith "SUB " then do
        match line.splitOn " " with
        | ["SUB", subject, sid] =>
          peerLiftIO (WorkerPeer.record p index "SUB" (some subject) (some sid))
        | ["SUB", subject, _, sid] =>
          peerLiftIO (WorkerPeer.record p index "SUB" (some subject) (some sid))
        | _ => peerLiftIO (WorkerPeer.record p index "SUB")
        workerConsume p index conn hooks rest none
      else if line.startsWith "UNSUB " then do
        match line.splitOn " " with
        | ["UNSUB", sid] =>
          peerLiftIO (WorkerPeer.record p index "UNSUB" none (some sid))
        | ["UNSUB", sid, _] =>
          peerLiftIO (WorkerPeer.record p index "UNSUB" none (some sid))
        | _ => peerLiftIO (WorkerPeer.record p index "UNSUB")
        workerConsume p index conn hooks rest none
      else if line.startsWith "PUB " then
        match pubHeader? line with
        | some (subject, size) =>
          workerConsume p index conn hooks rest (some (subject, size))
        | none => workerConsume p index conn hooks rest none
      else
        workerConsume p index conn hooks rest none

private partial def workerRead (p : WorkerPeer) (index : Nat) (conn : Runtime.Conn)
    (hooks : Runtime.Hooks) (buffer : String)
    (pending : Option (String × Nat)) : Task.EAsync IO.Error Unit := do
  match ← workerConsume p index conn hooks buffer pending with
  | (rest, pending') =>
    match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
    | .error error =>
      peerLiftIO (WorkerPeer.record p index "ended" none none (some (toString error)))
    | .ok none =>
      peerLiftIO (WorkerPeer.record p index "ended")
    | .ok (some bytes) =>
      workerRead p index conn hooks
        (rest ++ (String.fromUTF8? bytes).getD "") pending'

private def listDropAt {α : Type} : Nat → List α → List α
  | _, [] => []
  | 0, _ :: rest => rest
  | n + 1, head :: rest => head :: listDropAt n rest

private partial def workerSendWhenAsked (p : WorkerPeer) (index : Nat)
    (conn : Runtime.Conn) (hooks : Runtime.Hooks) : Task.EAsync IO.Error Unit := do
  let pick ← peerLiftIO (p.control.mailbox.atomically do
    let box ← get
    let indexed := box.requests.zipIdx
    match indexed.find? (fun (request, _) => request.connection == index) with
    | some (request, position) =>
      set { box with requests := listDropAt position box.requests }
      pure (Sum.inl request)
    | none => pure (Sum.inr box.wake))
  match pick with
  | .inl request =>
    match ← captureAs (Runtime.Conn.send conn hooks
        (serverMsg request.subject request.sid request.payload)) with
    | .ok () => do
      peerLiftIO (WorkerPeer.record p index "MSG" (some request.subject) (some request.sid)
        (some (workerPayloadText request.payload)))
      peerLiftIO (IO.Promise.resolve (.ok ()) request.completion)
    | .error error =>
      peerLiftIO (IO.Promise.resolve (.error error) request.completion)
    workerSendWhenAsked p index conn hooks
  | .inr wake =>
    Runtime.Leaf.awaitPromiseE hooks wake
    workerSendWhenAsked p index conn hooks

private def workerServeConnection (p : WorkerPeer) (index : Nat)
    (conn : Runtime.Conn) (hooks : Runtime.Hooks) : Task.EAsync IO.Error Unit := do
  match ← captureAs (Runtime.Conn.send conn hooks peerInfoLine) with
  | .error error =>
    peerLiftIO (WorkerPeer.record p index "ended" none none (some (toString error)))
  | .ok () => do
    peerLiftIO (WorkerPeer.record p index "greeted")
    let sender ← Task.MonadAsync.spawn (workerSendWhenAsked p index conn hooks)
    peerLiftIO (Task.Registry.add p.conns sender)
    workerRead p index conn hooks "" none

/-- **Serve until the runtime stops.** One accept at a time; each connection's
body is spawned so the next accept is already pending while it is open. -/
partial def WorkerPeer.serve (p : WorkerPeer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let conn ← Runtime.Listener.accept p.listener hooks
  let index ← peerLiftIO (WorkerPeer.recordAccepted p)
  let handler ← Task.MonadAsync.spawn (workerServeConnection p index conn hooks)
  peerLiftIO (Task.Registry.add p.conns handler)
  p.serve hooks

/-- Serve the worker peer until the run releases it. -/
def WorkerPeer.serveUntil (p : WorkerPeer) (hooks : Runtime.Hooks) (stop : Task.Join Unit) :
    Task.EAsync IO.Error Unit :=
  finishPeerServing p.listener p.conns [] (p.serve hooks) stop (pure ())
    p.control.cancelWake

end NatsTransportLeanInTest.ClientPeers

end
