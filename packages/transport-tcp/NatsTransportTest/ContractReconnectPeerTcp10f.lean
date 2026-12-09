/-
  A deterministic loopback NATS peer, frozen clock and exact-target read adapter
  for the TCP10f contract.

  The peer binds loopback on an OS-chosen port and accepts any number of
  connections, each with its own id and scripted `INFO`.  It parses the client's
  `CONNECT`, `SUB`, `PING` and `PONG` lines with their operands, records every
  command with the connection it arrived on, counts accepted connections,
  records a connection ending only when its receive returns end of stream, and
  can write raw bytes on a chosen connection.

  The clock records absolute wait targets and releases one recorded target on
  request.  It has no background pump, so nothing is released by elapsed time.

  The read adapter is the test-only seam's stateful closure: it passes the
  greeting through unchanged, then collects only bytes actually returned by the
  connection's own reads until they equal one exact target, reports the target
  immediately before returning it once to the parser, and passes later reads
  through.  A mismatch, a short read followed by end of stream or a read error
  resolves a setup failure and preserves every received byte and the terminal
  result.

  Nothing here spawns `nats-server`, reads a system clock for a decision, or
  reaches a host outside loopback.  A watchdog is only a bound on waiting for a
  signal, never the observation a contract asserts.
-/
import Nats.Wire
import NatsTransport.Client
import Std.Async
import Std.Async.Select
import Std.Async.TCP
import Std.Async.Timer
import Std.Sync.Channel
import Std.Sync.Mutex

namespace Nats.Transport.TCP.Test.Contract

open Std
open Std.Async

/-! ## Harness helpers -/

/-- Sleep for a number of milliseconds without blocking the runtime's thread. -/
def sleepMillis (milliseconds : Nat) : IO Unit :=
  Async.block do
    let sleep ← Sleep.mk (Std.Time.Millisecond.Offset.ofNat milliseconds)
    Sleep.wait sleep

/-- Poll a predicate until it holds or `deadline` passes. -/
partial def pollUntil (deadline : Nat) (ready : IO Bool) : IO Bool := do
  if ← ready then
    return true
  if (← IO.monoMsNow) ≥ deadline then
    return false
  sleepMillis 5
  pollUntil deadline ready

/-- Wait for a promise for at most `milliseconds`; `true` when it resolved. -/
def awaitPromise {α : Type} (promise : IO.Promise α) (milliseconds : Nat) : IO Bool := do
  let deadline ← IO.monoMsNow
  pollUntil (deadline + milliseconds) (do return ← promise.isResolved)

/-- Run an action and keep its error as a value. -/
private def attempt (action : IO α) : IO (Except IO.Error α) :=
  try
    return .ok (← action)
  catch error =>
    return .error error

/-- A message's subject in words, or its byte count when it is not UTF-8. -/
def subjectText (msg : Nats.Msg) : String :=
  (Nats.Wire.viewText? msg.subject).getD s!"<{msg.subject.size} non-text bytes>"

/-- A message's payload in words, or its byte count when it is not UTF-8. -/
def payloadText (msg : Nats.Msg) : String :=
  (Nats.Wire.viewText? msg.payload).getD s!"<{msg.payload.size} non-text bytes>"

/-! ## The frozen clock -/

structure FakeClock where
  now : IO.Ref Nat
  waits : IO.Ref (List (Nat × IO.Promise Unit))
  /-- Every absolute target the client has asked `waitUntil` to arm, in order. -/
  arms : IO.Ref (List Nat)
  /-- Serializes wait registration and `advanceTo`, so an observed arm always
  has a registered or already-resolved wait behind it. -/
  lock : Std.BaseMutex

def FakeClock.new : IO FakeClock := do
  return { now := ← IO.mkRef 0
           waits := ← IO.mkRef []
           arms := ← IO.mkRef []
           lock := ← Std.BaseMutex.new }

private def promiseSelector (promise : IO.Promise Unit) : Selector Unit :=
  { tryFn := do
      if ← promise.isResolved then return some () else return none
    registerFn := fun waiter => do
      let _ ← IO.asTask do
        let _ ← IO.wait promise.result?
        waiter.race (pure ()) fun resolved => resolved.resolve (.ok ())
      return ()
    unregisterFn := pure () }

private def FakeClock.withLock {α : Type} (fake : FakeClock) (action : IO α) : IO α := do
  fake.lock.lock
  try
    action
  finally
    fake.lock.unlock

/-- The test-facing clock.  A wait's selector fires only when the driver
releases its target; nothing elapses on its own. -/
def FakeClock.clock (fake : FakeClock) : Client.Testing.FetchClock :=
  { nowMs := fake.now.get
    waitUntil := fun target => do
      fake.withLock do
        let promise ← IO.Promise.new
        if target ≤ (← fake.now.get) then
          promise.resolve ()
        else
          fake.waits.modify (· ++ [(target, promise)])
        fake.arms.modify (· ++ [target])
        return promiseSelector promise }

/-- Advance virtual time to `target` and release every wait due at or before it.
Shares the clock's lock with `waitUntil`, so a wait cannot be registered after
its target has already been advanced past. -/
def FakeClock.advanceTo (fake : FakeClock) (target : Nat) : IO Unit := do
  fake.withLock do
    fake.now.set target
    let waits ← fake.waits.get
    let (due, later) := waits.partition (fun entry => entry.1 ≤ target)
    fake.waits.set later
    for (_, promise) in due do
      promise.resolve ()

/-- Observe the first arm recorded after `cursor`, waiting at most
`milliseconds` for one to be published. -/
def FakeClock.waitNextArmWithin (fake : FakeClock) (cursor : Nat)
    (milliseconds : Nat) : IO (Option Nat) := do
  let deadline ← IO.monoMsNow
  let arm? : IO (Option Nat) := do
    let arms ← fake.arms.get
    return (arms.drop cursor).head?
  if ← pollUntil (deadline + milliseconds) (do return (← arm?).isSome) then
    return ← arm?
  else
    return none

/-! ## The exact-target read adapter -/

/-- The adapter's stage on the one original connection. -/
private inductive AdapterPhase where
  | /-- The server's greeting is still being passed through. -/
    greeting
  | /-- The exact target is being collected. -/
    collecting
  | /-- The target was handled; later reads pass through. -/
    transparent
  deriving Inhabited, BEq

/-- The adapter's state.  `pending` holds the terminal result that follows the
bytes already handed over: `some (.ok none)` is end of stream and
`some (.error error)` is the original read failure. -/
private structure AdapterState where
  phase : AdapterPhase := .greeting
  greeting : ByteArray := ByteArray.empty
  collected : ByteArray := ByteArray.empty
  pending : Option (Except IO.Error (Option ByteArray)) := none

private def settleSetupFailure (bufferReady : IO.Promise (Except String Unit))
    (reason : String) : IO Unit := do
  if !(← bufferReady.isResolved) then
    bufferReady.resolve (.error reason)

private def confirmTarget (bufferReady : IO.Promise (Except String Unit)) : IO Unit := do
  if !(← bufferReady.isResolved) then
    bufferReady.resolve (.ok ())

/-- Wait until the SID-bound target is published, or the deadline passes. -/
private partial def awaitBinding (expected : IO.Ref (Option ByteArray))
    (deadline : Nat) : IO (Option ByteArray) := do
  match ← expected.get with
  | some target => return some target
  | none =>
    if (← IO.monoMsNow) ≥ deadline then return none
    else do
      sleepMillis 2
      awaitBinding expected deadline

/-- Collect connection-1 bytes until they equal `target`, resolve the setup
failure first when they cannot, and hand every received byte over unchanged. -/
private partial def collectInto (read : IO (Option ByteArray))
    (state : IO.Ref AdapterState) (bufferReady : IO.Promise (Except String Unit))
    (target : ByteArray) (collected : ByteArray) : IO (Option ByteArray) := do
  let current ← state.get
  let result ← attempt read
  match result with
  | .error error =>
    if collected.isEmpty then do
      settleSetupFailure bufferReady
        s!"reading connection 1 failed before the target was complete: {error}"
      throw error
    else do
      settleSetupFailure bufferReady
        s!"reading connection 1 failed before the target was complete: {error}"
      state.set { current with phase := .transparent, pending := some (.error error) }
      return some collected
  | .ok none =>
    settleSetupFailure bufferReady
      "connection 1 ended before the target was complete"
    if collected.isEmpty then
      return none
    else do
      state.set { current with phase := .transparent, pending := some (.ok none) }
      return some collected
  | .ok (some bytes) =>
    let combined := collected ++ bytes
    if combined.size > target.size || target.extract 0 combined.size != combined then do
      settleSetupFailure bufferReady
        "the connection-1 bytes did not match the exact target"
      state.set { current with phase := .transparent, collected := combined }
      return some combined
    else if combined.size == target.size then do
      confirmTarget bufferReady
      state.set { current with
        phase := .transparent
        collected := ByteArray.empty
        greeting := ByteArray.empty }
      return some combined
    else do
      state.set { current with collected := combined }
      collectInto read state bufferReady target combined

/-- Collect the one target after it has been bound to the parsed SID. -/
private partial def collectTarget (read : IO (Option ByteArray))
    (state : IO.Ref AdapterState) (expected : IO.Ref (Option ByteArray))
    (bufferReady : IO.Promise (Except String Unit)) (collected : ByteArray) :
    IO (Option ByteArray) := do
  let current ← state.get
  match ← awaitBinding expected ((← IO.monoMsNow) + 5000) with
  | none => do
    settleSetupFailure bufferReady
      "the connection-1 target was not bound in time"
    state.set { current with phase := .transparent }
    match ← attempt read with
    | .ok bytes => return bytes
    | .error error => throw error
  | some target => collectInto read state bufferReady target collected

/-- One adapter invocation. -/
private def runAdapter (read : IO (Option ByteArray)) (state : IO.Ref AdapterState)
    (expected : IO.Ref (Option ByteArray))
    (bufferReady : IO.Promise (Except String Unit)) : IO (Option ByteArray) := do
  let current ← state.get
  match current.pending with
  | some (.ok none) =>
    state.set { current with phase := .transparent, pending := none }
    return none
  | some (.error error) =>
    state.set { current with phase := .transparent, pending := none }
    throw error
  | some (.ok (some bytes)) =>
    state.set { current with phase := .transparent, pending := none }
    return some bytes
  | none =>
    match current.phase with
    | .transparent => read
    | .greeting =>
      let result ← attempt read
      match result with
      | .error error => throw error
      | .ok none => return none
      | .ok (some bytes) =>
        let greeting := current.greeting ++ bytes
        state.set { current with
          greeting := greeting
          phase := if (Nats.Wire.lineEnd? greeting).isSome then .collecting else .greeting }
        return some bytes
    | .collecting =>
      collectTarget read state expected bufferReady current.collected

/-- Build the stateful read adapter for one exact target.  `expected` holds the
SID-bound bytes once the caller has parsed the subscription; `bufferReady`
resolves `ok` immediately before the target is returned once and `error` when
the connection cannot deliver the target. -/
def exactTargetAdapter (expected : IO.Ref (Option ByteArray))
    (bufferReady : IO.Promise (Except String Unit)) :
    IO Client.Testing.ConnectionReadAdapter := do
  let state ← IO.mkRef ({} : AdapterState)
  return fun read => runAdapter read state expected bufferReady

/-! ## Peer records -/

inductive CommandKind where
  | connect
  | sub
  | ping
  | pong
  deriving Repr, BEq, Inhabited

structure Command where
  connection : Nat
  kind : CommandKind
  subject : Option String := none
  queue : Option String := none
  sid : Option String := none
  line : String := ""
  deriving Inhabited

structure Connection where
  id : Nat
  front : Async.TCP.Socket.Client
  closed : IO.Ref Bool

structure PeerState where
  greetings : IO.Ref (List String)
  connections : IO.Ref (List Connection)
  commands : IO.Ref (List Command)
  closes : IO.Ref (List Nat)
  nextIndex : IO.Ref Nat
  stop : IO.Ref Bool
  accepted : IO.Ref Nat

structure Peer where
  port : UInt16
  state : PeerState
  accepting : Task (Except IO.Error Unit)

/-- The plaintext `INFO` line a scenario scripts. -/
def infoLine (nonce : String) (headers : Bool := true) (payload : Nat := 1048576) : String :=
  "INFO {" ++ String.intercalate ","
    [ "\"server_id\":\"NCTS-TCP10F-PEER\""
    , "\"server_name\":\"tcp10f-peer\""
    , "\"version\":\"2.15.3\""
    , "\"proto\":1"
    , "\"go\":\"go1.22.0\""
    , "\"host\":\"127.0.0.1\""
    , "\"port\":4222"
    , s!"\"headers\":{if headers then "true" else "false"}"
    , s!"\"max_payload\":{payload}"
    , s!"\"nonce\":\"{nonce}\"" ] ++ "}\r\n"

/-! ## Socket helpers -/

private def loopback (port : UInt16) : Std.Net.SocketAddress :=
  .v4 { addr := Std.Net.IPv4Addr.ofParts 127 0 0 1, port }

private def sendFront (connection : Connection) (bytes : ByteArray) : IO Bool := do
  try
    Async.block (Async.TCP.Socket.Client.send connection.front bytes)
    return true
  catch _ => return false

/-- The `INFO` a connection's accept order selects. -/
private def greetingFor (state : PeerState) (id : Nat) : IO String := do
  let greetings ← state.greetings.get
  return match greetings.drop id with
    | entry :: _ => entry
    | [] =>
      match greetings.reverse with
      | entry :: _ => entry
      | [] => infoLine s!"nonce-{id}"

/-- Record one parsed command against its connection. -/
private def record (state : PeerState) (connection : Nat) (kind : CommandKind)
    (line : String) (subject : Option String := none) (queue : Option String := none)
    (sid : Option String := none) : IO Unit := do
  let command : Command :=
    { connection := connection, kind := kind, subject := subject, queue := queue,
      sid := sid, line := line }
  state.commands.modify (· ++ [command])

/-- Parse every complete command in `buf`, recording it.  Returns the unparsed
remainder and whether the dialogue must stop. -/
private partial def drive (state : PeerState) (connection : Connection)
    (buf : ByteArray) : IO (ByteArray × Bool) := do
  match Nats.Wire.lineEnd? buf with
  | none => return (buf, false)
  | some eol =>
    match Nats.Wire.toLine (buf.extract 0 eol) with
    | .error _ => return (buf, true)
    | .ok line =>
      let rest := buf.extract (eol + 2) buf.size
      if line.startsWith "CONNECT " then do
        record state connection.id .connect line
        drive state connection rest
      else if line == "PING" then do
        record state connection.id .ping line
        drive state connection rest
      else if line == "PONG" then do
        record state connection.id .pong line
        drive state connection rest
      else
        match line.splitOn " " with
        | ["SUB", subject, sid] => do
          record state connection.id .sub line (some subject) (sid := some sid)
          drive state connection rest
        | ["SUB", subject, queue, sid] => do
          record state connection.id .sub line (some subject) (some queue) (some sid)
          drive state connection rest
        | _ => drive state connection rest

/-- Read one connection until it ends, recording the client's own `FIN` only
when the receive returns end of stream. -/
private partial def readFront (state : PeerState) (connection : Connection)
    (buf : ByteArray) : IO Unit := do
  match ← Async.block (Async.TCP.Socket.Client.recv? connection.front 65536) with
  | none =>
    unless ← connection.closed.get do
      connection.closed.set true
      state.closes.modify (· ++ [connection.id])
  | some bytes => do
    let (rest, stop) ← drive state connection (buf ++ bytes)
    if !stop then readFront state connection rest

/-- Greet one plaintext connection, then parse its dialogue. -/
private def servePlain (state : PeerState) (connection : Connection) : IO Unit := do
  let greeting ← greetingFor state connection.id
  if !(← sendFront connection greeting.toUTF8) then
    return ()
  Async.block (readFront state connection ByteArray.empty)

private partial def acceptLoop (server : Async.TCP.Socket.Server) (state : PeerState)
    (nextId : IO.Ref Nat) : IO Unit := do
  if ← state.stop.get then return ()
  match ← Async.TCP.Socket.Server.tryAccept server with
  | none => sleepMillis 1; acceptLoop server state nextId
  | some socket => do
    let id ← nextId.modifyGet fun next => (next, next + 1)
    state.accepted.modify (· + 1)
    let closed ← IO.mkRef false
    let connection : Connection := { id, front := socket, closed }
    state.connections.modify (· ++ [connection])
    let _ ← IO.asTask (servePlain state connection)
    acceptLoop server state nextId

/-! ## Peer construction and control -/

/-- Start a peer.  `greetings` scripts each connection's `INFO` by its
zero-based accept order, repeating the last entry. -/
def Peer.start (greetings : List String := [infoLine "nonce-0"]) : IO Peer := do
  let greetingsRef ← IO.mkRef greetings
  let connections ← IO.mkRef ([] : List Connection)
  let commands ← IO.mkRef ([] : List Command)
  let closes ← IO.mkRef ([] : List Nat)
  let nextIndex ← IO.mkRef 0
  let stop ← IO.mkRef false
  let accepted ← IO.mkRef 0
  let state : PeerState :=
    { greetings := greetingsRef, connections, commands, closes, nextIndex, stop, accepted }
  let server ← Async.TCP.Socket.Server.mk
  server.bind (loopback 0)
  server.listen 64
  let address ← server.getSockName
  let port := match address with
    | .v4 address => address.port
    | .v6 address => address.port
  let nextId ← IO.mkRef 0
  let accepting ← IO.asTask (acceptLoop server state nextId)
  return { port, state, accepting }

/-- The peer's accepted-connection count. -/
def Peer.accepted (peer : Peer) : IO Nat := peer.state.accepted.get

/-- The connections the peer observed ending. -/
def Peer.closes (peer : Peer) : IO (List Nat) := peer.state.closes.get

/-- Every command the peer parsed, in order. -/
def Peer.commands (peer : Peer) : IO (List Command) := peer.state.commands.get

/-- Stop accepting new connections and shut down the connections it holds. -/
def Peer.shutdown (peer : Peer) : IO Unit := do
  if ← peer.state.stop.get then return ()
  peer.state.stop.set true
  for connection in ← peer.state.connections.get do
    (try Async.block (Async.TCP.Socket.Client.shutdown connection.front) catch _ => pure ())

/-- Send raw bytes on a connection. -/
def Peer.sendRaw (peer : Peer) (connection : Nat) (bytes : ByteArray) : IO Bool := do
  match (← peer.state.connections.get).find? (fun c => c.id == connection) with
  | none => return false
  | some target => sendFront target bytes

/-- Wait until the peer has accepted at least `count` connections. -/
def Peer.waitAccepted (peer : Peer) (count : Nat) (watchdogMs : Nat := 5000) : IO Bool := do
  let deadline ← IO.monoMsNow
  pollUntil (deadline + watchdogMs) (do return (← peer.accepted) ≥ count)

/-- Wait until the peer's read side observed the client's own `FIN` on a
connection.  A peer-side shutdown is not this signal: only the client ending
its own write side appends the id. -/
def Peer.awaitClientFin (peer : Peer) (connection : Nat)
    (watchdogMs : Nat := 5000) : IO Bool := do
  let deadline ← IO.monoMsNow
  pollUntil (deadline + watchdogMs) (do return (← peer.closes).contains connection)

/-- Wait until a command matching `predicate` has been parsed. -/
def Peer.waitCommand (peer : Peer) (predicate : Command → Bool)
    (watchdogMs : Nat := 5000) : IO Bool := do
  let deadline ← IO.monoMsNow
  pollUntil (deadline + watchdogMs) (do return (← peer.commands).any predicate)

end Nats.Transport.TCP.Test.Contract
