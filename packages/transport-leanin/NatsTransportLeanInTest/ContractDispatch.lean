import LeanIn.Runtime.Net
import LeanIn.Runtime.Time
import NatsTransport.LeanIn.Dispatch

/-!
# The `transport-leanin` dispatch contract driver

The `ec` selector drives the typed two-outcome episode exit at the public
`Nats.Transport.LeanIn.Dispatch.Episode.waitClosed` boundary against a
controller loopback TCP peer: a peer-initiated clean close yields the
connection-lost-classified `ExitCause`, and a local `Episode.close` yields the
body-ended-classified cause. The two causes are parsed by constructor before
any relation is judged, so the assertion binds each run's cause to its
initiating side rather than to printed text.

The peer speaks just enough NATS for the dispatch handshake and one
subscription: it greets the connection with one `INFO`, answers the handshake
`PING` with `PONG`, records the `SUB`, and on the first connection closes the
socket cleanly once the driver releases that close. No broker or external
system is contacted; every peer listens on loopback.

The driver prints one `EC|<relation>|PASS|…` or `EC|<relation>|FAIL|…` line per
relation and ends with `EC|result|PASS|ec` or `EC|result|FAIL|ec`. It exits `0`
when every relation holds, `1` when a relation fails, and `2` when the run
could not reach its observations (a listener, a watchdog bound, a start, a
subscribe, a close, or a runtime-loop failure).
-/

namespace NatsTransportLeanInTest.ContractDispatch

open LeanIn
open Nats.Transport.LeanIn.Dispatch

/-! ## Observation lines -/

/-- One relation of the scenario's `Then`, as the driver observed it. -/
private structure Relation where
  name : String
  holds : Bool
  detail : String

/-- Render one relation as an observation line. -/
private def Relation.render (relation : Relation) : String :=
  s!"EC|{relation.name}|{if relation.holds then "PASS" else "FAIL"}|{relation.detail}"

/-- Report a setup failure: the run never reached its observations. -/
private def setupFailure (message : String) : IO UInt32 := do
  IO.eprintln s!"EC|setup|{message}"
  (← IO.getStdout).flush
  return 2

/-- Report a scenario's relations and its result line. -/
private def reportEc (relations : List Relation) : IO UInt32 := do
  for relation in relations do
    IO.println relation.render
  let failed := relations.filter (fun relation => !relation.holds)
  if failed.isEmpty then
    IO.println s!"EC|result|PASS|{relations.length} relations"
  else
    IO.println s!"EC|result|FAIL|{failed.length} of {relations.length} relations failed"
  (← IO.getStdout).flush
  return if failed.isEmpty then 0 else 1

/-! ## Parsed exit causes -/

/-- The `ExitCause` constructor one run returned, parsed by pattern match so the
relation is on the constructor and never on the error text. -/
private inductive ExitShape where
  | bodyEnded
  | connectionLost (message : String)
  | protocolFailure (reason : String)
  deriving Repr, BEq

/-- Parse the public `ExitCause` by constructor. -/
private def exitShape : ExitCause → ExitShape
  | .bodyEnded => .bodyEnded
  | .connectionLost error =>
    .connectionLost (match error with
      | .userError message => message
      | other => toString other)
  | .protocolFailure reason => .protocolFailure reason

/-- The constructor name of a parsed exit cause. -/
private def ExitShape.tag : ExitShape → String
  | .bodyEnded => "bodyEnded"
  | .connectionLost _ => "connectionLost"
  | .protocolFailure _ => "protocolFailure"

/-- Render a parsed exit cause for a relation detail. -/
private def ExitShape.render : ExitShape → String
  | .bodyEnded => "bodyEnded"
  | .connectionLost message => s!"connectionLost({message})"
  | .protocolFailure reason => s!"protocolFailure({reason})"

/-! ## The scripted loopback peer -/

/-- The server greeting the peer sends on every accepted connection. -/
private def peerInfoLine : ByteArray :=
  ("INFO {\"server_id\":\"transport-leanin-dispatch-peer\"," ++
    "\"max_payload\":67108864}\r\n").toUTF8

/-- The handshake acknowledgement the peer answers a `PING` with. -/
private def peerPongLine : ByteArray := "PONG\r\n".toUTF8

/-- A controlled loopback peer for the dispatch episode. -/
private structure DispatchPeer where
  listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  /-- Resolved by the driver when the first connection's peer may close. -/
  closeRelease : Task.Join Unit
  /-- The next accepted-connection id, assigned in accept order. -/
  nextCid : IO.Ref Nat

/-- Bind a loopback listener on an ephemeral port. Nothing is served until
`serve` runs on the scenario's carrier loop. -/
private def DispatchPeer.start : IO DispatchPeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "ContractDispatch: the loopback listener was bound to an IPv6 address")
  let closeRelease ← (Task.Join.new : IO (Task.Join Unit))
  let nextCid ← IO.mkRef 1
  return { listener, port, closeRelease, nextCid }

/-- Lift an `IO` action into the peer's failure channel. -/
private def peerLiftIO {ε α : Type} (act : IO α) : Task.EAsync ε α :=
  Task.EAsync.ofAsync (Task.Async.ofIO act)

/-- Reveal a computation's failure as its `Except` value. -/
private def captureAs {ε α : Type} (a : Task.EAsync ε α) :
    Task.EAsync ε (Except ε α) :=
  ⟨fun k ctx => a.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-- Await one `Join` cell on the current task's route. -/
private def awaitCell {α : Type} (cell : Task.Join α) : Task.EAsync IO.Error α :=
  Task.EAsync.ofAsync (show Task.Async α from
    ⟨fun k ctx => Task.Join.onReady cell ctx k⟩)

/-- Resolve one `Join` cell from the current task's route, first-writer-wins. -/
private def resolveOnce (cell : Task.Join Unit) : Task.EAsync IO.Error Unit :=
  Task.EAsync.ofAsync (show Task.Async Unit from do
    let push ← Task.Async.push
    let _ ← Task.Async.ofIO (Task.Join.resolveFirst? cell push ())
    pure ())

/-- Split the first CRLF-terminated command line off the peer's buffer. -/
private def splitPeerLine (buffer : ByteArray) : Option (String × ByteArray) :=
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

/-- Read the client's command lines on one accepted connection, answering each
`PING` with `PONG`. On the first connection a recorded `SUB` waits for the
driver's release and then closes the socket cleanly; later connections read
until the client closes. -/
private partial def DispatchPeer.readCommands (p : DispatchPeer)
    (hooks : Runtime.Hooks) (conn : Runtime.Conn) (cid : Nat) (buffer : ByteArray) :
    Task.EAsync IO.Error Unit := do
  match splitPeerLine buffer with
  | some (line, rest) =>
    if line.startsWith "CONNECT " then
      DispatchPeer.readCommands p hooks conn cid rest
    else if line == "PING" then do
      let _ ← Runtime.Conn.send conn hooks peerPongLine
      DispatchPeer.readCommands p hooks conn cid rest
    else if line.startsWith "SUB " then
      if cid == 1 then do
        awaitCell p.closeRelease
        Runtime.Io.closeWait conn
        pure ()
      else
        DispatchPeer.readCommands p hooks conn cid rest
    else
      DispatchPeer.readCommands p hooks conn cid rest
  | none =>
    match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
    | .ok none => pure ()
    | .ok (some bytes) =>
      DispatchPeer.readCommands p hooks conn cid (buffer ++ bytes)
    | .error _ => pure ()

/-- Serve one accepted connection: greet, answer the handshake and read the
client's commands. -/
private def DispatchPeer.serveConnection (p : DispatchPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (cid : Nat) : Task.EAsync IO.Error Unit := do
  let _ ← Runtime.Conn.send conn hooks peerInfoLine
  DispatchPeer.readCommands p hooks conn cid ByteArray.empty

/-- Accept connections until the runtime stops, serving each on its own task so
the accept loop remains live across the scenario's two episodes. -/
private partial def DispatchPeer.serve (p : DispatchPeer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let conn ← Runtime.Listener.accept p.listener hooks
  let cid ← peerLiftIO (p.nextCid.modifyGet fun id => (id, id + 1))
  let _ ← Task.MonadAsync.spawn (DispatchPeer.serveConnection p hooks conn cid)
  DispatchPeer.serve p hooks

/-! ## Public-call helpers and the watchdog -/

/-- Run one public dispatch operation under a watchdog that turns a hang into a
setup failure; the watchdog is never a relation. -/
private def withWatchdog {ε α : Type} (clock : Runtime.Clock)
    (a : Task.EAsync ε α) : Task.EAsync IO.Error (Option (Except ε α)) :=
  Task.EAsync.ofAsync
    (Runtime.withTimeout clock (Std.Time.Millisecond.Offset.ofNat 30000) a)

/-- Run one public dispatch operation, reporting a watchdog expiry or a typed
`Dispatch.Error` as a setup failure. -/
private def boundedDispatch {α : Type} (clock : Runtime.Clock)
    (a : Task.EAsync Nats.Transport.LeanIn.Dispatch.Error α) : Task.EAsync IO.Error α := do
  match ← withWatchdog clock a with
  | none =>
    throw (IO.userError "the dispatch operation did not complete within the watchdog bound")
  | some (.ok value) => pure value
  | some (.error error) =>
    throw (IO.userError s!"the dispatch operation failed: {Nats.Transport.LeanIn.Dispatch.Error.message error}")

/-! ## `EC` — typed two-outcome episode exit -/

/-- The configuration every episode uses: the scenario peer's loopback address
and a recovery policy whose established loss is terminal rather than a redial,
so the peer-initiated close is observed deterministically without elapsed time. -/
private def ecConfig (peer : DispatchPeer) : Config :=
  { address := Runtime.loopback peer.port
    recovery := { allowReconnect := false } }

/-- Run both exit sub-runs against the one peer and return the parsed causes. -/
private def ecBody {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : DispatchPeer) (hooks : Runtime.Hooks) (clock : Runtime.Clock) :
    Task.EAsync IO.Error (List Relation) := do
  let _ ← Task.MonadAsync.spawn (DispatchPeer.serve peer hooks)
  let config := ecConfig peer
  -- (a) A fresh episode, handshake and subscribe, then the peer closes cleanly.
  let episodeA ← boundedDispatch clock (Nats.Transport.LeanIn.Dispatch.start executor config)
  let _sid ← boundedDispatch clock
    (Episode.subscribe episodeA "dispatch.ec.subject")
  resolveOnce peer.closeRelease
  let causeA ← boundedDispatch clock (Episode.waitClosed episodeA)
  -- (b) A fresh episode whose connection the caller ends with public close.
  let episodeB ← boundedDispatch clock (Nats.Transport.LeanIn.Dispatch.start executor config)
  let _ ← boundedDispatch clock (Episode.close episodeB)
  let causeB ← boundedDispatch clock (Episode.waitClosed episodeB)
  let shapeA := exitShape causeA
  let shapeB := exitShape causeB
  let peerCleanClose : Relation :=
    { name := "peer-clean-close-connection-lost",
      holds := match shapeA with | .connectionLost _ => true | _ => false,
      detail := s!"the peer-initiated clean close produced {shapeA.render}; expected connectionLost" }
  let localClose : Relation :=
    { name := "local-close-body-ended",
      holds := match shapeB with | .bodyEnded => true | _ => false,
      detail := s!"the local Episode.close produced {shapeB.render}; expected bodyEnded" }
  let distinctCauses : Relation :=
    { name := "distinct-exit-cause-constructors",
      holds := shapeA.tag != shapeB.tag,
      detail := s!"the peer-initiated close was {shapeA.tag}, the local close was {shapeB.tag}" }
  pure [peerCleanClose, localClose, distinctCauses]

/-- Stop the runtime loop for cleanup. A stopped loop that reports a failure is
a setup failure with its scenario tag, never a cleanup detail to drop. -/
private def stopRuntime (tag : String) : IO Unit := do
  try Runtime.Io.stop
  catch error =>
    throw (IO.userError s!"{tag}: the runtime loop could not be stopped: {error}")

/-- The `ec` selector. -/
private def runEc : IO UInt32 := do
  let hooks ← Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome : Except IO.Error (List Relation) ←
    try
      try
        Runtime.withCarrierLoop fun loop => do
          let peer ← DispatchPeer.start
          let body : Task.EAsync IO.Error (List Relation) := ecBody executor peer hooks clock
          Runtime.runOn loop executor body
      finally
        stopRuntime "EC"
    catch error => pure (Except.error error)
  match outcome with
  | .error error => setupFailure s!"the scenario computation failed: {error}"
  | .ok relations => reportEc relations

end NatsTransportLeanInTest.ContractDispatch

open NatsTransportLeanInTest.ContractDispatch

/-- The driver's entry point: a named selector runs that one scenario. -/
def main (args : List String) : IO UInt32 :=
  match args with
  | ["ec"] => runEc
  | selector => do
    IO.eprintln s!"EC|setup|unknown selector {selector}"
    return 2
