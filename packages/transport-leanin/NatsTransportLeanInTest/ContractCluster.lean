import NatsTransport.LeanIn.Connection
import LeanIn.Net.Tcp

/-!
# The `transport-leanin` cluster discovery contract driver

Each selector is one behavior contract at the public client boundary over the
cluster surface:

- `cd1` starts two isolated loopback `nats-server` v2.15.3 instances on one
  cluster (A and B, explicit loopback client and cluster ports, B routed to A),
  waits for A's `INFO` `connect_urls` to advertise B, starts a public
  `Connection` against A, completes caller flushes, and reads
  `Connection.currentEndpoint?` and `Connection.serverPool`. The advertised
  list is parsed from a separate raw greeting probe on A, so the pool is
  compared against an independent observation of A's own `INFO`, not against a
  token in a log. The two brokers' debug/trace logs supply the accepted client
  and the route membership as an independent control.
- `cd4` uses one controlled loopback TCP NATS peer A and counting listeners B
  and C (never dialed). A greets with `connect_urls` `[A, B]`; on the next
  caller flush it writes a later `INFO` advertising `[A, C, "not-a-host-port"]`
  followed by the `PONG`; on a further flush it writes an `INFO` without
  `connect_urls` followed by the `PONG`. The scenario reads the pool after
  each flush barrier and checks initial presence, replacement with the invalid
  entry ignored, and retention on omission.
- `cd5` uses a controlled loopback peer A that greets with `connect_urls`
  `[A, B]` and answers `PING`s, plus a counting loopback listener B whose
  accept counter is shown live by a pre-scenario probe connection. For a fresh
  connection per row it performs a caller `Connection.close` and a caller
  `Connection.drain`, then reads the terminal result, the lifecycle events,
  the pool/current accessors, B's accept count and peer A's EOF record. A
  caller's close or drain is terminal and never dials another known server.

Every relation is printed as one `CLUSTER|<scenario>|<relation>|PASS|…` or
`CLUSTER|<scenario>|<relation>|FAIL|…` line, each scenario ends with
`CLUSTER|result|PASS|CD<n>` or `CLUSTER|result|FAIL|CD<n>`, and the run ends
with `CLUSTER|result|PASS|cluster` (or `cluster cd<n>` for a focused selector).
The process exits `0` when every relation holds, `1` when a relation fails,
`2` when the run could not reach its observations (missing or different
`nats-server`, a fixture or setup failure, a probe or watchdog timing out), and
`3` for an unknown selector.

No scenario reaches a network outside loopback, and no broker, peer or
temporary directory outlives the invocation that created it.
-/

namespace NatsTransportLeanInTest.ContractCluster

open LeanIn
open Nats.Transport.LeanIn

/-! ## Observation lines -/

/-- One relation of a scenario's `Then`, as the driver observed it. -/
private structure Relation where
  /-- The scenario ID the relation belongs to, e.g. `CD1`. -/
  scenario : String
  /-- The relation's name. -/
  name : String
  /-- Whether it holds. -/
  holds : Bool
  /-- What the driver observed. -/
  detail : String

private def Relation.render (relation : Relation) : String :=
  s!"CLUSTER|{relation.scenario}|{relation.name}|{if relation.holds then "PASS" else "FAIL"}|{relation.detail}"

private def relation (scenario name : String) (holds : Bool) (detail : String) : Relation :=
  { scenario, name, holds, detail }

private def emitRelations (relations : List Relation) : IO Unit := do
  for relation in relations do
    IO.println (Relation.render relation)

private def relationsStatus (relations : List Relation) : UInt32 :=
  if relations.all (fun relation => relation.holds) then 0 else 1

/-! ## Async and IO helpers -/

private def liftIOAsync {α : Type} (act : IO α) : Task.EAsync IO.Error α :=
  Task.EAsync.ofAsync (Task.Async.ofIO act)

/-- Reveal a computation's typed failure as its `Except` value. -/
private def captureTyped {ε α : Type} (a : Task.EAsync ε α) :
    Task.EAsync IO.Error (Except ε α) :=
  ⟨fun k ctx => a.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-- Reveal a computation's `IO.Error` failure as its `Except` value. -/
private def captureAs {α : Type} (a : Task.EAsync IO.Error α) :
    Task.EAsync IO.Error (Except IO.Error α) :=
  captureTyped a

/-- Reveal a client computation's typed failure as its `Except` value. -/
private def captureClient {α : Type}
    (a : Task.EAsync Nats.Transport.LeanIn.ConnectionError α) :
    Task.EAsync IO.Error (Except Nats.Transport.LeanIn.ConnectionError α) :=
  captureTyped a

/-- Await a handle under a wall-clock bound; `none` is the bound winning. The
bound keeps a missing event from hanging the run and is never the scenario's
outcome. -/
private def awaitHandle {α : Type} (clock : Runtime.Clock) (milliseconds : Nat)
    (handle : Task.Task α) : Task.EAsync IO.Error (Option α) := do
  match ← Task.EAsync.ofAsync
      (Runtime.Time.withTimeout clock
        (Std.Time.Millisecond.Offset.ofNat milliseconds) (Task.Async.await handle)) with
  | none => pure none
  | some value => pure (some value)

private def sleepMs (clock : Runtime.Clock) (milliseconds : Nat) :
    Task.EAsync IO.Error Unit := do
  Task.EAsync.ofAsync (Runtime.Time.sleep clock
    (Std.Time.Millisecond.Offset.ofNat milliseconds))

private def stopRuntime (tag : String) : IO Unit := do
  try Runtime.Io.stop
  catch error =>
    throw (IO.userError s!"{tag}: the runtime loop could not be stopped: {error}")

/-! ## Rendering endpoints, errors and events -/

/-- The cluster host and port of an endpoint. -/
private def endpointHostPort : Endpoint → String × UInt16
  | .tcp host port _ => (host, port)
  | .ws host port _ _ => (host, port)
  | .tls host port _ _ => (host, port)
  | .wss host port _ _ _ => (host, port)

private def renderEndpoint : Endpoint → String
  | .tcp host port readSize => s!"tcp://{host}:{port} (readSize={readSize})"
  | .tls host port _ readSize => s!"tls://{host}:{port} (readSize={readSize})"
  | .ws host port target readSize => s!"ws://{host}:{port}{target} (readSize={readSize})"
  | .wss host port _ target readSize => s!"wss://{host}:{port}{target} (readSize={readSize})"

private def renderOptionEndpoint : Option Endpoint → String
  | none => "none"
  | some endpoint => renderEndpoint endpoint

private def endpointKey (endpoint : Endpoint) : String :=
  let (host, port) := endpointHostPort endpoint
  s!"{host}:{port}"

private def poolKeys (endpoints : List Endpoint) : List String :=
  endpoints.map endpointKey

private def renderEndpoints (endpoints : List Endpoint) : String :=
  if endpoints.isEmpty then "[]"
  else "[" ++ String.intercalate ", " (endpoints.map renderEndpoint) ++ "]"

private def renderPoolKeys (endpoints : List Endpoint) : String :=
  "[" ++ String.intercalate ", " (poolKeys endpoints) ++ "]"

private def peerKey (port : UInt16) : String :=
  s!"127.0.0.1:{port}"

private def isEndpointAt (endpoint? : Option Endpoint) (host : String) (port : UInt16) : Bool :=
  match endpoint? with
  | some endpoint =>
    let (actualHost, actualPort) := endpointHostPort endpoint
    actualHost == host && actualPort == port
  | none => false

private def endpointTcpShape (endpoint : Endpoint) (host : String) (port : UInt16)
    (readSize : UInt64) : Bool :=
  match endpoint with
  | .tcp actualHost actualPort actualReadSize =>
    actualHost == host && actualPort == port && actualReadSize == readSize
  | _ => false

private def dedupeStrings (values : List String) : List String :=
  values.foldl (fun acc value =>
    if acc.contains value then acc else acc ++ [value]) []

private def countOf (values : List String) (value : String) : Nat :=
  (values.filter (fun candidate => candidate == value)).length

private def containsOnce (values : List String) (value : String) : Bool :=
  countOf values value == 1

private def noDuplicates (values : List String) : Bool :=
  values.length == (dedupeStrings values).length

private def renderStatus : ReconnectStatus → String
  | .reconnecting attempt cause =>
    s!"reconnecting(attempt={attempt}, cause={cause.message})"
  | .reconnected => "reconnected"
  | .closed none attempts => s!"closed(none, attempts={attempts})"
  | .closed (some cause) attempts => s!"closed({cause.message}, attempts={attempts})"

private def renderEvent (event : ReconnectEvent) : String :=
  s!"{renderStatus event.status} (coalesced={event.coalescedEvents}\
{if event.coalescedOverflow then ", overflow" else ""})"

private def renderEvents (events : List ReconnectEvent) : String :=
  if events.isEmpty then "[]"
  else "[" ++ String.intercalate "; " (events.map renderEvent) ++ "]"

private def eventsShowNoReconnect (events : List ReconnectEvent) : Bool :=
  events.all (fun event =>
    !(match event.status with
      | .reconnecting _ _ => true
      | _ => false) &&
    event.coalescedEvents == 0 && !event.coalescedOverflow)

/-! ## String and wire helpers -/

private def splitLine (buffer : String) : Option (String × String) :=
  match buffer.splitOn "\r\n" with
  | [] => none
  | [_] => none
  | line :: rest => some (line, String.intercalate "\r\n" rest)

private def stripOuterQuotes (text : String) : String :=
  let chars := text.toList
  let chars := match chars with
    | '"' :: rest => rest
    | _ => chars
  let chars := match chars.reverse with
    | '"' :: rest => rest.reverse
    | _ => chars
  String.ofList chars

/-- Parse the `connect_urls` array entries out of one `INFO` line. -/
private def parseConnectUrls (line : String) : List String :=
  match line.splitOn "\"connect_urls\":[" with
  | _ :: after :: _ =>
    match after.splitOn "]" with
    | body :: _ =>
      let trimmed := body.trimAscii.toString
      if trimmed.isEmpty then []
      else
        let inner := stripOuterQuotes trimmed
        if inner.isEmpty then []
        else (inner.splitOn "\",\"").map (fun entry => entry.trimAscii.toString)
    | [] => []
  | _ => []

private def connectUrlsJson (urls : List String) : String :=
  "[" ++ String.intercalate "," (urls.map (fun url => "\"" ++ url ++ "\"")) ++ "]"

private def infoFrame (fields : String) : ByteArray :=
  ("INFO {" ++ fields ++ "}\r\n").toUTF8

private def peerPongLine : ByteArray := "PONG\r\n".toUTF8

/-! ## Log file helpers -/

private def readTextOrEmpty (path : System.FilePath) : IO String := do
  try
    IO.FS.readFile path
  catch error =>
    match error with
    | .noFileOrDirectory .. => pure ""
    | _ => throw (IO.userError s!"cannot read {path}: {error}")

private def isAsciiDigit (char : Char) : Bool :=
  decide ('0' ≤ char ∧ char ≤ '9')

/-- The port for `key` in a `nats-server` ports file. -/
private def portAfterKey (ports key : String) : Option UInt16 :=
  let marker := "\"" ++ key ++ "\":[\"nats://127.0.0.1:"
  match ports.splitOn marker with
  | _ :: after :: _ =>
    let digits := after.toList.takeWhile isAsciiDigit
    match (String.ofList digits).toNat? with
    | some port => if port > 0 && port < 65536 then some port.toUInt16 else none
    | none => none
  | _ => none

/-! ## The two-broker cluster fixture -/

private def pinnedBrokerVersion : String := "nats-server: v2.15.3"

private def requirePinnedBroker : IO Unit := do
  let outcome ← IO.Process.output
    { cmd := "nats-server", args := #["--version"], stdin := .null }
  if outcome.exitCode != 0 then
    throw (IO.userError s!"nats-server --version exited {outcome.exitCode}: \
{outcome.stderr.trimAscii.toString}")
  let version := outcome.stdout.trimAscii.toString
  if version != pinnedBrokerVersion then
    throw (IO.userError s!"nats-server reports {version}; the scenario is pinned to \
{pinnedBrokerVersion}")

private def clusterConfigA (directory : System.FilePath) : String :=
  "host: \"127.0.0.1\"\nport: -1\ndebug: true\ntrace: true\n" ++
  "log_file: \"" ++ (directory / "a.log").toString ++ "\"\n" ++
  "cluster {\n  name: \"cluster-contract\"\n  host: \"127.0.0.1\"\n  port: -1\n}\n"

private def clusterConfigB (directory : System.FilePath) (clusterPortA : UInt16) : String :=
  "host: \"127.0.0.1\"\nport: -1\ndebug: true\ntrace: true\n" ++
  "log_file: \"" ++ (directory / "b.log").toString ++ "\"\n" ++
  "cluster {\n  name: \"cluster-contract\"\n  host: \"127.0.0.1\"\n  port: -1\n" ++
  "  routes: [\"nats-route://127.0.0.1:" ++ toString clusterPortA ++ "\"]\n}\n"

private partial def waitPortsFile {cfg : IO.Process.StdioConfig}
    (directory : System.FilePath) (exclude : Option System.FilePath)
    (child : IO.Process.Child cfg) (fuel : Nat) : IO System.FilePath := do
  let entries ← directory.readDir
  let found := entries.find? fun entry =>
    entry.fileName.endsWith ".ports" &&
      (match exclude with
       | none => true
       | some excluded =>
         (IO.FS.DirEntry.path entry).toString != excluded.toString)
  match found with
  | some entry => pure (IO.FS.DirEntry.path entry)
  | none =>
    match ← child.tryWait with
    | some code =>
      throw (IO.userError s!"nats-server exited with status {code} before writing its ports file")
    | none =>
      if fuel == 0 then
        throw (IO.userError "nats-server did not write a ports file within the setup watchdog")
      else do
        IO.sleep 20
        waitPortsFile directory exclude child (fuel - 1)

private partial def waitLogContains {cfg : IO.Process.StdioConfig}
    (path : System.FilePath) (needle : String) (child : IO.Process.Child cfg)
    (fuel : Nat) : IO Unit := do
  let text ← readTextOrEmpty path
  if text.contains needle then pure ()
  else
    match ← child.tryWait with
    | some code =>
      throw (IO.userError s!"nats-server exited with status {code} before its log showed \
{repr needle}")
    | none =>
      if fuel == 0 then
        throw (IO.userError s!"nats-server log did not show {repr needle} within the setup watchdog")
      else do
        IO.sleep 20
        waitLogContains path needle child (fuel - 1)

private partial def awaitBrokerExit {cfg : IO.Process.StdioConfig}
    (child : IO.Process.Child cfg) (fuel : Nat) : IO Bool := do
  match ← child.tryWait with
  | some _ => pure true
  | none =>
    if fuel == 0 then pure false
    else do
      IO.sleep 25
      awaitBrokerExit child (fuel - 1)

private def forceKillBroker {cfg : IO.Process.StdioConfig}
    (child : IO.Process.Child cfg) : IO Unit := do
  try
    let _ ← IO.Process.output { cmd := "kill", args := #["-9", toString child.pid] }
    pure ()
  catch _ => pure ()

/-- Stop one broker, preferring its graceful `SIGTERM` path and forcing
`SIGKILL` if it does not exit within the bound; the child is always reaped. -/
private def stopBroker {cfg : IO.Process.StdioConfig}
    (child : IO.Process.Child cfg) : IO Unit := do
  match ← child.tryWait with
  | some _ => pure ()
  | none => do
    let termSubmitted ←
      try
        let outcome ← IO.Process.output
          { cmd := "kill", args := #["-TERM", toString child.pid] }
        pure (outcome.exitCode == 0)
      catch _ => pure false
    if termSubmitted then
      if ← awaitBrokerExit child 80 then pure ()
      else do
        forceKillBroker child
        let _ ← child.wait
        pure ()
    else do
      try child.kill catch _ => pure ()
      let _ ← child.wait
      pure ()

private structure Cluster where
  directory : System.FilePath
  portA : UInt16
  portB : UInt16

/-- Run `action` against two isolated loopback `nats-server` v2.15.3 nodes A and
B on one cluster, stopping both afterwards however the action ends. -/
private def withCluster {α : Type} (action : Cluster → IO α) : IO α :=
  IO.FS.withTempDir fun directory => do
    let aConfig := directory / "a.conf"
    IO.FS.writeFile aConfig (clusterConfigA directory)
    let childA ← IO.Process.spawn
      { cmd := "nats-server",
        args := #["-c", aConfig.toString, "--ports_file_dir", directory.toString],
        stdin := .null, stdout := .null, stderr := .null }
    try
      let aFile ← waitPortsFile directory none childA 500
      let portsA ← IO.FS.readFile aFile
      let portA ← match portAfterKey portsA "nats" with
        | some port => pure port
        | none => throw (IO.userError s!"broker A's ports file carried no client port: {portsA}")
      let clusterPortA ← match portAfterKey portsA "cluster" with
        | some port => pure port
        | none => throw (IO.userError s!"broker A's ports file carried no cluster port: {portsA}")
      waitLogContains (directory / "a.log") "Server is ready" childA 500
      let bConfig := directory / "b.conf"
      IO.FS.writeFile bConfig (clusterConfigB directory clusterPortA)
      let childB ← IO.Process.spawn
        { cmd := "nats-server",
          args := #["-c", bConfig.toString, "--ports_file_dir", directory.toString],
          stdin := .null, stdout := .null, stderr := .null }
      try
        let bFile ← waitPortsFile directory (some aFile) childB 500
        let portsB ← IO.FS.readFile bFile
        let portB ← match portAfterKey portsB "nats" with
          | some port => pure port
          | none => throw (IO.userError s!"broker B's ports file carried no client port: {portsB}")
        action { directory := directory, portA := portA, portB := portB }
      finally
        stopBroker childB
    finally
      stopBroker childA

/-! ## Raw greeting probe on a live broker -/

private partial def readInfoLine (hooks : Runtime.Hooks) (conn : Runtime.Conn)
    (buffer : String) (fuel : Nat) : Task.EAsync IO.Error (Option String) := do
  match splitLine buffer with
  | some (line, _) => pure (some line)
  | none =>
    if fuel == 0 then pure none
    else
      match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
      | .error _ => pure none
      | .ok none => pure none
      | .ok (some bytes) =>
        readInfoLine hooks conn (buffer ++ (String.fromUTF8? bytes).getD "") (fuel - 1)

/-- Open one raw loopback connection to `port`, read its greeting `INFO` line
and close it. A failed connect or read yields `none` so the caller can retry
under its readiness watchdog. -/
private def probeInfoOnce (hooks : Runtime.Hooks) (port : UInt16) :
    Task.EAsync IO.Error (Option String) := do
  match ← captureTyped (LeanIn.Net.Tcp.connectHost "127.0.0.1" port) with
  | .error _ => pure none
  | .ok client =>
    match ← captureTyped (LeanIn.Net.Tcp.claim client) with
    | .error _ => do
      let _ ← captureAs (LeanIn.Net.Tcp.close client)
      pure none
    | .ok conn => do
      let info? ← readInfoLine hooks conn "" 32
      let _ ← captureAs (Runtime.Io.closeWait conn)
      pure info?

private partial def awaitAdvertised (clock : Runtime.Clock) (hooks : Runtime.Hooks)
    (portA : UInt16) (expected : String) (deadline : Nat) :
    Task.EAsync IO.Error (List String) := do
  match ← probeInfoOnce hooks portA with
  | some line =>
    let urls := parseConnectUrls line
    if urls.contains expected then pure urls
    else
      let now ← liftIOAsync IO.monoMsNow
      if now ≥ deadline then
        throw (IO.userError s!"broker A's INFO connect_urls did not advertise {expected} before \
the setup watchdog; last advertised {urls}")
      else do
        sleepMs clock 25
        awaitAdvertised clock hooks portA expected deadline
  | none =>
    let now ← liftIOAsync IO.monoMsNow
    if now ≥ deadline then
      throw (IO.userError s!"broker A did not answer the greeting probe before the setup \
watchdog while waiting for {expected}")
    else do
      sleepMs clock 25
      awaitAdvertised clock hooks portA expected deadline

/-! ## Public connection helpers -/

private def startBounded {cap : Nat} (clock : Runtime.Clock)
    (executor : Runtime.Executor cap) (config : Connection.Config) :
    Task.EAsync IO.Error Connection := do
  let handle ← Task.MonadAsync.spawn (captureClient (Connection.startOn executor config))
  match ← awaitHandle clock 12000 handle with
  | none =>
    throw (IO.userError "the public Connection.startOn did not settle within the watchdog")
  | some (.error error) =>
    throw (IO.userError s!"the Connection.startOn call raised {error}")
  | some (.ok (.error error)) =>
    throw (IO.userError s!"the public Connection.startOn failed: {error.message}")
  | some (.ok (.ok connection)) => pure connection

private def awaitClientOp (clock : Runtime.Clock) (milliseconds : Nat)
    (op : Task.EAsync ConnectionError Unit) :
    Task.EAsync IO.Error (Option (Except IO.Error (Except ConnectionError Unit))) := do
  let handle ← Task.MonadAsync.spawn (captureClient op)
  awaitHandle clock milliseconds handle

private def flushBounded (clock : Runtime.Clock) (connection : Connection) :
    Task.EAsync IO.Error Unit := do
  match ← awaitClientOp clock 8000 (Connection.flush connection 5000) with
  | none =>
    throw (IO.userError "the public Connection.flush did not settle within the watchdog")
  | some (.error error) =>
    throw (IO.userError s!"the Connection.flush call raised {error}")
  | some (.ok (.ok ())) => pure ()
  | some (.ok (.error error)) =>
    throw (IO.userError s!"the public Connection.flush failed: {error.message}")

private def closeForCleanup (clock : Runtime.Clock) (connection : Connection) :
    Task.EAsync IO.Error Unit := do
  match ← awaitClientOp clock 6000 (Connection.close connection) with
  | none =>
    throw (IO.userError "the public Connection.close did not settle within the watchdog")
  | some (.error error) =>
    throw (IO.userError s!"the Connection.close call raised {error}")
  | some (.ok (.ok ())) => pure ()
  | some (.ok (.error error)) =>
    match error with
    | .command (.phase (.closed _)) => pure ()
    | .peerClosed => pure ()
    | .noServers => pure ()
    | _ => throw (IO.userError s!"the public Connection.close returned {error.message}")

private def awaitClosedDetailedBounded (clock : Runtime.Clock) (connection : Connection)
    (milliseconds : Nat) :
    Task.EAsync IO.Error
      (Option (Except IO.Error (Except ConnectionError (Option ConnectionError)))) := do
  let handle ← Task.MonadAsync.spawn (captureClient (Connection.waitClosedDetailed connection))
  awaitHandle clock milliseconds handle

private partial def drainEvents (connection : Connection) (fuel : Nat) :
    Task.EAsync IO.Error (List ReconnectEvent) := do
  if fuel == 0 then pure []
  else
    match ← liftIOAsync (Connection.nextReconnectEvent? connection) with
    | none => pure []
    | some event => do
      let rest ← drainEvents connection (fuel - 1)
      pure (event :: rest)

/-! ## Controlled loopback listeners and peers -/

private structure EventLog where
  entries : Std.Mutex (List String)

private def EventLog.new : IO EventLog := do
  return { entries := ← Std.Mutex.new [] }

private def EventLog.note (log : EventLog) (line : String) : IO Unit :=
  log.entries.atomically do set ((← get) ++ [line])

private def EventLog.read (log : EventLog) : IO (List String) :=
  log.entries.atomically do return (← get)

/-- Count one accepted connection on a monitoring listener and close it. -/
private partial def serveCounting (counter : Std.Mutex Nat) (listener : Runtime.Listener)
    (hooks : Runtime.Hooks) : Task.EAsync IO.Error Unit := do
  let conn ← Runtime.Listener.accept listener hooks
  let _ ← liftIOAsync (counter.atomically do
    let count ← get
    set (count + 1)
    return (count + 1))
  let _ ← captureAs (Runtime.Io.closeWait conn)
  serveCounting counter listener hooks

private def readCounter (counter : Std.Mutex Nat) : IO Nat :=
  counter.atomically do return (← get)

private structure PeerObservation where
  accepted : Nat := 0
  commands : List (Nat × String) := []
  eof : List Nat := []
  failures : List (Nat × String) := []

private def recordAccepted (state : Std.Mutex PeerObservation) : IO Nat :=
  state.atomically do
    let observation ← get
    set { observation with accepted := observation.accepted + 1 }
    return observation.accepted

private def recordCommand (state : Std.Mutex PeerObservation) (connection : Nat)
    (kind : String) : IO Unit :=
  state.atomically do
    let observation ← get
    set { observation with commands := observation.commands ++ [(connection, kind)] }

private def recordEof (state : Std.Mutex PeerObservation) (connection : Nat) : IO Unit :=
  state.atomically do
    let observation ← get
    if observation.eof.contains connection then pure ()
    else set { observation with eof := observation.eof ++ [connection] }

private def recordFailure (state : Std.Mutex PeerObservation) (connection : Nat)
    (message : String) : IO Unit :=
  state.atomically do
    let observation ← get
    set { observation with failures := observation.failures ++ [(connection, message)] }

private def readPeerObservation (state : Std.Mutex PeerObservation) : IO PeerObservation :=
  state.atomically do return (← get)

private def renderPeerObservation (observation : PeerObservation) : String :=
  let failureList := observation.failures.map fun pair =>
    let (connection, message) := pair
    s!"{connection}:{message}"
  s!"accepted={observation.accepted}, eof={observation.eof}, commands={observation.commands.length}, \
failures={failureList}"

private def closeConnQuiet (conn : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  let _ ← captureAs (Runtime.Io.closeWait conn)
  pure ()

/-! ## Fresh-loop listener hosts

The carrier loop's shim supports one bound listener per loop context, so each
controlled listener in these scenarios runs on a fresh loop of its own, on a
dedicated OS thread, and publishes its bound loopback port through a readiness
cell. The run's client body owns its own carrier loop and never touches a
listener another loop owns. -/

private structure ListenerHost where
  port : UInt16
  stop : Task.Join Unit
  executor : Runtime.Executor 1024
  serving : _root_.Task (Except IO.Error (Except IO.Error Unit))

private def finishListenerHost (listener : Runtime.Listener) (hooks : Runtime.Hooks)
    (serve : Runtime.Hooks → Task.Join Unit → Task.EAsync IO.Error Unit)
    (stop : Task.Join Unit) : Task.EAsync IO.Error Unit := do
  let accept ← Task.MonadAsync.spawn (serve hooks stop)
  let stopToken ← liftIOAsync (Task.Cancel.new : IO Task.Cancel)
  Task.EAsync.ofAsync (Task.Async.await (show Task.Task Unit from ⟨stop, stopToken⟩))
  let _ ← captureAs (liftIOAsync (Runtime.Listener.abortAccept listener))
  let _ ← captureAs (liftIOAsync (Runtime.Listener.close listener))
  let _ ← Task.EAsync.ofAsync (Task.Async.await accept)
  pure ()

private def awaitHostReady (tag : String)
    (ready : IO.Promise (Except IO.Error UInt16))
    (serving : _root_.Task (Except IO.Error (Except IO.Error Unit))) : IO UInt16 := do
  let readiness : _root_.Task
      (Sum (Option (Except IO.Error UInt16)) (Except IO.Error (Except IO.Error Unit))) :=
    _root_.Task.map (fun result => Sum.inl result) (IO.Promise.result? ready)
  let ending : _root_.Task
      (Sum (Option (Except IO.Error UInt16)) (Except IO.Error (Except IO.Error Unit))) :=
    _root_.Task.map (fun result => Sum.inr result) serving
  match ← IO.waitAny' [readiness, ending] with
  | (Sum.inl (some (.ok port)), _) => pure port
  | (Sum.inl (some (.error error)), _) => throw error
  | (Sum.inl none, _) =>
    throw (IO.userError s!"{tag}: the listener published no loopback port")
  | (Sum.inr _, _) => do
    match ← IO.wait serving with
    | .ok (.ok ()) =>
      throw (IO.userError s!"{tag}: the listener ended before it was ready")
    | .ok (.error error) => throw error
    | .error error => throw (IO.userError s!"{tag}: the listener loop failed: {error}")

private def startListenerHost (tag : String)
    (serve : Runtime.Listener → Runtime.Hooks → UInt16 → Task.Join Unit →
      Task.EAsync IO.Error Unit) : IO ListenerHost := do
  let ready ← (IO.Promise.new : IO (IO.Promise (Except IO.Error UInt16)))
  let stop ← (Task.Join.new : IO (Task.Join Unit))
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let program : Task.EAsync IO.Error Unit := do
    let hooks ← liftIOAsync Runtime.Hooks.new
    match ← captureAs (liftIOAsync (do
        let listener ← Runtime.Listener.bind (Runtime.loopback 0)
        match ← Runtime.Listener.sockName listener with
        | .v4 addr => pure (listener, addr.port)
        | .v6 _ =>
          throw (IO.userError
            s!"{tag}: the loopback listener was bound to an IPv6 address"))) with
    | .error error =>
      liftIOAsync (IO.Promise.resolve (.error error) ready)
    | .ok (listener, port) => do
      liftIOAsync (IO.Promise.resolve (.ok port) ready)
      finishListenerHost listener hooks
        (fun hooks stop => serve listener hooks port stop) stop
  let serving ← IO.asTask (Runtime.runFresh executor program) _root_.Task.Priority.dedicated
  let port ← awaitHostReady tag ready serving
  pure { port := port, stop := stop, executor := executor, serving := serving }

private def stopListenerHost (host : ListenerHost) : IO Unit := do
  Task.Join.resolve host.stop (Runtime.sharedPush host.executor) ()
  match ← IO.wait host.serving with
  | .ok (.ok ()) => pure ()
  | .ok (.error error) => throw error
  | .error error => throw error

private def stopListenerHosts (_tag : String) (hosts : List ListenerHost) : IO Unit := do
  let mut failure : Option IO.Error := none
  for host in hosts.reverse do
    try
      stopListenerHost host
    catch error =>
      if failure.isNone then failure := some error
  match failure with
  | some error => throw error
  | none => pure ()

private def cleanupListenerHosts (tag : String) (hosts : IO.Ref (List ListenerHost)) : IO Unit := do
  let current ← hosts.get
  try
    stopListenerHosts tag current
  finally
    stopRuntime tag

/-! ## CD1 — live two-node cluster pool and current server -/

private def cd1Body {cap : Nat} (executor : Runtime.Executor cap) (cluster : Cluster) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let aKey := peerKey cluster.portA
  let bKey := peerKey cluster.portB
  let deadline ← liftIOAsync (do return (← IO.monoMsNow) + 15000)
  let advertised ← awaitAdvertised clock hooks cluster.portA bKey deadline
  let config : Connection.Config :=
    { endpoint := .tcp "127.0.0.1" cluster.portA 65536, connectTimeoutMs := 5000 }
  let connection ← startBounded clock executor config
  flushBounded clock connection
  let pool1 ← liftIOAsync (Connection.serverPool connection)
  let current1 ← liftIOAsync (Connection.currentEndpoint? connection)
  flushBounded clock connection
  let pool2 ← liftIOAsync (Connection.serverPool connection)
  let current2 ← liftIOAsync (Connection.currentEndpoint? connection)
  closeForCleanup clock connection
  let logA ← liftIOAsync (readTextOrEmpty (cluster.directory / "a.log"))
  let brokerCreated := logA.contains "Client connection created"
  let brokerConnect := logA.contains "<<- [CONNECT"
  let brokerPing := logA.contains "<<- [PING"
  let brokerRoute := logA.contains "Registering remote route"
  let brokerDetail :=
    s!"broker A trace binds an accepted client with parsed CONNECT={brokerConnect} and \
PING={brokerPing} (created={brokerCreated}) and a registered remote route={brokerRoute}"
  let actual1 := poolKeys pool1
  let actual2 := poolKeys pool2
  let expected := dedupeStrings (advertised ++ [aKey])
  let seedShape := pool1.any (fun endpoint =>
    endpointTcpShape endpoint "127.0.0.1" cluster.portA 65536)
  let currentRelation := relation "CD1" "current-is-seed"
    (isEndpointAt current1 "127.0.0.1" cluster.portA)
    s!"Connection.currentEndpoint? after the first flush was {renderOptionEndpoint current1}; \
broker A's exact client address is 127.0.0.1:{cluster.portA}"
  let poolHolds :=
    actual1 == expected && actual1.length >= 2 &&
    containsOnce actual1 aKey && containsOnce actual1 bKey &&
    aKey != bKey && noDuplicates actual1 && seedShape
  let poolRelation := relation "CD1" "pool-contains-advertised" poolHolds
    s!"A's INFO connect_urls parsed to {advertised}; Connection.serverPool was {renderPoolKeys pool1} \
(expected deduplicated advertised plus seed A {expected}); seed endpoint shape preserved={seedShape}; \
{brokerDetail}"
  let dedupHolds :=
    actual2 == actual1 && noDuplicates actual2 &&
    containsOnce actual2 aKey && containsOnce actual2 bKey &&
    isEndpointAt current2 "127.0.0.1" cluster.portA
  let dedupRelation := relation "CD1" "connect-info-deduped" dedupHolds
    s!"after the post-handshake connect_info INFO repeated the greeting's connect_urls and a \
further flush returned, Connection.serverPool was {renderPoolKeys pool2} (previous \
{renderPoolKeys pool1}) and Connection.currentEndpoint? was {renderOptionEndpoint current2}"
  pure [currentRelation, poolRelation, dedupRelation]

private def runCD1 : IO UInt32 := do
  try
    requirePinnedBroker
    let relations ← withCluster fun cluster => do
      let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
      let outcome ← try
        Runtime.withCarrierLoop fun loop =>
          Runtime.runOn loop executor (cd1Body executor cluster)
      finally
        stopRuntime "CD1"
      match outcome with
      | .error error => throw error
      | .ok relations => pure relations
    emitRelations relations
    let status := relationsStatus relations
    IO.println s!"CLUSTER|result|{if status == 0 then "PASS" else "FAIL"}|CD1"
    pure status
  catch error => do
    IO.eprintln s!"CLUSTER|setup|CD1: {error}"
    IO.println "CLUSTER|result|FAIL|CD1"
    (← IO.getStdout).flush
    pure 2

/-! ## CD4 — later INFO advertisements replace, ignore invalid, omit retains -/

private structure Cd4Fixture where
  aPort : UInt16
  bPort : UInt16
  cPort : UInt16
  bCount : Std.Mutex Nat
  cCount : Std.Mutex Nat
  peerLog : EventLog
  peerState : Std.Mutex PeerObservation

private def cd4Greeting (portA portB : UInt16) : ByteArray :=
  infoFrame
    ("\"server_id\":\"cluster-contract-peer-a\",\"version\":\"2.15.3\",\"proto\":1," ++
     "\"max_payload\":1048576,\"connect_urls\":" ++
     connectUrlsJson [peerKey portA, peerKey portB])

private def cd4LaterInfo (portA portC : UInt16) : ByteArray :=
  infoFrame
    ("\"max_payload\":1048576,\"connect_urls\":" ++
     connectUrlsJson [peerKey portA, peerKey portC, "not-a-host-port"])

private def cd4OmittedInfo : ByteArray :=
  infoFrame "\"max_payload\":1048576"

private partial def cd4Read (state : Std.Mutex PeerObservation) (log : EventLog)
    (hooks : Runtime.Hooks) (portA portB portC : UInt16) (index : Nat)
    (conn : Runtime.Conn) (buffer : String) (pings : Nat) :
    Task.EAsync IO.Error Unit := do
  match splitLine buffer with
  | some (line, rest) =>
    if line.startsWith "CONNECT " then do
      liftIOAsync (recordCommand state index "CONNECT")
      cd4Read state log hooks portA portB portC index conn rest pings
    else if line == "PING" then do
      liftIOAsync (recordCommand state index "PING")
      let reply : ByteArray :=
        match pings with
        | 2 => cd4LaterInfo portA portC ++ peerPongLine
        | 3 => cd4OmittedInfo ++ peerPongLine
        | _ => peerPongLine
      match ← captureAs (Runtime.Conn.send conn hooks reply) with
      | .error _ => closeConnQuiet conn
      | .ok () => cd4Read state log hooks portA portB portC index conn rest (pings + 1)
    else
      cd4Read state log hooks portA portB portC index conn rest pings
  | none =>
    match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
    | .error _ => closeConnQuiet conn
    | .ok none => do
      liftIOAsync (recordEof state index)
      closeConnQuiet conn
    | .ok (some bytes) =>
      cd4Read state log hooks portA portB portC index conn
        (buffer ++ (String.fromUTF8? bytes).getD "") pings

private def cd4ServeConnection (state : Std.Mutex PeerObservation) (log : EventLog)
    (hooks : Runtime.Hooks) (portA portB portC : UInt16) (index : Nat)
    (conn : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  match ← captureAs (Runtime.Conn.send conn hooks (cd4Greeting portA portB)) with
  | .error _ => closeConnQuiet conn
  | .ok () => do
    liftIOAsync (log.note s!"connection {index} greeted")
    cd4Read state log hooks portA portB portC index conn "" 0

private partial def cd4Accept (state : Std.Mutex PeerObservation) (log : EventLog)
    (listener : Runtime.Listener) (hooks : Runtime.Hooks)
    (portA portB portC : UInt16) (index : Nat) : Task.EAsync IO.Error Unit := do
  let conn ← Runtime.Listener.accept listener hooks
  let _ ← liftIOAsync (recordAccepted state)
  liftIOAsync (log.note s!"connection {index} accepted")
  cd4ServeConnection state log hooks portA portB portC index conn
  cd4Accept state log listener hooks portA portB portC (index + 1)

private def cd4Body {cap : Nat} (executor : Runtime.Executor cap) (fixture : Cd4Fixture) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let aKey := peerKey fixture.aPort
  let bKey := peerKey fixture.bPort
  let cKey := peerKey fixture.cPort
  let invalidKey := "not-a-host-port"
  let config : Connection.Config :=
    { endpoint := .tcp "127.0.0.1" fixture.aPort 65536, connectTimeoutMs := 5000 }
  let connection ← startBounded clock executor config
  flushBounded clock connection
  let pool1 ← liftIOAsync (Connection.serverPool connection)
  let current1 ← liftIOAsync (Connection.currentEndpoint? connection)
  flushBounded clock connection
  let pool2 ← liftIOAsync (Connection.serverPool connection)
  let current2 ← liftIOAsync (Connection.currentEndpoint? connection)
  flushBounded clock connection
  let pool3 ← liftIOAsync (Connection.serverPool connection)
  let current3 ← liftIOAsync (Connection.currentEndpoint? connection)
  let bAccepts ← liftIOAsync (readCounter fixture.bCount)
  let cAccepts ← liftIOAsync (readCounter fixture.cCount)
  let observation ← liftIOAsync (readPeerObservation fixture.peerState)
  closeForCleanup clock connection
  let keys1 := poolKeys pool1
  let keys2 := poolKeys pool2
  let keys3 := poolKeys pool3
  let initialHolds :=
    keys1.length == 2 && containsOnce keys1 aKey && containsOnce keys1 bKey &&
    noDuplicates keys1 && isEndpointAt current1 "127.0.0.1" fixture.aPort
  let initialRelation := relation "CD4" "initial-b-present" initialHolds
    s!"after the greeting advertising [A, B] and the first flush, Connection.serverPool was \
{renderPoolKeys pool1} and Connection.currentEndpoint? was {renderOptionEndpoint current1}; \
counting listeners accepted B={bAccepts}, C={cAccepts}; peer A observation \
{renderPeerObservation observation}"
  let invalidAbsent := !(keys2.any (fun key => key.contains invalidKey))
  let laterHolds :=
    keys2.length == 2 && containsOnce keys2 aKey && containsOnce keys2 cKey &&
    !keys2.contains bKey && invalidAbsent &&
    noDuplicates keys2 && isEndpointAt current2 "127.0.0.1" fixture.aPort
  let laterRelation := relation "CD4" "later-info-replaces-advertised" laterHolds
    s!"after the later INFO advertising [A, C, {repr invalidKey}] and the flush barrier, \
Connection.serverPool was {renderPoolKeys pool2} (B present before the update: \
{keys1.contains bKey}; B present after: {keys2.contains bKey}; invalid entry contributed \
entry: {!invalidAbsent}) and Connection.currentEndpoint? was {renderOptionEndpoint current2}"
  let omittedHolds :=
    keys3 == keys2 && keys3.length == 2 && containsOnce keys3 aKey &&
    containsOnce keys3 cKey && isEndpointAt current3 "127.0.0.1" fixture.aPort
  let omittedRelation := relation "CD4" "omitted-member-retains" omittedHolds
    s!"after the INFO omitting connect_urls and the flush barrier, Connection.serverPool was \
{renderPoolKeys pool3} (previous {renderPoolKeys pool2}) and Connection.currentEndpoint? was \
{renderOptionEndpoint current3}"
  pure [initialRelation, laterRelation, omittedRelation]

private def runCD4 : IO UInt32 := do
  try
    requirePinnedBroker
    let relations ← do
      let peerLog ← EventLog.new
      let peerState ← Std.Mutex.new ({} : PeerObservation)
      let bCount ← Std.Mutex.new 0
      let cCount ← Std.Mutex.new 0
      let hosts ← IO.mkRef ([] : List ListenerHost)
      let outcome ← try
        let hostB ← startListenerHost "CD4 listener B"
          (fun listener hooks _ _ => serveCounting bCount listener hooks)
        hosts.modify (fun current => current ++ [hostB])
        let hostC ← startListenerHost "CD4 listener C"
          (fun listener hooks _ _ => serveCounting cCount listener hooks)
        hosts.modify (fun current => current ++ [hostC])
        let hostA ← startListenerHost "CD4 peer A"
          (fun listener hooks portA _ =>
            cd4Accept peerState peerLog listener hooks portA hostB.port hostC.port 0)
        hosts.modify (fun current => current ++ [hostA])
        let fixture : Cd4Fixture :=
          { aPort := hostA.port, bPort := hostB.port, cPort := hostC.port,
            bCount := bCount, cCount := cCount,
            peerLog := peerLog, peerState := peerState }
        let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
        Runtime.withCarrierLoop fun loop =>
          Runtime.runOn loop executor (cd4Body executor fixture)
      finally
        cleanupListenerHosts "CD4" hosts
      match outcome with
      | .error error => throw error
      | .ok relations => pure relations
    emitRelations relations
    let status := relationsStatus relations
    IO.println s!"CLUSTER|result|{if status == 0 then "PASS" else "FAIL"}|CD4"
    pure status
  catch error => do
    IO.eprintln s!"CLUSTER|setup|CD4: {error}"
    IO.println "CLUSTER|result|FAIL|CD4"
    (← IO.getStdout).flush
    pure 2

/-! ## CD5 — caller close and drain stay terminal and never fail over -/

private structure Cd5Fixture where
  aPort : UInt16
  bPort : UInt16
  bCount : Std.Mutex Nat
  peerLog : EventLog
  peerState : Std.Mutex PeerObservation

private def cd5Greeting (portA portB : UInt16) : ByteArray :=
  infoFrame
    ("\"server_id\":\"cluster-contract-peer-a\",\"version\":\"2.15.3\",\"proto\":1," ++
     "\"max_payload\":1048576,\"connect_urls\":" ++
     connectUrlsJson [peerKey portA, peerKey portB])

private partial def cd5Read (state : Std.Mutex PeerObservation) (log : EventLog)
    (hooks : Runtime.Hooks) (index : Nat) (conn : Runtime.Conn) (buffer : String) :
    Task.EAsync IO.Error Unit := do
  match splitLine buffer with
  | some (line, rest) =>
    if line.startsWith "CONNECT " then do
      liftIOAsync (recordCommand state index "CONNECT")
      cd5Read state log hooks index conn rest
    else if line == "PING" then do
      liftIOAsync (recordCommand state index "PING")
      match ← captureAs (Runtime.Conn.send conn hooks peerPongLine) with
      | .error _ => closeConnQuiet conn
      | .ok () => cd5Read state log hooks index conn rest
    else
      cd5Read state log hooks index conn rest
  | none =>
    match ← captureAs (Runtime.Conn.recv conn hooks 65536) with
    | .error error => do
      liftIOAsync (recordFailure state index (toString error))
      closeConnQuiet conn
    | .ok none => do
      liftIOAsync (recordEof state index)
      closeConnQuiet conn
    | .ok (some bytes) =>
      cd5Read state log hooks index conn (buffer ++ (String.fromUTF8? bytes).getD "")

private def cd5ServeConnection (state : Std.Mutex PeerObservation) (log : EventLog)
    (hooks : Runtime.Hooks) (portA portB : UInt16) (index : Nat)
    (conn : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  match ← captureAs (Runtime.Conn.send conn hooks (cd5Greeting portA portB)) with
  | .error _ => closeConnQuiet conn
  | .ok () => do
    liftIOAsync (log.note s!"connection {index} greeted")
    cd5Read state log hooks index conn ""

private partial def cd5Accept (state : Std.Mutex PeerObservation) (log : EventLog)
    (listener : Runtime.Listener) (hooks : Runtime.Hooks)
    (portA portB : UInt16) (index : Nat) : Task.EAsync IO.Error Unit := do
  let conn ← Runtime.Listener.accept listener hooks
  let _ ← liftIOAsync (recordAccepted state)
  liftIOAsync (log.note s!"connection {index} accepted")
  cd5ServeConnection state log hooks portA portB index conn
  cd5Accept state log listener hooks portA portB (index + 1)

private def netErrorText : LeanIn.Net.Error → String
  | .connect message => s!"connect: {message}"
  | .dns message => s!"dns: {message}"
  | .deadline => "deadline"
  | .cancelled => "cancelled"
  | .busy => "busy"
  | .closed => "closed"
  | .io message => s!"io: {message}"

/-- Open and immediately close one raw loopback connection to the counting
listener, proving its accept counter moves. -/
private def touchPort (port : UInt16) :
    Task.EAsync IO.Error Unit := do
  match ← captureTyped (LeanIn.Net.Tcp.connectHost "127.0.0.1" port) with
  | .error error =>
    throw (IO.userError s!"the probe connection to the counting listener was refused: \
{netErrorText error}")
  | .ok client =>
    match ← captureTyped (LeanIn.Net.Tcp.claim client) with
    | .error error => do
      let _ ← captureAs (LeanIn.Net.Tcp.close client)
      throw (IO.userError s!"the probe connection to the counting listener could not be \
claimed: {netErrorText error}")
    | .ok conn =>
      let _ ← captureAs (Runtime.Io.closeWait conn)
      pure ()

private partial def awaitCounterAtLeast (clock : Runtime.Clock) (counter : Std.Mutex Nat)
    (target : Nat) (deadline : Nat) : Task.EAsync IO.Error Nat := do
  let count ← liftIOAsync (readCounter counter)
  if count ≥ target then pure count
  else
    let now ← liftIOAsync IO.monoMsNow
    if now ≥ deadline then pure count
    else do
      sleepMs clock 5
      awaitCounterAtLeast clock counter target deadline

private partial def awaitPeerEof (clock : Runtime.Clock) (state : Std.Mutex PeerObservation)
    (connection : Nat) (deadline : Nat) : Task.EAsync IO.Error PeerObservation := do
  let observation ← liftIOAsync (readPeerObservation state)
  if observation.eof.contains connection then pure observation
  else
    let now ← liftIOAsync IO.monoMsNow
    if now ≥ deadline then pure observation
    else do
      sleepMs clock 5
      awaitPeerEof clock state connection deadline

private inductive Cd5Mode where
  | close
  | drain

private structure TerminalRow where
  poolBefore : List Endpoint
  currentBefore : Option Endpoint
  opOk : Bool
  opDetail : String
  closedClean : Bool
  closedDetail : String
  events : List ReconnectEvent
  currentAfter : Option Endpoint
  poolAfter : List Endpoint
  acceptsAfter : Nat
  eofObserved : Bool
  peerDetail : String

private def cd5Config (portA : UInt16) : Connection.Config :=
  { endpoint := .tcp "127.0.0.1" portA 65536,
    connectTimeoutMs := 5000,
    allowReconnect := true,
    maxReconnect := 2,
    reconnectWaitMs := 17,
    reconnectJitterMs := 0 }

private def runTerminalRow {cap : Nat} (executor : Runtime.Executor cap)
    (clock : Runtime.Clock) (fixture : Cd5Fixture) (connectionIndex : Nat)
    (mode : Cd5Mode) : Task.EAsync IO.Error TerminalRow := do
  let connection ← startBounded clock executor (cd5Config fixture.aPort)
  flushBounded clock connection
  let poolBefore ← liftIOAsync (Connection.serverPool connection)
  let currentBefore ← liftIOAsync (Connection.currentEndpoint? connection)
  let (opOk, opDetail) ←
    match mode with
    | .close =>
      match ← awaitClientOp clock 10000 (Connection.close connection) with
      | none =>
        throw (IO.userError "the public Connection.close did not settle within the watchdog")
      | some (.error error) =>
        throw (IO.userError s!"the Connection.close call raised {error}")
      | some (.ok (.ok ())) => pure (true, "Connection.close returned ok")
      | some (.ok (.error error)) =>
        pure (false, s!"Connection.close returned {error.message}")
    | .drain =>
      match ← awaitClientOp clock 10000 (Connection.drain connection 5000) with
      | none =>
        throw (IO.userError "the public Connection.drain did not settle within the watchdog")
      | some (.error error) =>
        throw (IO.userError s!"the Connection.drain call raised {error}")
      | some (.ok (.ok ())) => pure (true, "Connection.drain returned ok")
      | some (.ok (.error error)) =>
        pure (false, s!"Connection.drain returned {error.message}")
  let (closedClean, closedDetail) ←
    match ← awaitClosedDetailedBounded clock connection 7000 with
    | none =>
      throw (IO.userError
        "Connection.waitClosedDetailed did not settle within the watchdog")
    | some (.error error) =>
      throw (IO.userError s!"Connection.waitClosedDetailed call raised {error}")
    | some (.ok (.error error)) =>
      pure (false, s!"Connection.waitClosedDetailed was refused: {error.message}")
    | some (.ok (.ok none)) => pure (true, "Connection.waitClosedDetailed returned none")
    | some (.ok (.ok (some cause))) =>
      pure (false, s!"Connection.waitClosedDetailed returned {cause.message}")
  let events ← drainEvents connection 16
  let currentAfter ← liftIOAsync (Connection.currentEndpoint? connection)
  let poolAfter ← liftIOAsync (Connection.serverPool connection)
  let acceptsAfter ← liftIOAsync (readCounter fixture.bCount)
  let deadline ← liftIOAsync (do return (← IO.monoMsNow) + 3000)
  let observation ← awaitPeerEof clock fixture.peerState connectionIndex deadline
  let eofObserved := observation.eof.contains connectionIndex
  pure { poolBefore := poolBefore, currentBefore := currentBefore, opOk := opOk,
         opDetail := opDetail, closedClean := closedClean, closedDetail := closedDetail,
         events := events, currentAfter := currentAfter, poolAfter := poolAfter,
         acceptsAfter := acceptsAfter, eofObserved := eofObserved,
         peerDetail := renderPeerObservation observation }

private def noReconnectObserved (row : TerminalRow) : Bool :=
  eventsShowNoReconnect row.events

private def poolRetains (row : TerminalRow) (aKey bKey : String) : Bool :=
  let keys := poolKeys row.poolAfter
  keys.length == 2 && containsOnce keys aKey && containsOnce keys bKey && noDuplicates keys

private def poolBeforeHolds (row : TerminalRow) (aKey bKey : String) (portA : UInt16) : Bool :=
  let keys := poolKeys row.poolBefore
  keys.length == 2 && containsOnce keys aKey && containsOnce keys bKey &&
    noDuplicates keys && isEndpointAt row.currentBefore "127.0.0.1" portA

private def rowTerminalHolds (row : TerminalRow) (baseline : Nat) (aKey bKey : String) : Bool :=
  row.opOk && row.closedClean && noReconnectObserved row &&
    row.acceptsAfter == baseline && row.currentAfter.isNone &&
    poolRetains row aKey bKey && row.eofObserved

private def renderTerminalRow (row : TerminalRow) (baseline : Nat) : String :=
  s!"{row.opDetail}; waitClosedDetailed: {row.closedDetail}; events {renderEvents row.events}; \
B accepts {row.acceptsAfter} (baseline {baseline}); currentEndpoint? \
{renderOptionEndpoint row.currentAfter}; serverPool {renderPoolKeys row.poolAfter}; \
peer A EOF={row.eofObserved} ({row.peerDetail})"

private def cd5Body {cap : Nat} (executor : Runtime.Executor cap) (fixture : Cd5Fixture) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let aKey := peerKey fixture.aPort
  let bKey := peerKey fixture.bPort
  let before ← liftIOAsync (readCounter fixture.bCount)
  touchPort fixture.bPort
  let probeDeadline ← liftIOAsync (do return (← IO.monoMsNow) + 5000)
  let after ← awaitCounterAtLeast clock fixture.bCount (before + 1) probeDeadline
  if after < before + 1 then
    throw (IO.userError s!"the counting listener B accepted no probe connection before the \
setup watchdog (counter {before} -> {after})")
  let baseline := after
  let probeHolds := after == before + 1
  let probeRelation := relation "CD5" "detector-counts-probe" probeHolds
    s!"counting listener B's accept counter went from {before} before the probe to {after} \
after it; baseline is {baseline}"
  let closeRow ← runTerminalRow executor clock fixture 0 .close
  let drainRow ← runTerminalRow executor clock fixture 1 .drain
  let poolBeforeRelation := relation "CD5" "pool-before-close"
    (poolBeforeHolds closeRow aKey bKey fixture.aPort &&
     poolBeforeHolds drainRow aKey bKey fixture.aPort)
    s!"close row before its terminal call: serverPool {renderPoolKeys closeRow.poolBefore}, \
currentEndpoint? {renderOptionEndpoint closeRow.currentBefore}; drain row before its \
terminal call: serverPool {renderPoolKeys drainRow.poolBefore}, currentEndpoint? \
{renderOptionEndpoint drainRow.currentBefore}"
  let closeHolds := rowTerminalHolds closeRow baseline aKey bKey
  let closeRelation := relation "CD5" "close-no-failover" closeHolds
    s!"{renderTerminalRow closeRow baseline}"
  let drainHolds := rowTerminalHolds drainRow baseline aKey bKey
  let drainRelation := relation "CD5" "drain-no-failover" drainHolds
    s!"{renderTerminalRow drainRow baseline}"
  pure [probeRelation, poolBeforeRelation, closeRelation, drainRelation]

private def runCD5 : IO UInt32 := do
  try
    requirePinnedBroker
    let relations ← do
      let peerLog ← EventLog.new
      let peerState ← Std.Mutex.new ({} : PeerObservation)
      let bCount ← Std.Mutex.new 0
      let hosts ← IO.mkRef ([] : List ListenerHost)
      let outcome ← try
        let hostB ← startListenerHost "CD5 listener B"
          (fun listener hooks _ _ => serveCounting bCount listener hooks)
        hosts.modify (fun current => current ++ [hostB])
        let hostA ← startListenerHost "CD5 peer A"
          (fun listener hooks portA _ =>
            cd5Accept peerState peerLog listener hooks portA hostB.port 0)
        hosts.modify (fun current => current ++ [hostA])
        let fixture : Cd5Fixture :=
          { aPort := hostA.port, bPort := hostB.port, bCount := bCount,
            peerLog := peerLog, peerState := peerState }
        let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
        Runtime.withCarrierLoop fun loop =>
          Runtime.runOn loop executor (cd5Body executor fixture)
      finally
        cleanupListenerHosts "CD5" hosts
      match outcome with
      | .error error => throw error
      | .ok relations => pure relations
    emitRelations relations
    let status := relationsStatus relations
    IO.println s!"CLUSTER|result|{if status == 0 then "PASS" else "FAIL"}|CD5"
    pure status
  catch error => do
    IO.eprintln s!"CLUSTER|setup|CD5: {error}"
    IO.println "CLUSTER|result|FAIL|CD5"
    (← IO.getStdout).flush
    pure 2

/-! ## Selector dispatch -/

private def worstStatus (codes : List UInt32) : UInt32 :=
  if codes.any (fun code => code == 2) then 2
  else if codes.any (fun code => code == 1) then 1
  else 0

private def runClusterAll : IO UInt32 := do
  let first ← runCD1
  let second ← runCD4
  let third ← runCD5
  let status := worstStatus [first, second, third]
  IO.println s!"CLUSTER|result|{if status == 0 then "PASS" else "FAIL"}|cluster"
  (← IO.getStdout).flush
  pure status

private def runFocused (label : String) (run : IO UInt32) : IO UInt32 := do
  let status ← run
  IO.println s!"CLUSTER|result|{if status == 0 then "PASS" else "FAIL"}|{label}"
  (← IO.getStdout).flush
  pure status

end NatsTransportLeanInTest.ContractCluster

open NatsTransportLeanInTest.ContractCluster

/-- The driver's entry point: no argument or `cluster` runs CD1, CD4 and CD5 in
order; `cluster cd1`, `cluster cd4` and `cluster cd5` run one scenario; any
other selector is invalid and exits `3`. -/
def main (args : List String) : IO UInt32 :=
  match args with
  | [] => runClusterAll
  | ["cluster"] => runClusterAll
  | ["cluster", "cd1"] => runFocused "cluster cd1" runCD1
  | ["cluster", "cd4"] => runFocused "cluster cd4" runCD4
  | ["cluster", "cd5"] => runFocused "cluster cd5" runCD5
  | _ => do
    let selector := String.intercalate " " args
    IO.eprintln s!"CLUSTER|setup|unknown selector {selector}"
    (← IO.getStdout).flush
    return 3
