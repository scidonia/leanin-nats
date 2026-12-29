import NatsTransport.LeanIn.Client
import NatsTransportLeanInTest.ClientPeers
import Http.WebSocket.Handshake
import NatsTransportLeanInTest.ContractReconnectReplay
import NatsTransportLeanInTest.ContractReconnectPolicies
import Nats.JetStream.Api
import Nats.JetStream.Fetch
import Nats.JetStream.Fetch.Json

/-!
# The `transport-leanin` client contract driver

Each selector is one behavior contract at the public client boundary: a caller
builds a `Nats.Transport.LeanIn.Connection.Config`, calls
`Nats.Transport.LeanIn.Connection.startOn`, creates a `Client` handle on that
connection, and reads the typed result. The `tcp` selector drives the accepted plaintext
route against a real loopback `nats-server` 2.15.3, the plaintext control, one
controlled peer that withholds the handshake `PONG`, and one controlled peer
that accepts and never greets. The `tls` selector drives the same startup
behavior over direct TLS, including a controlled peer that relays its socket to
a pinned `openssl s_server` child. The `ws` selector drives the plaintext
WebSocket route: a real broker for publication and controlled loopback peers for
binary delivery, text refusal, fragmentation, ping/pong, the bounded close, the
refused Upgrade and the greeting deadline. The `wss` selector drives the
verified route over a run-generated authority and peer certificates, including
the same broker publication plus the chain, name, handshake, Upgrade-refusal,
truncation and greeting-deadline faults. The `fetch` selector drives the pull
consumer's reply inbox against a controlled loopback peer: one bounded batch
with an idle heartbeat and a terminal status, and one local deadline on a
harness clock that preserves the partial prefix and withdraws the inbox. It
reaches no broker. The `cross-call` selector opens the client under
`Runtime.withCarrierLoop` against a controlled peer bound after that loop
exists, and requires the second of two requests issued through separate
`Runtime.runOn` calls to return its own answer. The `released-loop` selector
starts the client on an owning loop, releases it, and requires a public publish
and a public close on that client to report the typed closed cause. The
`reconnect-replay` selector drives one established loss and one replacement on
each of the four carriers, and the `reconnect-controls` selector drives the
initial-retry controls (`l6`) and the retry budget's exhausted deadline
(`l7`) on the plaintext `tcp` route.

Every relation is printed as one `CLIENT|<relation>|PASS|…` or
`CLIENT|<relation>|FAIL|…` line and the selector ends with
`CLIENT|result|PASS|…` or `CLIENT|result|FAIL|…`. The process exits `0` when
every relation holds, `1` when a relation fails, and `2` when the run could not
reach its observations (a missing broker, certificate, child process or peer
event).

The broker's own debug/trace log names the accepted connection, the TLS
handshake where the scheme has one, and every command it parsed, so the
`CONNECT` the caller's handshake produced is observed where the server parsed it
rather than inferred from the caller's bytes. The controlled peers record their
own ordered event log at the site each event was learned.

No scenario reaches a network outside loopback, and no peer, broker or
certificate outlives the invocation that created it.
-/

namespace NatsTransportLeanInTest.ContractClient

open LeanIn

/-! ## Observation lines -/

/-- One relation of a scenario's `Then`, as the driver observed it. -/
private structure Relation where
  /-- The relation's name. -/
  name : String
  /-- Whether it holds. -/
  holds : Bool
  /-- What the driver observed. -/
  detail : String

/-- Render one relation as an observation line. -/
private def Relation.render (relation : Relation) : String :=
  s!"CLIENT|{relation.name}|{if relation.holds then "PASS" else "FAIL"}|{relation.detail}"

/-- Report a setup failure: the run never reached its observations. -/
private def setupFailure (message : String) : IO UInt32 := do
  IO.eprintln s!"CLIENT|setup|{message}"
  (← IO.getStdout).flush
  return 2

/-- Report one scenario diagnostic on stderr, best-effort. The write's own
`IO.Error` is the only failure dropped here: a caller that is about to return a
source error must keep that error as the value thrown, so a failing diagnostic
write can never replace it. -/
private def logDiagnostic (message : String) : IO Unit := do
  try
    IO.eprintln message
  catch _ => pure ()

/-! ## The broker fixture

`nats-server` 2.15.3 is the real server each success contract handshakes with:
one process per scenario, a temporary configuration with OS-chosen loopback
ports, and, for the TLS schemes, a temporary certificate authority whose leaf
the client trusts. The server's ports file names the endpoint, and its
debug/trace log names each accepted connection by the connection id the greeting
also carries. -/

/-- The broker version every broker observation is pinned to. -/
private def pinnedBrokerVersion : String := "nats-server: v2.15.3"

/-- A running broker, its log and the way to stop it. -/
private structure Broker where
  /-- The loopback port the listener bound. -/
  port : UInt16
  /-- The server's debug/trace log. -/
  log : IO String
  /-- Stop the server and reap the child. Idempotent. -/
  stop : IO Unit
  /-- Terminate the server abruptly with `SIGKILL`, leaving no TLS
  `close_notify`. Idempotent. -/
  abruptStop : IO Unit

/-- Whether a character is an ASCII digit. -/
private def isAsciiDigit (char : Char) : Bool :=
  decide ('0' ≤ char ∧ char ≤ '9')

/-- Poll the broker's exit at 50 ms intervals for at most `fuel` steps. -/
private partial def brokerAwaitExit {cfg : IO.Process.StdioConfig}
    (child : IO.Process.Child cfg) (fuel : Nat) : IO Bool := do
  match ← child.tryWait with
  | some _ => pure true
  | none =>
    if fuel == 0 then pure false
    else do
      IO.sleep 50
      brokerAwaitExit child (fuel - 1)

/-- The broker log content for a timeout diagnostic; unreadable logs are named. -/
private def readLogForTimeout (logFile : System.FilePath) : IO String := do
  try
    IO.FS.readFile logFile
  catch error =>
    match error with
    | .noFileOrDirectory .. => pure ""
    | _ => pure s!"<cannot read broker log {logFile}: {error}>"

/-- The port in the first URL that begins with `marker`, from a ports file. -/
private def portAfter (ports : String) (marker : String) : Option UInt16 :=
  match ports.splitOn marker with
  | _ :: after :: _ =>
    let digits := after.toList.takeWhile isAsciiDigit
    match (String.ofList digits).toNat? with
    | some port => if port < 65536 then some port.toUInt16 else none
    | none => none
  | _ => none

/-- A `tls` configuration block whose certificate the run generated. -/
private def tlsBlock (certFile keyFile : System.FilePath) : String :=
  "tls {\n  cert_file: \"" ++ certFile.toString ++ "\"\n  key_file: \"" ++
    keyFile.toString ++ "\"\n}\n"

/-- A loopback WebSocket listener block, plaintext when no certificate is given. -/
private def websocketBlock (certFile keyFile : System.FilePath) : String :=
  "websocket {\n  host: \"127.0.0.1\"\n  port: -1\n" ++
    (if certFile.toString.isEmpty then
      "  no_tls: true\n"
    else
      "  tls {\n    cert_file: \"" ++ certFile.toString ++ "\"\n    key_file: \"" ++
        keyFile.toString ++ "\"\n  }\n") ++
    "}\n"

/-- The server configuration for one scheme on `bindHost`. -/
private def brokerConfigurationOn (bindHost scheme : String)
    (certFile keyFile : System.FilePath) (logFile : System.FilePath) : String :=
  s!"host: \"{bindHost}\"\nport: -1\ndebug: true\ntrace: true\n" ++
    "log_file: \"" ++ logFile.toString ++ "\"\n" ++
    match scheme with
    | "tcp" => ""
    | "tls" => tlsBlock certFile keyFile
    | "ws" => websocketBlock "" ""
    | "wss" => websocketBlock certFile keyFile
    | _ => ""

/-- The server configuration for one scheme on loopback `127.0.0.1`. -/
private def brokerConfiguration (scheme : String) (certFile keyFile : System.FilePath)
    (logFile : System.FilePath) : String :=
  brokerConfigurationOn "127.0.0.1" scheme certFile keyFile logFile

/-- The URL marker the scheme's listener reports in the ports file. -/
private def schemeUrlPrefix : String → String
  | "tcp" => "nats://127.0.0.1:"
  | "tls" => "tls://127.0.0.1:"
  | "ws" => "ws://127.0.0.1:"
  | "wss" => "wss://127.0.0.1:"
  | _ => ""

/-- Wait for the server's ports file, then read the scheme's port from it. A
present-but-partial ports file is retried until the deadline; a timeout reports
the ports file content and the broker log. -/
private partial def waitForPort {cfg : IO.Process.StdioConfig} (directory : System.FilePath)
    (logFile : System.FilePath) (child : IO.Process.Child cfg) (marker : String) :
    Nat → IO UInt16
  | 0 => do
    let logText ← readLogForTimeout logFile
    let entries ← directory.readDir
    match entries.find? (fun entry => entry.fileName.endsWith ".ports") with
    | some entry =>
      let ports ← IO.FS.readFile (IO.FS.DirEntry.path entry)
      throw (IO.userError s!"nats-server wrote a ports file with no {marker} URL within the \
deadline: {ports}\nbroker log:\n{logText}")
    | none =>
      throw (IO.userError s!"nats-server did not write a ports file within the deadline\n\
broker log:\n{logText}")
  | fuel + 1 => do
    let entries ← directory.readDir
    match entries.find? (fun entry => entry.fileName.endsWith ".ports") with
    | some entry =>
      let ports ← IO.FS.readFile (IO.FS.DirEntry.path entry)
      match portAfter ports marker with
      | some port => return port
      | none =>
        match ← child.tryWait with
        | some code =>
          throw (IO.userError s!"nats-server exited with status {code} before writing a \
{marker} URL in its ports file: {ports}")
        | none =>
          IO.sleep 20
          waitForPort directory logFile child marker fuel
    | none =>
      match ← child.tryWait with
      | some code =>
        throw (IO.userError s!"nats-server exited with status {code} before writing its ports file")
      | none =>
        IO.sleep 20
        waitForPort directory logFile child marker fuel

/-- Run `action` against a freshly started broker of `scheme` on `bindHost`, and
stop the broker afterwards however the action ends. -/
private def withBrokerOn {α : Type} (bindHost scheme : String)
    (certFile keyFile : System.FilePath) (action : Broker → IO α)
    (jetStream : Bool := false) : IO α :=
  IO.FS.withTempDir fun directory => do
    let logFile := directory / "nats.log"
    let configPath := directory / "nats.conf"
    let storeDir := directory / "store"
    let configuration := brokerConfigurationOn bindHost scheme certFile keyFile logFile ++
      (if jetStream then
        "jetstream {\n  store_dir: \"" ++ storeDir.toString ++ "\"\n}\n"
      else "")
    IO.FS.writeFile configPath configuration
    let child ← IO.Process.spawn
      { cmd := "nats-server"
        args := #["-c", toString configPath] ++
          (if jetStream then #["-js", "-DV"] else #[]) ++
          #["--ports_file_dir", toString directory]
        stdout := .null
        stderr := .null }
    let stopped ← IO.mkRef false
    let stop : IO Unit := do
      if ← stopped.get then return ()
      stopped.set true
      match ← child.tryWait with
      | some _ => pure ()
      | none => do
        child.kill
        unless ← brokerAwaitExit child 40 do
          let forced ←
            try
              let output ←
                IO.Process.output { cmd := "kill", args := #["-9", toString child.pid] }
              pure (some output)
            catch error => do
              match ← child.tryWait with
              | some _ => pure none
              | none =>
                throw <| IO.userError s!"cannot force-kill the broker (pid {child.pid}) \
during cleanup: {error}"
          match forced with
          | none => pure ()
          | some signal =>
            if signal.exitCode == 0 then do
              unless ← brokerAwaitExit child 100 do
                throw <| IO.userError s!"the broker (pid {child.pid}) did not exit within 5 s of \
a forced kill and may still be running"
            else
              match ← child.tryWait with
              | some _ => pure ()
              | none =>
                throw <| IO.userError s!"force-killing the broker (pid {child.pid}) during \
cleanup exited {signal.exitCode}: {signal.stderr.trimAscii}"
    let abruptStop : IO Unit := do
      if ← stopped.get then return ()
      stopped.set true
      match ← child.tryWait with
      | some _ => pure ()
      | none => do
        let _ ← IO.Process.output { cmd := "kill", args := #["-9", toString child.pid] }
        let _ ← child.wait
        pure ()
    let log : IO String := do
      try
        IO.FS.readFile logFile
      catch error =>
        match error with
        | .noFileOrDirectory .. => pure ""
        | _ => throw <| IO.userError s!"cannot read the broker log {logFile}: {error}"
    try
      let port ← waitForPort directory logFile child (schemeUrlPrefix scheme) 1500
      action { port, log, stop, abruptStop }
    finally
      stop

/-- Run `action` against a freshly started loopback broker of `scheme`, and stop
the broker afterwards however the action ends. -/
private def withBroker {α : Type} (scheme : String) (certFile keyFile : System.FilePath)
    (action : Broker → IO α) (jetStream : Bool := false) : IO α :=
  withBrokerOn "127.0.0.1" scheme certFile keyFile action jetStream

/-- Run `action` against a freshly started broker with JetStream enabled and a
store under the run's temporary directory. -/
private def withJetStreamBroker {α : Type} (scheme : String) (certFile keyFile : System.FilePath)
    (action : Broker → IO α) : IO α :=
  withBroker scheme certFile keyFile action true

/-- Whether the broker binary is the pinned 2.15.3 build. A different or missing
binary is a setup/prerequisite failure, never a behavior red. -/
private def checkBrokerVersion : IO Bool := do
  let outcome ← IO.Process.output
    { cmd := "nats-server", args := #["--version"], stdin := .null }
  if outcome.exitCode != 0 then
    IO.eprintln s!"CLIENT|setup|nats-server --version exited {outcome.exitCode}: \
{outcome.stderr.trimAscii.toString}"
    return false
  let version := outcome.stdout.trimAscii.toString
  if version == pinnedBrokerVersion then return true
  IO.eprintln s!"CLIENT|setup|nats-server reports {version}; the scenario is pinned to \
{pinnedBrokerVersion}"
  return false

/-- One log line, with the connection id the server named it by. -/
private structure TraceRow where
  cid : Nat
  text : String

/-- Drop the quoted client tag a line carries after the connection id. -/
private def dropClientTag (text : String) : String :=
  if text.startsWith "\"" then
    match text.splitOn "\" - " with
    | _ :: after :: _ => after
    | _ => text
  else
    text

/-- One trace line's accepted-connection id, from the marker the server used for
that listener: `cid` for client connections and `wid` for WebSocket ones. -/
private def parseTraceRow (line : String) (marker : String) : Option TraceRow :=
  match line.splitOn marker with
  | _ :: rest :: _ =>
    match rest.splitOn " - " with
    | idText :: tail =>
      match idText.toNat? with
      | some cid => some { cid, text := dropClientTag (String.intercalate " - " tail) }
      | none => none
    | [] => none
  | _ => none

/-- The server's log lines, each bound to the connection id it names. -/
private def traceRows (log : String) : List TraceRow :=
  (log.splitOn "\n").filterMap fun line =>
    match parseTraceRow line " - cid:" with
    | some row => some row
    | none => parseTraceRow line " - wid:"

private def TraceRow.connect (row : TraceRow) : Bool :=
  row.text.startsWith "<<- [CONNECT "

private def TraceRow.tlsComplete (row : TraceRow) : Bool :=
  row.text.startsWith "TLS handshake complete"

/-- The subject and sid of a traced `SUB`. -/
private def TraceRow.subBinding (row : TraceRow) : Option (String × String) := do
  let inner ← row.text.dropPrefix? "<<- [SUB "
  let inner ← inner.dropSuffix? "]"
  match inner.toString.splitOn " " with
  | [subject, sid] => some (subject, sid)
  | _ => none

/-- The subject, sid and body size of a traced `MSG` delivery. -/
private def TraceRow.delivery (row : TraceRow) : Option (String × String × Nat) := do
  let inner ← row.text.dropPrefix? "->> [MSG "
  let inner ← inner.dropSuffix? "]"
  match inner.toString.splitOn " " with
  | [subject, sid, sizeText] =>
    match sizeText.toNat? with
    | some size => some (subject, sid, size)
    | none => none
  | _ => none

/-- The rows bound to one connection id, in log order. -/
private def rowsOf (rows : List TraceRow) (cid : Nat) : List TraceRow :=
  rows.filter (fun row => row.cid == cid)

/-- The index of the first row satisfying `test`. -/
private def firstIndexOf (rows : List TraceRow) (test : TraceRow → Bool) : Option Nat :=
  (rows.zipIdx.find? (fun (row, _) => test row)).map (fun (_, index) => index)

/-- Poll the broker's log until `ready` holds, or return the last read when the
deadline passes. The bound is the peer's subprocess bound and never becomes an
observation. -/
private partial def pollTraceUntil (broker : Broker) (deadline : Nat)
    (ready : List TraceRow → Bool) : IO (List TraceRow) := do
  let rows := traceRows (← broker.log)
  if ready rows then return rows
  if (← IO.monoMsNow) ≥ deadline then return rows
  IO.sleep 10
  pollTraceUntil broker deadline ready

private def pollTrace (broker : Broker) (ready : List TraceRow → Bool)
    (milliseconds : Nat) : IO (List TraceRow) := do
  pollTraceUntil broker ((← IO.monoMsNow) + milliseconds) ready

/-- Create one fixed-validity certificate the client trusts and the peer
presents. -/
private def generateCertificate (directory : System.FilePath) :
    IO (Option (System.FilePath × System.FilePath)) := do
  let cert := directory / "trusted-cert.pem"
  let key := directory / "trusted-key.pem"
  let outcome ← IO.Process.output {
    cmd := "openssl"
    args := #["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256",
              "-not_before", "20200101000000Z", "-not_after", "20400101000000Z",
              "-keyout", key.toString, "-out", cert.toString,
              "-subj", "/CN=127.0.0.1",
              "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1"]
    stdin := .null }
  if outcome.exitCode != 0 then
    IO.eprintln s!"CLIENT|setup|openssl could not create the test certificate: \
{outcome.stderr.trimAscii.toString}"
    return none
  return some (cert, key)

/-! ## The scenario body -/

/-- Reveal a client computation's typed failure as its `Except` value on the
driver's `IO.Error` channel. -/
private def captureClient {α : Type}
    (a : Task.EAsync Nats.Transport.LeanIn.ConnectionError α) :
    Task.EAsync IO.Error (Except Nats.Transport.LeanIn.ConnectionError α) :=
  ⟨fun k ctx => a.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-- A worker-bound connection and its short-lived client handle. -/
private structure ClientSession where
  connection : Nats.Transport.LeanIn.Connection
  client : Nats.Transport.LeanIn.Client

private instance : Coe ClientSession Nats.Transport.LeanIn.Client :=
  ⟨fun session => session.client⟩

private instance : Coe ClientSession Nats.Transport.LeanIn.Connection :=
  ⟨fun session => session.connection⟩

private def startSession {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (config : Nats.Transport.LeanIn.Connection.Config := {}) :
    Task.EAsync Nats.Transport.LeanIn.ConnectionError ClientSession := do
  let connection ← Nats.Transport.LeanIn.Connection.startOn executor config
  let client ← Nats.Transport.LeanIn.Connection.client connection {}
  pure { connection, client }

private def startSessionWithFetchClock {cap : Nat}
    (executor : Sched.Executor LeanIn.Task.Item cap)
    (config : Nats.Transport.LeanIn.Connection.Config)
    (fetchClock : LeanIn.Runtime.Clock) :
    Task.EAsync Nats.Transport.LeanIn.ConnectionError ClientSession := do
  let connection ← Nats.Transport.LeanIn.Connection.Testing.startWithFetchClock
    executor config fetchClock
  let client ← Nats.Transport.LeanIn.Connection.client connection {}
  pure { connection, client }

private def startSessionWithRecoveryClock {cap : Nat}
    (executor : Sched.Executor LeanIn.Task.Item cap)
    (config : Nats.Transport.LeanIn.Connection.Config)
    (recovery : Nats.Transport.LeanIn.Connection.Testing.RecoveryClock) :
    Task.EAsync Nats.Transport.LeanIn.ConnectionError ClientSession := do
  let connection ← Nats.Transport.LeanIn.Connection.Testing.startWithRecoveryClock
    executor config recovery
  let client ← Nats.Transport.LeanIn.Connection.client connection {}
  pure { connection, client }

/-- Stop the runtime loop for cleanup. A stopped loop that reports a failure is a
setup failure with its scenario tag, never a cleanup detail to drop. -/
private def stopRuntime (tag : String) : IO Unit := do
  try Runtime.Io.stop
  catch error =>
    throw (IO.userError s!"{tag}: the runtime loop could not be stopped: {error}")

/-- Reveal one computation's `IO.Error` as its `Except` value. -/
private def captureWorker {α : Type} (a : Task.EAsync IO.Error α) :
    Task.EAsync IO.Error (Except IO.Error α) :=
  ⟨fun k ctx => a.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-- One job posted to a dedicated worker lane: an async action whose result is
resolved into the submitter's promise on the worker's own thread. -/
private structure WorkerJob where
  run : Runtime.Executor 1024 → Task.EAsync IO.Error Unit
  fail : IO.Error → IO Unit

private structure WorkerState where
  jobs : List WorkerJob := []
  waiters : List (IO.Promise Unit) := []
  stopping : Bool := false

/-- A worker lane with its own executor and carrier loop, driven on its own
dedicated OS thread. Each submission runs under `Runtime.runOn` on that lane's
own loop and executor, so a handle created there belongs to that worker. -/
private structure WorkerLane where
  state : Std.Mutex WorkerState
  task : _root_.Task (Except IO.Error Unit)
  executor : Runtime.Executor 1024

private partial def workerWaitJob (state : Std.Mutex WorkerState) :
    IO (Option WorkerJob) := do
  let outcome ← state.atomically do
    let s ← get
    match s.jobs with
    | job :: rest =>
      set { s with jobs := rest }
      pure (Except.ok (some job))
    | [] =>
      if s.stopping then pure (Except.ok none)
      else pure (Except.error s.waiters)
  match outcome with
  | .ok job? => pure job?
  | .error _ =>
    let promise ← IO.Promise.new (α := Unit)
    let after ← state.atomically do
      let s ← get
      match s.jobs with
      | job :: rest =>
        set { s with jobs := rest }
        pure (Except.ok (some job))
      | [] =>
        if s.stopping then pure (Except.ok none)
        else
          set { s with waiters := s.waiters ++ [promise] }
          pure (Except.error ())
    match after with
    | .ok job? => pure job?
    | .error _ => do
      let _ ← IO.wait promise.result?
      workerWaitJob state

private partial def workerLaneProgram (state : Std.Mutex WorkerState)
    (ready : IO.Promise (Except IO.Error (Runtime.Executor 1024))) : IO Unit := do
  try
    let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
    Runtime.withCarrierLoop fun loop => do
      IO.Promise.resolve (.ok executor : Except IO.Error (Runtime.Executor 1024)) ready
      let rec runJobs : IO Unit := do
        match ← workerWaitJob state with
        | none => pure ()
        | some job => do
          let result ← try Runtime.runOn loop executor (job.run executor)
            catch error => pure (.error error)
          match result with
          | .ok () => pure ()
          | .error error => job.fail error
          runJobs
      runJobs
  catch error => do
    let wrapped := IO.Error.userError s!"worker lane failed: {error}"
    IO.Promise.resolve
      (Except.error wrapped : Except IO.Error (Runtime.Executor 1024)) ready
    let pending ← state.atomically do
      let s ← get
      set { s with stopping := true, waiters := [] }
      pure s.jobs
    for job in pending do
      job.fail wrapped

private def WorkerLane.start (tag : String) : IO WorkerLane := do
  let state ← Std.Mutex.new ({} : WorkerState)
  let ready ← IO.Promise.new (α := Except IO.Error (Runtime.Executor 1024))
  let task ← IO.asTask (workerLaneProgram state ready) _root_.Task.Priority.dedicated
  match ← IO.wait ready.result? with
  | some (.ok executor) => pure { state, task, executor }
  | some (.error error) =>
    throw (IO.userError s!"{tag}: the worker lane could not start: {error}")
  | none => throw (IO.userError s!"{tag}: the worker lane published no readiness")

private def WorkerLane.submit {α : Type} (lane : WorkerLane)
    (action : Runtime.Executor 1024 → Task.EAsync IO.Error α) :
    IO (Except IO.Error α) := do
  let promise ← IO.Promise.new (α := Except IO.Error α)
  let job : WorkerJob :=
    { run := fun executor => do
        let result ← captureWorker (action executor)
        Task.EAsync.ofAsync (Task.Async.ofIO (IO.Promise.resolve result promise)),
      fail := fun error => IO.Promise.resolve (.error error) promise }
  let waiters ← lane.state.atomically do
    let s ← get
    set { s with jobs := s.jobs ++ [job], waiters := [] }
    pure s.waiters
  for waiter in waiters do
    IO.Promise.resolve () waiter
  match ← IO.wait promise.result? with
  | some result => pure result
  | none => pure (.error (IO.userError "a worker lane job completed without a result"))

private def WorkerLane.stop (lane : WorkerLane) : IO Unit := do
  let waiters ← lane.state.atomically do
    let s ← get
    set { s with stopping := true, waiters := [] }
    pure s.waiters
  for waiter in waiters do
    IO.Promise.resolve () waiter
  match ← IO.wait lane.task with
  | .ok () => pure ()
  | .error error => throw error

/-- Run one client scenario on a fresh executor and stop its loop afterwards on
every path. The body receives that executor so every public start on the body's
own worker lane passes it. -/
private def runClient {α : Type} (tag : String)
    (body : (executor : Runtime.Executor 1024) → Task.EAsync IO.Error α) :
    IO (Except IO.Error α) := do
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome ← try Runtime.run executor (body executor) finally stopRuntime tag
  pure outcome

/-- Run one scenario on a carrier loop the caller owns for the run, starting its
controlled peer once that loop exists and driving the body against that same
loop. A controlled peer binds its listener on the loop that exists when it
starts, so it must be created here rather than before the loop; the body then
runs on the owning thread, which is what a pinned connect requires. The peer
comes back with the outcome so the caller keeps its shutdown and observation
reads outside the loop. A body that installs a manual harness clock keeps it:
the driver never advances that clock, so the body makes its pending observation
before its own explicit `HarnessClock.advance`. The runtime is stopped
afterwards on every path. -/
private def runOnOwnerLoop {Peer α : Type} {cap : Nat} (tag : String)
    (executor : Sched.Executor LeanIn.Task.Item cap) (start : IO Peer)
    (body : (executor : Sched.Executor LeanIn.Task.Item cap) → Peer →
      Task.EAsync IO.Error α) (cleanup : Peer → IO Unit := fun _ => pure ()) :
    IO (Peer × Except IO.Error α) := do
  let outcome ← try
    Runtime.withCarrierLoop fun loop => do
      let peer ← start
      try
        let outcome ← Runtime.runOn loop executor (body executor peer)
        pure (peer, outcome)
      finally
        cleanup peer
  finally
    stopRuntime tag
  pure outcome

/-- Run one client computation on the explicit fresh-loop route and stop the
runtime afterwards on every path. Unlike `runClient`, this entry names the
fresh-loop branch directly, so a listener already bound on the default context
cannot select the listener-bound driver; the executor is the one the caller's
owning loop was driven on, so the client's owner task resumes on the executor
the post-release call drives. -/
private def runClientFresh {α : Type} (tag : String)
    (executor : Runtime.Executor 1024) (body : Task.EAsync IO.Error α) :
    IO (Except IO.Error α) := do
  let outcome ← try Runtime.runFresh executor body finally stopRuntime tag
  pure outcome

/-- Reveal one computation's `IO.Error` as its `Except` value. -/
private def captureAs {α : Type} (a : Task.EAsync IO.Error α) :
    Task.EAsync IO.Error (Except IO.Error α) :=
  ⟨fun k ctx => a.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-- Release one event a controlled peer waits for: resolve the promise the peer
awaits on its own loop. Only the first resolution has an effect. -/
private def releasePeerEvent (event : IO.Promise (Except IO.Error Unit)) :
    Task.EAsync IO.Error Unit :=
  Task.EAsync.ofAsync (Task.Async.ofIO (IO.Promise.resolve (.ok ()) event))

/-- Await one event a controlled peer published, bounded on the installed clock.
`none` is the bound winning, never a value. -/
private def awaitPeerPromise (hooks : Runtime.Hooks) (clock : Runtime.Clock)
    (milliseconds : Nat) (event : IO.Promise (Except IO.Error Unit)) :
    Task.EAsync IO.Error (Option Unit) := do
  match ← Task.EAsync.ofAsync
      (Runtime.Time.withTimeout clock (Std.Time.Millisecond.Offset.ofNat milliseconds)
        (Runtime.Leaf.awaitPromiseE hooks event)) with
  | none => pure none
  | some (.ok ()) => pure (some ())
  | some (.error error) => throw error

/-- The peer root's program on its own fresh loop: bind the controlled peer,
publish the run's data-only view once its listener and address are ready, then
serve until the run releases the peer-local stop. A bind or address failure
resolves the readiness cell with its own cause, so the run's readiness race
reports it instead of waiting for a peer that will never arrive. -/
private def peerProgram {Peer View : Type}
    (start : IO Peer)
    (serve : Peer → Runtime.Hooks → Task.Join Unit → Task.EAsync IO.Error Unit)
    (view : Peer → View) (stop : Task.Join Unit)
    (ready : IO.Promise (Except IO.Error View)) : Task.EAsync IO.Error Unit := do
  let hooks ← Task.EAsync.ofAsync (Task.Async.ofIO Runtime.Hooks.new)
  match ← captureAs (Task.EAsync.ofAsync (Task.Async.ofIO start)) with
  | .error error =>
    Task.EAsync.ofAsync (Task.Async.ofIO (IO.Promise.resolve (.error error) ready))
  | .ok peer => do
    Task.EAsync.ofAsync
      (Task.Async.ofIO (IO.Promise.resolve (.ok (view peer)) ready))
    serve peer hooks stop

/-- Await the peer root's readiness, racing it against the serving task so a
startup failure that never publishes a view is reported rather than waited on
forever. The serving task carries two error layers, because `Runtime.runFresh`
reports the fresh loop's own `IO` failure outside the peer program's `EAsync`
result: the outer `.error` is that loop's failure to run the program, the inner
`.ok (.error …)` is the program's own. Either layer is the peer's failure and is
reported as the `IO.Error` it carries, unchanged. -/
private def awaitPeerView {View : Type} (tag : String)
    (ready : IO.Promise (Except IO.Error View))
    (serving : _root_.Task (Except IO.Error (Except IO.Error Unit))) : IO View := do
  let readiness : _root_.Task
      (Sum (Option (Except IO.Error View)) (Except IO.Error (Except IO.Error Unit))) :=
    _root_.Task.map (fun result => Sum.inl result) (IO.Promise.result? ready)
  let ending : _root_.Task
      (Sum (Option (Except IO.Error View)) (Except IO.Error (Except IO.Error Unit))) :=
    _root_.Task.map (fun result => Sum.inr result) serving
  match ← IO.waitAny' [readiness, ending] with
  | (Sum.inl (some (.ok view)), _) => pure view
  | (Sum.inl (some (.error error)), _) => do
    logDiagnostic s!"{tag}: the controlled peer could not start: {error}"
    throw error
  | (Sum.inl none, _) =>
    throw (IO.userError s!"{tag}: the controlled peer published no view")
  | (Sum.inr _, _) => do
    match ← IO.wait serving with
    | .ok (.ok ()) =>
      throw (IO.userError s!"{tag}: the controlled peer ended before its view was ready")
    | .ok (.error error) => do
      logDiagnostic s!"{tag}: the controlled peer's serving program stopped before its view \
was ready: {error}"
      throw error
    | .error error => do
      logDiagnostic s!"{tag}: the controlled peer's carrier task stopped before its view was \
ready: {error}"
      throw error

/-- Run one client scenario with its controlled peer on a fresh loop of its own.
The peer binds, serves and finishes on that loop, which this caller never
drives, so the peer's listener and connections are only ever touched by it; just
the data-only view crosses the readiness cell. The body runs on a carrier loop
this caller owns, against a second executor, which is what a pinned connect
requires. The peer's stop is resolved on the peer executor's shared route, so
neither loop waits on the other's queue, and the peer's loop is released only
after its serving program returned, including the listener close it queued. The
peer task's result has two layers — the fresh loop's own `IO` failure outside
the peer program's `EAsync` result — and either layer is a peer failure,
carried out as the `IO.Error` it is rather than wrapped. -/
private def runWithPeerLoop {Peer View α : Type} {cap : Nat} (tag : String)
    (peerExecutor clientExecutor : Sched.Executor LeanIn.Task.Item cap)
    (start : IO Peer)
    (serve : Peer → Runtime.Hooks → Task.Join Unit → Task.EAsync IO.Error Unit)
    (viewOf : Peer → View)
    (body : (executor : Sched.Executor LeanIn.Task.Item cap) → View →
      Task.EAsync IO.Error α) :
    IO (Except IO.Error α) := do
  let ready ← (IO.Promise.new : IO (IO.Promise (Except IO.Error View)))
  let stop ← (Task.Join.new : IO (Task.Join Unit))
  let serving ← IO.asTask
    (Runtime.runFresh peerExecutor (peerProgram start serve viewOf stop ready))
    _root_.Task.Priority.dedicated
  let outcome : Except IO.Error (Except IO.Error α) ←
    try
      let view ← awaitPeerView tag ready serving
      let bodyResult ← Runtime.withCarrierLoop fun loop =>
        Runtime.runOn loop clientExecutor (body clientExecutor view)
      pure (Except.ok bodyResult)
    catch error => pure (Except.error error)
  Task.Join.resolve stop (Runtime.sharedPush peerExecutor) ()
  let peerOutcome ← IO.wait serving
  match outcome, peerOutcome with
  | .error error, .error peerError => do
    logDiagnostic s!"{tag}: the controlled peer's carrier task also failed: {peerError}"
    throw error
  | .error error, .ok (.error peerError) => do
    logDiagnostic s!"{tag}: the controlled peer's serving program also failed: {peerError}"
    throw error
  | .error error, .ok (.ok ()) => throw error
  | .ok (.error bodyError), .error peerError => do
    logDiagnostic s!"{tag}: the controlled peer's carrier task also failed: {peerError}"
    pure (.error bodyError)
  | .ok (.error bodyError), .ok (.error peerError) => do
    logDiagnostic s!"{tag}: the controlled peer's serving program also failed: {peerError}"
    pure (.error bodyError)
  | .ok (.error bodyError), .ok (.ok ()) => pure (.error bodyError)
  | .ok (.ok result), .error peerError => do
    logDiagnostic s!"{tag}: the controlled peer's carrier task failed: {peerError}"
    pure (.error peerError)
  | .ok (.ok _), .ok (.error peerError) => do
    logDiagnostic s!"{tag}: the controlled peer's serving program failed: {peerError}"
    pure (.error peerError)
  | .ok (.ok result), .ok (.ok ()) => pure (.ok result)

/-- Run one scenario on the main IO thread with its controlled peer on a fresh
loop of its own. The peer binds, serves and finishes on that loop while the
body drives worker lanes on their dedicated threads. -/
private def withPeerThread {Peer View α : Type} (tag : String)
    (peerExecutor : Runtime.Executor 1024) (start : IO Peer)
    (serve : Peer → Runtime.Hooks → Task.Join Unit → Task.EAsync IO.Error Unit)
    (viewOf : Peer → View) (body : View → IO α) : IO α := do
  let ready ← (IO.Promise.new : IO (IO.Promise (Except IO.Error View)))
  let stop ← (Task.Join.new : IO (Task.Join Unit))
  let serving ← IO.asTask
    (Runtime.runFresh peerExecutor (peerProgram start serve viewOf stop ready))
    _root_.Task.Priority.dedicated
  let outcome : Except IO.Error α ←
    try
      let view ← awaitPeerView tag ready serving
      let result ← body view
      pure (Except.ok result)
    catch error => pure (Except.error error)
  Task.Join.resolve stop (Runtime.sharedPush peerExecutor) ()
  let peerOutcome ← IO.wait serving
  match outcome, peerOutcome with
  | .error error, .error peerError => do
    logDiagnostic s!"{tag}: the controlled peer's carrier task also failed: {peerError}"
    throw error
  | .error error, .ok (.error peerError) => do
    logDiagnostic s!"{tag}: the controlled peer's serving program also failed: {peerError}"
    throw error
  | .error error, .ok (.ok ()) => throw error
  | .ok result, .error peerError => do
    logDiagnostic s!"{tag}: the controlled peer's carrier task failed: {peerError}"
    throw peerError
  | .ok _, .ok (.error peerError) => do
    logDiagnostic s!"{tag}: the controlled peer's serving program failed: {peerError}"
    throw peerError
  | .ok result, .ok (.ok ()) => pure result
/-- Await a handle with a bound. `none` is the bound winning, never a value. -/
private def awaitHandle {α : Type} (clock : Runtime.Clock) (milliseconds : Nat)
    (handle : Task.Task α) : Task.EAsync IO.Error (Option α) := do
  match ← Task.EAsync.ofAsync
      (Runtime.Time.withTimeout clock
        (Std.Time.Millisecond.Offset.ofNat milliseconds) (Task.Async.await handle)) with
  | none => pure none
  | some value => pure (some value)

/-- Sleep on the installed clock. -/
private def sleepMs (clock : Runtime.Clock) (milliseconds : Nat) :
    Task.EAsync IO.Error Unit :=
  Task.EAsync.ofAsync (Runtime.Time.sleep clock (Std.Time.Millisecond.Offset.ofNat milliseconds))

/-- The result of one public `Connection.startOn` attempt: the connection it
handed back is closed again, so `ok` means the handshake completed and the
release succeeded. -/
private def attempt {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (config : Nats.Transport.LeanIn.Connection.Config) :
    Task.EAsync IO.Error (Except Nats.Transport.LeanIn.ConnectionError Unit) := do
  match ← captureClient (Nats.Transport.LeanIn.Connection.startOn executor config) with
  | .error error => pure (.error error)
  | .ok connection =>
    match ← captureClient (Nats.Transport.LeanIn.Connection.close connection) with
    | .error error => pure (.error error)
    | .ok () => pure (.ok ())

/-- Render an attempt's result for a detail line. -/
private def renderAttempt : Except Nats.Transport.LeanIn.ConnectionError Unit → String
  | .ok () => "the connection started and released"
  | .error error => s!"the connection refused the attempt: {error.message}"

/-! ## `C1/TCP` and `C1/TLS` — the accepted routes -/

/-- The relations the accepted plaintext route states: the caller's start and
release both succeeded, and the broker parsed the `CONNECT` the handshake sent. -/
private def c1TcpRelations (result : Except Nats.Transport.LeanIn.ConnectionError Unit)
    (rows : List TraceRow) : List Relation :=
  [ { name := "start-succeeds", holds := result.isOk,
      detail := renderAttempt result },
    { name := "connect-parsed", holds := rows.any TraceRow.connect,
      detail := "the broker's trace carries the caller's parsed CONNECT" } ]

/-- The relations the accepted direct-TLS route states: the caller's start and
release both succeeded, the broker's trace parsed the `CONNECT`, and on that
same accepted connection the TLS handshake completed first. -/
private def c1TlsRelations (result : Except Nats.Transport.LeanIn.ConnectionError Unit)
    (rows : List TraceRow) : List Relation :=
  let connectRow := rows.find? TraceRow.connect
  let bound := match connectRow with
    | some row => rowsOf rows row.cid
    | none => []
  let handshakeIndex := firstIndexOf bound TraceRow.tlsComplete
  let connectIndex := firstIndexOf bound TraceRow.connect
  let handshakeFirst := match handshakeIndex, connectIndex with
    | some handshake, some connect => decide (handshake < connect)
    | _, _ => false
  [ { name := "start-succeeds", holds := result.isOk,
      detail := renderAttempt result },
    { name := "tls-handshake-before-connect", holds := handshakeFirst,
      detail := s!"on the caller's connection the broker completed TLS at index \
{handshakeIndex} and parsed CONNECT at index {connectIndex}" },
    { name := "connect-parsed", holds := connectRow.isSome,
      detail := match connectRow with
        | some row => s!"the broker parsed the caller's CONNECT on connection {row.cid}"
        | none => "the broker's log carries no parsed CONNECT" } ]

/-- Run the accepted plaintext route against one real broker. -/
private def scenarioC1Tcp : IO (List Relation) := do
  withBroker "tcp" "" "" fun broker => do
    let outcome ← runClient "C1/TCP" fun executor => attempt executor
      { endpoint := .tcp "127.0.0.1" broker.port 65536, connectTimeoutMs := 5000 }
    match outcome with
    | .error error => throw (IO.userError s!"C1/TCP: {error}")
    | .ok result =>
      let rows ← pollTrace broker (fun rows => rows.any TraceRow.connect) 3000
      pure (c1TcpRelations result rows)

/-- Run the accepted direct-TLS route against one real broker. -/
private def scenarioC1Tls : IO (List Relation) := do
  IO.FS.withTempDir fun directory => do
    match ← generateCertificate directory with
    | none => throw (IO.userError "openssl could not create the direct-TLS test certificate")
    | some (cert, key) =>
      withBroker "tls" cert key fun broker => do
        let outcome ← runClient "C1/TLS" fun executor => attempt executor
          { endpoint := .tls "127.0.0.1" broker.port { caFile := some cert } 65536,
            connectTimeoutMs := 5000 }
        match outcome with
        | .error error => throw (IO.userError s!"C1/TLS: {error}")
        | .ok result =>
          let rows ← pollTrace broker
            (fun rows => rows.any TraceRow.connect && rows.any TraceRow.tlsComplete) 3000
          pure (c1TlsRelations result rows)

/-! ## `C1/TCP` — the plaintext control the L2 relations are read against -/

/-- Run the plaintext control once through the public boundary: one start and
release against a real loopback broker. The relation is the control the other
`tcp` scenarios are read against, and it is retained now that the WebSocket
schemes are served by their own selectors. -/
private def scenarioC1Control : IO (List Relation) := do
  withBroker "tcp" "" "" fun broker => do
    let outcome ← runClient "C1/control" fun executor => attempt executor
      { endpoint := .tcp "127.0.0.1" broker.port 65536, connectTimeoutMs := 5000 }
    match outcome with
    | .error error => throw (IO.userError s!"C1/control: {error}")
    | .ok result =>
      pure
        [ { name := "tcp-control-succeeds", holds := result.isOk,
            detail := renderAttempt result } ]

/-! ## `C2/TCP` and `C2/TLS` — the parsed CONNECT precedes the start return -/

/-- Start once and record the moment it returned in the peer's shared list. The
returned client stays open: the caller holds the connection across the held
`PONG`, observes the peer's recorded response, and releases it as cleanup. -/
private def startRecorded {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (note : String → IO Unit)
    (config : Nats.Transport.LeanIn.Connection.Config) :
    Task.EAsync IO.Error
      (Except Nats.Transport.LeanIn.ConnectionError Nats.Transport.LeanIn.Connection) := do
  match ← captureClient (Nats.Transport.LeanIn.Connection.startOn executor config) with
  | .error error =>
    Task.EAsync.ofAsync (Task.Async.ofIO (note "start failed"))
    pure (.error error)
  | .ok connection =>
    Task.EAsync.ofAsync (Task.Async.ofIO (note "start returned"))
    pure (.ok connection)

/-- The held-`PONG` observation relation: neither start outcome appears in the
log read 100 ms into the hold. -/
private def pendingRelation (before : List String) : Relation :=
  { name := "start-pending-while-pong-held",
    holds := !before.contains "start returned" && !before.contains "start failed",
    detail := s!"after 100 ms with the PONG still withheld the shared sequence was \
{repr before}" }

/-- The first position of a token in the peer log, if present. -/
private def tokenIndex? (events : List String) (token : String) : Option Nat :=
  let rec go : List String → Nat → Option Nat
    | [], _ => none
    | item :: rest, index =>
      if item == token then some index else go rest (index + 1)
  go events 0

/-- Whether `first` precedes `second` in the peer log. -/
private def tokenBefore (events : List String) (first second : String) : Bool :=
  match tokenIndex? events first, tokenIndex? events second with
  | some i, some j => i < j
  | _, _ => false

/-- Whether every adjacent pair in `tokens` appears in that order in `events`. -/
private def tokenChainBefore (events : List String) : List String → Bool
  | [] => true
  | [_] => true
  | first :: second :: rest =>
      tokenBefore events first second && tokenChainBefore events (second :: rest)

/-- The gated-handshake relation: the peer log carries exactly the required
tokens, with the causally ordered peer events before the start return, and no
order imposed between the peer's post-send PONG append and `start returned`. -/
private def causalSequenceRelation (required causalTokens : List String)
    (pongToken : String) (events : List String) : Relation :=
  let exactTokens :=
    events.length == required.length &&
      required.all (fun token => events.contains token) &&
      events.all (fun token => required.contains token)
  let causalOrder := tokenChainBefore events causalTokens
  { name := "c2-ordered-sequence", holds := exactTokens && causalOrder,
    detail := s!"the observed sequence was {repr events}; the required tokens are \
{repr required}, with {String.intercalate " before " causalTokens} and {pongToken} present" }

/-- Wait until the peer's ordered log carries `name`, for at most `boundNs`
nanoseconds on the installed clock. The log read that carried the event is
returned, so the caller's snapshot already contains it; `none` means the bound
passed first. -/
private partial def awaitPeerEvent (clock : Runtime.Clock) (events : IO (List String))
    (name : String) (deadlineNs : Nat) :
    Task.EAsync IO.Error (Option (List String)) := do
  let snapshot ← Task.EAsync.ofAsync (Task.Async.ofIO events)
  if snapshot.contains name then return some snapshot
  let now ← Task.EAsync.ofAsync (Task.Async.ofIO clock.now)
  if now ≥ deadlineNs then return none
  sleepMs clock 10
  awaitPeerEvent clock events name deadlineNs

/-- Run the gated-handshake body: one public start behind a held `PONG`, a
100 ms pending observation, the gate release, a bounded wait for the peer's
recorded `PONG` event, and then the returned client's release before the
ordered event sequence is read. -/
private def c2Body {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : NatsTransportLeanInTest.ClientPeers.PeerView)
    (config : Nats.Transport.LeanIn.Connection.Config) (pongEvent : String)
    (required causalTokens : List String) :
    Task.EAsync IO.Error (List Relation) := do
  let orderedRelation : List String → Relation := fun after =>
    causalSequenceRelation required causalTokens pongEvent after
  let hooks ← Task.EAsync.ofAsync (Task.Async.ofIO Runtime.Hooks.new)
  let clock := Runtime.Clock.live hooks
  let handle ← Task.MonadAsync.spawn (startRecorded executor peer.log.note config)
  match ← awaitPeerPromise hooks clock 5000 peer.pinged with
  | none =>
    releasePeerEvent peer.gate
    let _ ← awaitHandle clock 7000 handle
    throw (IO.userError "the controlled peer did not parse the caller's PING")
  | some () =>
    sleepMs clock 100
    let before ← Task.EAsync.ofAsync (Task.Async.ofIO peer.log.read)
    releasePeerEvent peer.gate
    let gateOpened ← Task.EAsync.ofAsync (Task.Async.ofIO clock.now)
    match ← awaitHandle clock 7000 handle with
    | none =>
      throw (IO.userError "the public start did not return after the PONG gate was opened")
    | some (.error error) => do
      Task.EAsync.ofAsync
        (Task.Async.ofIO (logDiagnostic s!"the start computation failed: {error}"))
      throw error
    | some (.ok (.error error)) =>
      let after ← Task.EAsync.ofAsync (Task.Async.ofIO peer.log.read)
      pure
        [ pendingRelation before,
          { name := "c2-start-succeeds",
            holds := false, detail := renderAttempt (.error error) },
          orderedRelation after ]
    | some (.ok (.ok client)) =>
      -- The peer's response may be recorded just after the start returned, so
      -- hold the connection open until it is observed; a marker that never
      -- arrives is a fixture failure, not a behavior observation.
      match ← awaitPeerEvent clock peer.log.read pongEvent
          (gateOpened + 5000000000) with
      | none =>
        throw (IO.userError s!"the peer recorded no {pongEvent} within 5000 ms of the \
PONG gate being opened")
      | some _ =>
        -- The outer match already observed the successful public `Connection.startOn`
        -- outcome that produced this connection, so the relation is decided there.
        -- The release is cleanup and says nothing about start, but a release
        -- that fails is a setup failure rather than a detail to drop.
        match ← captureClient (Nats.Transport.LeanIn.Connection.close client) with
        | .error error =>
          throw (IO.userError s!"C2 cleanup: the established connection could not be closed \
after the PONG gate was released: {error.message}")
        | .ok () =>
          let after ← Task.EAsync.ofAsync (Task.Async.ofIO peer.log.read)
          pure
            [ pendingRelation before,
              { name := "c2-start-succeeds", holds := true,
                detail := "the public Connection.startOn returned the established connection after the \
PONG gate was released" },
              orderedRelation after ]

/-- Run the plaintext gated-handshake contract. -/
private def scenarioC2Tcp : IO (List Relation) := do
  let peerExecutor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let clientExecutor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  match ← runWithPeerLoop "C2/TCP" peerExecutor clientExecutor
      NatsTransportLeanInTest.ClientPeers.PongPeer.start
      (fun peer hooks stop => peer.serveUntil hooks stop)
      (fun peer => peer.view)
      (fun executor view => c2Body executor view
        { endpoint := .tcp "127.0.0.1" view.port 65536, connectTimeoutMs := 5000 }
        "PONG send completed"
        ["CONNECT parsed", "PING parsed", "PONG send completed", "start returned"]
        ["CONNECT parsed", "PING parsed", "start returned"]) with
  | .error error => do
    logDiagnostic s!"C2/TCP: {error}"
    throw error
  | .ok relations => pure relations

/-- Run the direct-TLS gated-handshake contract. -/
private def scenarioC2Tls : IO (List Relation) := do
  IO.FS.withTempDir fun directory => do
    match ← generateCertificate directory with
    | none => throw (IO.userError "openssl could not create the gated TLS test certificate")
    | some (cert, key) =>
      let peerExecutor ← Sched.Executor.new LeanIn.Task.Item 1024 4
      let clientExecutor ← Sched.Executor.new LeanIn.Task.Item 1024 4
      let outcome ← runWithPeerLoop "C2/TLS" peerExecutor clientExecutor
        (NatsTransportLeanInTest.ClientPeers.TlsPongPeer.start cert key)
        (fun peer hooks stop => peer.serveUntil hooks stop)
        (fun peer => peer.view)
        (fun executor view => c2Body executor view
          { endpoint := .tls "127.0.0.1" view.port { caFile := some cert } 65536,
            connectTimeoutMs := 5000 }
          "PONG forwarded"
          ["TLS complete", "CONNECT parsed", "PING parsed", "PONG forwarded", "start returned"]
          ["TLS complete", "CONNECT parsed", "PING parsed", "start returned"])
      match outcome with
      | .error error => do
        logDiagnostic s!"C2/TLS: {error}"
        throw error
      | .ok relations => pure relations

/-! ## `C3/TCP` and `C3/TLS` — the no-greeting deadline closes the accepted socket -/

/-- What one no-greeting attempt observed. -/
private structure SilentOutcome where
  /-- The start result; a failure is the expected shape. -/
  result : Except Nats.Transport.LeanIn.ConnectionError Unit
  /-- How long the start call took, in monotonic milliseconds. -/
  elapsedMs : Nat
  /-- Whether the peer's accepted socket ended within the absolute bound. -/
  socketEnded : Bool
  /-- How many connections the peer accepted. -/
  accepted : Nat
  /-- How many accepted sockets the peer saw end. -/
  closed : Nat

/-- Call start once against the silent peer, bound the peer's close observation
by the same absolute instant as the start call, and record both. -/
private def silentBody {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : NatsTransportLeanInTest.ClientPeers.SilentPeer)
    (config : Nats.Transport.LeanIn.Connection.Config) (timeoutMs : Nat) :
    Task.EAsync IO.Error SilentOutcome := do
  let hooks ← Task.EAsync.ofAsync (Task.Async.ofIO Runtime.Hooks.new)
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let began ← Task.EAsync.ofAsync (Task.Async.ofIO IO.monoMsNow)
  let start ← captureClient (Nats.Transport.LeanIn.Connection.startOn executor config)
  let ended ← Task.EAsync.ofAsync (Task.Async.ofIO IO.monoMsNow)
  let result : Except Nats.Transport.LeanIn.ConnectionError Unit :=
    match start with
    | .ok _ => .ok ()
    | .error error => .error error
  match start with
  | .ok connection =>
    let _ ← captureClient (Nats.Transport.LeanIn.Connection.close connection)
    pure ()
  | .error _ => pure ()
  let absolute := began + timeoutMs + 250
  let budget := if ended >= absolute then 1 else absolute - ended
  let cell ← Task.EAsync.ofAsync (Task.Async.ofIO peer.settled)
  let endedObs? ← awaitHandle clock budget cell
  let observation ← Task.EAsync.ofAsync (Task.Async.ofIO peer.observation)
  return { result, elapsedMs := ended - began, socketEnded := endedObs?.isSome,
           accepted := observation.accepted, closed := observation.closed }

/-- The relations the no-greeting contract states: the deadline's typed result,
the start return inside the same absolute bound, and the peer's socket end
inside that bound. -/
private def silentRelations (timeoutMs : Nat) (tlsRoute : Bool)
    (observed : SilentOutcome) : List Relation :=
  let deadlineHolds :=
    if tlsRoute then
      match observed.result with
      | .error (.tls .timeout) => true
      | _ => false
    else
      match observed.result with
      | .error (.connectTimeout reported) => reported == timeoutMs
      | _ => false
  let bound := timeoutMs + 250
  [ { name := "no-greeting-deadline", holds := deadlineHolds,
      detail := renderAttempt observed.result },
    { name := "deadline-bounds-start", holds := observed.elapsedMs ≤ bound,
      detail := s!"the no-greeting start returned after {observed.elapsedMs} ms; the bound is \
{bound} ms from the call's start" },
    { name := "deadline-closes-socket",
      holds := observed.socketEnded && observed.accepted == 1 && observed.closed == 1,
      detail := s!"the peer accepted {observed.accepted} connection(s) and saw {observed.closed} \
end; its end event arrived within the {bound} ms bound: {observed.socketEnded}" } ]

/-- Run the plaintext no-greeting contract. -/
private def scenarioC3Tcp : IO (List Relation) := do
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  match ← runOnOwnerLoop "C3/TCP" executor
      NatsTransportLeanInTest.ClientPeers.SilentPeer.start
      (fun executor peer => silentBody executor peer
        { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 1000 } 1000) with
  | (_, .error error) => throw (IO.userError s!"C3/TCP: {error}")
  | (_, .ok observed) => pure (silentRelations 1000 false observed)

/-- Run the direct-TLS no-greeting preface contract. -/
private def scenarioC3Tls : IO (List Relation) := do
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  match ← runOnOwnerLoop "C3/TLS" executor
      NatsTransportLeanInTest.ClientPeers.SilentPeer.start
      (fun executor peer => silentBody executor peer
        { endpoint := .tls "127.0.0.1" peer.port {} 65536, connectTimeoutMs := 1000 } 1000) with
  | (_, .error error) => throw (IO.userError s!"C3/TLS: {error}")
  | (_, .ok observed) => pure (silentRelations 1000 true observed)

/-! ## Shared observations for the S2 scenarios -/

/-- Lift one `IO` action onto the driver's error channel. -/
private def liftIOAsync {α : Type} (act : IO α) : Task.EAsync IO.Error α :=
  Task.EAsync.ofAsync (Task.Async.ofIO act)

/-- One bounded `Subscription.next` observation: `none` the bound expired. -/
private abbrev NextOutcome :=
  Except IO.Error
    (Except Nats.Transport.LeanIn.ConnectionError (Option Nats.Msg))

/-- Await one `Subscription.next` under a bound. -/
private def nextWithin (clock : Runtime.Clock) (milliseconds : Nat)
    (subscription : Nats.Transport.LeanIn.Subscription) :
    Task.EAsync IO.Error (Option NextOutcome) := do
  let handle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Subscription.next subscription))
  awaitHandle clock milliseconds handle

/-- The subject of a delivered message as text. -/
private def messageSubject (msg : Nats.Msg) : String :=
  (String.fromUTF8? msg.subject.toByteArray).getD ""

/-- The payload of a delivered message as text. -/
private def messagePayload (msg : Nats.Msg) : String :=
  (String.fromUTF8? msg.payload.toByteArray).getD ""

/-- The text of one payload the caller supplied. -/
private def payloadText (payload : ByteArray) : String :=
  (String.fromUTF8? payload).getD ""

/-- Whether `next` returned exactly the caller-bound subject and payload. -/
private def matchesNext (subjectText payloadText : String)
    (observed : Option NextOutcome) : Bool :=
  match observed with
  | some (.ok (.ok (some msg))) =>
    messageSubject msg == subjectText && messagePayload msg == payloadText
  | _ => false

/-- Whether `next` returned the end of the subscription's stream. -/
private def endedNext (observed : Option NextOutcome) : Bool :=
  match observed with
  | some (.ok (.ok none)) => true
  | _ => false

/-- Render one bounded `next` observation for a relation's detail. -/
private def renderNext : Option NextOutcome → String
  | none => "the bounded wait expired"
  | some (.error error) => s!"the next computation raised {error}"
  | some (.ok (.error error)) => s!"the subscription failed: {error.message}"
  | some (.ok (.ok none)) => "the subscription stream ended"
  | some (.ok (.ok (some msg))) =>
    s!"subject {repr (messageSubject msg)} with payload {repr (messagePayload msg)}"

/-- One bounded `nextEvent` observation. -/
private abbrev EventOutcome :=
  Except IO.Error
    (Except Nats.Transport.LeanIn.ConnectionError (Option Nats.Event))

/-- Await one `nextEvent` under a bound. -/
private def eventWithin (clock : Runtime.Clock) (milliseconds : Nat)
    (connection : Nats.Transport.LeanIn.Connection) :
    Task.EAsync IO.Error (Option EventOutcome) := do
  let handle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Connection.nextEvent connection))
  awaitHandle clock milliseconds handle

/-- Render one bounded event observation. -/
private def renderEvent : Option EventOutcome → String
  | none => "the bounded wait expired"
  | some (.error error) => s!"the nextEvent computation raised {error}"
  | some (.ok (.error error)) => s!"nextEvent failed: {error.message}"
  | some (.ok (.ok none)) => "the event stream ended"
  | some (.ok (.ok (some event))) => s!"{repr event}"

/-- Wait until the peer's ordered log satisfies `accept`, at most until the
absolute instant `deadlineNs`. The observation is the log, not a clock value. -/
private partial def awaitPeerLog (clock : Runtime.Clock) (events : IO (List String))
    (accept : List String → Bool) (deadlineNs : Nat) :
    Task.EAsync IO.Error (Option (List String)) := do
  let snapshot ← liftIOAsync events
  if accept snapshot then return some snapshot
  let now ← liftIOAsync clock.now
  if now ≥ deadlineNs then return none
  sleepMs clock 10
  awaitPeerLog clock events accept deadlineNs

/-- Start one public connection and client handle, reporting a refused start as a
scenario failure. -/
private def startClient {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (config : Nats.Transport.LeanIn.Connection.Config) :
    Task.EAsync IO.Error ClientSession := do
  match ← captureClient (Nats.Transport.LeanIn.Connection.startOn executor config) with
  | .error error =>
    throw (IO.userError s!"the public Connection.startOn failed: {error.message}")
  | .ok connection =>
    match ← captureClient (Nats.Transport.LeanIn.Connection.client connection {}) with
    | .error error =>
      throw (IO.userError s!"the public Connection.client failed: {error.message}")
    | .ok client => pure { connection, client }

/-- Subscribe through the public boundary. -/
private def subscribeClient (client : Nats.Transport.LeanIn.Client)
    (subject : String) (options : Nats.Options := {}) :
    Task.EAsync IO.Error Nats.Transport.LeanIn.Subscription := do
  match ← captureClient
      (Nats.Transport.LeanIn.Client.subscribe client subject (some options)) with
  | .ok subscription => pure subscription
  | .error error =>
    throw (IO.userError s!"the public Client.subscribe failed: {error.message}")

/-- Subscribe through the public boundary with a queue group, so the `SUB` the
broker parses names the caller's group beside its subject. -/
private def subscribeGroupedClient (client : Nats.Transport.LeanIn.Client)
    (subject group : String) (options : Nats.Options := {}) :
    Task.EAsync IO.Error Nats.Transport.LeanIn.Subscription := do
  match ← captureClient
      (Nats.Transport.LeanIn.Client.subscribe client subject (some options) (some group)) with
  | .ok subscription => pure subscription
  | .error error =>
    throw (IO.userError s!"the public Client.subscribe failed: {error.message}")

/-- Publish through the public boundary, optionally carrying a header block. -/
private def publishClient (client : Nats.Transport.LeanIn.Client)
    (subject : String) (payload : ByteArray)
    (headers : Option Nats.Headers.HeaderBlock := none) :
    Task.EAsync IO.Error Unit := do
  match ← captureClient (Nats.Transport.LeanIn.Client.publish client subject payload headers) with
  | .ok () => pure ()
  | .error error =>
    throw (IO.userError s!"the public Client.publish failed: {error.message}")

/-- Withdraw a subscription through the public boundary. -/
private def unsubscribeClient (client : Nats.Transport.LeanIn.Client)
    (subscription : Nats.Transport.LeanIn.Subscription) :
    Task.EAsync IO.Error Unit := do
  match ← captureClient (Nats.Transport.LeanIn.Client.unsubscribe client subscription) with
  | .ok () => pure ()
  | .error error =>
    throw (IO.userError s!"the public Client.unsubscribe failed: {error.message}")

/-- Close a connection as cleanup, reporting a refused close as a scenario
failure. -/
private def closeClient (client : ClientSession) :
    Task.EAsync IO.Error Unit := do
  match ← captureClient (Nats.Transport.LeanIn.Connection.close client) with
  | .ok () => pure ()
  | .error error =>
    throw (IO.userError s!"the public Connection.close failed: {error.message}")

/-- Run one action on a worker lane, reporting a raised failure as the scenario
failure it is. -/
private def laneRun {α : Type} (lane : WorkerLane) (tag : String)
    (action : Runtime.Executor 1024 → Task.EAsync IO.Error α) : IO α := do
  match ← lane.submit action with
  | .ok value => pure value
  | .error error => throw (IO.userError s!"{tag}: {error}")

/-- Start one public connection and client handle on a worker lane with that
lane's executor. -/
private def laneStart (lane : WorkerLane) (tag : String)
    (config : Nats.Transport.LeanIn.Connection.Config) : IO ClientSession :=
  laneRun lane tag fun executor => startClient executor config

/-- Subscribe through the public boundary on the client's own worker lane. -/
private def laneSubscribe (lane : WorkerLane) (tag : String)
    (client : Nats.Transport.LeanIn.Client) (subject : String)
    (options : Nats.Options := {}) :
    IO Nats.Transport.LeanIn.Subscription :=
  laneRun lane tag fun _ => subscribeClient client subject options

/-- Publish through the public boundary on the client's own worker lane. -/
private def lanePublish (lane : WorkerLane) (tag : String)
    (client : Nats.Transport.LeanIn.Client) (subject : String)
    (payload : ByteArray) : IO Unit :=
  laneRun lane tag fun _ => publishClient client subject payload

/-- Close a public connection on its own worker lane. -/
private def laneClose (lane : WorkerLane) (tag : String)
    (client : ClientSession) : IO Unit :=
  laneRun lane tag fun _ => closeClient client

/-- Await one bounded subscription read on the subscription's worker lane. -/
private def laneNext (lane : WorkerLane) (tag : String) (milliseconds : Nat)
    (subscription : Nats.Transport.LeanIn.Subscription) :
    IO (Option NextOutcome) :=
  laneRun lane tag fun _ => do
    let hooks ← liftIOAsync Runtime.Hooks.new
    let clock := Runtime.Clock.live hooks
    nextWithin clock milliseconds subscription

/-- Spawn one public request on the caller's worker lane, returning its handle
for a later step on that same lane. -/
private abbrev RequestHandle :=
  Task.Task (Except IO.Error
    (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult))

private def laneSpawnRequest (lane : WorkerLane) (tag : String)
    (client : ClientSession) (subject : String)
    (payload : ByteArray) (timeoutMs : Nat) : IO RequestHandle :=
  laneRun lane tag fun _ => do
    let handle ← Task.MonadAsync.spawn
      (captureClient
        (Nats.Transport.LeanIn.Client.request client subject payload (some timeoutMs)))
    match ← captureClient (Nats.Transport.LeanIn.Connection.flush client 5000) with
    | .ok () => pure handle
    | .error error =>
      throw (IO.userError s!"{tag}: the request was not sent: {error.message}")

/-- Await one request handle on the lane that created it. -/
private def laneAwaitRequest (lane : WorkerLane) (tag : String) (milliseconds : Nat)
    (handle : RequestHandle) :
    IO (Option (Except IO.Error
      (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult))) :=
  laneRun lane tag fun _ => do
    let hooks ← liftIOAsync Runtime.Hooks.new
    let clock := Runtime.Clock.live hooks
    awaitHandle clock milliseconds handle

/-- Run one scenario body with two distinct worker lanes, each on its own
executor, carrier loop and dedicated OS thread, and stop both lanes on every
path. -/
private def withWorkerPair {α : Type} (tag : String)
    (body : WorkerLane → WorkerLane → IO α) : IO α := do
  let laneA ← WorkerLane.start s!"{tag} worker A"
  let laneB ← try WorkerLane.start s!"{tag} worker B"
    catch error => do
      let _ := try laneA.stop catch _ => pure ()
      throw error
  try
    let result ← body laneA laneB
    laneA.stop
    laneB.stop
    pure result
  catch error => do
    let _ := try laneA.stop catch stopError =>
      IO.eprintln s!"{tag}: stopping worker A failed: {stopError}"
    let _ := try laneB.stop catch stopError =>
      IO.eprintln s!"{tag}: stopping worker B failed: {stopError}"
    throw error

/-- The C4 seam's value, set only after the public start returned. -/
private def setC4Mode (value : String) : IO Unit :=
  Std.Async.System.setEnvVar "NATS_LEANIN_C4_TEST_MODE" value

/-- Clear the C4 seam, so every later selector runs with it unset. -/
private def clearC4Mode : IO Unit :=
  Std.Async.System.unsetEnvVar "NATS_LEANIN_C4_TEST_MODE"

/-- The channel-close result seam's mode, set only after the public start
returned and cleared on every exit from the scenario that uses it. -/
private def setCloseTestMode (value : String) : IO Unit :=
  Std.Async.System.setEnvVar "NATS_LEANIN_CLIENT_CLOSE_TEST_MODE" value

/-- Clear the channel-close result seam so an ordinary run leaves it unset. -/
private def clearCloseTestMode : IO Unit :=
  Std.Async.System.unsetEnvVar "NATS_LEANIN_CLIENT_CLOSE_TEST_MODE"

/-- Run one public action with the close-result seam set, clearing it on both
the successful and the failing path. -/
private def withCloseTestMode {α : Type} (value : String)
    (action : Task.EAsync IO.Error α) : Task.EAsync IO.Error α := do
  liftIOAsync (setCloseTestMode value)
  let result ← try
    action
  catch error => do
    liftIOAsync clearCloseTestMode
    throw error
  liftIOAsync clearCloseTestMode
  pure result

/-- The drain-effect seam's mode, armed only after the public start returned and
cleared on every exit from the scenario that uses it. -/
private def setDrainTestMode (value : String) : IO Unit :=
  Std.Async.System.setEnvVar "NATS_LEANIN_CLIENT_DRAIN_TEST_MODE" value

/-- Clear the drain-effect seam so an ordinary run leaves it unset. -/
private def clearDrainTestMode : IO Unit :=
  Std.Async.System.unsetEnvVar "NATS_LEANIN_CLIENT_DRAIN_TEST_MODE"

/-- The same-feed batching seam's mode, set only after the public start returned
and cleared on every exit from the scenario that uses it. -/
private def setC11Mode (value : String) : IO Unit :=
  Std.Async.System.setEnvVar "NATS_LEANIN_C11_TEST_MODE" value

/-- Clear the same-feed batching seam so an ordinary run leaves it unset. -/
private def clearC11Mode : IO Unit :=
  Std.Async.System.unsetEnvVar "NATS_LEANIN_C11_TEST_MODE"

/-- Run one public action with the same-feed batching seam set, clearing it on
both the successful and the failing path. -/
private def withC11Mode {α : Type} (value : String)
    (action : Task.EAsync IO.Error α) : Task.EAsync IO.Error α := do
  liftIOAsync (setC11Mode value)
  let result ← try
    action
  catch error => do
    liftIOAsync clearC11Mode
    throw error
  liftIOAsync clearC11Mode
  pure result

/-- The post-open start seam's mode, set only around the start call it shapes
and cleared on every exit. -/
private def setStartTestMode (value : String) : IO Unit :=
  Std.Async.System.setEnvVar "NATS_LEANIN_CLIENT_START_TEST_MODE" value

/-- Clear the post-open start seam so an ordinary run leaves it unset. -/
private def clearStartTestMode : IO Unit :=
  Std.Async.System.unsetEnvVar "NATS_LEANIN_CLIENT_START_TEST_MODE"

/-- Run one public action with the post-open start seam set, clearing it on both
the successful and the failing path. -/
private def withStartTestMode {α : Type} (value : String)
    (action : Task.EAsync IO.Error α) : Task.EAsync IO.Error α := do
  liftIOAsync (setStartTestMode value)
  let result ← try
    action
  catch error => do
    liftIOAsync clearStartTestMode
    throw error
  liftIOAsync clearStartTestMode
  pure result

/-- The test-only gate the held close seam signals and awaits. -/
private def setCloseGate (value : String) : IO Unit :=
  Std.Async.System.setEnvVar "NATS_LEANIN_CLIENT_CLOSE_TEST_GATE" value

/-- Clear the test-only close gate. -/
private def clearCloseGate : IO Unit :=
  Std.Async.System.unsetEnvVar "NATS_LEANIN_CLIENT_CLOSE_TEST_GATE"

/-- Read the test-only close gate. -/
private def closeGateValue : IO (Option String) :=
  IO.getEnv "NATS_LEANIN_CLIENT_CLOSE_TEST_GATE"

/-- Wait until the seam signals that it reached the held close gate. -/
private partial def awaitCloseGateUntil (clock : Runtime.Clock) (deadline : Nat) :
    Task.EAsync IO.Error Unit := do
  match ← liftIOAsync closeGateValue with
  | some "entered" => pure ()
  | _ =>
    let now ← liftIOAsync clock.now
    if now ≥ deadline then
      throw (IO.userError "the held close gate was not entered before the bound")
    else do
      sleepMs clock 10
      awaitCloseGateUntil clock deadline

/-- Wait boundedly for the seam to reach its held close gate. -/
private def awaitCloseGateEntered (clock : Runtime.Clock) (milliseconds : Nat) :
    Task.EAsync IO.Error Unit := do
  let deadline ← liftIOAsync (do return (← clock.now) + milliseconds * 1000000)
  awaitCloseGateUntil clock deadline

/-- The peer-log entries that are the caller's wire commands: each `PONG` and
each `PUB` with its subject and payload. -/
private def c4Commands (entries : List String) : List String :=
  entries.filter (fun entry => entry == "PONG" || entry.startsWith "PUB ")

/-- The exact wire sequence the ordering contract requires. -/
private def c4Required : List String :=
  ["PONG", "PONG", "PUB l2.s2.c4.concurrent caller-marker"]

/-! ## `C4` — one transition's ordered effects are not interleaved -/

/-- Hold one two-`PING` transition open after its first `PONG`, start the public
publish from that pause, release, and read the peer's parsed command order. -/
private def c4Body {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : NatsTransportLeanInTest.ClientPeers.C4Peer)
    (config : Nats.Transport.LeanIn.Connection.Config) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let startHandle ← Task.MonadAsync.spawn
    (captureClient (startSession executor config))
  match ← awaitHandle clock 5000 startHandle with
  | none => throw (IO.userError "C4: the public start did not return")
  | some (.error error) => throw (IO.userError s!"C4: the public start raised {error}")
  | some (.ok (.error error)) =>
    throw (IO.userError s!"C4: the public start failed: {error.message}")
  | some (.ok (.ok session)) => do
    -- The seam is armed only now, so the startup handshake stays outside it.
    liftIOAsync (setC4Mode "batch-and-hold")
    peer.sendPings
    let firstDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
    match ← awaitPeerLog clock peer.events (fun entries => entries.contains "PONG") firstDeadline with
    | none => do
      liftIOAsync clearC4Mode
      let _ ← captureClient (Nats.Transport.LeanIn.Connection.close session)
      throw (IO.userError "C4: the peer never parsed the first PONG")
    | some _ => do
      let publishHandle ← Task.MonadAsync.spawn
        (captureClient (Nats.Transport.LeanIn.Client.publish session
          "l2.s2.c4.concurrent" "caller-marker".toUTF8))
      sleepMs clock 500
      liftIOAsync (setC4Mode "release")
      let published ← awaitHandle clock 7000 publishHandle
      let doneDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
      let final? ← awaitPeerLog clock peer.events
        (fun entries => (c4Commands entries).length >= 3) doneDeadline
      liftIOAsync clearC4Mode
      let observed := c4Commands (final?.getD [])
      match published with
      | none =>
        throw (IO.userError "C4: the concurrent publish did not return after the release")
      | some (.error error) =>
        throw (IO.userError s!"C4: the concurrent publish raised {error}")
      | some (.ok (.error error)) =>
        throw (IO.userError s!"C4: the concurrent publish failed: {error.message}")
      | some (.ok (.ok ())) => do
        closeClient session
        pure [ { name := "c4-no-interleave", holds := observed == c4Required,
                 detail := s!"the peer parsed {repr observed}; the required order is \
{repr c4Required}" } ]

/-- Run the ordering contract against its controlled peer. -/
private def scenarioC4 : IO (List Relation) := do
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  match ← runOnOwnerLoop "C4/TCP" executor
      NatsTransportLeanInTest.ClientPeers.C4Peer.start
      (fun executor peer => c4Body executor peer
        { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000 }) with
  | (_, .error error) => throw (IO.userError s!"C4/TCP: {error}")
  | (_, .ok relations) => pure relations

/-! ## `C5` — real broker deliveries reach their own mailboxes -/

/-- Whether the broker's trace recorded this handle's exact subject and sid. -/
private def subscriptionBound (rows : List TraceRow)
    (subscription : Nats.Transport.LeanIn.Subscription) : Bool :=
  rows.any (fun row =>
    match row.subBinding with
    | some (subject, sid) => subject == subscription.subject && sid == subscription.sid
    | none => false)

/-- The trace row that recorded this handle's subscription. -/
private def subscriptionRow (rows : List TraceRow)
    (subscription : Nats.Transport.LeanIn.Subscription) : Option TraceRow :=
  rows.find? (fun row =>
    match row.subBinding with
    | some (subject, sid) => subject == subscription.subject && sid == subscription.sid
    | none => false)

/-- The four deliveries, each bound to the subscription that owns it and to the
body the caller published, in the interleaved publish order. -/
private def expectedDeliveries
    (target decoy : Nats.Transport.LeanIn.Subscription)
    (targetFirst targetSecond decoyFirst decoySecond : ByteArray) :
    List (String × String × Nat) :=
  [ (target.subject, target.sid, targetFirst.size),
    (decoy.subject, decoy.sid, decoyFirst.size),
    (target.subject, target.sid, targetSecond.size),
    (decoy.subject, decoy.sid, decoySecond.size) ]

/-- Whether the broker's trace carries exactly the expected deliveries on the
subscriber's connection, in order. -/
private def deliveriesRecorded (rows : List TraceRow)
    (target decoy : Nats.Transport.LeanIn.Subscription)
    (targetFirst targetSecond decoyFirst decoySecond : ByteArray) : Bool :=
  match subscriptionRow rows target, subscriptionRow rows decoy with
  | some targetRow, some decoyRow =>
    targetRow.cid == decoyRow.cid &&
      (rowsOf rows targetRow.cid).filterMap TraceRow.delivery ==
        expectedDeliveries target decoy targetFirst targetSecond decoyFirst decoySecond
  | _, _ => false

/-- The `C5` body: subscribe target and decoy on one public client, publish two
payloads to each in interleaved order from a second public client, confirm the
broker's parsed rows, and read each handle's exact FIFO. -/
private def c5Body (endpoint : Nats.Transport.LeanIn.Endpoint) (broker : Broker) :
    IO (List Relation) := do
  withWorkerPair "C5" fun subscriberLane publisherLane => do
    let config : Nats.Transport.LeanIn.Connection.Config :=
      { endpoint := endpoint, connectTimeoutMs := 5000 }
    let subscriber ← laneStart subscriberLane "C5 subscriber" config
    let target ← laneSubscribe subscriberLane "C5 target" subscriber "l2.s2.c5.target"
    let decoy ← laneSubscribe subscriberLane "C5 decoy" subscriber "l2.s2.c5.decoy"
    let publisher ← laneStart publisherLane "C5 publisher" config
    let subRows ← pollTrace broker
      (fun rows => subscriptionBound rows target && subscriptionBound rows decoy) 3000
    unless subscriptionBound subRows target && subscriptionBound subRows decoy do
      throw (IO.userError "C5: the broker's trace did not record both subscriptions' subject and sid")
    let targetFirst : ByteArray := "target-first".toUTF8
    let targetSecond : ByteArray := "target-second".toUTF8
    let decoyFirst : ByteArray := "decoy-first".toUTF8
    let decoySecond : ByteArray := "decoy-second".toUTF8
    -- The two handles are on one connection and the two subjects are distinct, so
    -- interleaving the publishes makes the broker's order the only right one.
    lanePublish publisherLane "C5 publish" publisher target.subject targetFirst
    lanePublish publisherLane "C5 publish" publisher decoy.subject decoyFirst
    lanePublish publisherLane "C5 publish" publisher target.subject targetSecond
    lanePublish publisherLane "C5 publish" publisher decoy.subject decoySecond
    let deliveryRows ← pollTrace broker
      (fun rows => deliveriesRecorded rows target decoy
        targetFirst targetSecond decoyFirst decoySecond) 5000
    let traced := deliveriesRecorded deliveryRows target decoy
      targetFirst targetSecond decoyFirst decoySecond
    let tracedDeliveries :=
      match subscriptionRow deliveryRows target with
      | some row => (rowsOf deliveryRows row.cid).filterMap TraceRow.delivery
      | none => []
    let targetOne ← laneNext subscriberLane "C5 target" 3000 target
    let targetTwo ← laneNext subscriberLane "C5 target" 3000 target
    let decoyOne ← laneNext subscriberLane "C5 decoy" 3000 decoy
    let decoyTwo ← laneNext subscriberLane "C5 decoy" 3000 decoy
    laneClose subscriberLane "C5 subscriber" subscriber
    laneClose publisherLane "C5 publisher" publisher
    let targetFifo :=
      matchesNext target.subject (payloadText targetFirst) targetOne &&
        matchesNext target.subject (payloadText targetSecond) targetTwo
    let decoyFifo :=
      matchesNext decoy.subject (payloadText decoyFirst) decoyOne &&
        matchesNext decoy.subject (payloadText decoySecond) decoyTwo
    pure
      [ { name := "c5-subscription-binding",
          holds := subscriptionBound subRows target && subscriptionBound subRows decoy,
          detail := s!"the broker's SUB rows bind subject/sid {repr (target.subject, target.sid)} \
and {repr (decoy.subject, decoy.sid)}" },
        { name := "c5-delivery-trace", holds := traced,
          detail := s!"the broker's MSG rows on the subscriber's connection were \
{repr tracedDeliveries}; the expected deliveries are \
{repr (expectedDeliveries target decoy targetFirst targetSecond decoyFirst decoySecond)}" },
        { name := "c5-own-mailbox-fifo", holds := targetFifo && decoyFifo,
          detail := s!"target returned {renderNext targetOne} then {renderNext targetTwo}; \
decoy returned {renderNext decoyOne} then {renderNext decoyTwo}" } ]

/-- Run the plaintext delivery contract against one real broker. -/
private def scenarioC5Tcp : IO (List Relation) := do
  withBroker "tcp" "" "" fun broker => do
    try
      c5Body (.tcp "127.0.0.1" broker.port 65536) broker
    catch error => throw (IO.userError s!"C5/TCP: {error}")

/-- Run the direct-TLS delivery contract against one real broker. -/
private def scenarioC5Tls : IO (List Relation) := do
  IO.FS.withTempDir fun directory => do
    match ← generateCertificate directory with
    | none => throw (IO.userError "openssl could not create the direct-TLS delivery certificate")
    | some (cert, key) =>
      withBroker "tls" cert key fun broker => do
        try
          c5Body (.tls "127.0.0.1" broker.port { caFile := some cert } 65536) broker
        catch error => throw (IO.userError s!"C5/TLS: {error}")

/-! ## `queue-group` — one grouped request reaches one carrier-owned subscriber

Two public clients, each owning its carrier loop on its own OS thread,
subscribe to one subject and one group. Each also holds a distinct no-queue
control subscription, whose affirmative and later barrier deliveries show that
the broker's parsed-`MSG` detector and each connection's ordered inbound
stream were observed before the group subscriptions are read. One request then
reaches exactly one of the two group subscriptions. -/

/-- The subject both group subscriptions name. -/
private def queueGroupSubject : String := "l4b.queue-group.requests"

/-- The one queue group both carrier-owned subscriptions join. -/
private def queueGroupName : String := "l4b-carriers"

/-- The one request payload that must reach exactly one group subscription. -/
private def queueGroupRequestPayload : ByteArray := "l4b-queue-group-request".toUTF8

/-- The control subject client A holds. -/
private def queueGroupControlSubjectA : String := "l4b.queue-group.control.a"

/-- The control subject client B holds. -/
private def queueGroupControlSubjectB : String := "l4b.queue-group.control.b"

/-- The affirmative control payload delivered to A before the request. -/
private def queueGroupAckA : ByteArray := "l4b-queue-group-ack-a".toUTF8

/-- The affirmative control payload delivered to B before the request. -/
private def queueGroupAckB : ByteArray := "l4b-queue-group-ack-b-longer".toUTF8

/-- The later barrier payload delivered to A after the request. -/
private def queueGroupBarrierA : ByteArray := "l4b-queue-group-barrier-a".toUTF8

/-- The later barrier payload delivered to B after the request. -/
private def queueGroupBarrierB : ByteArray := "l4b-queue-group-barrier-b-longer".toUTF8

/-- The public identities one grouped client acquired. -/
private structure QueueGroupIds where
  /-- The shared subject both group subscriptions name. -/
  groupSubject : String
  /-- The sid the session allocated for this client's group subscription. -/
  groupSid : String
  /-- This client's own no-queue control subject. -/
  controlSubject : String
  /-- The sid of this client's control subscription. -/
  controlSid : String

/-- The typed result of one non-blocking `Subscription.tryNext`. A route
failure is an `IO` exception on the carrier step, not this channel, so the only
value this read produces is the client's own typed result. -/
private abbrev TryNextOutcome :=
  Except Nats.Transport.LeanIn.ConnectionError
    Nats.Transport.LeanIn.Subscription.TryNextResult

/-- What one carrier-owned client observed: its identities, its two bounded
control reads and the one non-blocking read of its group subscription. -/
private structure QueueGroupRun where
  /-- The identities its subscriptions returned. -/
  ids : QueueGroupIds
  /-- The affirmative control delivery, awaited under a bound. -/
  affirmative : Option NextOutcome
  /-- The later barrier control delivery, awaited under a bound. -/
  barrier : Option NextOutcome
  /-- The non-blocking read of the group subscription. -/
  grouped : TryNextOutcome

/-- Whether a non-blocking read returned exactly the caller-bound subject and
payload. -/
private def tryNextExact (subjectText payloadText : String) :
    TryNextOutcome → Bool
  | .ok (.message msg) =>
    messageSubject msg == subjectText && messagePayload msg == payloadText
  | _ => false

/-- Whether a non-blocking read found the open subscription with nothing
queued. -/
private def tryNextEmpty : TryNextOutcome → Bool
  | .ok .empty => true
  | _ => false

/-- Render one non-blocking read for a relation's detail. -/
private def renderTryNext : TryNextOutcome → String
  | .error error => s!"the subscription failed: {error.message}"
  | .ok .empty => "empty"
  | .ok .ended => "ended"
  | .ok (.message msg) =>
    s!"subject {repr (messageSubject msg)} with payload {repr (messagePayload msg)}"

/-- The subject, optional queue group and sid of a traced `SUB`, accepting both
the ordinary and the queue form. The existing `subBinding` stays the ordinary
form's parser. -/
private def TraceRow.queueSubBinding (row : TraceRow) :
    Option (String × Option String × String) := do
  let inner ← row.text.dropPrefix? "<<- [SUB "
  let inner ← inner.dropSuffix? "]"
  match inner.toString.splitOn " " with
  | [subject, sid] => some (subject, none, sid)
  | [subject, group, sid] => some (subject, some group, sid)
  | _ => none

/-- The first `SUB` row naming this subject and sid. -/
private def subTraceRow (rows : List TraceRow) (subject sid : String) :
    Option TraceRow :=
  rows.find? fun row =>
    match row.queueSubBinding with
    | some (rowSubject, _, rowSid) => rowSubject == subject && rowSid == sid
    | none => false

/-- The first `SUB` row on `cid` naming this subject and sid, so two sessions
that allocate the same sid are still told apart by their connection. -/
private def subTraceRowOn (rows : List TraceRow) (cid : Nat)
    (subject sid : String) : Option TraceRow :=
  rows.find? fun row =>
    row.cid == cid &&
      match row.queueSubBinding with
      | some (rowSubject, _, rowSid) => rowSubject == subject && rowSid == sid
      | none => false

/-- Whether the broker delivered a message of this subject, sid and body size. -/
private def deliverySeen (rows : List TraceRow) (subject sid : String)
    (size : Nat) : Bool :=
  rows.any fun row => row.delivery == some (subject, sid, size)

/-- The connection the broker named for one client's control subscription. -/
private def controlCid (rows : List TraceRow) (ids : QueueGroupIds) :
    Option Nat :=
  (subTraceRow rows ids.controlSubject ids.controlSid).map (fun row => row.cid)

/-- Whether the broker parsed both clients' group and control subscriptions on
two distinct connections, binding each group `SUB` by subject and sid only. The
queue field is deliberately not consulted, so a missing group stays observable
at the relation rather than becoming a setup failure. -/
private def queueSubsRecorded (rows : List TraceRow)
    (a b : QueueGroupIds) : Bool :=
  match controlCid rows a, controlCid rows b with
  | some cidA, some cidB =>
    cidA != cidB &&
      (subTraceRowOn rows cidA a.groupSubject a.groupSid).isSome &&
      (subTraceRowOn rows cidB b.groupSubject b.groupSid).isSome
  | _, _ => false

/-- Whether both affirmative controls reached the same parsed-`MSG` detector. -/
private def ackRecorded (rows : List TraceRow) (a b : QueueGroupIds) : Bool :=
  deliverySeen rows a.controlSubject a.controlSid queueGroupAckA.size &&
    deliverySeen rows b.controlSubject b.controlSid queueGroupAckB.size

/-- Whether both later barrier controls reached the same parsed-`MSG`
detector. -/
private def barrierRecorded (rows : List TraceRow) (a b : QueueGroupIds) : Bool :=
  deliverySeen rows a.controlSubject a.controlSid queueGroupBarrierA.size &&
    deliverySeen rows b.controlSubject b.controlSid queueGroupBarrierB.size

/-- The grouped-delivery relation: each group `SUB` carries the caller's
subject and group on its own client's connection, exactly one request `MSG`
addresses one of the two group sids with the published body size, and exactly
one group subscription's non-blocking read returns the exact request while the
other finds nothing. -/
private def queueGroupRelation (rows : List TraceRow)
    (a b : QueueGroupRun) : Relation :=
  let controlRowA := subTraceRow rows a.ids.controlSubject a.ids.controlSid
  let controlRowB := subTraceRow rows b.ids.controlSubject b.ids.controlSid
  let groupRowA := controlRowA.bind fun row =>
    subTraceRowOn rows row.cid a.ids.groupSubject a.ids.groupSid
  let groupRowB := controlRowB.bind fun row =>
    subTraceRowOn rows row.cid b.ids.groupSubject b.ids.groupSid
  let groupBindingA :=
    match groupRowA with
    | some row =>
      row.queueSubBinding ==
        some (a.ids.groupSubject, some queueGroupName, a.ids.groupSid)
    | none => false
  let groupBindingB :=
    match groupRowB with
    | some row =>
      row.queueSubBinding ==
        some (b.ids.groupSubject, some queueGroupName, b.ids.groupSid)
    | none => false
  let cidsDistinct :=
    match controlRowA, controlRowB with
    | some rowA, some rowB => rowA.cid != rowB.cid
    | _, _ => false
  let deliveries := rows.filterMap fun row =>
    match row.delivery with
    | some (subject, sid, size) =>
      if subject == a.ids.groupSubject &&
          (sid == a.ids.groupSid || sid == b.ids.groupSid) then
        some (subject, sid, size)
      else
        none
    | none => none
  let oneMessage := deliveries.length == 1
  let messageBound := deliveries.all fun (subject, sid, size) =>
    subject == a.ids.groupSubject && size == queueGroupRequestPayload.size &&
      (sid == a.ids.groupSid || sid == b.ids.groupSid)
  let mailboxAExact :=
    tryNextExact queueGroupSubject (payloadText queueGroupRequestPayload) a.grouped
  let mailboxBExact :=
    tryNextExact queueGroupSubject (payloadText queueGroupRequestPayload) b.grouped
  let mailboxHolds :=
    (mailboxAExact && tryNextEmpty b.grouped) ||
      (tryNextEmpty a.grouped && mailboxBExact)
  let actualGroups :=
    [groupRowA.map fun row => (row.queueSubBinding, row.cid),
      groupRowB.map fun row => (row.queueSubBinding, row.cid)]
  { name := "queue-group-delivery",
    holds := groupBindingA && groupBindingB && cidsDistinct &&
      oneMessage && messageBound && mailboxHolds,
    detail := s!"the parsed group SUB rows were {repr actualGroups}; each expects its \
subject and group {repr (queueGroupSubject, some queueGroupName)} on its own client's \
control connection; the request-subject MSG rows addressing sids \
{repr (a.ids.groupSid, b.ids.groupSid)} were {repr deliveries} and exactly one is \
required with body size {queueGroupRequestPayload.size}; the two non-blocking reads \
returned {renderTryNext a.grouped} and {renderTryNext b.grouped}" }

/-- Start one grouped client and make both of its subscriptions. -/
private def queueGroupStartStep {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (endpoint : Nats.Transport.LeanIn.Endpoint)
    (controlSubject : String) :
    Task.EAsync IO.Error (ClientSession ×
      Nats.Transport.LeanIn.Subscription × Nats.Transport.LeanIn.Subscription) := do
  let client ← startClient executor { endpoint := endpoint, connectTimeoutMs := 5000 }
  let group ← subscribeGroupedClient client queueGroupSubject queueGroupName
  let control ← subscribeClient client controlSubject
  pure (client, group, control)

/-- Run one carrier computation, turning a route failure into a setup exception
with this step's tag. -/
private def runCarrierStep {α : Type} (tag : String)
    (step : IO (Except IO.Error α)) : IO α := do
  match ← step with
  | .ok value => pure value
  | .error error => throw (IO.userError s!"{tag}: {error}")

/-- One ordered NATS `PUB` frame: the command line with the payload size, the
payload, and its terminator. -/
private def queueGroupPubFrame (subject : String) (payload : ByteArray) :
    ByteArray :=
  ("PUB " ++ subject ++ " " ++ toString payload.size ++ "\r\n").toUTF8 ++
    payload ++ "\r\n".toUTF8

/-- Send an ordered publication list on the raw publisher's connection. -/
private partial def queueGroupPublisherSend (conn : Runtime.Conn) :
    List (String × ByteArray) → Task.EAsync IO.Error Unit
  | [] => pure ()
  | (subject, payload) :: rest => do
    Runtime.Io.send conn (queueGroupPubFrame subject payload)
    queueGroupPublisherSend conn rest

/-- One bounded read on the raw publisher's socket: `none` is the stall bound
winning, `some none` is end of stream. -/
private def queueGroupPublisherRecv (conn : Runtime.Conn) :
    Task.EAsync IO.Error (Option (Option ByteArray)) :=
  Runtime.Io.recvStall conn (Std.Time.Millisecond.Offset.ofNat 5000) 65536

/-- Read the raw publisher's socket until it has seen `needle`; a bound or an
end of stream before it is a setup failure. -/
private partial def queueGroupPublisherReadUntil (conn : Runtime.Conn)
    (needle : String) (seen : ByteArray) :
    Nat → Task.EAsync IO.Error ByteArray
  | 0 =>
    throw (IO.userError
      s!"the raw publisher did not read {repr needle} before its read bound")
  | fuel + 1 => do
    if ((String.fromUTF8? seen).map (fun text => text.contains needle)).getD false then
      return seen
    match ← queueGroupPublisherRecv conn with
    | none =>
      throw (IO.userError
        s!"the raw publisher's socket sent nothing while waiting for {repr needle}")
    | some none =>
      throw (IO.userError
        s!"the raw publisher's socket ended before it read {repr needle}")
    | some (some bytes) =>
      queueGroupPublisherReadUntil conn needle (seen ++ bytes) fuel

/-- The raw publisher's program: connect, read `INFO`, send `CONNECT` and
`PING`, await `PONG`, then send the caller's positive controls and, after the
later phase, the request and barriers in the given order. It makes no
subscription and is not a public transport client. -/
private def queueGroupPublisherProgram (port : UInt16)
    (ready : IO.Promise (Option Unit))
    (positiveGo requestGo : IO.Promise Unit) : Task.EAsync IO.Error Unit := do
  let conn ← Runtime.Io.connect (Runtime.loopback port) 5000
  let _ ← queueGroupPublisherReadUntil conn "INFO " ByteArray.empty 64
  Runtime.Io.send conn
    ("CONNECT {\"verbose\":false,\"pedantic\":false,\"tls_required\":false,\
\"lang\":\"Lean\",\"version\":\"0.1.0\",\"protocol\":1}\r\nPING\r\n").toUTF8
  let _ ← queueGroupPublisherReadUntil conn "PONG" ByteArray.empty 64
  liftIOAsync (IO.Promise.resolve (some ()) ready)
  liftIOAsync (do
    let _ ← IO.wait positiveGo.result?
    pure ())
  queueGroupPublisherSend conn
    [(queueGroupControlSubjectA, queueGroupAckA),
     (queueGroupControlSubjectB, queueGroupAckB)]
  liftIOAsync (do
    let _ ← IO.wait requestGo.result?
    pure ())
  queueGroupPublisherSend conn
    [(queueGroupSubject, queueGroupRequestPayload),
     (queueGroupControlSubjectA, queueGroupBarrierA),
     (queueGroupControlSubjectB, queueGroupBarrierB)]
  Runtime.Io.closeWait conn

/-- Run the raw publisher on its own carrier loop and dedicated thread. -/
private def queueGroupPublisherRun (port : UInt16)
    (ready : IO.Promise (Option Unit))
    (positiveGo requestGo : IO.Promise Unit) : IO (Except String Unit) := do
  try
    let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
    Runtime.withCarrierLoop fun lp => do
      runCarrierStep "the raw publisher's handshake and publications"
        (Runtime.runOn lp executor
          (queueGroupPublisherProgram port ready positiveGo requestGo))
    pure (.ok ())
  catch error => do
    IO.Promise.resolve (none : Option Unit) ready
    pure (.error s!"the grouped-delivery raw publisher failed: {error}")

/-- Run one carrier-owned subscriber: start it and make its group and control
subscriptions on its own loop, consume the raw publisher's positive control and
later barrier on its control subscription, and make the non-blocking group
read. It never publishes. -/
private def queueGroupSubscriberRun (tag : String)
    (endpoint : Nats.Transport.LeanIn.Endpoint) (controlSubject : String)
    (positivePayload barrierPayload : ByteArray)
    (ready : IO.Promise (Option QueueGroupIds))
    (positiveGo requestGo barriersSeen : IO.Promise Unit) :
    IO (Except String QueueGroupRun) := do
  try
    let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
    let hooks ← Runtime.Hooks.new
    let clock := Runtime.Clock.live hooks
    Runtime.withCarrierLoop fun lp => do
      let (client, group, control) ← runCarrierStep
        s!"{tag} start and subscriptions"
        (Runtime.runOn lp executor
          (queueGroupStartStep executor endpoint controlSubject))
      let ids : QueueGroupIds :=
        { groupSubject := queueGroupSubject, groupSid := group.sid,
          controlSubject := control.subject, controlSid := control.sid }
      IO.Promise.resolve (some ids) ready
      let _ ← IO.wait positiveGo.result?
      let affirmative ← runCarrierStep s!"{tag} positive control"
        (Runtime.runOn lp executor (nextWithin clock 5000 control))
      unless matchesNext controlSubject (payloadText positivePayload)
          affirmative do
        throw (IO.userError s!"{tag}'s positive control read returned \
{renderNext affirmative}")
      let _ ← IO.wait requestGo.result?
      let barrier ← runCarrierStep s!"{tag} barrier control"
        (Runtime.runOn lp executor (nextWithin clock 5000 control))
      unless matchesNext controlSubject (payloadText barrierPayload)
          barrier do
        throw (IO.userError s!"{tag}'s barrier control read returned \
{renderNext barrier}")
      let _ ← IO.wait barriersSeen.result?
      let grouped ← Runtime.runOn lp executor
        (Nats.Transport.LeanIn.Subscription.tryNext group)
      runCarrierStep s!"{tag} close"
        (Runtime.runOn lp executor (closeClient client))
      pure (.ok { ids, affirmative, barrier, grouped })
  catch error => do
    IO.Promise.resolve (none : Option QueueGroupIds) ready
    pure (.error s!"{tag}'s carrier failed: {error}")

/-- Run the grouped-delivery contract against one real broker. Two dedicated OS
threads each host one public client's carrier loop and a third hosts the raw
publisher's connection; the caller coordinates them through promises: both
subscriptions recorded, both positive controls parsed, the request and later
barriers sent in order, both barriers parsed, then the two non-blocking group
reads. -/
private def queueGroupBody (broker : Broker) : IO (List Relation) := do
  let readyA ← IO.Promise.new (α := Option QueueGroupIds)
  let readyB ← IO.Promise.new (α := Option QueueGroupIds)
  let publisherReady ← IO.Promise.new (α := Option Unit)
  let positiveGo ← IO.Promise.new (α := Unit)
  let requestGo ← IO.Promise.new (α := Unit)
  let barriersSeen ← IO.Promise.new (α := Unit)
  let endpoint : Nats.Transport.LeanIn.Endpoint :=
    .tcp "127.0.0.1" broker.port 65536
  let taskA ← IO.asTask
    (queueGroupSubscriberRun "client A" endpoint queueGroupControlSubjectA
      queueGroupAckA queueGroupBarrierA readyA positiveGo requestGo barriersSeen)
    _root_.Task.Priority.dedicated
  let taskB ← IO.asTask
    (queueGroupSubscriberRun "client B" endpoint queueGroupControlSubjectB
      queueGroupAckB queueGroupBarrierB readyB positiveGo requestGo barriersSeen)
    _root_.Task.Priority.dedicated
  let taskPublisher ← IO.asTask
    (queueGroupPublisherRun broker.port publisherReady positiveGo requestGo)
    _root_.Task.Priority.dedicated
  let releaseAll : IO Unit := do
    IO.Promise.resolve () positiveGo
    IO.Promise.resolve () requestGo
    IO.Promise.resolve () barriersSeen
  try
    let idsA ← match ← IO.wait readyA.result? with
      | some (some ids) => pure ids
      | _ =>
        throw (IO.userError
          "the grouped-delivery client A carrier never reached its subscriptions")
    let idsB ← match ← IO.wait readyB.result? with
      | some (some ids) => pure ids
      | _ =>
        throw (IO.userError
          "the grouped-delivery client B carrier never reached its subscriptions")
    match ← IO.wait publisherReady.result? with
    | some (some ()) => pure ()
    | _ =>
      throw (IO.userError
        "the grouped-delivery raw publisher did not complete its handshake")
    let subRows ← pollTrace broker (fun rows => queueSubsRecorded rows idsA idsB) 5000
    unless queueSubsRecorded subRows idsA idsB do
      throw (IO.userError
        "the broker's trace did not record both clients' group and control \
subscriptions on distinct connections")
    IO.Promise.resolve () positiveGo
    let positiveRows ← pollTrace broker (fun rows => ackRecorded rows idsA idsB) 5000
    unless ackRecorded positiveRows idsA idsB do
      throw (IO.userError
        s!"the broker's parsed-MSG detector did not see both positive control \
deliveries: expected {repr [(idsA.controlSubject, idsA.controlSid, queueGroupAckA.size),
          (idsB.controlSubject, idsB.controlSid, queueGroupAckB.size)]}; the parsed MSG \
rows were {repr (positiveRows.filterMap TraceRow.delivery)}")
    IO.Promise.resolve () requestGo
    let barrierRows ← pollTrace broker (fun rows => barrierRecorded rows idsA idsB) 5000
    unless barrierRecorded barrierRows idsA idsB do
      throw (IO.userError
        s!"the broker's parsed-MSG detector did not see both barrier control \
deliveries: expected {repr [(idsA.controlSubject, idsA.controlSid, queueGroupBarrierA.size),
          (idsB.controlSubject, idsB.controlSid, queueGroupBarrierB.size)]}; the parsed MSG \
rows were {repr (barrierRows.filterMap TraceRow.delivery)}")
    IO.Promise.resolve () barriersSeen
    let outcomeA ← IO.wait taskA
    let outcomeB ← IO.wait taskB
    let outcomePublisher ← IO.wait taskPublisher
    let runA ← match outcomeA with
      | .ok (.ok run) => pure run
      | .ok (.error message) => throw (IO.userError message)
      | .error error =>
        throw (IO.userError
          s!"the grouped-delivery client A carrier task raised {error}")
    let runB ← match outcomeB with
      | .ok (.ok run) => pure run
      | .ok (.error message) => throw (IO.userError message)
      | .error error =>
        throw (IO.userError
          s!"the grouped-delivery client B carrier task raised {error}")
    match outcomePublisher with
    | .ok (.ok ()) => pure ()
    | .ok (.error message) => throw (IO.userError message)
    | .error error =>
      throw (IO.userError
        s!"the grouped-delivery raw publisher task raised {error}")
    let rows := traceRows (← broker.log)
    pure [queueGroupRelation rows runA runB]
  catch error => do
    releaseAll
    let _ ← IO.wait taskA
    let _ ← IO.wait taskB
    let _ ← IO.wait taskPublisher
    throw error

/-- Run the grouped-delivery contract against one real broker. -/
private def scenarioQueueGroup : IO (List Relation) := do
  withBroker "tcp" "" "" fun broker => do
    queueGroupBody broker

/-! ## `C16` — a public publish carries its header block -/

/-- The exact subject the header-carrying publish is sent on. -/
private def c16Subject : String := "l2.s2.c16.headers"

/-- The publish body. -/
private def c16Payload : ByteArray := "c16-header-payload".toUTF8

/-- The caller's header block: distinctive, and its wire encoding is the core's
`HeaderBlock.encodedSize`, so the trace's declared sizes are the block's own. -/
private def c16Headers : Nats.Headers.HeaderBlock :=
  { status := none,
    fields := [(Nats.Wire.viewOfString "X-Leanin-C16",
                Nats.Wire.viewOfString "header-value")] }

/-- One inbound `HPUB` line's subject, declared header size and declared total
size. Both the no-reply and the reply-bearing field lists are accepted. -/
private def TraceRow.headerPublish (row : TraceRow) : Option (String × Nat × Nat) := do
  let inner ← row.text.dropPrefix? "<<- [HPUB "
  let inner ← inner.dropSuffix? "]"
  match inner.toString.splitOn " " with
  | [subject, headerText, totalText] =>
    let headerSize ← headerText.toNat?
    let total ← totalText.toNat?
    some (subject, headerSize, total)
  | [subject, _, headerText, totalText] =>
    let headerSize ← headerText.toNat?
    let total ← totalText.toNat?
    some (subject, headerSize, total)
  | _ => none

/-- The `C16` body: subscribe on one public client, wait for the broker to
record the interest, publish once from a second public client with the caller's
header block, and read the delivered message and the broker's parsed `HPUB`. -/
private def c16Body (endpoint : Nats.Transport.LeanIn.Endpoint) (broker : Broker) :
    IO (List Relation) := do
  withWorkerPair "C16" fun subscriberLane publisherLane => do
    let config : Nats.Transport.LeanIn.Connection.Config :=
      { endpoint := endpoint, connectTimeoutMs := 5000 }
    let subscriber ← laneStart subscriberLane "C16 subscriber" config
    let subscription ← laneSubscribe subscriberLane "C16 subscriber" subscriber c16Subject
    let subRows ← pollTrace broker
      (fun rows => subscriptionBound rows subscription) 3000
    unless subscriptionBound subRows subscription do
      throw (IO.userError "C16: the broker's trace did not record the subscription")
    let publisher ← laneStart publisherLane "C16 publisher" config
    laneRun publisherLane "C16 publish" fun _ =>
      publishClient publisher c16Subject c16Payload (some c16Headers)
    let delivered ← laneNext subscriberLane "C16 subscriber" 5000 subscription
    let readyTrace : List TraceRow → Bool := fun rows =>
      rows.any (fun row =>
        match row.headerPublish with
        | some (subject, _, _) => subject == c16Subject
        | none => false)
    let publishRows ← pollTrace broker readyTrace 3000
    let subscriberCid := (subscriptionRow subRows subscription).map (fun row => row.cid)
    let traced := match subscriberCid with
      | some subCid =>
        publishRows.any (fun row =>
          row.cid != subCid &&
            (match row.headerPublish with
             | some (subject, headerSize, total) =>
               subject == c16Subject && headerSize == c16Headers.encodedSize &&
                 total == c16Headers.encodedSize + c16Payload.size
             | none => false))
      | none => false
    let parsedRows := publishRows.filterMap (fun row =>
      match row.headerPublish with
      | some (subject, headerSize, total) =>
        if subject == c16Subject then some (row.cid, headerSize, total) else none
      | none => none)
    laneClose subscriberLane "C16 subscriber" subscriber
    laneClose publisherLane "C16 publisher" publisher
    let received := match delivered with
      | some (.ok (.ok (some msg))) =>
        messageSubject msg == c16Subject && msg.payload.toByteArray == c16Payload &&
          msg.headers == some c16Headers
      | _ => false
    let receivedHeaders := match delivered with
      | some (.ok (.ok (some msg))) => repr msg.headers
      | _ => "no delivered message"
    pure
      [ { name := "c16-header-publish-wire", holds := traced,
          detail := s!"the broker parsed inbound HPUB rows {repr parsedRows} for subject \
{repr c16Subject}; the caller's block encodes to {c16Headers.encodedSize} bytes and the body is \
{c16Payload.size} bytes, so the expected total is \
{c16Headers.encodedSize + c16Payload.size}" },
        { name := "c16-header-publish-received", holds := received,
          detail := s!"the subscriber's next returned {renderNext delivered} with headers \
{receivedHeaders}; the caller published block {repr c16Headers} with payload \
{repr (payloadText c16Payload)}" } ]

/-- Run the header-carrying publish contract against one real broker. -/
private def scenarioC16 : IO (List Relation) := do
  withBroker "tcp" "" "" fun broker => do
    try
      c16Body (.tcp "127.0.0.1" broker.port 65536) broker
    catch error => throw (IO.userError s!"C16/TCP: {error}")

/-! ## `C6` — unsubscribe ends its own mailbox -/

/-- The `C6` body: park one `next` on the empty target, unsubscribe both
targets after the peer's acknowledgement, drain the queued prefix and both
ends, read the still-live control subscription, then have the peer send one
later message on the withdrawn subject and sid and require that the same queued
handle does not hand it over. -/
private def c6Body {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : NatsTransportLeanInTest.ClientPeers.C6Peer)
    (config : Nats.Transport.LeanIn.Connection.Config) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let client ← startClient executor config
  let queued ← subscribeClient client NatsTransportLeanInTest.ClientPeers.c6QueuedSubject
  let emptyTarget ← subscribeClient client NatsTransportLeanInTest.ClientPeers.c6EmptySubject
  let control ← subscribeClient client NatsTransportLeanInTest.ClientPeers.c6ControlSubject
  -- The empty target's reader is already parked when the unsubscribe runs.
  let emptyHandle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Subscription.next emptyTarget))
  let deliveredDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
  match ← awaitPeerLog clock peer.events
      (fun entries => entries.contains "queued delivered") deliveredDeadline with
  | none => throw (IO.userError "C6: the peer never observed the queued message's PONG")
  | some _ => do
    unsubscribeClient client queued
    unsubscribeClient client emptyTarget
    let queuedFirst ← nextWithin clock 3000 queued
    let queuedAfter ← nextWithin clock 3000 queued
    let emptyResult ← awaitHandle clock 3000 emptyHandle
    let controlResult ← nextWithin clock 4000 control
    let prefixHolds := matchesNext queued.subject
      (payloadText NatsTransportLeanInTest.ClientPeers.c6QueuedPayload) queuedFirst
    let endedHolds :=
      endedNext queuedAfter &&
        (match emptyResult with
         | some (.ok (.ok none)) => true
         | _ => false)
    let controlHolds := matchesNext control.subject
      (payloadText NatsTransportLeanInTest.ClientPeers.c6ControlPayload) controlResult
    let emptyRender := renderNext emptyResult
    -- The later message carries the withdrawn interest's own subject and sid,
    -- so the peer records the frame's completion only after its send returned.
    peer.sendStale
    let sentDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
    let sent? ← awaitPeerLog clock peer.events
      (fun entries =>
        entries.contains "stale MSG sent" || entries.contains "stale MSG failed")
      sentDeadline
    match sent? with
    | none =>
      throw (IO.userError "C6: the peer never completed the later message's send")
    | some entries =>
      if !entries.contains "stale MSG sent" then
        throw (IO.userError
          "C6: the peer could not send the later message on the withdrawn sid")
      else pure ()
    -- The public event wait is the barrier that the frame was processed; what
    -- is asserted is the withdrawn handle's own outcome.
    let barrier? ← eventWithin clock 5000 client
    match barrier? with
    | some (.ok (.ok none)) => pure ()
    | _ =>
      throw (IO.userError
        s!"C6: the event stream did not end after the later message: \
{renderEvent barrier?}")
    let lateResult ← nextWithin clock 2000 queued
    let lateHolds := endedNext lateResult
    let _ ← captureClient (Nats.Transport.LeanIn.Connection.close client)
    pure
      [ { name := "c6-queued-prefix", holds := prefixHolds,
          detail := s!"the queued target returned {renderNext queuedFirst} after its \
unsubscribe" },
        { name := "c6-unsubscribe-ends-stream", holds := endedHolds,
          detail := s!"a post-prefix next returned {renderNext queuedAfter}, and the empty \
target's already-parked next returned {emptyRender}" },
        { name := "c6-control-live", holds := controlHolds,
          detail := s!"the control subscription returned {renderNext controlResult}" },
        { name := "c6-no-late-delivery", holds := lateHolds,
          detail := s!"after the later message and the end of the event stream, the same \
queued handle returned {renderNext lateResult}; the later payload \
{repr (payloadText NatsTransportLeanInTest.ClientPeers.c6StalePayload)} must not be handed \
to it" } ]

/-- Run the unsubscribe lifecycle contract against its controlled peer. -/
private def scenarioC6 : IO (List Relation) := do
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  match ← runOnOwnerLoop "C6/TCP" executor
      NatsTransportLeanInTest.ClientPeers.C6Peer.start
      (fun executor peer => c6Body executor peer
        { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000 }) with
  | (_, .error error) => throw (IO.userError s!"C6/TCP: {error}")
  | (_, .ok relations) => pure relations

/-! ## `C14` — recoverable and queue-pressure events reach `nextEvent` -/

/-- Whether the observed event is the exact recoverable report. -/
private def isReport (observed : Option EventOutcome) : Bool :=
  match observed with
  | some (.ok (.ok (some (.report text)))) =>
    text == NatsTransportLeanInTest.ClientPeers.c14ReportText
  | _ => false

/-- Whether the observed event is the queue-pressure report for this sid. -/
private def isSlowConsumer (sid : String) (observed : Option EventOutcome) : Bool :=
  match observed with
  | some (.ok (.ok (some (.slowConsumer reported)))) => reported == sid
  | _ => false

/-- The `C14` body: read the recoverable report, then create the zero-byte-cap
subscription and read the one nonempty delivery's pressure event. -/
private def c14Body {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : NatsTransportLeanInTest.ClientPeers.C14Peer)
    (config : Nats.Transport.LeanIn.Connection.Config) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let client ← startClient executor config
  let reportHandle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Connection.nextEvent client))
  let report? ← awaitHandle clock 5000 reportHandle
  let reportHolds :=
    match report? with
    | some value => isReport (some value)
    | none => false
  let subscription ← subscribeClient client
    NatsTransportLeanInTest.ClientPeers.c14PressureSubject
    ({ queueCapacity := 1, queueByteCap := some 0 } : Nats.Options)
  let pressure? ←
    match report? with
    | some _ => eventWithin clock 5000 client
    | none => awaitHandle clock 5000 reportHandle
  let pressureHolds := isSlowConsumer subscription.sid pressure?
  let pressureRender := renderEvent pressure?
  closeClient client
  pure
    [ { name := "c14-report-event", holds := reportHolds,
        detail := s!"nextEvent returned {renderEvent report?}; the required report is \
{repr (Nats.Client.Session.Event.report NatsTransportLeanInTest.ClientPeers.c14ReportText)}" },
      { name := "c14-slow-consumer-event", holds := pressureHolds,
        detail := s!"nextEvent returned {pressureRender}; the required event is \
{repr (Nats.Client.Session.Event.slowConsumer subscription.sid)}" } ]

/-- Run the event delivery contract against its controlled peer. -/
private def scenarioC14 : IO (List Relation) := do
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  match ← runOnOwnerLoop "C14/TCP" executor
      NatsTransportLeanInTest.ClientPeers.C14Peer.start
      (fun executor peer => c14Body executor peer
        { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000 }) with
  | (_, .error error) => throw (IO.userError s!"C14/TCP: {error}")
  | (_, .ok relations) => pure relations

/-! ## Shared request, flush, drain and close observations -/

/-- One bounded public request observation. -/
private abbrev RequestOutcome :=
  Except IO.Error (Except Nats.Transport.LeanIn.ConnectionError Nats.RequestResult)

/-- One bounded public command observation. -/
private abbrev UnitOutcome :=
  Except IO.Error (Except Nats.Transport.LeanIn.ConnectionError Unit)

/-- Start one public request and await its result under a bound. -/
private def requestWithin (clock : Runtime.Clock) (milliseconds : Nat)
    (client : Nats.Transport.LeanIn.Client) (subject : String) (payload : ByteArray)
    (timeoutMs : Nat) : Task.EAsync IO.Error (Option RequestOutcome) := do
  let handle ← Task.MonadAsync.spawn
    (captureClient
      (Nats.Transport.LeanIn.Client.request client subject payload (some timeoutMs)))
  awaitHandle clock milliseconds handle

/-- Start one public flush and await its result under a bound. -/
private def flushWithin (clock : Runtime.Clock) (milliseconds : Nat)
    (connection : Nats.Transport.LeanIn.Connection) (timeoutMs : Nat) :
    Task.EAsync IO.Error (Option UnitOutcome) := do
  let handle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Connection.flush connection timeoutMs))
  awaitHandle clock milliseconds handle

/-- Start one public drain and await its result under a bound. -/
private def drainWithin (clock : Runtime.Clock) (milliseconds : Nat)
    (connection : Nats.Transport.LeanIn.Connection) (timeoutMs : Nat) :
    Task.EAsync IO.Error (Option UnitOutcome) := do
  let handle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Connection.drain connection timeoutMs))
  awaitHandle clock milliseconds handle

/-- Start one public close and await its result under a bound. -/
private def closeWithin (clock : Runtime.Clock) (milliseconds : Nat)
    (connection : Nats.Transport.LeanIn.Connection) :
    Task.EAsync IO.Error (Option UnitOutcome) := do
  let handle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Connection.close connection))
  awaitHandle clock milliseconds handle

/-- Render one bounded request observation. -/
private def renderRequest : Option RequestOutcome → String
  | none => "the bounded request wait expired"
  | some (.error error) => s!"the request computation raised {error}"
  | some (.ok (.error error)) => s!"the request failed: {error.message}"
  | some (.ok (.ok (.ok msg))) =>
    s!"subject {repr (messageSubject msg)} payload {repr (messagePayload msg)}"
  | some (.ok (.ok (.error error))) => s!"request result {repr error}"

/-- Render one bounded command observation. -/
private def renderUnit : Option UnitOutcome → String
  | none => "the bounded wait expired"
  | some (.error error) => s!"the computation raised {error}"
  | some (.ok (.ok ())) => "succeeded"
  | some (.ok (.error error)) => s!"failed: {error.message}"

/-- Whether one request returned exactly the named inbox subject and payload. -/
private def answeredAs (subject payload : String) :
    Option RequestOutcome → Bool
  | some (.ok (.ok (.ok msg))) =>
    messageSubject msg == subject && messagePayload msg == payload
  | _ => false

/-- Whether one request returned its own typed timeout. -/
private def requestTimedOut : Option RequestOutcome → Bool
  | some (.ok (.ok (.error .timeout))) => true
  | _ => false

/-- Whether one request returned the broker's status-503 outcome. -/
private def requestNoResponders : Option RequestOutcome → Bool
  | some (.ok (.ok (.error .noResponders))) => true
  | _ => false

/-- Whether one request returned the clean-close settlement. -/
private def requestClosedCleanly : Option RequestOutcome → Bool
  | some (.ok (.ok (.error (.closed none)))) => true
  | _ => false

/-- Whether one flush returned the named typed deadline. -/
private def flushTimedOut (timeoutMs : Nat) : Option UnitOutcome → Bool
  | some (.ok (.error (.flushTimeout reported))) => reported == timeoutMs
  | _ => false

/-- Whether one command succeeded. -/
private def unitOk : Option UnitOutcome → Bool
  | some (.ok (.ok ())) => true
  | _ => false

/-- Whether one close was refused because the client was already draining. -/
private def phaseDrainingRefusal : Option UnitOutcome → Bool
  | some (.ok (.error (.command (.phase .draining)))) => true
  | _ => false

/-- The reply subject a delivered message names, when it names one. -/
private def messageReply (msg : Nats.Msg) : Option String :=
  msg.reply.map (fun view => (String.fromUTF8? view.toByteArray).getD "")

/-- A delivered request message, when the bounded `next` produced one. -/
private def nextMsg : Option NextOutcome → Option Nats.Msg
  | some (.ok (.ok (some msg))) => some msg
  | _ => none

/-- The requests a lifecycle peer recorded, as payload, reply inbox and sid. -/
private def s3Requests (entries : List String) : List (String × String × String) :=
  entries.filterMap fun entry =>
    match entry.splitOn " " with
    | ["REQ", payload, inbox, sid] => some (payload, inbox, sid)
    | _ => none

/-- How many `PING`s the lifecycle peer has parsed, including the startup one. -/
private def s3PingCount (entries : List String) : Nat :=
  (entries.filter (fun entry =>
    entry == "startup PING parsed" || entry.startsWith "PING parsed ")).length

/-- How many non-startup `PING`s the lifecycle peer has parsed. -/
private def s3LaterPingCount (entries : List String) : Nat :=
  (entries.filter (fun entry => entry.startsWith "PING parsed ")).length

/-- Create one lifecycle peer and run one scenario against it on the caller's
owning loop, reporting a refused start or a failed peer as a setup failure. -/
private def runS3 (tag : String)
    (body : Runtime.Executor 1024 →
      NatsTransportLeanInTest.ClientPeers.S3Peer →
      Nats.Transport.LeanIn.Connection.Config → Task.EAsync IO.Error (List Relation)) :
    IO (List Relation) := do
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  match ← runOnOwnerLoop tag executor
      NatsTransportLeanInTest.ClientPeers.S3Peer.start
      (fun executor peer => body executor peer
        { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000 }) with
  | (_, .error error) => throw (IO.userError s!"{tag}: {error}")
  | (_, .ok relations) => pure relations

/-- Wait for one request the lifecycle peer parsed, returning its inbox and sid. -/
private def awaitRequest (clock : Runtime.Clock)
    (peer : NatsTransportLeanInTest.ClientPeers.S3Peer) (payload : String) :
    Task.EAsync IO.Error (String × String) := do
  let deadline ← liftIOAsync (do return (← clock.now) + 5000000000)
  match ← awaitPeerLog clock peer.events
      (fun entries => (s3Requests entries).any (fun request => request.1 == payload))
      deadline with
  | none => throw (IO.userError s!"the peer did not parse the {payload} request")
  | some entries =>
    match (s3Requests entries).find? (fun request => request.1 == payload) with
    | some (_, inbox, sid) => pure (inbox, sid)
    | none => throw (IO.userError s!"the peer did not bind the {payload} request")

/-- Wait for one lifecycle peer log entry, or report a setup failure. -/
private def awaitS3Entry (clock : Runtime.Clock)
    (peer : NatsTransportLeanInTest.ClientPeers.S3Peer) (entry : String) :
    Task.EAsync IO.Error (List String) := do
  let deadline ← liftIOAsync (do return (← clock.now) + 5000000000)
  match ← awaitPeerLog clock peer.events (fun entries => entries.contains entry) deadline with
  | some entries => pure entries
  | none => throw (IO.userError s!"the peer never recorded {repr entry}")

/-- Wait until the lifecycle peer parsed at least `count` non-startup `PING`s. -/
private def awaitPing (clock : Runtime.Clock)
    (peer : NatsTransportLeanInTest.ClientPeers.S3Peer) (count : Nat) :
    Task.EAsync IO.Error (List String) := do
  let deadline ← liftIOAsync (do return (← clock.now) + 5000000000)
    match ← awaitPeerLog clock peer.events
      (fun entries => s3LaterPingCount entries >= count) deadline with
  | some entries => pure entries
  | none => throw (IO.userError s!"the peer did not parse {count} later PING(s)")

/-! ## `C7` — the answer is bound to the inbox parsed for the call -/

/-- The `C7` body: subscribe a responder on one public client, start two public
requests from a second client, read both requests, and answer them in reverse
receive order on each request's own parsed reply inbox. -/
private def c7Body (endpoint : Nats.Transport.LeanIn.Endpoint) (broker : Broker) :
    IO (List Relation) := do
  withWorkerPair "C7" fun responderLane callerLane => do
    let config : Nats.Transport.LeanIn.Connection.Config :=
      { endpoint := endpoint, connectTimeoutMs := 5000 }
    let responder ← laneStart responderLane "C7 responder" config
    let service ← laneSubscribe responderLane "C7 responder" responder "l2.s3.c7.service"
    let subRows ← pollTrace broker
      (fun rows => subscriptionBound rows service) 3000
    unless subscriptionBound subRows service do
      throw (IO.userError "C7: the broker did not record the responder's subscription")
    let caller ← laneStart callerLane "C7 caller" config
    let payloadA : ByteArray := "c7-a".toUTF8
    let payloadB : ByteArray := "c7-b".toUTF8
    let aHandle ← laneSpawnRequest callerLane "C7 request" caller "l2.s3.c7.service" payloadA 5000
    let bHandle ← laneSpawnRequest callerLane "C7 request" caller "l2.s3.c7.service" payloadB 5000
    let first? ← laneNext responderLane "C7 responder" 5000 service
    let second? ← laneNext responderLane "C7 responder" 5000 service
    match nextMsg first?, nextMsg second? with
    | some firstMsg, some secondMsg =>
      let payloadOf (msg : Nats.Msg) : String := messagePayload msg
      let inboxOf (payload : String) : Option String :=
        if payloadOf firstMsg == payload then messageReply firstMsg
        else if payloadOf secondMsg == payload then messageReply secondMsg
        else none
      match inboxOf "c7-a", inboxOf "c7-b" with
      | some inboxA, some inboxB =>
        match messageReply firstMsg, messageReply secondMsg with
        | some inboxFirst, some inboxSecond =>
          let answerFor (msg : Nats.Msg) : ByteArray :=
            if payloadOf msg == "c7-a" then "answer-for-c7-a".toUTF8
            else "answer-for-c7-b".toUTF8
          lanePublish responderLane "C7 answer" responder inboxSecond (answerFor secondMsg)
          lanePublish responderLane "C7 answer" responder inboxFirst (answerFor firstMsg)
          let aRes? ← laneAwaitRequest callerLane "C7 caller" 5000 aHandle
          let bRes? ← laneAwaitRequest callerLane "C7 caller" 5000 bHandle
          laneClose responderLane "C7 responder" responder
          laneClose callerLane "C7 caller" caller
          pure
            [ { name := "c7-reply-inbox-binds-caller",
                holds := answeredAs inboxA "answer-for-c7-a" aRes? &&
                  answeredAs inboxB "answer-for-c7-b" bRes?,
                detail := s!"the c7-a call returned {renderRequest aRes?} on inbox \
{repr inboxA}; the c7-b call returned {renderRequest bRes?} on inbox {repr inboxB}" } ]
        | _, _ => throw (IO.userError "C7: a delivered request carried no reply inbox")
      | _, _ => throw (IO.userError "C7: the responder did not receive both distinct payloads")
    | _, _ => throw (IO.userError "C7: the responder did not receive both requests")

/-- Run `C7` against one real plaintext broker. -/
private def scenarioC7Tcp : IO (List Relation) := do
  withBroker "tcp" "" "" fun broker => do
    try
      c7Body (.tcp "127.0.0.1" broker.port 65536) broker
    catch error => throw (IO.userError s!"C7/TCP: {error}")

/-- Run `C7` against one real direct-TLS broker. -/
private def scenarioC7Tls : IO (List Relation) := do
  IO.FS.withTempDir fun directory => do
    match ← generateCertificate directory with
    | none => throw (IO.userError "openssl could not create the C7 TLS test certificate")
    | some (cert, key) =>
      withBroker "tls" cert key fun broker => do
        try
          c7Body (.tls "127.0.0.1" broker.port { caFile := some cert } 65536) broker
        catch error => throw (IO.userError s!"C7/TLS: {error}")

/-! ## `C2` — a large reply is read in chunks and settles under its exact inbox -/

/-- The 174,947-byte answer `C2`'s responder publishes (three reads at the
65,536-byte bound: 65,536 + 65,536 + 43,875). -/
private def c2LargePayload : ByteArray :=
  ByteArray.mk (List.replicate 174947 (0x61 : UInt8)).toArray

/-- The `C2` body: subscribe a responder on one public client, start one public
request from a second client, answer it on its parsed reply inbox with the
174,947-byte payload, and bind the settled result to that inbox and payload. -/
private def c2LargeBody (endpoint : Nats.Transport.LeanIn.Endpoint) (broker : Broker) :
    IO (List Relation) := do
  withWorkerPair "C2" fun responderLane callerLane => do
    let config : Nats.Transport.LeanIn.Connection.Config :=
      { endpoint := endpoint, connectTimeoutMs := 5000 }
    let responder ← laneStart responderLane "C2 responder" config
    let service ← laneSubscribe responderLane "C2 responder" responder "l2.c2.service"
    let subRows ← pollTrace broker
      (fun rows => subscriptionBound rows service) 3000
    unless subscriptionBound subRows service do
      throw (IO.userError "C2: the broker did not record the responder's subscription")
    let caller ← laneStart callerLane "C2 caller" config
    let handle ← laneSpawnRequest callerLane "C2 request" caller "l2.c2.service"
      "c2-request".toUTF8 10000
    let request? ← laneNext responderLane "C2 responder" 5000 service
    match nextMsg request? with
    | some requestMsg =>
      match messageReply requestMsg with
      | some inbox =>
        lanePublish responderLane "C2 answer" responder inbox c2LargePayload
        let res? ← laneAwaitRequest callerLane "C2 caller" 10000 handle
        laneClose responderLane "C2 responder" responder
        laneClose callerLane "C2 caller" caller
        let expected := (String.fromUTF8? c2LargePayload).getD ""
        pure
          [ { name := "c2-large-reply-settles",
              holds := answeredAs inbox expected res?,
              detail := s!"the caller's request to \"l2.c2.service\" settled as \
{renderRequest res?}; the responder answered inbox {repr inbox} with {c2LargePayload.size} bytes; \
the expected inbox is {repr inbox} with the same {c2LargePayload.size}-byte payload" } ]
      | none => throw (IO.userError "C2: the delivered request carried no reply inbox")
    | none => throw (IO.userError "C2: the responder did not receive the request")

/-- Run `C2` against one real plaintext broker. -/
private def scenarioC2LargeReply : IO (List Relation) := do
  withBroker "tcp" "" "" fun broker => do
    try
      c2LargeBody (.tcp "127.0.0.1" broker.port 65536) broker
    catch error => throw (IO.userError s!"C2/TCP: {error}")

/-- Run `C2` against one real plaintext broker with a 32,768-byte read bound. -/
private def scenarioC2LargeReplyTcp32 : IO (List Relation) := do
  withBroker "tcp" "" "" fun broker => do
    try
      c2LargeBody (.tcp "127.0.0.1" broker.port 32768) broker
    catch error => throw (IO.userError s!"C2/TCP-32768: {error}")

/-- Run `C2` against one real direct-TLS broker with a 65,536-byte read bound. -/
private def scenarioC2LargeReplyTls : IO (List Relation) := do
  IO.FS.withTempDir fun directory => do
    match ← generateCertificate directory with
    | none => throw (IO.userError "openssl could not create the C2 TLS test certificate")
    | some (cert, key) =>
      withBroker "tls" cert key fun broker => do
        try
          c2LargeBody (.tls "127.0.0.1" broker.port { caFile := some cert } 65536) broker
        catch error => throw (IO.userError s!"C2/TLS: {error}")

/-- Run `C2` against one real direct-TLS broker with a 32,768-byte read bound. -/
private def scenarioC2LargeReplyTls32 : IO (List Relation) := do
  IO.FS.withTempDir fun directory => do
    match ← generateCertificate directory with
    | none => throw (IO.userError "openssl could not create the C2 TLS-32768 test certificate")
    | some (cert, key) =>
      withBroker "tls" cert key fun broker => do
        try
          c2LargeBody (.tls "127.0.0.1" broker.port { caFile := some cert } 32768) broker
        catch error => throw (IO.userError s!"C2/TLS-32768: {error}")

/-! ## `C21` — a real JetStream pull delivery settles under its stored subject -/

/-- The stream the small-message `C21` scenario seeds. -/
private def c21Stream : String := "L2_C21"

/-- The pull consumer the `C21` scenario asks. -/
private def c21Consumer : String := "C21PULL"

/-- The stored subject the `C21` message is published on; the request inbox the
session allocates is a different subject. -/
private def c21StoredSubject : String := "l2.c21.stored"

/-- The short deterministic message `C21` stores, so the default read bound is
out of the observation and a failed result isolates request correlation. -/
private def c21Seed : ByteArray := "c21-alias-seed".toUTF8

/-- Create one fresh in-memory stream capturing `subject`, through public
`Client.request` and the server's stream administration subject. -/
private def createJetStreamStream (tag : String) (client : Nats.Transport.LeanIn.Client)
    (stream subject : String) : Task.EAsync IO.Error Unit := do
  let config : Nats.JetStream.StreamConfig :=
    { name := stream
      subjects := #[subject]
      retention := .limits
      storage := .memory
      max_consumers := -1
      max_msgs := -1
      max_msgs_per_subject := -1
      max_bytes := -1
      max_age := 0
      max_msg_size := -1
      discard := .old
      num_replicas := 1
      no_ack := false
      duplicate_window := 0 }
  let request ←
    match Nats.JetStream.Api.Stream.CreateRequest.make? stream config with
    | .ok request => pure request
    | .error message => throw (IO.userError s!"{tag}: the stream request is invalid: {message}")
  let body := (Nats.JetStream.Api.Stream.CreateRequest.body request).compress
  match ← captureClient
      (Nats.Transport.LeanIn.Client.request client request.subject body.toUTF8 (some 5000) none) with
  | .error error =>
    throw (IO.userError s!"{tag}: the stream create request raised {error}")
  | .ok (.error error) =>
    throw (IO.userError s!"{tag}: the stream create request failed: {repr error}")
  | .ok (.ok message) =>
    let text := (String.fromUTF8? message.payload.toByteArray).getD ""
    match Nats.JetStream.Api.Stream.CreateResult.ofJsonString? text with
    | .ok (.ok _) => pure ()
    | .ok (.error apiError) =>
      throw (IO.userError s!"{tag}: the server refused stream {stream}: {repr apiError}")
    | .error message =>
      throw (IO.userError s!"{tag}: the stream create response is not a create result: {message}")

/-- Create one pull consumer over `stream`'s whole subject set and report how
many messages it has yet to deliver. -/
private def createPullConsumer (tag : String) (client : Nats.Transport.LeanIn.Client)
    (stream consumer : String) : Task.EAsync IO.Error Nat := do
  let config : Nats.JetStream.ConsumerConfig :=
    { name := some consumer
      durable_name := some consumer
      ack_policy := .explicit
      deliver_policy := .all
      opt_start_seq := none
      opt_start_time := none
      ack_wait := none
      max_deliver := none
      replay_policy := .instant
      filter_subject := none
      deliver_subject := none
      deliver_group := none
      max_ack_pending := none
      max_waiting := none }
  let request ←
    match Nats.JetStream.Api.Consumer.CreateRequest.make? stream consumer stream config with
    | .ok request => pure request
    | .error message => throw (IO.userError s!"{tag}: the consumer request is invalid: {message}")
  let body := (Nats.JetStream.Api.Consumer.CreateRequest.body request).compress
  match ← captureClient
      (Nats.Transport.LeanIn.Client.request client request.subject body.toUTF8 (some 5000) none) with
  | .error error =>
    throw (IO.userError s!"{tag}: the consumer create request raised {error}")
  | .ok (.error error) =>
    throw (IO.userError s!"{tag}: the consumer create request failed: {repr error}")
  | .ok (.ok message) =>
    let text := (String.fromUTF8? message.payload.toByteArray).getD ""
    match Nats.JetStream.Api.Consumer.CreateResult.ofJsonString? text with
    | .ok (.ok info) => pure info.num_pending
    | .ok (.error apiError) =>
      throw (IO.userError s!"{tag}: the server refused consumer {consumer}: {repr apiError}")
    | .error message =>
      throw (IO.userError s!"{tag}: the consumer create response is not a create result: {message}")

/-- Whether one request returned exactly the named subject and byte array. -/
private def returnedAs (subject : String) (bytes : ByteArray) :
    Option RequestOutcome → Bool
  | some (.ok (.ok (.ok msg))) =>
    messageSubject msg == subject && msg.payload.toByteArray == bytes
  | _ => false

/-- Render one request's subject and payload size for a relation's detail. -/
private def renderReturned (subject : String) (size : Nat) :
    Option RequestOutcome → String
  | none => "the bounded request wait expired"
  | some (.error error) => s!"the request computation raised {error}"
  | some (.ok (.error error)) => s!"the request failed: {error.message}"
  | some (.ok (.ok (.ok msg))) =>
    s!"subject {repr (messageSubject msg)} with a {msg.payload.size}-byte payload; the \
expected subject is {repr subject} with {size} byte(s)"
  | some (.ok (.ok (.error error))) => s!"request result {repr error}"

/-- Close a client as cleanup without turning a terminal client into a setup
failure. Only the client layer's already-terminal `Phase.closed` refusal of a
client whose one release succeeded is expected; a close that never completed,
raised, or failed at the transport or protocol layer is a setup failure. -/
private def closeQuietly (clock : Runtime.Clock)
    (connection : Nats.Transport.LeanIn.Connection) : Task.EAsync IO.Error Unit := do
  match ← closeWithin clock 2000 connection with
  | some (.ok (.ok ())) => pure ()
  | some (.ok (.error (.command (.phase (.closed _))))) => pure ()
  | outcome =>
    throw (IO.userError s!"the cleanup close did not complete: {renderUnit outcome}")

/-- The `C21` body: create a stream and a pull consumer, seed exactly one
message under a stored subject, and issue one public batch-one request for that
consumer's next message, binding the returned subject and bytes to the seed. -/
private def jetStreamBody {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (tag stream consumer storedSubject relationName : String)
    (seed : ByteArray) (endpoint : Nats.Transport.LeanIn.Endpoint) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let client ← startClient executor { endpoint := endpoint, connectTimeoutMs := 5000 }
  createJetStreamStream tag client stream storedSubject
  publishClient client storedSubject seed
  let flushed ← flushWithin clock 5000 client 5000
  unless unitOk flushed do
    throw (IO.userError s!"{tag}: the seeded publish was not confirmed by a flush")
  let pending ← createPullConsumer tag client stream consumer
  unless pending == 1 do
    throw (IO.userError s!"{tag}: the pull consumer reports {pending} pending message(s)")
  let subject := s!"$JS.API.CONSUMER.MSG.NEXT.{stream}.{consumer}"
  let result? ← requestWithin clock 4000 client subject "{\"batch\":1}".toUTF8 2000
  closeQuietly clock client
  pure
    [ { name := relationName,
        holds := returnedAs storedSubject seed result?,
        detail := renderReturned storedSubject seed.size result? } ]

/-- The short-message `C21` body, under the default 65,536-byte endpoint read
size so a failed result isolates request correlation. -/
private def c21Body {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (endpoint : Nats.Transport.LeanIn.Endpoint) :
    Task.EAsync IO.Error (List Relation) :=
  jetStreamBody executor "C21" c21Stream c21Consumer c21StoredSubject
    "c21-msg-next-aliased-message" c21Seed endpoint

/-- Run `C21` against one real plaintext JetStream broker. -/
private def scenarioC21Tcp : IO (List Relation) := do
  withJetStreamBroker "tcp" "" "" fun broker => do
    let outcome ← runClient "C21/TCP" fun executor =>
      c21Body executor (.tcp "127.0.0.1" broker.port 65536)
    match outcome with
    | .error error => throw (IO.userError s!"C21/TCP: {error}")
    | .ok relations => pure relations

/-- Run `C21` against one real direct-TLS JetStream broker. -/
private def scenarioC21Tls : IO (List Relation) := do
  IO.FS.withTempDir fun directory => do
    match ← generateCertificate directory with
    | none => throw (IO.userError "openssl could not create the C21 TLS test certificate")
    | some (cert, key) =>
      withJetStreamBroker "tls" cert key fun broker => do
        let outcome ← runClient "C21/TLS" fun executor =>
          c21Body executor (.tls "127.0.0.1" broker.port { caFile := some cert } 65536)
        match outcome with
        | .error error => throw (IO.userError s!"C21/TLS: {error}")
        | .ok relations => pure relations

/-! ## `C8` — a request deadline settles only its own call -/

/-- The `C8` body: start A at 300 ms and B at 3000 ms, observe A's typed timeout
within its bound while B is unreleased, then answer B on B's parsed inbox. -/
private def c8Body {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : NatsTransportLeanInTest.ClientPeers.S3Peer)
    (config : Nats.Transport.LeanIn.Connection.Config) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let client ← startClient executor config
  let started ← liftIOAsync IO.monoMsNow
  let aEndedRef ← liftIOAsync (IO.mkRef 0)
  let aHandle ← Task.MonadAsync.spawn do
    let result ← captureClient
      (Nats.Transport.LeanIn.Client.request client "l2.s3.c8.service" "c8-a".toUTF8
        (some 300))
    let ended ← liftIOAsync IO.monoMsNow
    let _ ← liftIOAsync (aEndedRef.set ended)
    pure result
  let bHandle ← Task.MonadAsync.spawn
    (captureClient
      (Nats.Transport.LeanIn.Client.request client "l2.s3.c8.service" "c8-b".toUTF8
        (some 3000)))
  let requestDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
  match ← awaitPeerLog clock peer.events
      (fun entries => (s3Requests entries).length >= 2) requestDeadline with
  | none => throw (IO.userError "C8: the peer did not parse both requests")
  | some entries =>
    match (s3Requests entries).find? (fun request => request.1 == "c8-a"),
          (s3Requests entries).find? (fun request => request.1 == "c8-b") with
    | some (_, _, aSid), some (_, bInbox, _) => do
      let now ← liftIOAsync IO.monoMsNow
      let allowed := if now < started + 550 then started + 550 - now else 1
      let aRes? ← awaitHandle clock allowed aHandle
      let aEnded ← liftIOAsync aEndedRef.get
      let aElapsed := if aEnded < started then 0 else aEnded - started
      publishClient client "l2.s3.c8.marker" "c8-marker".toUTF8
      let markerDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
      let markerEntries? ← awaitPeerLog clock peer.events
        (fun entries => entries.contains "PUB l2.s3.c8.marker - c8-marker")
        markerDeadline
      let markerSeen := markerEntries?.isSome
      let unsubCount :=
        match markerEntries? with
        | some entries =>
          (entries.filter (fun entry => entry == s!"UNSUB {aSid}")).length
        | none => 0
      peer.sendReply bInbox "answer-c8-b".toUTF8
      let replyDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
      let _ ← awaitPeerLog clock peer.events
        (fun entries => entries.contains s!"MSG sent {bInbox} answer-c8-b") replyDeadline
      let bRes? ← awaitHandle clock 3000 bHandle
      closeClient client
      pure
        [ { name := "c8-timeout-binds-own-request",
            holds := requestTimedOut aRes? && aElapsed >= 300 && aElapsed <= 550 &&
              answeredAs bInbox "answer-c8-b" bRes? && markerSeen && unsubCount == 1,
            detail := s!"A returned {renderRequest aRes?} after {aElapsed} ms; \
B returned {renderRequest bRes?}; the marker PUB was observed: {markerSeen}; the peer \
recorded {unsubCount} A-sid UNSUB command(s)" } ]
    | _, _ => throw (IO.userError "C8: the peer's log did not bind both payloads")

/-- Run `C8` against its controlled lifecycle peer. -/
private def scenarioC8 : IO (List Relation) := runS3 "C8" c8Body

/-! ## `C9` — noResponders stays distinct -/

/-- The `C9` body: one request to a subject with no subscriber and one to a
subject the responder serves, both through public clients on a real broker. -/
private def c9Body (broker : Broker) : IO (List Relation) := do
  withWorkerPair "C9" fun responderLane callerLane => do
    let config : Nats.Transport.LeanIn.Connection.Config :=
      { endpoint := .tcp "127.0.0.1" broker.port 65536, connectTimeoutMs := 5000 }
    let responder ← laneStart responderLane "C9 responder" config
    let answered ← laneSubscribe responderLane "C9 responder" responder "l2.s3.c9.answered"
    let rows ← pollTrace broker
      (fun rows => subscriptionBound rows answered) 3000
    unless subscriptionBound rows answered do
      throw (IO.userError "C9: the broker did not record the responder's subscription")
    let caller ← laneStart callerLane "C9 caller" config
    let noHandle ← laneSpawnRequest callerLane "C9 request" caller
      "l2.s3.c9.none" "c9-none".toUTF8 2000
    let ansHandle ← laneSpawnRequest callerLane "C9 request" caller
      "l2.s3.c9.answered" "c9-answered".toUTF8 2000
    let request? ← laneNext responderLane "C9 responder" 5000 answered
    match nextMsg request? with
    | none => throw (IO.userError "C9: the responder did not receive the answered request")
    | some msg =>
      match messageReply msg with
      | none => throw (IO.userError "C9: the answered request carried no reply inbox")
      | some inbox => do
        lanePublish responderLane "C9 answer" responder inbox "answer-c9".toUTF8
        let noRes? ← laneAwaitRequest callerLane "C9 caller" 3000 noHandle
        let ansRes? ← laneAwaitRequest callerLane "C9 caller" 3000 ansHandle
        laneClose responderLane "C9 responder" responder
        laneClose callerLane "C9 caller" caller
        pure
          [ { name := "c9-no-responders",
              holds := requestNoResponders noRes? &&
                answeredAs inbox "answer-c9" ansRes?,
              detail := s!"the no-subscriber request returned {renderRequest noRes?}; \
the answered control returned {renderRequest ansRes?}" } ]

/-- Run `C9` against one real plaintext broker. -/
private def scenarioC9 : IO (List Relation) := do
  unless ← checkBrokerVersion do
    throw (IO.userError "nats-server is not the pinned 2.15.3 build")
  withBroker "tcp" "" "" fun broker => do
    try
      c9Body broker
    catch error => throw (IO.userError s!"C9: {error}")

/-! ## `C10` — close settles the pending request -/

/-- The `C10` body: answer a control request, start a second request the peer
withholds, then close abruptly and read the pending call's close settlement. -/
private def c10Body {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : NatsTransportLeanInTest.ClientPeers.S3Peer)
    (config : Nats.Transport.LeanIn.Connection.Config) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let client ← startClient executor config
  let controlHandle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Client.request client
      "l2.s3.c10.service" "c10-control".toUTF8 (some 3000)))
  let (controlInbox, _) ← awaitRequest clock peer "c10-control"
  peer.sendReply controlInbox "answer-c10-control".toUTF8
  let _ ← awaitS3Entry clock peer s!"MSG sent {controlInbox} answer-c10-control"
  let controlRes? ← awaitHandle clock 2000 controlHandle
  let pendingHandle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Client.request client
      "l2.s3.c10.service" "c10-pending".toUTF8 (some 5000)))
  let (_, pendingSid) ← awaitRequest clock peer "c10-pending"
  let closeHandle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Connection.close client))
  let pendingRes? ← awaitHandle clock 1000 pendingHandle
  let closeRes? ← awaitHandle clock 1000 closeHandle
  let eofDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
  let eofEntries? ← awaitPeerLog clock peer.events
    (fun entries => entries.contains "EOF observed") eofDeadline
  let finalEntries ←
    match eofEntries? with
    | some entries => pure entries
    | none => liftIOAsync peer.events
  let unsub := finalEntries.contains s!"UNSUB {pendingSid}"
  pure
    [ { name := "c10-close-settles-pending-request",
        holds := requestClosedCleanly pendingRes? &&
          answeredAs controlInbox "answer-c10-control" controlRes? && unsub,
        detail := s!"the pending request returned {renderRequest pendingRes?}; the close \
returned {renderUnit closeRes?}; the peer recorded the pending UNSUB: {unsub}" } ]

/-- Run `C10` against its controlled lifecycle peer. -/
private def scenarioC10 : IO (List Relation) := runS3 "C10" c10Body

/-! ## `C11` — flush waits for its own numbered PONG -/

/-- The `C11` body: observe the first flush pending under a held PONG, the
second flush's typed deadline, and the third flush ignoring a late PONG for the
timed-out number. -/
private def c11Body {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : NatsTransportLeanInTest.ClientPeers.S3Peer)
    (config : Nats.Transport.LeanIn.Connection.Config) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let client ← startClient executor config
  let _ ← awaitS3Entry clock peer "startup PONG sent"
  let firstHandle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Connection.flush client 5000))
  let _ ← awaitPing clock peer 1
  let firstEarly? ← awaitHandle clock 100 firstHandle
  peer.sendPong 1
  let _ ← awaitS3Entry clock peer "PONG sent 1"
  let firstResult? ← awaitHandle clock 1000 firstHandle
  let secondStarted ← liftIOAsync IO.monoMsNow
  let secondHandle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Connection.flush client 300))
  let _ ← awaitPing clock peer 2
  let secondResult? ← awaitHandle clock 600 secondHandle
  let secondEnded ← liftIOAsync IO.monoMsNow
  let thirdHandle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Connection.flush client 5000))
  let _ ← awaitPing clock peer 3
  peer.sendPong 2
  let _ ← awaitS3Entry clock peer "PONG sent 2"
  let thirdLate? ← awaitHandle clock 100 thirdHandle
  peer.sendPong 3
  let _ ← awaitS3Entry clock peer "PONG sent 3"
  let thirdResult? ← awaitHandle clock 1000 thirdHandle
  closeClient client
  let secondElapsed := secondEnded - secondStarted
  pure
    [ { name := "c11-awaits-pong",
        holds := firstEarly?.isNone && unitOk firstResult?,
        detail := s!"the first flush under the held PONG returned {renderUnit firstEarly?}; \
after its own PONG it returned {renderUnit firstResult?}" },
      { name := "c11-flush-timeout-kind",
        holds := flushTimedOut 300 secondResult? &&
          secondElapsed >= 300 && secondElapsed <= 550,
        detail := s!"the second flush with a 300 ms deadline returned \
{renderUnit secondResult?} after {secondElapsed} ms" },
      { name := "c11-late-pong-does-not-settle-next",
        holds := thirdLate?.isNone && unitOk thirdResult?,
        detail := s!"the third flush after the late PONG for the timed-out number \
returned {renderUnit thirdLate?}; after its own PONG it returned {renderUnit thirdResult?}" } ]

/-- Run `C11` against its controlled lifecycle peer. -/
private def scenarioC11 : IO (List Relation) := runS3 "C11" c11Body

/-! ## `C12` — drain waits for its gates and deadline -/

/-- The request-gate run: hold the reply after the drain PONG, require drain to
stay pending through a 100 ms observation, then release the reply. -/
private def c12RequestGateBody {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : NatsTransportLeanInTest.ClientPeers.S3Peer)
    (config : Nats.Transport.LeanIn.Connection.Config) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let client ← startClient executor config
  let requestHandle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Client.request client
      "l2.s3.c12.service" "c12-req".toUTF8 (some 3000)))
  let (inbox, _) ← awaitRequest clock peer "c12-req"
  let drainHandle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Connection.drain client 300))
  let _ ← awaitPing clock peer 1
  peer.sendPong 1
  let _ ← awaitS3Entry clock peer "PONG sent 1"
  sleepMs clock 100
  let pending? ← awaitHandle clock 100 drainHandle
  peer.sendReply inbox "answer-c12".toUTF8
  let _ ← awaitS3Entry clock peer s!"MSG sent {inbox} answer-c12"
  let requestRes? ← awaitHandle clock 2000 requestHandle
  let drainRes? ← awaitHandle clock 2000 drainHandle
  let eofDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
  let eof? ← awaitPeerLog clock peer.events
    (fun entries => entries.contains "EOF observed") eofDeadline
  pure
    [ { name := "c12-waits-for-request",
        holds := pending?.isNone && answeredAs inbox "answer-c12" requestRes? &&
          unitOk drainRes? && eof?.isSome,
        detail := s!"100 ms after the drain PONG with the request still held, drain \
returned {renderUnit pending?}; the request returned {renderRequest requestRes?}; drain \
then returned {renderUnit drainRes?}; peer end observed: {eof?.isSome}" } ]

/-- The PONG-gate run: with no request, hold the drain PONG and require drain to
stay pending until it is released. -/
private def c12PongGateBody {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : NatsTransportLeanInTest.ClientPeers.S3Peer)
    (config : Nats.Transport.LeanIn.Connection.Config) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let client ← startClient executor config
  let drainHandle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Connection.drain client 300))
  let _ ← awaitPing clock peer 1
  sleepMs clock 100
  let pending? ← awaitHandle clock 100 drainHandle
  peer.sendPong 1
  let _ ← awaitS3Entry clock peer "PONG sent 1"
  let drainRes? ← awaitHandle clock 2000 drainHandle
  let eofDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
  let eof? ← awaitPeerLog clock peer.events
    (fun entries => entries.contains "EOF observed") eofDeadline
  pure
    [ { name := "c12-waits-for-pong",
        holds := pending?.isNone && unitOk drainRes? && eof?.isSome,
        detail := s!"with no request and the drain PONG held, drain returned \
{renderUnit pending?}; after the PONG it returned {renderUnit drainRes?}; peer end \
observed: {eof?.isSome}" } ]

/-- The deadline run: hold reply and PONG through a 250 ms pre-deadline
observation, then require the 300 ms deadline to close cleanly. -/
private def c12DeadlineBody {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : NatsTransportLeanInTest.ClientPeers.S3Peer)
    (config : Nats.Transport.LeanIn.Connection.Config) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let client ← startClient executor config
  let requestHandle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Client.request client
      "l2.s3.c12.service" "c12-req".toUTF8 (some 3000)))
  let (inbox, _) ← awaitRequest clock peer "c12-req"
  let started ← liftIOAsync IO.monoMsNow
  let drainHandle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Connection.drain client 300))
  let _ ← awaitPing clock peer 1
  let now ← liftIOAsync IO.monoMsNow
  if now < started + 250 then
    sleepMs clock (started + 250 - now)
  else
    pure ()
  let beforeDeadline? ← awaitHandle clock 1 drainHandle
  let now' ← liftIOAsync IO.monoMsNow
  let allowed := if now' < started + 550 then started + 550 - now' else 1
  let drainRes? ← awaitHandle clock allowed drainHandle
  let endedAt ← liftIOAsync IO.monoMsNow
  let elapsed := endedAt - started
  let requestRes? ← awaitHandle clock 1000 requestHandle
  if drainRes?.isNone then
    peer.sendReply inbox "answer-c12".toUTF8
    peer.sendPong 1
    let _ ← awaitHandle clock 2000 drainHandle
    pure ()
  else
    pure ()
  let eofDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
  let eof? ← awaitPeerLog clock peer.events
    (fun entries => entries.contains "EOF observed") eofDeadline
  pure
    [ { name := "c12-deadline-closes-cleanly",
        holds := beforeDeadline?.isNone && unitOk drainRes? &&
          elapsed >= 300 && elapsed <= 550 && requestClosedCleanly requestRes? &&
          eof?.isSome,
        detail := s!"before the 300 ms deadline drain returned \
{renderUnit beforeDeadline?}; at {elapsed} ms it returned {renderUnit drainRes?}; the \
request returned {renderRequest requestRes?}; peer end observed: {eof?.isSome}" } ]

/-- The phase run: while draining, close is refused with the phase and sends no
second drain PING; releasing the original gates still completes the drain. -/
private def c12PhaseBody {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : NatsTransportLeanInTest.ClientPeers.S3Peer)
    (config : Nats.Transport.LeanIn.Connection.Config) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let client ← startClient executor config
  let requestHandle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Client.request client
      "l2.s3.c12.service" "c12-req".toUTF8 (some 3000)))
  let (inbox, _) ← awaitRequest clock peer "c12-req"
  let drainHandle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Connection.drain client 300))
  let _ ← awaitPing clock peer 1
  let closeHandle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Connection.close client))
  let closeRes? ← awaitHandle clock 500 closeHandle
  let entriesAtClose ← liftIOAsync peer.events
  let pingsAtClose := s3LaterPingCount entriesAtClose
  peer.sendReply inbox "answer-c12".toUTF8
  peer.sendPong 1
  let drainRes? ← awaitHandle clock 2000 drainHandle
  let requestRes? ← awaitHandle clock 2000 requestHandle
  let eofDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
  let eof? ← awaitPeerLog clock peer.events
    (fun entries => entries.contains "EOF observed") eofDeadline
  pure
    [ { name := "c12-close-while-draining-refused",
        holds := phaseDrainingRefusal closeRes? && pingsAtClose == 1 &&
          unitOk drainRes? && answeredAs inbox "answer-c12" requestRes? &&
          eof?.isSome,
        detail := s!"close during drain returned {renderUnit closeRes?}; the peer had \
parsed {pingsAtClose} later PING(s); the released gates gave drain {renderUnit drainRes?} \
and the request {renderRequest requestRes?}; peer end observed: {eof?.isSome}" } ]

/-- Run the four drain runs, each on its own peer and executor. -/
private def scenarioC12 : IO (List Relation) := do
  let requestGate ← runS3 "C12/request-gate" c12RequestGateBody
  let pongGate ← runS3 "C12/pong-gate" c12PongGateBody
  let deadline ← runS3 "C12/deadline" c12DeadlineBody
  let phase ← runS3 "C12/phase" c12PhaseBody
  pure (requestGate ++ pongGate ++ deadline ++ phase)

/-! ## `C13` — explicit close is abrupt -/

/-- The `C13` body: park a subscription read, close while the peer is silent,
and require a prompt close, the subscription's end, peer EOF and no drain PING. -/
private def c13Body {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : NatsTransportLeanInTest.ClientPeers.S3Peer)
    (config : Nats.Transport.LeanIn.Connection.Config) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let client ← startClient executor config
  let subscription ← subscribeClient client "l2.s3.c13.subject"
  let nextHandle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Subscription.next subscription))
  let _ ← awaitS3Entry clock peer "SUB l2.s3.c13.subject s1"
  let entriesBefore ← liftIOAsync peer.events
  let pingsBefore := s3PingCount entriesBefore
  let (closeRes?, closeHandle) ←
    withCloseTestMode "inject-extra-ping-before-close" do
      let handle ← Task.MonadAsync.spawn
        (captureClient (Nats.Transport.LeanIn.Connection.close client))
      let result ← awaitHandle clock 500 handle
      pure (result, handle)
  let nextRes? ← awaitHandle clock 1000 nextHandle
  match closeRes? with
  | none => do
    let pingDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
    let _ ← awaitPeerLog clock peer.events
      (fun entries => s3LaterPingCount entries >= 1) pingDeadline
    peer.sendPong 1
    let _ ← awaitHandle clock 2000 closeHandle
    pure ()
  | some _ => pure ()
  let eofDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
  let eof? ← awaitPeerLog clock peer.events
    (fun entries => entries.contains "EOF observed") eofDeadline
  let entriesAfter ← liftIOAsync peer.events
  let pingsAfter := s3PingCount entriesAfter
  pure
    [ { name := "c13-startup-ping-detector-control",
        holds := pingsBefore == 1,
        detail := s!"the same s3PingCount detector counted {pingsBefore} startup/PING \
event(s) before close" },
      { name := "c13-close-is-abrupt",
        holds := unitOk closeRes? && endedNext nextRes? && eof?.isSome &&
          pingsBefore == 1 && pingsAfter == pingsBefore,
        detail := s!"close returned {renderUnit closeRes?}; the parked subscription \
returned {renderNext nextRes?}; the peer parsed {pingsBefore} PING(s) including startup \
before close and {pingsAfter} after; peer end observed: {eof?.isSome}" } ]

/-- Run `C13` against its controlled lifecycle peer. -/
private def scenarioC13 : IO (List Relation) := runS3 "C13" c13Body

/-! ## The S4 typed-failure contracts

C15–C18 observe a distinct public result at the client boundary: a refused
connection, a failed established read or write, a truncated direct-TLS stream, a
TLS establishment failure, a malformed server frame, and a refused command that
must not reach the wire. Each scenario uses controlled loopback peers and, for
the TLS cases, temporary certificates and the pinned `openssl s_server` child. -/

/-- One bounded detailed-terminal observation. -/
private abbrev DetailedOutcome :=
  Except IO.Error
    (Except Nats.Transport.LeanIn.ConnectionError
      (Option Nats.Transport.LeanIn.ConnectionError))

/-- Await the detailed terminal result under a bound. -/
private def detailedWithin (clock : Runtime.Clock) (milliseconds : Nat)
    (connection : Nats.Transport.LeanIn.Connection) :
    Task.EAsync IO.Error (Option DetailedOutcome) := do
  let handle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Connection.waitClosedDetailed connection))
  awaitHandle clock milliseconds handle

/-- Start one public publish and await its result under a bound. -/
private def publishWithin (clock : Runtime.Clock) (milliseconds : Nat)
    (client : Nats.Transport.LeanIn.Client) (subject : String) (payload : ByteArray) :
    Task.EAsync IO.Error (Option UnitOutcome) := do
  let handle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Client.publish client subject payload))
  awaitHandle clock milliseconds handle

/-- Render one bounded detailed-terminal observation. -/
private def renderDetailed : Option DetailedOutcome → String
  | none => "the bounded terminal wait expired"
  | some (.error error) => s!"the terminal wait raised {error}"
  | some (.ok (.error error)) => s!"the terminal wait failed: {error.message}"
  | some (.ok (.ok none)) => "the client ended cleanly"
  | some (.ok (.ok (some error))) => s!"the client ended with {error.message}"

/-- Whether the detailed result carries the named typed failure. -/
private def detailedMatches
    (test : Nats.Transport.LeanIn.ConnectionError → Bool) :
    Option DetailedOutcome → Bool
  | some (.ok (.ok (some error))) => test error
  | _ => false

/-- Whether the detailed result is the established transport read failure. -/
private def detailedTransportIo : Option DetailedOutcome → Bool :=
  detailedMatches fun
    | .transport (.transport (.io _)) => true
    | _ => false

/-- Whether the detailed result is the peer's end of stream. -/
private def detailedPeerClosed : Option DetailedOutcome → Bool :=
  detailedMatches fun
    | .peerClosed => true
    | _ => false

/-- Whether the detailed result is a clean end. -/
private def detailedClean : Option DetailedOutcome → Bool
  | some (.ok (.ok none)) => true
  | _ => false

/-- Whether one flush returned the session's typed protocol terminal. -/
private def unitProtocolFailed : Option UnitOutcome → Bool
  | some (.ok (.error (.protocol _))) => true
  | _ => false

/-- Whether the detailed terminal result carries a protocol cause. -/
private def detailedProtocol : Option DetailedOutcome → Bool :=
  detailedMatches fun
    | .protocol _ => true
    | _ => false

/-! ## `C11` — an acknowledged flush survives a terminal frame in one feed

The same-feed case starts two flushes whose `PONG`s the peer withholds, then has
the peer send one thirteen-byte `PONG\r\nBOGUS\r\n` batch. The first `PONG`
answers the first flush and the malformed frame ends the session; the first
flush's own acknowledgement must still be the result it observes. The
test-only `NATS_LEANIN_C11_TEST_MODE=batch-pong-terminal` seam gives that exact
batch to one `Session.feed` and prints its marker on standard error. -/

/-- `c11-acknowledged-flush-survives-terminal`: one feed carries the `PONG` for
the first flush and the malformed frame that ends the session; the first flush
succeeds while the second and the terminal wait report the protocol cause. -/
private def c11AcknowledgedFlushSurvivesTerminal : IO (List Relation) :=
  runS3 "C11/acknowledged-flush" fun executor peer config => do
    let hooks ← liftIOAsync Runtime.Hooks.new
    let clock := Runtime.Clock.live hooks
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let client ← startClient executor config
    let _ ← awaitS3Entry clock peer "startup PONG sent"
    withC11Mode "batch-pong-terminal" do
      let firstHandle ← Task.MonadAsync.spawn
        (captureClient (Nats.Transport.LeanIn.Connection.flush client 5000))
      let _ ← awaitPing clock peer 1
      let secondHandle ← Task.MonadAsync.spawn
        (captureClient (Nats.Transport.LeanIn.Connection.flush client 5000))
      let _ ← awaitPing clock peer 2
      let firstEarly? ← awaitHandle clock 100 firstHandle
      let secondEarly? ← awaitHandle clock 100 secondHandle
      unless firstEarly?.isNone && secondEarly?.isNone do
        throw (IO.userError
          "C11/acknowledged-flush: a flush settled while both PONGs were withheld")
      peer.sendBatchTerminal
      let _ ← awaitS3Entry clock peer "batch PONG+BOGUS sent 13"
      let firstResult? ← awaitHandle clock 1000 firstHandle
      let secondResult? ← awaitHandle clock 1000 secondHandle
      let detailed? ← detailedWithin clock 5000 client
      pure
        [ { name := "c11-acknowledged-flush-survives-terminal",
            holds := unitOk firstResult? && unitProtocolFailed secondResult? &&
              detailedProtocol detailed?,
            detail := s!"the acknowledged flush returned {renderUnit firstResult?}; the \
unacknowledged flush returned {renderUnit secondResult?}; the terminal wait returned \
{renderDetailed detailed?}" } ]

/-- Whether one public close or drain returned the seam's fixed typed
transport failure, the exact error a real release is reported with. -/
private def typedInjectedClose : Option UnitOutcome → Bool
  | some (.ok (.error (.transport (.transport (.io message))))) =>
    message == "test-injected Channel.close failure"
  | _ => false

/-- Whether one public drain returned the seam's fixed drain-effect failure. -/
private def typedInjectedDrain : Option UnitOutcome → Bool
  | some (.ok (.error (.transport (.transport (.io message))))) =>
    message == "test-injected drain effect failure"
  | _ => false

/-- Whether the detailed terminal result carries the fixed drain-effect cause. -/
private def detailedDrainEffect : Option DetailedOutcome → Bool :=
  detailedMatches fun
    | .transport (.transport (.io message)) =>
      message == "test-injected drain effect failure"
    | _ => false

/-- The protocol reason a detailed result carries, when it carries one. -/
private def protocolReasonOf : Option DetailedOutcome → Option String
  | some (.ok (.ok (some (.protocol reason)))) => some reason
  | _ => none

/-- The `unread=` numbers a peer log carries. -/
private def unreadValues (entries : List String) : List Nat :=
  entries.filterMap fun entry =>
    match entry.splitOn "unread=" with
    | _ :: rest :: _ => rest.toNat?
    | _ => none

/-- The index of the first exact entry in an ordered event log. -/
private def eventIndex (entries : List String) (name : String) : Option Nat :=
  (entries.zipIdx.find? (fun (entry, _) => entry == name)).map (fun (_, index) => index)

/-! ## `C13` with a failed channel release

The close-result seam reports a typed `Channel.close` failure after the real
release succeeded. The C13 case requires the initiating close to return that
typed failure while the first clean terminal result, the subscription's end,
the peer's EOF and the startup `PING` count stay unchanged. -/

/-- `c13-close-failure-reported`: an abrupt close reports the seam's typed
transport failure, and the parked reader, peer end, first clean terminal result
and unchanged startup `PING` count are the controls around it. -/
private def c13CloseFailureReported : IO (List Relation) :=
  runS3 "C13/close-failure" fun executor peer config => do
    let hooks ← liftIOAsync Runtime.Hooks.new
    let clock := Runtime.Clock.live hooks
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let client ← startClient executor config
    let subscription ← subscribeClient client "l2.s3.c13.cleanup.subject"
    let nextHandle ← Task.MonadAsync.spawn
      (captureClient (Nats.Transport.LeanIn.Subscription.next subscription))
    let _ ← awaitS3Entry clock peer "SUB l2.s3.c13.cleanup.subject s1"
    let entriesBefore ← liftIOAsync peer.events
    let pingsBefore := s3PingCount entriesBefore
    let closeRes? ← withCloseTestMode "inject-after-release" do
      let handle ← Task.MonadAsync.spawn
        (captureClient (Nats.Transport.LeanIn.Connection.close client))
      awaitHandle clock 5000 handle
    let nextRes? ← awaitHandle clock 5000 nextHandle
    let detailed? ← detailedWithin clock 5000 client
    let entriesAfter ← liftIOAsync peer.events
    let pingsAfter := s3PingCount entriesAfter
    let eofDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
    let eof? ← awaitPeerLog clock peer.events
      (fun entries => entries.contains "EOF observed") eofDeadline
    pure
      [ { name := "c13-close-failure-ping-detector-control",
          holds := pingsBefore == 1,
          detail := s!"the same s3PingCount detector counted {pingsBefore} startup/PING \
event(s) before close" },
        { name := "c13-close-failure-reported",
          holds := typedInjectedClose closeRes? && endedNext nextRes? &&
            eof?.isSome && detailedClean detailed? && pingsBefore == 1 &&
            pingsAfter == pingsBefore,
          detail := s!"close returned {renderUnit closeRes?}; the parked subscription \
returned {renderNext nextRes?}; {renderDetailed detailed?}; the peer parsed {pingsBefore} \
PING(s) including startup before close and {pingsAfter} after; peer end observed: \
{eof?.isSome}" } ]

/-- `c15-connect-refusal`: a closed loopback port is refused as `.connect`, while
a healthy controlled TCP start in the same run succeeds. -/
private def c15ConnectRefusal : IO (List Relation) := do
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome ← runOnOwnerLoop "C15/connect-refusal" executor
    -- The reserved closed port and the healthy peer's listener are both bound on
    -- this one owning loop; the reservation's own close is retired by the
    -- helper before the peer binds.
    (do
      let refusedPort ← NatsTransportLeanInTest.ClientPeers.reserveClosedLoopbackPort
      let peer ← NatsTransportLeanInTest.ClientPeers.S3Peer.start
      pure (peer, refusedPort))
    (fun executor (peer, refusedPort) => do
      let hooks ← liftIOAsync Runtime.Hooks.new
      let _ ← Task.MonadAsync.spawn (peer.serve hooks)
      let refused ← attempt executor
        { endpoint := .tcp "127.0.0.1" refusedPort 65536, connectTimeoutMs := 5000 }
      let healthy ← attempt executor
        { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000 }
      pure (refused, healthy))
  match outcome with
  | (_, .error error) => throw (IO.userError s!"C15/connect-refusal: {error}")
  | (_, .ok (refused, healthy)) =>
    pure
      [ { name := "c15-connect-refusal",
          holds := match refused with
            | .error (.connect (.connect _)) => true
            | _ => false,
          detail := renderAttempt refused },
        { name := "c15-connect-control", holds := healthy.isOk,
          detail := renderAttempt healthy } ]

private def c15ReadResetBody {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : NatsTransportLeanInTest.ClientPeers.ResetPeer) :
    Task.EAsync IO.Error (List Relation) := do
    let hooks ← liftIOAsync Runtime.Hooks.new
    let clock := Runtime.Clock.live hooks
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let client ← startClient executor
      { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000,
        allowReconnect := false }
    publishClient client "l2.s4.c15.read.control" "control".toUTF8
    let payload := ByteArray.mk (Array.replicate (1024 * 1024) (120 : UInt8))
    let handle ← Task.MonadAsync.spawn
      (captureClient (Nats.Transport.LeanIn.Client.publish client "l2.s4.c15.read" payload))
    match ← awaitHandle clock 5000 handle with
    | none =>
      throw (IO.userError "C15/read-reset: the 1 MiB publish did not complete")
    | some (.error error) =>
      throw (IO.userError s!"C15/read-reset: the publish raised {error}")
    | some (.ok (.error error)) =>
      throw (IO.userError s!"C15/read-reset: the publish failed: {error.message}")
    | some (.ok (.ok ())) => pure ()
    peer.release
    let deadline ← liftIOAsync (do return (← clock.now) + 5000000000)
    match ← awaitPeerLog clock peer.events
        (fun entries =>
          (unreadValues entries).any (fun value => value > 0) &&
            entries.contains "close completed") deadline with
    | none =>
      throw (IO.userError
        "C15/read-reset: the peer recorded no positive unread remainder and successful close")
    | some entries =>
      unless (unreadValues entries).any (fun value => value > 0) do
        throw (IO.userError "C15/read-reset: the peer recorded no positive unread remainder")
      let detailed? ← detailedWithin clock 5000 client
      pure
        [ { name := "c15-read-reset", holds := detailedTransportIo detailed?,
            detail := s!"the peer recorded unread remainders {repr (unreadValues entries)}; \
{renderDetailed detailed?}" } ]

/-- `c15-read-reset`: a 1 MiB publish leaves a bounded prefix read and a positive
unread remainder in the peer, which then closes the accepted connection without
a shutdown; the terminal read is `.transport (.transport (.io _))`. -/
private def c15ReadReset : IO (List Relation) := do
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome ← runOnOwnerLoop "C15/read-reset" executor
    (NatsTransportLeanInTest.ClientPeers.ResetPeer.start
      "l2.s4.c15.read" (NatsTransportLeanInTest.ClientPeers.s4Info 33554432))
    c15ReadResetBody
  match outcome with
  | (_, .error error) => throw (IO.userError s!"C15/read-reset: {error}")
  | (_, .ok relations) => pure relations

private def c15WriteResetBody {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : NatsTransportLeanInTest.ClientPeers.ResetPeer) :
    Task.EAsync IO.Error (List Relation) := do
    let hooks ← liftIOAsync Runtime.Hooks.new
    let clock := Runtime.Clock.live hooks
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let client ← startClient executor
      { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000 }
    publishClient client "l2.s4.c15.write.control" "control".toUTF8
    let payload := ByteArray.mk (Array.replicate (16 * 1024 * 1024) (120 : UInt8))
    let handle ← Task.MonadAsync.spawn
      (captureClient (Nats.Transport.LeanIn.Client.publish client "l2.s4.c15.write" payload))
    sleepMs clock 100
    match ← awaitHandle clock 100 handle with
    | some _ =>
      throw (IO.userError
        "C15/write-reset: the 16 MiB publish completed before the peer reset")
    | none => pure ()
    let deadline ← liftIOAsync (do return (← clock.now) + 5000000000)
    match ← awaitPeerLog clock peer.events
        (fun entries => (unreadValues entries).any (fun value => value > 0)) deadline with
    | none =>
      throw (IO.userError "C15/write-reset: the peer recorded no positive unread remainder")
    | some _ => pure ()
    peer.release
    let result? ← awaitHandle clock 5000 handle
    pure
      [ { name := "c15-write-reset",
          holds := match result? with
            | some (.ok (.error (.transport (.transport (.io _))))) => true
            | _ => false,
          detail := renderUnit result? } ]

/-- `c15-write-reset`: a bounded 16 MiB publish is observed pending, the peer
leaves a positive unread remainder and closes without a shutdown, and the
public publish returns `.transport (.transport (.io _))`. -/
private def c15WriteReset : IO (List Relation) := do
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome ← runOnOwnerLoop "C15/write-reset" executor
    (NatsTransportLeanInTest.ClientPeers.ResetPeer.start
      "l2.s4.c15.write" (NatsTransportLeanInTest.ClientPeers.s4Info 33554432))
    c15WriteResetBody
  match outcome with
  | (_, .error error) => throw (IO.userError s!"C15/write-reset: {error}")
  | (_, .ok relations) => pure relations

/-- `c15-tls-truncation`: a direct-TLS peer closes the accepted front socket
without `close_notify` after the public start succeeded, and the terminal read
is `.transport (.transport (.io _))`. -/
private def c15TlsTruncation : IO (List Relation) := do
  IO.FS.withTempDir fun directory => do
    match ← generateCertificate directory with
    | none =>
      throw (IO.userError "openssl could not create the TLS truncation certificate")
    | some (cert, key) =>
      let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
      let outcome ← runOnOwnerLoop "C15/tls-truncation" executor
        (NatsTransportLeanInTest.ClientPeers.TlsPeer.start cert key
          (NatsTransportLeanInTest.ClientPeers.s4Info 33554432))
        (fun executor peer => do
          let hooks ← liftIOAsync Runtime.Hooks.new
          let clock := Runtime.Clock.live hooks
          let _ ← Task.MonadAsync.spawn (peer.serve hooks clock)
          let _ ← Task.MonadAsync.spawn (peer.watchTruncate)
          let client ← startClient executor
            { endpoint := .tls "127.0.0.1" peer.port { caFile := some cert } 65536,
              connectTimeoutMs := 5000, allowReconnect := false }
          peer.truncateNow
          let deadline ← liftIOAsync (do return (← clock.now) + 5000000000)
          match ← awaitPeerLog clock peer.events
              (fun entries => entries.contains "front closed") deadline with
          | none =>
            throw (IO.userError
              "C15/tls-truncation: the peer did not close the front socket")
          | some _ => pure ()
          let detailed? ← detailedWithin clock 5000 client
          pure
            [ { name := "c15-tls-truncation", holds := detailedTransportIo detailed?,
                detail := renderDetailed detailed? } ])
        (fun peer => peer.shutdown)
      match outcome with
      | (_, .error error) => throw (IO.userError s!"C15/tls-truncation: {error}")
      | (_, .ok relations) => pure relations

/-! ## `C15` — a failed `Connection.startOn` releases the channel it opened

Each focused case first completes a healthy start and close on the peer, so the
peer's own `EOF observed` detector fires once for a released channel, then
drives one failure after `Channel.connect` returned. The typed error must
survive, and the failed start's release must be observed once: as a second
`EOF observed` for a natural start failure, or as the named `ECONNRESET` read
error for the post-open seam, whose connection never read its greeting. -/

/-- Count the peer's client-end detector entries. -/
private def eofCount (entries : List String) : Nat :=
  (entries.filter (fun entry => entry == "EOF observed")).length

/-- The peer's ordered entries after its `accepted <index>` marker. -/
private def entriesAfterAccept (index : Nat) (entries : List String) : List String :=
  (entries.dropWhile (fun entry => entry != s!"accepted {index}")).drop 1

/-- Whether a peer entry is its recorded `Runtime.Conn.recv` failure. -/
private def readErrorEntry (entry : String) : Bool :=
  entry.startsWith "read error "

/-- Whether a recorded read error carries libuv's `ECONNRESET` name. -/
private def resetReadErrorEntry (entry : String) : Bool :=
  readErrorEntry entry && (entry.splitOn "ECONNRESET").length > 1

/-- Count the peer's parsed startup `PING`s. -/
private def startupPings (entries : List String) : Nat :=
  (entries.filter (fun entry => entry == "PING parsed")).length

/-- The typed result of a start that must fail; a client that unexpectedly
started is closed so the fixture leaves no socket behind. -/
private def startMustFail {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (config : Nats.Transport.LeanIn.Connection.Config) :
    Task.EAsync IO.Error (Except Nats.Transport.LeanIn.ConnectionError Unit) := do
  match ← captureClient (Nats.Transport.LeanIn.Connection.startOn executor config) with
  | .error error => pure (.error error)
  | .ok connection => do
    let _ ← captureClient (Nats.Transport.LeanIn.Connection.close connection)
    pure (.ok ())

/-- Wait for the peer's client-end count to reach `count`, or report the
deadline without raising so a missing second end stays an assertion. -/
private def awaitEofCount (clock : Runtime.Clock) (events : IO (List String))
    (count : Nat) : Task.EAsync IO.Error (Option (List String)) := do
  let deadline ← liftIOAsync (do return (← clock.now) + 5000000000)
  awaitPeerLog clock events (fun entries => eofCount entries >= count) deadline

/-- Wait for the peer's accepted-connection count to reach `count`, or report
the deadline without raising so a missing accept stays a setup check. -/
private def awaitAcceptedCount (clock : Runtime.Clock) (events : IO (List String))
    (count : Nat) : Task.EAsync IO.Error (Option (List String)) := do
  let deadline ← liftIOAsync (do return (← clock.now) + 5000000000)
  awaitPeerLog clock events
    (fun entries => entries.contains s!"accepted {count}") deadline

/-- Wait for the peer's connection `index` to record its connection-release
event: either the typed `ECONNRESET` read error (an abortive close) or the
graceful `EOF observed` end. The exact close semantics belong to the runtime,
not the client contract, so both are accepted; the caller still rejects any
other read error. -/
private def awaitReleaseEvent (clock : Runtime.Clock) (events : IO (List String))
    (index : Nat) : Task.EAsync IO.Error (Option (List String)) := do
  let deadline ← liftIOAsync (do return (← clock.now) + 5000000000)
  awaitPeerLog clock events
    (fun entries => (entriesAfterAccept index entries).any
      (fun entry => resetReadErrorEntry entry || entry == "EOF observed"))
    deadline

/-- Require the healthy control's same-detector end before the failing start. -/
private def requireControlEof (tag : String) (clock : Runtime.Clock)
    (events : IO (List String)) : Task.EAsync IO.Error Unit := do
  match ← awaitEofCount clock events 1 with
  | some _ => pure ()
  | none => throw (IO.userError s!"{tag}: the healthy control's EOF was not observed")

private def c15StartPostOpenErrorBody {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : NatsTransportLeanInTest.ClientPeers.ProtocolPeerView) :
    Task.EAsync IO.Error (List Relation) := do
    let hooks ← liftIOAsync Runtime.Hooks.new
    let clock := Runtime.Clock.live hooks
    let config : Nats.Transport.LeanIn.Connection.Config :=
      { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000 }
    let control ← attempt executor config
    unless control.isOk do
      throw (IO.userError s!"C15/start-post-open: the control start was \
{renderAttempt control}")
    match ← awaitAcceptedCount clock peer.log.read 1 with
    | some _ => pure ()
    | none =>
      throw (IO.userError
        "C15/start-post-open: the peer did not accept the control start")
    requireControlEof "C15/start-post-open" clock peer.log.read
    let failed ← withStartTestMode "fail-after-channel-open" (startMustFail executor config)
    let errorHolds := match failed with
      | .error (.protocol reason) => reason == "test-injected post-open start failure"
      | _ => false
    match ← awaitAcceptedCount clock peer.log.read 2 with
    | some _ => pure ()
    | none =>
      throw (IO.userError
        "C15/start-post-open: the peer did not accept the failing start")
    let observed? ← awaitReleaseEvent clock peer.log.read 2
    let entries ← match observed? with
      | some entries => pure entries
      | none => liftIOAsync peer.log.read
    let secondConnection := entriesAfterAccept 2 entries
    let unexpected := secondConnection.filter
      (fun entry => readErrorEntry entry && !resetReadErrorEntry entry)
    unless unexpected.isEmpty do
      throw (IO.userError
        s!"C15/start-post-open: the failing connection ended with an unexpected \
read error: {repr unexpected}")
    let resetSeen := secondConnection.any resetReadErrorEntry
    let eofSeen := secondConnection.contains "EOF observed"
    pure
      [ { name := "c15-start-post-open-error-preserved", holds := errorHolds,
          detail := renderAttempt failed },
        { name := "c15-start-post-open-channel-released",
          holds := resetSeen || eofSeen,
          detail := s!"the failed start's connection-2 entries were \
{repr secondConnection}" } ]

/-- `c15-start-post-open-error`: the test-only post-open seam throws the fixed
protocol failure after the channel opened; the typed error survives and the
peer observes the failed start's release on its second connection, either as
the typed `ECONNRESET` read error (an abortive close) or as the graceful
`EOF observed` end. The exact close semantics are the runtime's, so both are
accepted. -/
private def c15StartPostOpenError : IO (List Relation) := do
  let peerExecutor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let clientExecutor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome ← runWithPeerLoop "C15/start-post-open" peerExecutor clientExecutor
    NatsTransportLeanInTest.ClientPeers.ProtocolPeer.start
    (fun peer hooks stop => peer.serveUntil hooks stop)
    (fun peer => peer.view)
    c15StartPostOpenErrorBody
  match outcome with
  | .error error => do
    logDiagnostic s!"C15/start-post-open: {error}"
    throw error
  | .ok relations => pure relations

private def c15StartTcpGreetingErrorBody {cap : Nat}
    (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : NatsTransportLeanInTest.ClientPeers.StartErrorPeer) :
    Task.EAsync IO.Error (List Relation) := do
    let hooks ← liftIOAsync Runtime.Hooks.new
    let clock := Runtime.Clock.live hooks
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let config : Nats.Transport.LeanIn.Connection.Config :=
      { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000 }
    let control ← attempt executor config
    unless control.isOk do
      throw (IO.userError s!"C15/start-tcp-greeting: the control start was \
{renderAttempt control}")
    requireControlEof "C15/start-tcp-greeting" clock peer.events
    let failed ← startMustFail executor config
    let errorHolds := match failed with
      | .error .peerClosed => true
      | _ => false
    let deadline ← liftIOAsync (do return (← clock.now) + 5000000000)
    match ← awaitPeerLog clock peer.events
        (fun entries => entries.contains "accepted 2" &&
          entries.contains "FIN completed" && entries.contains "recv armed") deadline with
    | none =>
      throw (IO.userError
        "C15/start-tcp-greeting: the failure connection did not half-close and arm its read")
    | some _ => pure ()
    let (released, eofSeen) ← match ← awaitEofCount clock peer.events 2 with
      | some entries => pure (decide (eofCount entries >= 2), eofCount entries)
      | none => do
        let entries ← liftIOAsync peer.events
        pure (false, eofCount entries)
    pure
      [ { name := "c15-start-tcp-greeting-error-preserved", holds := errorHolds,
          detail := renderAttempt failed },
        { name := "c15-start-tcp-greeting-channel-released", holds := released,
          detail := s!"the peer's client-end count after the failed start was {eofSeen}" } ]

/-- `c15-start-tcp-greeting-error`: the peer accepts the failure connection and
half-closes its write side before `INFO`; the start reports the peer's end and
releases its channel. -/
private def c15StartTcpGreetingError : IO (List Relation) := do
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome ← runOnOwnerLoop "C15/start-tcp-greeting" executor
    (NatsTransportLeanInTest.ClientPeers.StartErrorPeer.start .greetingEof)
    c15StartTcpGreetingErrorBody
  match outcome with
  | (_, .error error) => throw (IO.userError s!"C15/start-tcp-greeting: {error}")
  | (_, .ok relations) => pure relations

private def c15StartTcpPongErrorBody {cap : Nat}
    (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : NatsTransportLeanInTest.ClientPeers.StartErrorPeer) :
    Task.EAsync IO.Error (List Relation) := do
    let hooks ← liftIOAsync Runtime.Hooks.new
    let clock := Runtime.Clock.live hooks
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let config : Nats.Transport.LeanIn.Connection.Config :=
      { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000 }
    let control ← attempt executor config
    unless control.isOk do
      throw (IO.userError s!"C15/start-tcp-pong: the control start was \
{renderAttempt control}")
    requireControlEof "C15/start-tcp-pong" clock peer.events
    let failed ← startMustFail executor config
    let errorHolds := match failed with
      | .error .peerClosed => true
      | _ => false
    let deadline ← liftIOAsync (do return (← clock.now) + 5000000000)
    match ← awaitPeerLog clock peer.events
        (fun entries => startupPings entries >= 2 && entries.contains "FIN completed" &&
          entries.contains "recv armed") deadline with
    | none =>
      throw (IO.userError
        "C15/start-tcp-pong: the failure connection did not parse the PING and half-close")
    | some _ => pure ()
    let (released, eofSeen) ← match ← awaitEofCount clock peer.events 2 with
      | some entries => pure (decide (eofCount entries >= 2), eofCount entries)
      | none => do
        let entries ← liftIOAsync peer.events
        pure (false, eofCount entries)
    pure
      [ { name := "c15-start-tcp-pong-error-preserved", holds := errorHolds,
          detail := renderAttempt failed },
        { name := "c15-start-tcp-pong-channel-released", holds := released,
          detail := s!"the peer's client-end count after the failed start was {eofSeen}" } ]

/-- `c15-start-tcp-pong-error`: the peer sends `INFO`, parses `CONNECT` and the
startup `PING`, then half-closes without answering the `PING` while keeping its
read armed; the start reports the peer's end and releases its channel. -/
private def c15StartTcpPongError : IO (List Relation) := do
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome ← runOnOwnerLoop "C15/start-tcp-pong" executor
    (NatsTransportLeanInTest.ClientPeers.StartErrorPeer.start .withholdStartupPong)
    c15StartTcpPongErrorBody
  match outcome with
  | (_, .error error) => throw (IO.userError s!"C15/start-tcp-pong: {error}")
  | (_, .ok relations) => pure relations

/-- `c15-start-tls-pong-error`: the trusted direct-TLS peer completes TLS,
parses `CONNECT` and the startup `PING`, then half-closes the raw TCP write side
without `close_notify` while continuing to read; the start reports the truncated
transport and releases its channel. -/
private def c15StartTlsPongError : IO (List Relation) := do
  IO.FS.withTempDir fun directory => do
    match ← generateCertificate directory with
    | none =>
      throw (IO.userError "openssl could not create the TLS start-error certificate")
    | some (cert, key) =>
      let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
      let outcome ← runOnOwnerLoop "C15/start-tls-pong" executor
        (NatsTransportLeanInTest.ClientPeers.TlsPeer.startForStartError
          cert key (NatsTransportLeanInTest.ClientPeers.s4Info 33554432))
        (fun executor peer => do
          let hooks ← liftIOAsync Runtime.Hooks.new
          let clock := Runtime.Clock.live hooks
          let _ ← Task.MonadAsync.spawn (peer.serve hooks clock)
          let config : Nats.Transport.LeanIn.Connection.Config :=
            { endpoint := .tls "127.0.0.1" peer.port { caFile := some cert } 65536,
              connectTimeoutMs := 5000 }
          let control ← attempt executor config
          unless control.isOk do
            throw (IO.userError s!"C15/start-tls-pong: the control start was \
{renderAttempt control}")
          requireControlEof "C15/start-tls-pong" clock peer.events
          let failed ← startMustFail executor config
          let errorHolds := match failed with
            | .error (.transport (.transport (.io _))) => true
            | _ => false
          let deadline ← liftIOAsync (do return (← clock.now) + 5000000000)
          match ← awaitPeerLog clock peer.events
              (fun entries => startupPings entries >= 2 &&
                entries.contains "TLS complete" && entries.contains "FIN completed" &&
                entries.contains "recv armed") deadline with
          | none =>
            throw (IO.userError
              "C15/start-tls-pong: the failure connection did not parse the PING and \
half-close")
          | some _ => pure ()
          let (released, eofSeen) ← match ← awaitEofCount clock peer.events 2 with
            | some entries => pure (decide (eofCount entries >= 2), eofCount entries)
            | none => do
              let entries ← liftIOAsync peer.events
              pure (false, eofCount entries)
          pure
            [ { name := "c15-start-tls-pong-error-preserved", holds := errorHolds,
                detail := renderAttempt failed },
              { name := "c15-start-tls-pong-channel-released", holds := released,
                detail := s!"the peer's client-end count after the failed start was {eofSeen}" } ])
        (fun peer => peer.shutdown)
      match outcome with
      | (_, .error error) => throw (IO.userError s!"C15/start-tls-pong: {error}")
      | (_, .ok relations) => pure relations

/-- `c16-tls-establishment-error`: the trusted certificate completes the
handshake, while an unrelated trust anchor fails as `.tls (.connect _)` after a
valid plaintext `INFO`, with no parsed `CONNECT`, no raw plaintext `CONNECT`,
and no extra accept. -/
private def c16TlsEstablishment : IO (List Relation) := do
  IO.FS.withTempDir fun trustedDirectory => do
    match ← generateCertificate trustedDirectory with
    | none =>
      throw (IO.userError "openssl could not create the trusted certificate")
    | some (trustedCert, trustedKey) =>
      IO.FS.withTempDir fun unrelatedDirectory => do
        match ← generateCertificate unrelatedDirectory with
        | none =>
          throw (IO.userError "openssl could not create the unrelated certificate")
        | some (unrelatedCert, _) =>
          -- Pass 1: the trusted TLS peer completes the handshake and its
          -- decrypted CONNECT is observed. The pass ends and retires its
          -- listener before the next pass binds one.
          let trustedExecutor ← Sched.Executor.new LeanIn.Task.Item 1024 4
          let (trustedPeer, trustedOutcome) ←
            runOnOwnerLoop "C16/trusted-tls" trustedExecutor
              (NatsTransportLeanInTest.ClientPeers.TlsPeer.start
                trustedCert trustedKey
                (NatsTransportLeanInTest.ClientPeers.s4Info 33554432))
              (fun executor trustedPeer => do
                let hooks ← liftIOAsync Runtime.Hooks.new
                let clock := Runtime.Clock.live hooks
                let _ ← Task.MonadAsync.spawn (trustedPeer.serve hooks clock)
                let trusted ← attempt executor
                  { endpoint :=
                      .tls "127.0.0.1" trustedPeer.port { caFile := some trustedCert } 65536,
                    connectTimeoutMs := 5000 }
                let deadline ← liftIOAsync (do return (← clock.now) + 5000000000)
                let entries? ← awaitPeerLog clock trustedPeer.events
                  (fun entries => entries.contains "CONNECT parsed") deadline
                pure (trusted, entries?))
              (fun trustedPeer => trustedPeer.shutdown)
          match trustedOutcome with
          | .error error => throw (IO.userError s!"C16/trusted-tls: {error}")
          | .ok (trusted, trustedEntries?) =>
            -- Pass 2: the ordinary TCP raw-detector positive control on the same
            -- loopback endpoint, after the trusted pass retired its listener.
            let tcpExecutor ← Sched.Executor.new LeanIn.Task.Item 1024 4
            let tcpOutcome ← runOnOwnerLoop "C16/plaintext-control" tcpExecutor
              (NatsTransportLeanInTest.ClientPeers.RawConnectPeer.startAt trustedPeer.port)
              (fun executor tcpPeer => do
                let hooks ← liftIOAsync Runtime.Hooks.new
                let clock := Runtime.Clock.live hooks
                let _ ← Task.MonadAsync.spawn (tcpPeer.serve hooks)
                let control ← attempt executor
                  { endpoint := .tcp "127.0.0.1" tcpPeer.port 65536,
                    connectTimeoutMs := 5000 }
                let deadline ← liftIOAsync (do return (← clock.now) + 5000000000)
                let entries? ← awaitPeerLog clock tcpPeer.events
                  (fun entries => entries.contains "raw CONNECT" &&
                    entries.contains "CONNECT parsed") deadline
                let seen ← liftIOAsync tcpPeer.rawConnectSeen
                pure (control, seen, entries?))
            match tcpOutcome with
            | (_, .error error) =>
              throw (IO.userError s!"C16/plaintext-control: {error}")
            | (_, .ok (control, seen, entries?)) =>
              -- Pass 3: a fresh listener binds the same host and port, presents
              -- certificate A, and the caller trusts unrelated B. The
              -- direct-TLS endpoint is therefore identical to pass 1's.
              let untrustedExecutor ← Sched.Executor.new LeanIn.Task.Item 1024 4
              let untrustedOutcome ←
                runOnOwnerLoop "C16/untrusted-tls" untrustedExecutor
                  (NatsTransportLeanInTest.ClientPeers.TlsPeer.startAt
                    trustedPeer.port trustedCert trustedKey
                    (NatsTransportLeanInTest.ClientPeers.s4Info 33554432))
                  (fun executor peer => do
                    let hooks ← liftIOAsync Runtime.Hooks.new
                    let clock := Runtime.Clock.live hooks
                    let _ ← Task.MonadAsync.spawn (peer.serve hooks clock)
                    let before ← liftIOAsync peer.events
                    let beforeAccepts ← liftIOAsync peer.acceptedCount
                    let untrustedHandle ← Task.MonadAsync.spawn
                      (captureClient (Nats.Transport.LeanIn.Connection.startOn executor
                        { endpoint :=
                            .tls "127.0.0.1" peer.port { caFile := some unrelatedCert } 65536,
                          connectTimeoutMs := 5000 }))
                    let untrusted? ← awaitHandle clock 5000 untrustedHandle
                    let untrusted : Except Nats.Transport.LeanIn.ConnectionError Unit ←
                      match untrusted? with
                      | none =>
                        throw (IO.userError
                          "C16: the untrusted TLS start did not return within its bound")
                      | some (.error error) =>
                        throw (IO.userError s!"C16: the untrusted TLS start raised {error}")
                      | some (.ok (.error error)) => pure (.error error)
                      | some (.ok (.ok connection)) => do
                        let _ ← captureClient (Nats.Transport.LeanIn.Connection.close connection)
                        pure (.ok ())
                    sleepMs clock 300
                    let after ← liftIOAsync peer.events
                    let afterAccepts ← liftIOAsync peer.acceptedCount
                    let rawSeen ← liftIOAsync peer.rawConnectSeen
                    pure (untrusted, after.drop before.length, beforeAccepts,
                          afterAccepts, rawSeen))
                  (fun peer => peer.shutdown)
              match untrustedOutcome with
              | (_, .error error) => throw (IO.userError s!"C16/untrusted-tls: {error}")
              | (_, .ok (untrusted, grown, beforeAccepts, afterAccepts, rawSeen)) =>
                let rawHolds := !rawSeen && !grown.contains "raw CONNECT"
                let noConnect := !grown.contains "CONNECT parsed"
                let infoHolds := grown.contains "INFO sent"
                let acceptHolds := afterAccepts == beforeAccepts + 1
                pure
                  [ { name := "c16-trusted-control",
                      holds := trusted.isOk && trustedEntries?.isSome,
                      detail := s!"the trusted start was {renderAttempt trusted}; the peer \
recorded the trusted CONNECT: {trustedEntries?.isSome}" },
                    { name := "c16-tcp-raw-connect-control",
                      holds := control.isOk && seen && entries?.isSome,
                      detail := s!"the plain TCP control was {renderAttempt control}; the \
shared raw detector saw a plaintext CONNECT: {seen}; the peer log carried the raw \
marker: {entries?.isSome}" },
                    { name := "c16-tls-establishment-error",
                      holds := match untrusted with
                        | .error (.tls (.connect _)) => true
                        | _ => false,
                      detail := renderAttempt untrusted },
                    { name := "c16-plaintext-info", holds := infoHolds,
                      detail := s!"the untrusted connection's peer log was {repr grown}" },
                    { name := "c16-no-parsed-connect", holds := noConnect,
                      detail := s!"the untrusted connection's peer log was {repr grown}" },
                    { name := "c16-no-plaintext-connect", holds := rawHolds,
                      detail := s!"the raw-connect detector was {rawSeen}, and the grown log \
was {repr grown}" },
                    { name := "c16-no-extra-accept", holds := acceptHolds,
                      detail := s!"the peer accepted {beforeAccepts} connection(s) before the \
untrusted attempt and {afterAccepts} after it" } ]

private def c17MalformedBody {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : NatsTransportLeanInTest.ClientPeers.ProtocolPeer) :
    Task.EAsync IO.Error (List Relation) := do
    let hooks ← liftIOAsync Runtime.Hooks.new
    let clock := Runtime.Clock.live hooks
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let client ← startClient executor
      { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000 }
    let waiter ← Task.MonadAsync.spawn do
      liftIOAsync (peer.note "waiter parked")
      let result ← captureClient (Nats.Transport.LeanIn.Connection.waitClosedDetailed client)
      liftIOAsync (peer.note "waitClosed returned")
      pure result
    let parkedDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
    match ← awaitPeerLog clock peer.events
        (fun entries => entries.contains "waiter parked") parkedDeadline with
    | none => throw (IO.userError "C17: the waiter did not park")
    | some _ => pure ()
    peer.sendBogus
    let detailed? ← awaitHandle clock 5000 waiter
    let reason? := protocolReasonOf detailed?
    let prefixHolds := match reason? with
      | some reason => reason.startsWith "malformed server frame: "
      | none => false
    let deadline ← liftIOAsync (do return (← clock.now) + 5000000000)
    let eof? ← awaitPeerLog clock peer.events
      (fun entries => entries.contains "EOF observed") deadline
    let releaseHolds :=
      match eof? with
      | some entries =>
        match eventIndex entries "waitClosed returned", eventIndex entries "EOF observed" with
        | some returned, some ended => decide (returned < ended)
        | _, _ => false
      | none => false
    pure
      [ { name := "c17-malformed-protocol-terminal", holds := prefixHolds,
          detail := s!"{renderDetailed detailed?}; reason {repr reason?}" },
        { name := "c19-protocol-channel-release", holds := releaseHolds,
          detail := s!"the peer log was {repr (eof?.getD [])}" } ]

/-- `c17-malformed-protocol-terminal`: a malformed server frame ends the public
terminal wait with `.protocol reason` whose reason begins `malformed server
frame: `, and the peer observes client EOF after that result. -/
private def c17Malformed : IO (List Relation) := do
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome ← runOnOwnerLoop "C17/malformed-protocol" executor
    NatsTransportLeanInTest.ClientPeers.ProtocolPeer.start
    c17MalformedBody
  match outcome with
  | (_, .error error) => throw (IO.userError s!"C17: {error}")
  | (_, .ok relations) => pure relations

private def c18InvalidCommandBody {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : NatsTransportLeanInTest.ClientPeers.S3Peer) :
    Task.EAsync IO.Error (List Relation) := do
    let hooks ← liftIOAsync Runtime.Hooks.new
    let clock := Runtime.Clock.live hooks
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let client ← startClient executor
      { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000 }
    publishClient client "l2.s4.c18.control" "c18-control".toUTF8
    let controlDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
    match ← awaitPeerLog clock peer.events
        (fun entries => entries.contains "PUB l2.s4.c18.control - c18-control")
        controlDeadline with
    | none =>
      throw (IO.userError "C18: the peer did not parse the control PUB")
    | some _ => pure ()
    let invalid ← captureClient
      (Nats.Transport.LeanIn.Client.publish client "bad.>" "c18-invalid".toUTF8)
    let invalidHolds := match invalid with
      | .error (.command (.publishSubject "bad.>")) => true
      | _ => false
    let invalidRender := match invalid with
      | .error error => error.message
      | .ok () => "the invalid publish succeeded"
    let flushHandle ← Task.MonadAsync.spawn
      (captureClient (Nats.Transport.LeanIn.Connection.flush client 5000))
    let pingDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
    match ← awaitPeerLog clock peer.events
        (fun entries => entries.contains "PING parsed 1") pingDeadline with
    | none => throw (IO.userError "C18: the peer did not parse the barrier PING")
    | some _ => pure ()
    peer.sendPong 1
    let pongDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
    match ← awaitPeerLog clock peer.events
        (fun entries => entries.contains "PONG sent 1") pongDeadline with
    | none => throw (IO.userError "C18: the peer did not send the barrier PONG")
    | some _ => pure ()
    let flushResult? ← awaitHandle clock 5000 flushHandle
    let entries ← liftIOAsync peer.events
    let pubs := entries.filter (fun entry => entry.startsWith "PUB ")
    let exactLog := pubs == ["PUB l2.s4.c18.control - c18-control"]
    let noInvalid := !(entries.any (fun entry => entry.startsWith "PUB bad.>"))
    pure
      [ { name := "c18-invalid-command-no-effect",
          holds := invalidHolds && exactLog && noInvalid && unitOk flushResult?,
          detail := s!"the invalid publish reported {invalidRender}; the peer parsed \
{repr pubs}; the barrier flush returned {renderUnit flushResult?}" } ]

/-- `c18-invalid-command-no-effect`: an invalid publish is refused with
`.command (.publishSubject "bad.>")`, and the peer parses exactly the earlier
control PUB and the barrier PING, never the refused PUB. -/
private def c18InvalidCommand : IO (List Relation) := do
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome ← runOnOwnerLoop "C18/invalid-command" executor
    NatsTransportLeanInTest.ClientPeers.S3Peer.start
    c18InvalidCommandBody
  match outcome with
  | (_, .error error) => throw (IO.userError s!"C18: {error}")
  | (_, .ok relations) => pure relations

/-! ## The C19 terminal-waiter contracts

The terminal result is one latched value every caller reads: concurrent waiters
and later calls on the same client must all receive the same typed cause, and
the channel is released only after that value is published. The peer-close and
transport-cause cases also bind the result to the peer's observed order and to
the parked mailbox readers. -/

private def c19PeerCloseBody {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : NatsTransportLeanInTest.ClientPeers.HalfClosePeerView) :
    Task.EAsync IO.Error (List Relation) := do
    let hooks ← liftIOAsync Runtime.Hooks.new
    let clock := Runtime.Clock.live hooks
    let client ← startClient executor
      { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000,
        allowReconnect := false }
    let waiter ← Task.MonadAsync.spawn do
      liftIOAsync (peer.log.note "waiter parked")
      let result ← captureClient (Nats.Transport.LeanIn.Connection.waitClosedDetailed client)
      liftIOAsync (peer.log.note "waitClosed returned")
      pure result
    let parkedDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
    match ← awaitPeerLog clock peer.log.read
        (fun entries => entries.contains "waiter parked") parkedDeadline with
    | none => throw (IO.userError "C19/peer-close: the waiter did not park")
    | some _ => pure ()
    releasePeerEvent peer.finish
    let armedDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
    match ← awaitPeerLog clock peer.log.read
        (fun entries => entries.contains "recv armed") armedDeadline with
    | none =>
      throw (IO.userError "C19/peer-close: the peer did not arm its read after the FIN")
    | some _ => pure ()
    let detailed? ← awaitHandle clock 5000 waiter
    let eofDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
    let eof? ← awaitPeerLog clock peer.log.read
      (fun entries => entries.contains "client EOF observed") eofDeadline
    let orderHolds :=
      match eof? with
      | some entries =>
        match eventIndex entries "FIN completed", eventIndex entries "recv armed",
              eventIndex entries "waitClosed returned",
              eventIndex entries "client EOF observed" with
        | some fin, some armed, some returned, some ended =>
          decide (fin < armed && armed < returned && returned < ended)
        | _, _, _, _ => false
      | none => false
    pure
      [ { name := "c19-peer-close", holds := detailedPeerClosed detailed?,
          detail := renderDetailed detailed? },
        { name := "c19-peer-channel-release", holds := orderHolds,
          detail := s!"the peer log was {repr (eof?.getD [])}" } ]

/-- `c19-peer-close`: a peer FIN returns `.some .peerClosed`; the peer's armed
read stays pending until the waiter returned and only then observes client EOF. -/
private def c19PeerClose : IO (List Relation) := do
  let peerExecutor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let clientExecutor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome ← runWithPeerLoop "C19/peer-close" peerExecutor clientExecutor
    (NatsTransportLeanInTest.ClientPeers.HalfClosePeer.start
      (NatsTransportLeanInTest.ClientPeers.s4Info 33554432) none)
    (fun peer hooks stop => peer.serveUntil hooks stop)
    (fun peer => peer.view)
    c19PeerCloseBody
  match outcome with
  | .error error => do
    logDiagnostic s!"C19/peer-close: {error}"
    throw error
  | .ok relations => pure relations

private def c19TerminalWaitReplayBody {cap : Nat}
    (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : NatsTransportLeanInTest.ClientPeers.ProtocolPeer) :
    Task.EAsync IO.Error (List Relation) := do
    let hooks ← liftIOAsync Runtime.Hooks.new
    let clock := Runtime.Clock.live hooks
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let client ← startClient executor
      { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000 }
    let firstHandle ← Task.MonadAsync.spawn do
      liftIOAsync (peer.note "waiter A launched")
      captureClient (Nats.Transport.LeanIn.Connection.waitClosedDetailed client)
    let secondHandle ← Task.MonadAsync.spawn do
      liftIOAsync (peer.note "waiter B launched")
      captureClient (Nats.Transport.LeanIn.Connection.waitClosedDetailed client)
    let launchDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
    match ← awaitPeerLog clock peer.events
        (fun entries => entries.contains "waiter A launched" &&
          entries.contains "waiter B launched") launchDeadline with
    | none =>
      throw (IO.userError
        "C19/terminal-wait-replay: both waiter launches were not observed")
    | some _ => pure ()
    sleepMs clock 100
    match ← awaitHandle clock 1 firstHandle, ← awaitHandle clock 1 secondHandle with
    | some _, _ =>
      throw (IO.userError
        "C19/terminal-wait-replay: the first waiter returned before the frame was sent")
    | _, some _ =>
      throw (IO.userError
        "C19/terminal-wait-replay: the second waiter returned before the frame was sent")
    | none, none => pure ()
    peer.sendBogus
    let first? ← awaitHandle clock 5000 firstHandle
    let second? ← awaitHandle clock 5000 secondHandle
    let firstReason := protocolReasonOf first?
    let secondReason := protocolReasonOf second?
    let firstHolds :=
      match firstReason, secondReason with
      | some reason, _ => reason.startsWith "malformed server frame: "
      | none, some reason => reason.startsWith "malformed server frame: "
      | none, none => false
    let third? ← detailedWithin clock 5000 client
    let thirdReason := protocolReasonOf third?
    let allEqual :=
      match firstReason, secondReason, thirdReason with
      | some a, some b, some c =>
        a == b && b == c && a.startsWith "malformed server frame: "
      | _, _, _ => false
    pure
      [ { name := "c19-terminal-wait-replay-first", holds := firstHolds,
          detail := s!"the first two results were {repr (firstReason, secondReason)}" },
        { name := "c19-terminal-wait-replay", holds := allEqual,
          detail := s!"the three reasons were {repr (firstReason, secondReason, thirdReason)}" } ]

/-- `c19-terminal-wait-replay`: two concurrent waiters and a later call on the
same client all receive the same protocol cause. -/
private def c19TerminalWaitReplay : IO (List Relation) := do
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome ← runOnOwnerLoop "C19/terminal-wait-replay" executor
    NatsTransportLeanInTest.ClientPeers.ProtocolPeer.start
    c19TerminalWaitReplayBody
  match outcome with
  | (_, .error error) => throw (IO.userError s!"C19/terminal-wait-replay: {error}")
  | (_, .ok relations) => pure relations

private def c19TransportCauseBody {cap : Nat}
    (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : NatsTransportLeanInTest.ClientPeers.TransportCausePeer) :
    Task.EAsync IO.Error (List Relation) := do
    let hooks ← liftIOAsync Runtime.Hooks.new
    let clock := Runtime.Clock.live hooks
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let client ← startClient executor
      { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000,
        allowReconnect := false }
    let subscription ← subscribeClient client "l2.s4.c19.subject"
    let first? ← nextWithin clock 5000 subscription
    unless matchesNext "l2.s4.c19.subject" "control-c19" first? do
      throw (IO.userError
        s!"C19/transport-cause: the control delivery was {renderNext first?}")
    let parked ← Task.MonadAsync.spawn
      (captureClient (Nats.Transport.LeanIn.Subscription.next subscription))
    sleepMs clock 100
    match ← awaitHandle clock 1 parked with
    | some _ =>
      throw (IO.userError
        "C19/transport-cause: the parked reader returned before the terminal")
    | none => pure ()
    let payload := ByteArray.mk (Array.replicate (16 * 1024 * 1024) (120 : UInt8))
    let publishTask ← Task.MonadAsync.spawn
      (captureClient (Nats.Transport.LeanIn.Client.publish client
        "l2.s4.c19.subject" payload))
    sleepMs clock 100
    match ← awaitHandle clock 1 publishTask with
    | some _ =>
      throw (IO.userError
        "C19/transport-cause: the publish completed before the peer reset")
    | none => pure ()
    let headerDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
    match ← awaitPeerLog clock peer.events
        (fun entries => entries.any (fun entry =>
          entry.startsWith "PUB header l2.s4.c19.subject")) headerDeadline with
    | none =>
      throw (IO.userError "C19/transport-cause: the peer did not parse the PUB header")
    | some _ => pure ()
    peer.release
    let publishResult? ← awaitHandle clock 5000 publishTask
    let detailed? ← detailedWithin clock 5000 client
    let parked? ← awaitHandle clock 5000 parked
    pure
      [ { name := "c19-transport-publish-error",
          holds := match publishResult? with
            | some (.ok (.error (.transport (.transport (.io _))))) => true
            | _ => false,
          detail := renderUnit publishResult? },
        { name := "c19-transport-cause", holds := detailedTransportIo detailed?,
          detail := renderDetailed detailed? },
        { name := "c19-transport-mailbox-end", holds := endedNext parked?,
          detail := renderNext parked? } ]

/-- `c19-transport-cause`: a caller publish fails on the reset connection, the
detailed result carries the same typed cause, and the parked reader ends. -/
private def c19TransportCause : IO (List Relation) := do
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome ← runOnOwnerLoop "C19/transport-cause" executor
    (NatsTransportLeanInTest.ClientPeers.TransportCausePeer.start
      "l2.s4.c19.subject" "control-c19".toUTF8
      (NatsTransportLeanInTest.ClientPeers.s4Info 33554432))
    c19TransportCauseBody
  match outcome with
  | (_, .error error) => throw (IO.userError s!"C19/transport-cause: {error}")
  | (_, .ok relations) => pure relations

/-- `c19-clean-close`: the public close succeeds, the detailed result is clean,
and the peer observes an orderly end. -/
private def c19CleanClose : IO (List Relation) := runS3 "C19/clean-close"
  fun executor peer config => do
    let hooks ← liftIOAsync Runtime.Hooks.new
    let clock := Runtime.Clock.live hooks
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let client ← startClient executor config
    closeClient client
    let detailed? ← detailedWithin clock 5000 client
    let eofDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
    let eof? ← awaitPeerLog clock peer.events
      (fun entries => entries.contains "EOF observed") eofDeadline
    pure
      [ { name := "c19-clean-close", holds := detailedClean detailed? && eof?.isSome,
          detail := s!"{renderDetailed detailed?}; the peer observed EOF: {eof?.isSome}" } ]

/-- `c19-clean-drain`: the public drain succeeds after its PONG, the detailed
result is clean, and the peer observes an orderly end. -/
private def c19CleanDrain : IO (List Relation) := runS3 "C19/clean-drain"
  fun executor peer config => do
    let hooks ← liftIOAsync Runtime.Hooks.new
    let clock := Runtime.Clock.live hooks
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let client ← startClient executor config
    let drainHandle ← Task.MonadAsync.spawn
      (captureClient (Nats.Transport.LeanIn.Connection.drain client 5000))
    let _ ← awaitPing clock peer 1
    peer.sendPong 1
    let _ ← awaitS3Entry clock peer "PONG sent 1"
    let drainResult? ← awaitHandle clock 5000 drainHandle
    let detailed? ← detailedWithin clock 5000 client
    let eofDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
    let eof? ← awaitPeerLog clock peer.events
      (fun entries => entries.contains "EOF observed") eofDeadline
    pure
      [ { name := "c19-clean-drain", holds := unitOk drainResult? &&
            detailedClean detailed? && eof?.isSome,
          detail := s!"drain returned {renderUnit drainResult?}; \
{renderDetailed detailed?}; the peer observed EOF: {eof?.isSome}" } ]

/-- `c19-drain-close-error-reported`: a clean drain reports the seam's typed
channel-release failure, while the first detailed result stays `.none` and the
peer observes an orderly end. -/
private def c19DrainCloseErrorReported : IO (List Relation) :=
  runS3 "C19/drain-close-error" fun executor peer config => do
    let hooks ← liftIOAsync Runtime.Hooks.new
    let clock := Runtime.Clock.live hooks
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let client ← startClient executor config
    let drainResult? ← withCloseTestMode "inject-after-release" do
      let handle ← Task.MonadAsync.spawn
        (captureClient (Nats.Transport.LeanIn.Connection.drain client 5000))
      let _ ← awaitPing clock peer 1
      peer.sendPong 1
      let _ ← awaitS3Entry clock peer "PONG sent 1"
      awaitHandle clock 5000 handle
    let detailed? ← detailedWithin clock 5000 client
    let eofDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
    let eof? ← awaitPeerLog clock peer.events
      (fun entries => entries.contains "EOF observed") eofDeadline
    pure
      [ { name := "c19-drain-close-error-reported",
          holds := typedInjectedClose drainResult? && detailedClean detailed? &&
            eof?.isSome,
          detail := s!"drain returned {renderUnit drainResult?}; {renderDetailed detailed?}; \
the peer observed EOF: {eof?.isSome}" } ]

/-- Append a driver-local marker to the lifecycle peer's ordered log, so a
barrier and a terminal marker share the peer's own sequence without changing
the peer's notes. -/
private def noteS3 (peer : NatsTransportLeanInTest.ClientPeers.S3Peer)
    (entry : String) : IO Unit :=
  peer.log.entries.atomically do
    set ((← get) ++ [entry])

/-- One drain-effect pass: park a public `Connection.waitClosedDetailed` task,
arm the drain seam only after the start returned, and invoke public
`Connection.drain`
under a 5000 ms bound. The control pass leaves the close seam unset; the target
pass reports a typed channel-release failure after the real close. -/
private def c19DrainEffectPass {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (tag : String) (closeMode : Option String)
    (peer : NatsTransportLeanInTest.ClientPeers.S3Peer)
    (config : Nats.Transport.LeanIn.Connection.Config) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let client ← startClient executor config
  liftIOAsync (setDrainTestMode "fail-flush-send")
  match closeMode with
  | some mode => liftIOAsync (setCloseTestMode mode)
  | none => pure ()
  let waiter ← Task.MonadAsync.spawn do
    liftIOAsync (noteS3 peer "wait-started")
    let result ← captureClient (Nats.Transport.LeanIn.Connection.waitClosedDetailed client)
    liftIOAsync (noteS3 peer "waitClosed returned")
    pure result
  let launchDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
  match ← awaitPeerLog clock peer.events
      (fun entries => entries.contains "wait-started") launchDeadline with
  | none => throw (IO.userError s!"{tag}: the terminal waiter did not park")
  | some _ => pure ()
  sleepMs clock 100
  match ← awaitHandle clock 1 waiter with
  | some _ =>
    throw (IO.userError s!"{tag}: the terminal waiter returned before drain")
  | none => pure ()
  let drainResult? ← drainWithin clock 5000 client 5000
  let detailed? ← awaitHandle clock 5000 waiter
  let eofDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
  let eof? ← awaitPeerLog clock peer.events
    (fun entries => entries.contains "EOF observed") eofDeadline
  if drainResult?.isNone then
    throw (IO.userError s!"{tag}: the public drain did not return within 5000 ms")
  if detailed?.isNone then
    throw (IO.userError s!"{tag}: the terminal waiter did not return within 5000 ms")
  if eof?.isNone then
    throw (IO.userError s!"{tag}: the peer did not observe the client EOF")
  match closeMode with
  | some _ =>
    let orderHolds :=
      match eof? with
      | some entries =>
        match eventIndex entries "waitClosed returned",
              eventIndex entries "EOF observed" with
        | some returned, some ended => decide (returned < ended)
        | _, _ => false
      | none => false
    pure
      [ { name := "c19-drain-effect-cleanup-error-reported",
          holds := typedInjectedClose drainResult?,
          detail := s!"drain returned {renderUnit drainResult?}" },
        { name := "c19-drain-effect-first-cause-preserved",
          holds := detailedDrainEffect detailed?,
          detail := renderDetailed detailed? },
        { name := "c19-drain-effect-channel-release", holds := orderHolds,
          detail := s!"the peer log was {repr (eof?.getD [])}" } ]
  | none =>
    pure
      [ { name := "c19-drain-effect-primary-error-control",
          holds := typedInjectedDrain drainResult? && detailedDrainEffect detailed? &&
            eof?.isSome,
          detail := s!"drain returned {renderUnit drainResult?}; \
{renderDetailed detailed?}; the peer observed EOF: {eof?.isSome}" } ]

/-- `c19-drain-effect-cleanup-error-reported`: two fresh-client passes of a
drain whose own flush send fails. The control pass leaves the close seam unset
and requires the drain-effect failure at the public drain and the parked waiter
plus the peer EOF. The target pass also reports a typed channel-release failure
after the real close and requires the drain to return that later failure while
the waiter keeps the first drain-effect cause, with the peer EOF after the
waiter returned. -/
private def c19DrainEffectCleanupErrorReported : IO (List Relation) := do
  clearDrainTestMode
  clearCloseTestMode
  let control ← try
    runS3 "C19/drain-effect-control"
      fun executor peer config =>
        c19DrainEffectPass executor "C19/drain-effect-control" none peer config
  finally
    clearDrainTestMode
    clearCloseTestMode
  let target ← try
    runS3 "C19/drain-effect-target"
      fun executor peer config =>
        c19DrainEffectPass executor "C19/drain-effect-target"
          (some "inject-after-release") peer config
  finally
    clearDrainTestMode
    clearCloseTestMode
  pure (control ++ target)

private def c19PeerCloseCleanupErrorBody {cap : Nat}
    (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : NatsTransportLeanInTest.ClientPeers.HalfClosePeerView) :
    Task.EAsync IO.Error (List Relation) := do
      let hooks ← liftIOAsync Runtime.Hooks.new
      let clock := Runtime.Clock.live hooks
      let client ← startClient executor
        { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000,
          allowReconnect := false }
      liftIOAsync clearCloseGate
      liftIOAsync (setCloseTestMode "hold-before-release-then-inject")
      let waiter ← Task.MonadAsync.spawn do
        liftIOAsync (peer.log.note "waiter parked")
        let result ← captureClient (Nats.Transport.LeanIn.Connection.waitClosedDetailed client)
        liftIOAsync (peer.log.note "waitClosed returned")
        pure result
      let parkedDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
      match ← awaitPeerLog clock peer.log.read
          (fun entries => entries.contains "waiter parked") parkedDeadline with
      | none =>
        throw (IO.userError "C19/peer-close-cleanup: the waiter did not park")
      | some _ => pure ()
      releasePeerEvent peer.finish
      let armedDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
      match ← awaitPeerLog clock peer.log.read
          (fun entries => entries.contains "recv armed") armedDeadline with
      | none =>
        throw (IO.userError
          "C19/peer-close-cleanup: the peer did not arm its read after the FIN")
      | some _ => pure ()
      let detailed? ← awaitHandle clock 5000 waiter
      awaitCloseGateEntered clock 5000
      liftIOAsync (peer.log.note "close gate entered")
      let closeHandle ← Task.MonadAsync.spawn
        (captureClient (Nats.Transport.LeanIn.Connection.close client))
      sleepMs clock 100
      let held? ← awaitHandle clock 1 closeHandle
      liftIOAsync (setCloseGate "released")
      let eofDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
      let eof? ← awaitPeerLog clock peer.log.read
        (fun entries => entries.contains "client EOF observed") eofDeadline
      let closeRes? ← awaitHandle clock 5000 closeHandle
      let laterRes? ← closeWithin clock 5000 client
      let entries ← liftIOAsync peer.log.read
      let orderHolds :=
        match eventIndex entries "FIN completed", eventIndex entries "recv armed",
              eventIndex entries "waitClosed returned",
              eventIndex entries "close gate entered" with
        | some fin, some armed, some returned, some gate =>
          decide (fin < armed && armed < returned && returned < gate)
        | _, _, _, _ => false
      pure
        [ { name := "c19-peer-close-cleanup-error-retrieved",
            holds := detailedPeerClosed detailed? && orderHolds && held?.isNone &&
              typedInjectedClose closeRes? && typedInjectedClose laterRes? &&
              eof?.isSome,
            detail := s!"first result {renderDetailed detailed?}; close while held \
{renderUnit held?}; close after release {renderUnit closeRes?}; later close \
{renderUnit laterRes?}; peer end observed: {eof?.isSome}; ordered log: {repr entries}" } ]

/-- `c19-peer-close-cleanup-error-retrieved`: after a peer FIN the finalizer
holds the real channel release; a concurrent public close stays pending, then
returns the seam's typed failure, a later close replays it, the first terminal
result stays `.peerClosed`, and the peer observes the client EOF. -/
private def c19PeerCloseCleanupErrorRetrieved : IO (List Relation) := do
  let peerExecutor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let clientExecutor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome ← try
    runWithPeerLoop "C19/peer-close-cleanup" peerExecutor clientExecutor
      (NatsTransportLeanInTest.ClientPeers.HalfClosePeer.start
        (NatsTransportLeanInTest.ClientPeers.s4Info 33554432) none)
      (fun peer hooks stop => peer.serveUntil hooks stop)
      (fun peer => peer.view)
      c19PeerCloseCleanupErrorBody
  finally
    setCloseGate "released"
    clearCloseTestMode
    clearCloseGate
  match outcome with
  | .error error => do
    logDiagnostic s!"C19/peer-close-cleanup: {error}"
    throw error
  | .ok relations => pure relations

/-! ## The C20 post-terminal refusal contracts

Once the shared finalizer has ended the client, ordinary public commands such
as `Client.publish` are refused with the client layer's typed `Phase.closed`
shape before they can write. `Connection.close` and an initiating clean drain
are the exception: they return their own typed cleanup outcome, and a later close
replays a stored cleanup failure instead of that phase refusal. The protocol
case starts from a core session that is already closed; the transport case
starts from a core session still open after a peer FIN and exercises the Client
layer's own guard. -/

private def c20ProtocolTerminalBody {cap : Nat}
    (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : NatsTransportLeanInTest.ClientPeers.ProtocolPeer) :
    Task.EAsync IO.Error (List Relation) := do
    let hooks ← liftIOAsync Runtime.Hooks.new
    let clock := Runtime.Clock.live hooks
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let client ← startClient executor
      { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000 }
    publishClient client "l2.s4.c20.protocol.control" "c20-control".toUTF8
    let controlDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
    match ← awaitPeerLog clock peer.events
        (fun entries =>
          entries.contains "PUB l2.s4.c20.protocol.control c20-control") controlDeadline with
    | none =>
      throw (IO.userError "C20/protocol: the peer did not parse the control PUB")
    | some _ => pure ()
    let waiter ← Task.MonadAsync.spawn do
      liftIOAsync (peer.note "waiter parked")
      let result ← captureClient (Nats.Transport.LeanIn.Connection.waitClosedDetailed client)
      liftIOAsync (peer.note "waitClosed returned")
      pure result
    let parkedDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
    match ← awaitPeerLog clock peer.events
        (fun entries => entries.contains "waiter parked") parkedDeadline with
    | none => throw (IO.userError "C20/protocol: the waiter did not park")
    | some _ => pure ()
    peer.sendBogus
    let detailed? ← awaitHandle clock 5000 waiter
    let reason? := protocolReasonOf detailed?
    let eofDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
    let eof? ← awaitPeerLog clock peer.events
      (fun entries => entries.contains "EOF observed") eofDeadline
    let publish? ← publishWithin clock 5000 client
      "l2.s4.c20.protocol.after" "after".toUTF8
    let phaseHolds :=
      match publish? with
      | some (.ok (.error (.command (.phase (.closed (some actual)))))) =>
        some actual == reason?
      | _ => false
    let entries := eof?.getD []
    let pubs := entries.filter (fun entry => entry.startsWith "PUB ")
    let releaseHolds :=
      match eof? with
      | some rows =>
        match eventIndex rows "waitClosed returned", eventIndex rows "EOF observed" with
        | some returned, some ended => decide (returned < ended)
        | _, _ => false
      | none => false
    pure
      [ { name := "c20-protocol-terminal-result",
          holds := match reason? with
            | some reason => reason.startsWith "malformed server frame: "
            | none => false,
          detail := s!"{renderDetailed detailed?}" },
        { name := "c20-protocol-peer-eof", holds := releaseHolds,
          detail := s!"the peer log was {repr entries}" },
        { name := "c20-protocol-peer-command-log",
          holds := pubs == ["PUB l2.s4.c20.protocol.control c20-control"],
          detail := s!"the peer parsed {repr pubs}" },
        { name := "c20-protocol-terminal-phase-refusal", holds := phaseHolds,
          detail := s!"the post-terminal publish returned {renderUnit publish?}; the \
protocol reason is {repr reason?}" } ]

/-- `c20-protocol-terminal-phase-refusal`: after a malformed-frame terminal and
peer EOF, a publish is refused with the protocol reason and nothing follows the
control PUB on the wire. -/
private def c20ProtocolTerminal : IO (List Relation) := do
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome ← runOnOwnerLoop "C20/protocol-terminal" executor
    NatsTransportLeanInTest.ClientPeers.ProtocolPeer.start
    c20ProtocolTerminalBody
  match outcome with
  | (_, .error error) => throw (IO.userError s!"C20/protocol: {error}")
  | (_, .ok relations) => pure relations

/-- The exact marker the C20 calibration connection sends after the peer FIN. -/
private def c20DetectorMarker : String := "c20-detector-positive-control"

private def c20PostTerminalByteDetectorControlBody {cap : Nat}
    (_executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : NatsTransportLeanInTest.ClientPeers.HalfClosePeer) :
    Task.EAsync IO.Error (List Relation) := do
    let hooks ← liftIOAsync Runtime.Hooks.new
    let clock := Runtime.Clock.live hooks
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let probe ← Runtime.Io.connect (Runtime.loopback peer.port) 5000
    try
      try Runtime.Io.send probe "CONNECT {}\r\nPING\r\n".toUTF8
      catch error =>
        throw (IO.userError s!"C20/detector-control: handshake send {error}")
      peer.finishNow
      let armedDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
      match ← awaitPeerLog clock peer.events
          (fun entries => entries.contains "recv armed") armedDeadline with
      | none =>
        throw (IO.userError "C20/detector-control: the peer did not arm its read after the FIN")
      | some _ => pure ()
      try Runtime.Io.send probe c20DetectorMarker.toUTF8
      catch error =>
        throw (IO.userError s!"C20/detector-control: marker send {error}")
      try Runtime.Io.shutdown probe
      catch error =>
        throw (IO.userError s!"C20/detector-control: probe write shutdown {error}")
      let markerEntry := s!"post-terminal bytes {c20DetectorMarker}"
      let doneDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
      match ← awaitPeerLog clock peer.events
          (fun entries =>
            entries.contains markerEntry && entries.contains "client EOF observed")
          doneDeadline with
      | none =>
        throw (IO.userError "C20/detector-control: the control log did not reach its marker and EOF")
      | some entries =>
        let posts := entries.filter (fun entry => entry.startsWith "post-terminal bytes")
        let ordered :=
          match eventIndex entries markerEntry, eventIndex entries "client EOF observed" with
          | some recorded, some ended => decide (recorded < ended)
          | _, _ => false
        pure
          [ { name := "c20-post-terminal-byte-detector-control",
              holds := posts == [markerEntry] && ordered,
              detail := s!"the control log was {repr entries}" } ]
    catch error => throw error

/-- `c20-post-terminal-byte-detector-control`: a separate `HalfClosePeer`
control connection runs the same `collect` detector; after its FIN and
`recv armed` barrier a raw probe sends the exact marker, which the control log
records once before a true `.ok none` EOF. -/
private def c20PostTerminalByteDetectorControl : IO (List Relation) := do
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome ← runOnOwnerLoop "C20/detector-control" executor
    (NatsTransportLeanInTest.ClientPeers.HalfClosePeer.start
      (NatsTransportLeanInTest.ClientPeers.s4Info 33554432) none)
    c20PostTerminalByteDetectorControlBody
  match outcome with
  | (_, .error error) => throw (IO.userError s!"C20/detector-control: {error}")
  | (_, .ok relations) => pure relations

private def c20TransportTerminalBody {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : NatsTransportLeanInTest.ClientPeers.HalfClosePeer) :
    Task.EAsync IO.Error (List Relation) := do
    let hooks ← liftIOAsync Runtime.Hooks.new
    let clock := Runtime.Clock.live hooks
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let client ← startClient executor
      { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000,
        allowReconnect := false }
    publishClient client "l2.s4.c20.transport.control" "c20-control".toUTF8
    let controlDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
    match ← awaitPeerLog clock peer.events
        (fun entries =>
          entries.contains "PUB l2.s4.c20.transport.control c20-control") controlDeadline with
    | none =>
      throw (IO.userError "C20/transport: the peer did not parse the control PUB")
    | some _ => pure ()
    let waiter ← Task.MonadAsync.spawn do
      liftIOAsync (peer.note "waiter parked")
      let result ← captureClient (Nats.Transport.LeanIn.Connection.waitClosedDetailed client)
      liftIOAsync (peer.note "waitClosed returned")
      pure result
    let parkedDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
    match ← awaitPeerLog clock peer.events
        (fun entries => entries.contains "waiter parked") parkedDeadline with
    | none => throw (IO.userError "C20/transport: the waiter did not park")
    | some _ => pure ()
    peer.finishNow
    let armedDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
    match ← awaitPeerLog clock peer.events
        (fun entries => entries.contains "recv armed") armedDeadline with
    | none =>
      throw (IO.userError "C20/transport: the peer did not arm its read after the FIN")
    | some _ => pure ()
    let detailed? ← awaitHandle clock 5000 waiter
    let eofDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
    let eof? ← awaitPeerLog clock peer.events
      (fun entries => entries.contains "client EOF observed") eofDeadline
    let publish? ← publishWithin clock 5000 client
      "l2.s4.c20.transport.after" "after".toUTF8
    let phaseHolds :=
      match publish? with
      | some (.ok (.error (.command (.phase (.closed (some actual)))))) =>
        actual == "the peer closed the connection"
      | _ => false
    let entries := eof?.getD []
    let pubs := entries.filter (fun entry => entry.startsWith "PUB ")
    let noPost := !(entries.any (fun entry => entry.startsWith "post-terminal bytes"))
    let releaseHolds :=
      match eof? with
      | some rows =>
        match eventIndex rows "waitClosed returned", eventIndex rows "client EOF observed" with
        | some returned, some ended => decide (returned < ended)
        | _, _ => false
      | none => false
    pure
      [ { name := "c20-transport-terminal-result", holds := detailedPeerClosed detailed?,
          detail := renderDetailed detailed? },
        { name := "c20-transport-peer-eof", holds := releaseHolds,
          detail := s!"the peer log was {repr entries}" },
        { name := "c20-transport-peer-command-log",
          holds := pubs == ["PUB l2.s4.c20.transport.control c20-control"] && noPost,
          detail := s!"the peer parsed {repr pubs}; post-terminal bytes observed: {!noPost}" },
        { name := "c20-transport-terminal-phase-refusal", holds := phaseHolds,
          detail := s!"the post-terminal publish returned {renderUnit publish?}" } ]

/-- `c20-transport-terminal-phase-refusal`: after a peer FIN terminal, the
Client layer's guard refuses a publish with the peer-close phase and no byte
follows the control PUB. -/
private def c20TransportTerminal : IO (List Relation) := do
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome ← runOnOwnerLoop "C20/transport-terminal" executor
    (NatsTransportLeanInTest.ClientPeers.HalfClosePeer.start
      (NatsTransportLeanInTest.ClientPeers.s4Info 33554432)
      (some "l2.s4.c20.transport.control"))
    c20TransportTerminalBody
  match outcome with
  | (_, .error error) => throw (IO.userError s!"C20/transport: {error}")
  | (_, .ok relations) => pure relations

/-! ## `C28` — the cancellation renderings are their own messages

The client's error renderers are total pure functions, so these contracts read
them directly: each cancellation message is exactly the text its layer names and
is distinct from the deadline and closed messages the same renderer produces. -/

/-- One cancellation rendering: its exact text, and how it differs from the
deadline and closed renderings of the same renderer. -/
private def cancellationRelations (name expected cancelled deadline closed : String) :
    List Relation :=
  [ { name := s!"{name}-cancelled",
      holds := cancelled == expected,
      detail := s!"the cancellation rendering was {cancelled}; expected {expected}" },
    { name := s!"{name}-distinct-from-deadline",
      holds := cancelled != deadline,
      detail := s!"the cancellation and deadline renderings were {cancelled} and {deadline}" },
    { name := s!"{name}-distinct-from-closed",
      holds := cancelled != closed,
      detail := s!"the cancellation and closed renderings were {cancelled} and {closed}" } ]

/-- `C28`: the TCP connect, the channel operation and the WebSocket layer each
render a cancellation, and no cancellation renderer collapses into its deadline
or closed message. -/
private def c28CancellationRenderings : IO (List Relation) :=
  pure <|
    cancellationRelations "c28-client-connect"
      "the TCP connect was cancelled"
      (Nats.Transport.LeanIn.ConnectionError.message (.connect .cancelled))
      (Nats.Transport.LeanIn.ConnectionError.message (.connect .deadline))
      (Nats.Transport.LeanIn.ConnectionError.message (.connect .closed)) ++
    cancellationRelations "c28-channel-transport"
      "the channel operation was cancelled"
      (Nats.Transport.LeanIn.ConnectionError.message (.transport (.transport .cancelled)))
      (Nats.Transport.LeanIn.ConnectionError.message (.transport (.transport .deadline)))
      (Nats.Transport.LeanIn.ConnectionError.message (.transport (.transport .closed))) ++
    cancellationRelations "c28-websocket-transport"
      "transport.cancelled"
      (Nats.Transport.LeanIn.WebSocketError.describe (.transport .cancelled))
      (Nats.Transport.LeanIn.WebSocketError.describe (.transport .deadline))
      (Nats.Transport.LeanIn.WebSocketError.describe (.transport .closed))

/-! ## The `ws://` and `wss://` client contracts

Each scenario drives the public `Client` over an existing WebSocket route. The
success contracts use the real loopback broker; the frame, refusal, close and
greeting contracts use the controlled peers of
`NatsTransportLeanInTest.ClientPeers`. The fake-clock greeting contracts pass
`HarnessClock` as `Connection.startOn`'s optional greeting clock, which the connection uses only for
the greeting budget that begins after `Channel.connect`; the WebSocket Upgrade
and WSS TLS establishment keep their own live clock below the client. -/

/-- The subject the WS success contract publishes on. -/
private def ws1Subject : String := "l3.ws1.payload"

/-- The payload the WS success contract publishes. -/
private def ws1Payload : ByteArray := "ws1-payload-2f7c".toUTF8

/-- The subject the WSS success contract publishes on. -/
private def wss1Subject : String := "l3.wss1.payload"

/-- The payload the WSS success contract publishes. -/
private def wss1Payload : ByteArray := "wss1-payload-8b3d".toUTF8

/-- The subject the ping/pong contract publishes on after the control exchange. -/
private def ws5Subject : String := "l3.ws5.ping.pong"

/-- The payload the ping/pong contract publishes. -/
private def ws5Payload : ByteArray := "after-ping".toUTF8

/-- The WebSocket layer's documented close wait, measured from before the close
frame is written. -/
private def closeWaitMs : Nat := 2000
private def closeSchedulingGraceMs : Nat := 250

/-- The accepted elapsed observation threshold: the layer wait plus scheduler
slack, without changing the underlying close wait. -/
private def closeObservedLimitMs : Nat := closeWaitMs + closeSchedulingGraceMs

/-- The outer watchdog on the close observation. It bounds a regression that
never returns the public call; it is not the close contract. -/
private def closeWatchdogMs : Nat := 3500

/-- One hexadecimal digit. -/
private def hexDigit (n : Nat) : Char :=
  if n < 10 then Char.ofNat (0x30 + n) else Char.ofNat (0x61 + (n - 10))

/-- A byte string as lowercase hexadecimal, for a detail that cannot print it. -/
private def bytesHex (bytes : ByteArray) : String :=
  String.ofList (bytes.toList.flatMap fun byte =>
    [hexDigit (byte.toNat / 16), hexDigit (byte.toNat % 16)])

/-- The subject and declared size of a traced `PUB`. -/
private def TraceRow.publication (row : TraceRow) : Option (String × Nat) := do
  let inner ← row.text.dropPrefix? "<<- [PUB "
  let inner ← inner.dropSuffix? "]"
  match inner.toString.splitOn " " with
  | subject :: rest =>
    match rest.reverse with
    | sizeText :: _ =>
      match sizeText.toNat? with
      | some size => some (subject, size)
      | none => none
    | [] => none
  | [] => none

/-- The exact text a traced `MSG_PAYLOAD` carries. -/
private def TraceRow.payloadText (row : TraceRow) : Option String := do
  let inner ← row.text.dropPrefix? "<<- MSG_PAYLOAD: [\""
  let inner ← inner.dropSuffix? "\"]"
  some inner.toString

/-- Whether this row is a received NATS `PING`. -/
private def TraceRow.pingReceived (row : TraceRow) : Bool :=
  row.text == "<<- [PING]"

/-- Whether this row is a sent NATS `PONG`. -/
private def TraceRow.pongSent (row : TraceRow) : Bool :=
  row.text == "->> [PONG]"

/-- The first row after `index` that satisfies `test`, with its position. -/
private def firstAfter (rows : List TraceRow) (index : Nat) (test : TraceRow → Bool) :
    Option (Nat × TraceRow) :=
  (rows.zipIdx.find? (fun (row, position) => position > index && test row)).map
    (fun (row, position) => (position, row))

/-- Whether the trace carries a `PUB` for this exact subject and byte count. -/
private def publicationPresent (rows : List TraceRow) (subject : String)
    (payload : ByteArray) : Bool :=
  rows.any fun row =>
    match row.publication with
    | some (published, size) => published == subject && size == payload.size
    | none => false

/-- The publication relation's remaining rows: the `MSG_PAYLOAD` immediately
after the `PUB`, then the flush's `[PING]` answered by `->> [PONG]`, all within
the rows bound to one accepted connection. -/
private def publicationPayloadDetail (bound : List TraceRow) (payload : ByteArray)
    (pubIndex : Nat) : Option String :=
  match firstAfter bound pubIndex (fun row => row.payloadText.isSome) with
  | none =>
    some s!"the trace has no MSG_PAYLOAD after the PUB; the connection's rows were \
{repr (bound.map (fun row => row.text))}"
  | some (payloadIndex, payloadRow) =>
    if payloadIndex != pubIndex + 1 then
      some s!"the MSG_PAYLOAD is at row {payloadIndex}, not immediately after the PUB at {pubIndex}"
    else
      match payloadRow.payloadText with
      | none => some "the MSG_PAYLOAD row did not parse"
      | some observed =>
        let expected := (String.fromUTF8? payload).getD (bytesHex payload)
        if observed != expected then
          some s!"the MSG_PAYLOAD was {repr observed}, not {repr expected}"
        else
          match firstAfter bound payloadIndex TraceRow.pingReceived with
          | none => some "the trace has no [PING] after the payload"
          | some (pingIndex, _) =>
            match firstAfter bound pingIndex TraceRow.pongSent with
            | none => some "the trace has no ->> [PONG] after the flush [PING]"
            | some _ => none

/-- The trace assertion for a success route: exactly one `PUB` for the caller's
subject and byte count, its immediate `MSG_PAYLOAD` carrying the caller's exact
bytes, and the flush's `[PING]` answered by `->> [PONG]`, all on the same
accepted connection the `PUB` names. When `requireConnect` holds, that same
connection must also carry the `CONNECT` the broker parsed, before the `PUB`. -/
private def publicationTraceDetail (rows : List TraceRow) (subject : String)
    (payload : ByteArray) (requireConnect : Bool) : Option String :=
  match rows.filter (fun row =>
      match row.publication with
      | some (published, size) => published == subject && size == payload.size
      | none => false) with
  | [] => some s!"the trace has no PUB row naming {repr subject} with {payload.size} bytes"
  | [pubRow] =>
    let bound := rowsOf rows pubRow.cid
    match firstIndexOf bound (fun row =>
        match row.publication with
        | some (published, size) => published == subject && size == payload.size
        | none => false) with
    | none => some "the PUB row's connection lost its publication line"
    | some pubIndex =>
      let connectDetail : Option String :=
        if requireConnect then
          match firstIndexOf bound TraceRow.connect with
          | none =>
            some s!"the accepted connection {pubRow.cid} has no CONNECT the broker parsed; its \
rows were {repr (bound.map (fun row => row.text))}"
          | some connectIndex =>
            if connectIndex > pubIndex then
              some s!"the parsed CONNECT is at row {connectIndex}, after the PUB at {pubIndex}"
            else none
        else none
      match connectDetail with
      | some detail => some detail
      | none => publicationPayloadDetail bound payload pubIndex
  | _ => some s!"the trace names the subject {repr subject} more than once"

/-! ### Certificate material for the secure fixtures -/

/-- One generated certificate authority. -/
private structure Authority where
  key : System.FilePath
  certificate : System.FilePath

/-- The material one secure scenario's broker and peers use. -/
private structure WssMaterial where
  /-- The authority that signs the listener's certificate. -/
  ca : System.FilePath
  /-- A second authority that does not vouch for the listener. -/
  otherCa : System.FilePath
  /-- The listener certificate. -/
  cert : System.FilePath
  /-- The listener key. -/
  key : System.FilePath

/-- Run an external tool, reporting its diagnostics when it fails. -/
private def runTool (command : String) (args : Array String) : IO Unit := do
  let output ← IO.Process.output { cmd := command, args }
  if output.exitCode != 0 then
    throw (IO.userError
      s!"{command} exited with status {output.exitCode}: {output.stderr.trimAscii.toString}")

/-- Generate one self-signed certificate authority. -/
private def makeAuthority (directory : System.FilePath) (stem : String) : IO Authority := do
  let key := directory / s!"{stem}.key"
  let certificate := directory / s!"{stem}.pem"
  runTool "openssl" #["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-days", "2", "-keyout", key.toString, "-out", certificate.toString,
    "-subj", s!"/CN={stem}",
    "-addext", "basicConstraints=critical,CA:TRUE",
    "-addext", "keyUsage=critical,keyCertSign,cRLSign"]
  return { key, certificate }

/-- Sign one listener certificate carrying exactly `subjectAltName`. -/
private def makeLeaf (directory : System.FilePath) (stem : String)
    (authority : Authority) (subjectAltName : String) :
    IO (System.FilePath × System.FilePath) := do
  let key := directory / s!"{stem}.key"
  let request := directory / s!"{stem}.csr"
  let certificate := directory / s!"{stem}.pem"
  let extensions := directory / s!"{stem}.ext"
  IO.FS.writeFile extensions <|
    "basicConstraints=critical,CA:FALSE\n" ++
    "keyUsage=critical,digitalSignature,keyEncipherment\n" ++
    "extendedKeyUsage=serverAuth\n" ++
    s!"subjectAltName={subjectAltName}\n"
  runTool "openssl" #["req", "-new", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", key.toString, "-out", request.toString, "-subj", s!"/CN={stem}"]
  runTool "openssl" #["x509", "-req", "-in", request.toString,
    "-CA", authority.certificate.toString, "-CAkey", authority.key.toString,
    "-CAserial", (directory / s!"{stem}.srl").toString, "-CAcreateserial",
    "-days", "2", "-sha256", "-out", certificate.toString,
    "-extfile", extensions.toString]
  return (certificate, key)

/-- Generate one run's two authorities and its listener certificate, whose only
subject alternative name is `IP:127.0.0.1`. -/
private def withWssMaterial (action : WssMaterial → IO α) : IO α :=
  IO.FS.withTempDir fun directory => do
    let authority ← makeAuthority directory "ca"
    let other ← makeAuthority directory "other-ca"
    let (cert, key) ← makeLeaf directory "server" authority "IP:127.0.0.1"
    action { ca := authority.certificate, otherCa := other.certificate, cert, key }

/-! ### Shared start and observation helpers -/

/-- The public `Connection.startOn` result with its connection and client handle
kept, so a scenario can check the start before it acts on the returned value. -/
private abbrev StartResult :=
  Except Nats.Transport.LeanIn.ConnectionError ClientSession

/-- Render a start that either returned a connection or failed. -/
private def renderStart : StartResult → String
  | .ok _ => "the public Connection.startOn returned the established connection"
  | .error error => s!"the public Connection.startOn failed: {error.message}"

/-- The relations a success route states when its start was refused before any
connection existed. Every named relation fails on the public result rather than
throwing, so the refusal is an assertion-level observation of the same names the
success path reports. -/
private def startFailureRelations (startName : String) (peerNames : List String)
    (error : Nats.Transport.LeanIn.ConnectionError) : List Relation :=
  { name := startName, holds := false, detail := renderAttempt (.error error) } ::
    peerNames.map (fun name =>
      { name, holds := false,
        detail := "the refused start made no connection for the peer or broker to observe" })

/-- Whether a start returned the configured greeting deadline. -/
private def greetingTimedOut (timeoutMs : Nat) :
    Except Nats.Transport.LeanIn.ConnectionError Unit → Bool
  | .error (.connectTimeout reported) => reported == timeoutMs
  | _ => false

/-- Whether a start returned a typed TLS establishment failure carrying a
non-empty diagnostic. -/
private def tlsConnectRefusal : Except Nats.Transport.LeanIn.ConnectionError Unit → Bool
  | .error (.tls (.connect message)) => !message.isEmpty
  | _ => false

/-- Whether a start returned the plaintext WebSocket Upgrade refusal. -/
private def wsUpgradeRefusal : Except Nats.Transport.LeanIn.ConnectionError Unit → Bool
  | .error (.connect (.connect _)) => true
  | _ => false

/-- The description a typed error carries, when it has one. -/
private def connectDescription : Except Nats.Transport.LeanIn.ConnectionError Unit → String
  | .error (.connect (.connect message)) => message
  | .error (.tls (.connect message)) => message
  | .error error => error.message
  | .ok () => "the connection started and released"

/-- Whether the detailed terminal result is the text-frame refusal, carrying a
non-empty diagnostic. -/
private def detailedTextRefusal : Option DetailedOutcome → Bool :=
  detailedMatches fun
    | .transport (.websocket (.protocol message)) => !message.isEmpty
    | _ => false

/-- Whether the detailed terminal result is the nested WebSocket/transport
failure an established secure stream reports when it is cut. -/
private def detailedWebSocketTransportIo : Option DetailedOutcome → Bool :=
  detailedMatches fun
    | .transport (.websocket (.transport (.io _))) => true
    | _ => false

/-- The separate outcomes of one control attempt: the start/publish/flush
chain's first failure or success, and the release that followed it. A failed
start leaves the release absent because no client existed to release. -/
private structure ControlAttempt where
  operation : Except Nats.Transport.LeanIn.ConnectionError Unit
  released : Option (Except Nats.Transport.LeanIn.ConnectionError Unit)

/-- Whether the control's operation chain and its release both succeeded. -/
private def ControlAttempt.succeeded (attempt : ControlAttempt) : Bool :=
  attempt.operation.isOk &&
    (match attempt.released with
    | some result => result.isOk
    | none => false)

/-- Render both outcomes of a control attempt, so a release failure stays
visible on the operation-error path as well as on the success path. -/
private def renderControl (attempt : ControlAttempt) : String :=
  let operation :=
    match attempt.operation with
    | .ok () => "the start, publish and flush succeeded"
    | .error error => s!"the start, publish or flush failed: {error.message}"
  let release :=
    match attempt.released with
    | none => "the release was not attempted because the start failed"
    | some (.ok ()) => "the release succeeded"
    | some (.error error) => s!"the release failed: {error.message}"
  s!"{operation}; {release}"

/-- Publish, flush and release one control client, keeping the operation
chain's result and the release result apart so neither can hide the other. -/
private def startFlushAttempt {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (config : Nats.Transport.LeanIn.Connection.Config) :
    Task.EAsync IO.Error ControlAttempt := do
  match ← captureClient (startSession executor config) with
  | .error error =>
    pure ({ operation := .error error, released := none } : ControlAttempt)
  | .ok session => do
    let published ← captureClient
      (Nats.Transport.LeanIn.Client.publish session "l3.control.publish" "control".toUTF8)
    let operation ← match published with
      | .error error =>
        pure (.error error : Except Nats.Transport.LeanIn.ConnectionError Unit)
      | .ok () =>
        captureClient (Nats.Transport.LeanIn.Connection.flush session 2000)
    let released ← captureClient (Nats.Transport.LeanIn.Connection.close session)
    pure ({ operation := operation, released := some released } : ControlAttempt)

/-- Start, publish, flush and close one connection, keeping each public result. -/
private def publishFlushClose (client : ClientSession)
    (subject : String) (payload : ByteArray) :
    Task.EAsync IO.Error
      (Except Nats.Transport.LeanIn.ConnectionError Unit ×
       Option (Except Nats.Transport.LeanIn.ConnectionError Unit) ×
       Except Nats.Transport.LeanIn.ConnectionError Unit) := do
  let published ← captureClient
    (Nats.Transport.LeanIn.Client.publish client subject payload)
  let flushed ← match published with
    | .ok () => do
      let result ← captureClient (Nats.Transport.LeanIn.Connection.flush client 2000)
      pure (some result)
    | .error _ => pure none
  let closed ← captureClient (Nats.Transport.LeanIn.Connection.close client)
  pure (published, flushed, closed)

/-- The start result a fake-clock scenario reads without awaiting it repeatedly. -/
private structure StartCell where
  result : Std.Mutex (Option (Except Nats.Transport.LeanIn.ConnectionError Unit))

/-- An empty start cell. -/
private def StartCell.new : IO StartCell := do
  return { result := ← Std.Mutex.new none }

/-- The start result, once the attempt recorded one. -/
private def StartCell.read (cell : StartCell) :
    IO (Option (Except Nats.Transport.LeanIn.ConnectionError Unit)) :=
  cell.result.atomically do return (← get)

/-- Record the attempt's result. -/
private def StartCell.write (cell : StartCell)
    (value : Except Nats.Transport.LeanIn.ConnectionError Unit) : IO Unit :=
  cell.result.atomically do set (some value)

/-- Start with an optional greeting clock and release a connection that
started. -/
private def attemptWithClock {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (config : Nats.Transport.LeanIn.Connection.Config)
    (clock : Option LeanIn.Runtime.Clock) :
    Task.EAsync IO.Error (Except Nats.Transport.LeanIn.ConnectionError Unit) := do
  match ← captureClient (Nats.Transport.LeanIn.Connection.startOn executor config clock) with
  | .error error => pure (.error error)
  | .ok connection =>
    match ← captureClient (Nats.Transport.LeanIn.Connection.close connection) with
    | .error error => pure (.error error)
    | .ok () => pure (.ok ())

/-- Run one start attempt with the optional greeting clock and record it. -/
private def attemptWithClockInto {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (cell : StartCell) (config : Nats.Transport.LeanIn.Connection.Config)
    (clock : Option LeanIn.Runtime.Clock) : Task.EAsync IO.Error Unit := do
  let result ← attemptWithClock executor config clock
  Task.EAsync.ofAsync (Task.Async.ofIO (cell.write result))

/-- Wait until the peer records `name` or the start returns, whichever is first.
`false` means the start returned before the peer observed anything. -/
private partial def awaitUpgradeOrStart (clock : Runtime.Clock) (events : IO (List String))
    (name : String) (cell : StartCell) (deadlineNs : Nat) :
    Task.EAsync IO.Error Bool := do
  match ← liftIOAsync cell.read with
  | some _ => pure false
  | none =>
    let entries ← liftIOAsync events
    if entries.contains name then pure true
    else
      let now ← liftIOAsync clock.now
      if now ≥ deadlineNs then
        throw (IO.userError
          s!"the peer did not record {repr name} and the start did not return within its bound")
      else do
        sleepMs clock 5
        awaitUpgradeOrStart clock events name cell deadlineNs

/-- Wait for the start cell to be filled, bounded by the absolute instant. -/
private partial def awaitCell (clock : Runtime.Clock) (cell : StartCell) (deadlineNs : Nat) :
    Task.EAsync IO.Error (Option (Except Nats.Transport.LeanIn.ConnectionError Unit)) := do
  match ← liftIOAsync cell.read with
  | some value => pure (some value)
  | none =>
    let now ← liftIOAsync clock.now
    if now ≥ deadlineNs then pure none
    else do
      sleepMs clock 5
      awaitCell clock cell deadlineNs

/-- Run a scenario body on a fresh executor. -/
private def scenarioFrom (tag : String)
    (action : Runtime.Executor 1024 → Task.EAsync IO.Error (List Relation)) :
    IO (List Relation) := do
  match ← runClient tag action with
  | .error error => throw (IO.userError s!"{tag}: {error}")
  | .ok relations => pure relations

/-- The absolute instant a peer-event wait may run to. -/
private def peerDeadline (clock : Runtime.Clock) (milliseconds : Nat) :
    Task.EAsync IO.Error Nat := do
  return (← liftIOAsync clock.now) + milliseconds * 1000000

/-! ### The held-Upgrade observations -/

/-- Reveal a computation's `IO.Error` failure as its `Except` value without
losing the channel it already carries. -/
private def captureIO {α : Type} (a : Task.EAsync IO.Error α) :
    Task.EAsync IO.Error (Except IO.Error α) :=
  ⟨fun k ctx => a.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-- A millisecond offset in the harness clock's nanosecond instants. -/
private def harnessNanos (milliseconds : Nat) : Nat := milliseconds * 1000000

/-- Schedule an inert marker one `offsetMs` past the harness clock's current
instant and advance to the earliest pending timer. The marker is what lets a
clock with no timer advance at all; the value is the instant reached, and `none`
means nothing was pending. The offset is milliseconds, the harness instant is
nanoseconds. -/
private def advanceHarnessTo (harness : LeanIn.Runtime.HarnessClock) (offsetMs : Nat) :
    Task.EAsync IO.Error (Option Nat) := do
  let now ← liftIOAsync (LeanIn.Runtime.HarnessClock.now harness)
  liftIOAsync (LeanIn.Runtime.HarnessClock.schedule harness (now + harnessNanos offsetMs) (pure ()))
  let advanced ← liftIOAsync (LeanIn.Runtime.HarnessClock.advance harness)
  if advanced then
    pure (some (← liftIOAsync (LeanIn.Runtime.HarnessClock.now harness)))
  else pure none

/-- Wait on the live clock until the harness clock has a pending timer, returning
its count. `none` is the live safety bound expiring first; the count is only ever
reported as evidence, never used as a deadline. -/
private partial def awaitHarnessTimers (clock : Runtime.Clock)
    (harness : LeanIn.Runtime.HarnessClock) (deadlineNs : Nat) :
    Task.EAsync IO.Error (Option Nat) := do
  let pending ← liftIOAsync (LeanIn.Runtime.HarnessClock.pending harness)
  if pending > 0 then pure (some pending)
  else
    let now ← liftIOAsync clock.now
    if now ≥ deadlineNs then pure none
    else do
      sleepMs clock 5
      awaitHarnessTimers clock harness deadlineNs

/-- Render a harness instant in milliseconds, or the absence of one, for a
relation detail. -/
private def renderMillis : Option Nat → String
  | some instant => toString (instant / 1000000)
  | none => "no instant"

/-- Render a harness timer count, or the absence of one, for a relation detail. -/
private def renderCount : Option Nat → String
  | some count => toString count
  | none => "no"

/-- The four relations a held-Upgrade scenario reports when it could not reach
its observations: every named assertion fails on the result rather than the run
exiting as a setup error. -/
private def heldUpgradeFailureRelations (scheme : String) (detail : String) :
    List Relation :=
  [ s!"{scheme}-start-pending-while-upgrade-held",
    s!"{scheme}-start-pending-at-4999-ms",
    s!"{scheme}-greeting-timeout-after-upgrade",
    s!"{scheme}-greeting-timeout-closes-socket" ].map fun name =>
    { name := name, holds := false, detail := detail }

/-- The held-Upgrade observations shared by `WS8` and `WSS7`: with the `101`
withheld, advance 6000 ms past the 5000 ms budget and require the start still
pending; release the `101`, require exactly one freshly armed greeting timer,
advance to 4999 ms of that budget and require the start still pending at that
exact instant, then advance the final millisecond and require the typed timeout
at exactly 5000 ms and the peer's end observation. No step waits out live time
for the greeting. -/
private def heldUpgradeMeasure (scheme : String) (clock : Runtime.Clock)
    (harness : LeanIn.Runtime.HarnessClock) (cell : StartCell)
    (holdDeadlineNs : Nat) (events : IO (List String))
    (release : Task.EAsync IO.Error Unit) (closeEvent : String)
    (observeEnd : IO (Bool × String)) :
    Task.EAsync IO.Error (List Relation) := do
  let held ← awaitUpgradeOrStart clock events "upgrade request parsed" cell holdDeadlineNs
  if !held then do
    match ← liftIOAsync cell.read with
    | some result =>
      pure (heldUpgradeFailureRelations scheme
        s!"the public Connection.startOn returned {renderAttempt result} before the peer parsed and \
held the Upgrade request")
    | none =>
      pure (heldUpgradeFailureRelations scheme
        "the peer never parsed the Upgrade request and the start had not returned within the \
driver's live bound")
  else do
    let heldInstant ← advanceHarnessTo harness 6000
    let heldCell ← liftIOAsync cell.read
    let heldPending ← liftIOAsync (LeanIn.Runtime.HarnessClock.pending harness)
    let heldOk := heldInstant == some (harnessNanos 6000) && heldCell.isNone && heldPending == 0
    release
    let armDeadline ← peerDeadline clock 5000
    let armed ← if heldOk then awaitHarnessTimers clock harness armDeadline else pure none
    let armedInstant ← liftIOAsync (LeanIn.Runtime.HarnessClock.now harness)
    let at4999 ← if armed == some 1 then advanceHarnessTo harness 4999 else pure none
    let pending4999 ← liftIOAsync (LeanIn.Runtime.HarnessClock.pending harness)
    let cell4999 ← liftIOAsync cell.read
    let at4999Ok := armed == some 1 && at4999 == some (harnessNanos 10999) &&
      pending4999 == 1 && cell4999.isNone
    let finalInstant ←
      if at4999 == some (harnessNanos 10999) then advanceHarnessTo harness 1 else pure none
    let resultDeadline ← peerDeadline clock 5000
    let result? ← if finalInstant.isSome then awaitCell clock cell resultDeadline else pure none
    let timedOut := match result? with
      | some result => greetingTimedOut 5000 result
      | none => false
    let startOutcome := match result? with
      | some result => s!"returned {renderAttempt result}"
      | none => "had not returned within the driver's live bound"
    let closeDeadline ← peerDeadline clock 5000
    let closeEvents? ← awaitPeerLog clock events
      (fun entries => entries.contains closeEvent) closeDeadline
    let (endSeen, closeDetail) ← liftIOAsync observeEnd
    pure
      [ { name := s!"{scheme}-start-pending-while-upgrade-held", holds := heldOk,
          detail := s!"the peer parsed the Upgrade request and withheld its 101; the 6000 ms \
advance reached {renderMillis heldInstant}, the start cell was empty: {heldCell.isNone}, and \
{heldPending} harness timer(s) were pending" },
        { name := s!"{scheme}-start-pending-at-4999-ms", holds := at4999Ok,
          detail := s!"the released greeting wait was observed with {renderCount armed} pending \
timer(s) at harness instant {renderMillis armedInstant}; the advance to 4999 ms of that fresh \
budget reached \
{renderMillis at4999} with {pending4999} timer(s) pending and the start cell empty: \
{cell4999.isNone}" },
        { name := s!"{scheme}-greeting-timeout-after-upgrade",
          holds := finalInstant == some (harnessNanos 11000) && timedOut,
          detail := s!"the final millisecond advance reached {renderMillis finalInstant} of the \
fresh 5000 ms budget and the start {startOutcome}" },
        { name := s!"{scheme}-greeting-timeout-closes-socket",
          holds := endSeen && closeEvents?.isSome,
          detail := s!"the peer's end observation: {closeDetail}; its log was \
{repr (closeEvents?.getD [])}" } ]

/-! ### The harness clock for a client on an owner loop -/

/-- Arm one harness deadline in the clock's own advance list, deciding the
outcome at fire time exactly as the harness clock does off a carrier loop, and
returning the retirement call that drops it again. -/
private def armHarnessOffLoop (harness : Runtime.HarnessClock) (instant : Nat)
    (cancel : Task.Cancel) (fire onCancel : IO Unit) : IO (IO Unit) := do
  let id ← Runtime.HarnessClock.scheduleId harness instant (do
    if ← Task.Cancel.isSet cancel then onCancel else fire)
  return (Runtime.HarnessClock.cancelTimer harness id)

/-- The harness clock a client reads while it runs on a carrier loop the
scenario owns. The reading, the `swept` stall mode and the advance list are the
harness clock's: `HarnessClock.advance` moves its instant and fires what is due
from that list, and `HarnessClock.pending` counts it. Only `sleep`, `schedule`
and `scheduleCancel` differ: each inserts its deadline in the list on the
calling thread and returns once the insertion is complete, so the deadline
never joins the loop's wheel and the harness reading is never installed as that
loop's time base. The live timers a channel's establishment armed on the wheel
therefore keep the reading they were measured on, and every harness deadline
fires when the scenario advances the harness. -/
private def harnessClockOffLoop (harness : Runtime.HarnessClock) : Runtime.Clock :=
  { (Runtime.HarnessClock.clock harness) with
    sleep := fun d => ⟨fun k ctx => do
      let fire : IO Unit := do ctx.resumeShared (Task.Item.ofDeferred ctx (k ()))
      let now ← Runtime.HarnessClock.now harness
      let _ ← armHarnessOffLoop harness (now + harnessNanos d.toInt.toNat)
        ctx.cancel fire fire
      return ()⟩
    schedule := fun d cancel fire => do
      let now ← Runtime.HarnessClock.now harness
      let _ ← armHarnessOffLoop harness (now + harnessNanos d.toInt.toNat)
        cancel fire (pure ())
      pure ()
    scheduleCancel := fun d cancel fire onCancel => do
      let now ← Runtime.HarnessClock.now harness
      armHarnessOffLoop harness (now + harnessNanos d.toInt.toNat) cancel fire onCancel }

/-- `harnessClockOffLoop` with the wake `HarnessClock.clockWithWake` adds: each
registration is followed by a marker on the scenario's shared inject, so a
driver parked on its own executor runs again once the deadline list changed. -/
private def harnessClockOffLoopWithWake (harness : Runtime.HarnessClock)
    (push : Task.Item → BaseIO Unit) : Runtime.Clock :=
  let base := harnessClockOffLoop harness
  { base with
    schedule := fun d cancel fire => do
      base.schedule d cancel fire
      push (Task.Item.ofAction (pure ()))
    scheduleCancel := fun d cancel fire onCancel => do
      let retire ← base.scheduleCancel d cancel fire onCancel
      push (Task.Item.ofAction (pure ()))
      return retire }

/-! ### `WS1` and `WSS1` — publish and flush through the real broker -/

private def successTraceBody {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (broker : Broker) (scheme subject : String)
    (payload : ByteArray) (cert : System.FilePath) :
    Task.EAsync IO.Error (List Relation) := do
  let endpoint :=
    if scheme == "wss" then
      Nats.Transport.LeanIn.Endpoint.wss "127.0.0.1" broker.port
        { caFile := some cert }
    else
      Nats.Transport.LeanIn.Endpoint.ws "127.0.0.1" broker.port
  match ← captureClient (startSession executor
      { endpoint, connectTimeoutMs := 5000 }) with
  | .error error =>
    pure (startFailureRelations s!"{scheme}-start-succeeds"
      [s!"{scheme}-trace-binds-publication"] error)
  | .ok client => do
    let (published, flushed, closed) ← publishFlushClose client subject payload
    let traceDetail ← match published, flushed with
      | .ok (), some (.ok ()) => do
        let rows ← liftIOAsync (pollTrace broker
          (fun rows => publicationPresent rows subject payload) 5000)
        pure (publicationTraceDetail rows subject payload (scheme == "wss"))
      | _, _ => pure (some "the publish and flush did not both succeed")
    let flushOk := match flushed with
      | some result => result.isOk
      | none => false
    pure
      [ { name := s!"{scheme}-start-succeeds", holds := true,
          detail := "the public Connection.startOn returned the established connection" },
        { name := s!"{scheme}-publish-and-flush",
          holds := published.isOk && flushOk,
          detail := s!"the publish returned {renderAttempt published}; the flush \
{match flushed with | none => "was not attempted" | some result => renderAttempt result}" },
        { name := s!"{scheme}-release-succeeds", holds := closed.isOk,
          detail := renderAttempt closed },
        { name := s!"{scheme}-trace-binds-publication", holds := traceDetail.isNone,
          detail := traceDetail.getD
            (if scheme == "wss" then
              "the broker's trace binds the accepted connection to the CONNECT it parsed, the \
PUB, its exact payload, and the flush PING/PONG"
            else
              "the broker's trace binds the accepted connection to the PUB, its exact payload, \
and the flush PING/PONG") } ]

/-- `WS1`: the public client publishes and flushes over the loopback WebSocket
broker. -/
private def scenarioWs1 : IO (List Relation) := do
  withBroker "ws" "" "" fun broker => do
    scenarioFrom "WS1" fun executor =>
      successTraceBody executor broker "ws" ws1Subject ws1Payload ""

/-- `WSS1`: the public client publishes and flushes over the verified loopback
TLS WebSocket broker. -/
private def scenarioWss1 : IO (List Relation) :=
  withWssMaterial fun material =>
    withBroker "wss" material.cert material.key fun broker => do
      scenarioFrom "WSS1" fun executor =>
        successTraceBody executor broker "wss" wss1Subject wss1Payload material.ca

/-! ### `WS2`–`WS8` — the controlled plaintext peers -/

/-- `WS2`: a binary WebSocket message carries the peer's `MSG`, and the
application reads exactly the peer's subject and payload bytes. -/
private def ws2Body {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : NatsTransportLeanInTest.ClientPeers.WsPeer) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  match ← captureClient (startSession executor
      { endpoint := .ws "127.0.0.1" peer.port, connectTimeoutMs := 5000 }) with
  | .error error =>
    pure (startFailureRelations "ws-start-succeeds" ["ws-binary-binds-peer-msg"] error)
  | .ok client => do
    match ← captureClient
        (Nats.Transport.LeanIn.Client.subscribe client
          NatsTransportLeanInTest.ClientPeers.wsFrameSubject) with
    | .error error => do
      closeClient client
      pure
        [ { name := "ws-start-succeeds", holds := true,
            detail := "the public Connection.startOn returned the established connection" },
          { name := "ws-binary-binds-peer-msg", holds := false,
            detail := s!"the public Client.subscribe failed: {error.message}" } ]
    | .ok subscription => do
      let next ← nextWithin clock 5000 subscription
      let observed ← liftIOAsync peer.observation
      let holds :=
        match next, observed.deliveredSubject, observed.deliveredPayload with
        | some (.ok (.ok (some msg))), some peerSubject, some peerPayload =>
          messageSubject msg == peerSubject &&
            msg.payload.toByteArray == peerPayload && observed.binarySent
        | _, _, _ => false
      closeClient client
      let peerPayload := observed.deliveredPayload.getD ByteArray.empty
      let appPayload := match next with
        | some (.ok (.ok (some msg))) => bytesHex msg.payload.toByteArray
        | _ => "no message"
      pure
        [ { name := "ws-start-succeeds", holds := true,
            detail := "the public Connection.startOn returned the established connection" },
          { name := "ws-binary-binds-peer-msg", holds := holds,
            detail := s!"the application read payload {appPayload} with \
{renderNext next}; the peer's binary MSG named subject {repr observed.deliveredSubject} with \
payload {bytesHex peerPayload}" } ]

/-- `WS3`: a text frame ends the public read without a value, and the client's
typed terminal result is the text-frame refusal. -/
private def ws3Body {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : NatsTransportLeanInTest.ClientPeers.WsPeer) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  match ← captureClient (startSession executor
      { endpoint := .ws "127.0.0.1" peer.port, connectTimeoutMs := 5000 }) with
  | .error error =>
    pure (startFailureRelations "ws-start-succeeds"
      ["ws-text-frame-positive-control", "ws-text-frame-no-value",
       "ws-text-frame-typed-cause"] error)
  | .ok client => do
    match ← captureClient
        (Nats.Transport.LeanIn.Client.subscribe client
          NatsTransportLeanInTest.ClientPeers.wsFrameSubject) with
    | .error error => do
      let _ ← captureClient (Nats.Transport.LeanIn.Connection.close client)
      pure
        [ { name := "ws-start-succeeds", holds := true,
            detail := "the public Connection.startOn returned the established connection" },
          { name := "ws-text-frame-positive-control", holds := false,
            detail := s!"the public Client.subscribe failed before the control read: \
{error.message}" },
          { name := "ws-text-frame-no-value", holds := false,
            detail := s!"the public Client.subscribe failed before a next result: {error.message}" },
          { name := "ws-text-frame-typed-cause", holds := false,
            detail := s!"the public Client.subscribe failed before the terminal assertion: \
{error.message}" } ]
    | .ok subscription => do
      let control ← nextWithin clock 5000 subscription
      let afterText ← nextWithin clock 5000 subscription
      let detailed ← detailedWithin clock 5000 client
      let observed ← liftIOAsync peer.observation
      let controlPayload := observed.deliveredPayload.getD ByteArray.empty
      let positiveControl :=
        match control, observed.deliveredSubject, observed.deliveredPayload with
        | some (.ok (.ok (some msg))), some peerSubject, some peerPayload =>
          !endedNext control && observed.binarySent &&
            messageSubject msg == peerSubject &&
            msg.payload.toByteArray == peerPayload
        | _, _, _ => false
      let noValue := endedNext afterText && observed.textSent
      pure
        [ { name := "ws-start-succeeds", holds := true,
            detail := "the public Connection.startOn returned the established connection" },
          { name := "ws-text-frame-positive-control", holds := positiveControl,
            detail := s!"the first Subscription.next returned {renderNext control} (endedNext \
{endedNext control}); the peer's binary MSG named subject {repr observed.deliveredSubject} with \
payload {bytesHex controlPayload}, and its binary frame was sent: {observed.binarySent}" },
          { name := "ws-text-frame-no-value", holds := noValue,
            detail := s!"the second Subscription.next returned {renderNext afterText} (endedNext \
{endedNext afterText}); the peer sent a text frame: {observed.textSent}" },
          { name := "ws-text-frame-typed-cause", holds := detailedTextRefusal detailed,
            detail := renderDetailed detailed } ]

/-- `WS4`: the peer delivers one application `MSG` as an initial binary
fragment plus its continuation, and the application reads exactly the peer's
subject and payload bytes. -/
private def ws4Body {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : NatsTransportLeanInTest.ClientPeers.WsPeer) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  match ← captureClient (startSession executor
      { endpoint := .ws "127.0.0.1" peer.port, connectTimeoutMs := 5000 }) with
  | .error error =>
    pure (startFailureRelations "ws-start-succeeds"
      ["ws-fragmented-msg-binds-peer-msg", "ws-fragmented-msg-peer-observed"] error)
  | .ok client => do
    match ← captureClient
        (Nats.Transport.LeanIn.Client.subscribe client
          NatsTransportLeanInTest.ClientPeers.wsFragmentedSubject) with
    | .error error => do
      closeClient client
      pure
        [ { name := "ws-start-succeeds", holds := true,
            detail := "the public Connection.startOn returned the established connection" },
          { name := "ws-fragmented-msg-binds-peer-msg", holds := false,
            detail := s!"the public Client.subscribe failed: {error.message}" },
          { name := "ws-fragmented-msg-peer-observed", holds := false,
            detail := "no subscription existed for the peer to deliver its fragmented MSG to" } ]
    | .ok subscription => do
      let next ← nextWithin clock 5000 subscription
      let deadline ← peerDeadline clock 5000
      let events? ← awaitPeerLog clock peer.events
        (fun entries =>
          entries.contains "MSG first binary fragment sent" &&
            entries.contains "MSG continuation fragment sent") deadline
      let observed ← liftIOAsync peer.observation
      let binds :=
        match next, observed.deliveredSubject, observed.deliveredPayload with
        | some (.ok (.ok (some msg))), some peerSubject, some peerPayload =>
          messageSubject msg == peerSubject &&
            msg.payload.toByteArray == peerPayload
        | _, _, _ => false
      closeClient client
      let peerPayload := observed.deliveredPayload.getD ByteArray.empty
      let appPayload := match next with
        | some (.ok (.ok (some msg))) => bytesHex msg.payload.toByteArray
        | _ => "no message"
      pure
        [ { name := "ws-start-succeeds", holds := true,
            detail := "the public Connection.startOn returned the established connection" },
          { name := "ws-fragmented-msg-binds-peer-msg", holds := binds,
            detail := s!"the application read payload {appPayload} with {renderNext next}; \
the peer's fragmented MSG named subject {repr observed.deliveredSubject} with payload \
{bytesHex peerPayload}" },
          { name := "ws-fragmented-msg-peer-observed",
            holds := observed.fragmentedMsgSent && events?.isSome,
            detail := s!"the peer wrote the MSG as an initial binary fragment and a \
continuation: {observed.fragmentedMsgSent}; its log was {repr (events?.getD [])}" } ]

/-- `WS5`: the peer's ping is answered with its exact payload, and the public
client then completes a publish. -/
private def ws5Body {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : NatsTransportLeanInTest.ClientPeers.WsPeer) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  match ← captureClient (startSession executor
      { endpoint := .ws "127.0.0.1" peer.port, connectTimeoutMs := 5000 }) with
  | .error error =>
    pure (startFailureRelations "ws-start-succeeds"
      ["ws-ping-pong-payload", "ws-usable-after-ping"] error)
  | .ok client => do
    let pongDeadline ← peerDeadline clock 5000
    let pong? ← awaitPeerLog clock peer.events
      (fun entries => entries.contains "pong frame received") pongDeadline
    let published ← captureClient
      (Nats.Transport.LeanIn.Client.publish client ws5Subject ws5Payload)
    let publishDeadline ← peerDeadline clock 5000
    let publishEntry := s!"PUB {ws5Subject} {(String.fromUTF8? ws5Payload).getD ""}"
    let pub? ← awaitPeerLog clock peer.events
      (fun entries => entries.contains publishEntry) publishDeadline
    let observed ← liftIOAsync peer.observation
    closeClient client
    pure
      [ { name := "ws-start-succeeds", holds := true,
          detail := "the public Connection.startOn returned the established connection" },
        { name := "ws-ping-pong-payload",
          holds := observed.pongReceived == some NatsTransportLeanInTest.ClientPeers.wsPingPayload &&
            pong?.isSome,
          detail := s!"the peer sent {bytesHex NatsTransportLeanInTest.ClientPeers.wsPingPayload} \
and read {match observed.pongReceived with | none => "no pong" | some bytes => bytesHex bytes}" },
        { name := "ws-usable-after-ping",
          holds := published.isOk && pub?.isSome,
          detail := s!"the public publish returned {renderAttempt published}; the peer parsed \
{repr publishEntry}: {pub?.isSome}" } ]

/-- `WS6`: public `Connection.close` releases the socket within the observed bound;
the contract makes no Close-frame promise while the Client's read lease is held. -/
private def ws6Body {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : NatsTransportLeanInTest.ClientPeers.WsPeer) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  match ← captureClient (startSession executor
      { endpoint := .ws "127.0.0.1" peer.port, connectTimeoutMs := 5000 }) with
  | .error error =>
    pure (startFailureRelations "ws-start-succeeds"
      ["ws-close-bounded", "ws-close-observed"] error)
  | .ok client => do
    let begun ← liftIOAsync IO.monoMsNow
    let closed? ← closeWithin clock closeWatchdogMs client
    let ended ← liftIOAsync IO.monoMsNow
    let elapsed := ended - begun
    let closeOk := match closed? with
      | some (.ok (.ok ())) => true
      | _ => false
    let deadline ← peerDeadline clock 5000
    let events? ← awaitPeerLog clock peer.events
      (fun entries => entries.contains "connection ended")
      deadline
    let observed ← liftIOAsync peer.observation
    pure
      [ { name := "ws-start-succeeds", holds := true,
          detail := "the public Connection.startOn returned the established connection" },
        { name := "ws-close-bounded", holds := closeOk && elapsed ≤ closeObservedLimitMs,
          detail := s!"the public Connection.close returned {renderUnit closed?} after {elapsed} ms; \
the WebSocket wait is {closeWaitMs} ms, the observation allowance is {closeSchedulingGraceMs} ms \
(threshold {closeObservedLimitMs} ms), and the {closeWatchdogMs} ms watchdog only bounds a hang" },
        { name := "ws-close-observed",
          holds := observed.endSeen && events?.isSome,
          detail := s!"the peer observed the connection end: {observed.endSeen}; its log was \
{repr (events?.getD [])}" } ]

/-- `WS7`: a refused plaintext Upgrade is the channel's establishment `connect`
failure. -/
private def ws7Body {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : NatsTransportLeanInTest.ClientPeers.WsPeer) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let result ← attempt executor
    { endpoint := .ws "127.0.0.1" peer.port, connectTimeoutMs := 5000 }
  let refusalIsConnect :=
    wsUpgradeRefusal result && (connectDescription result).contains "HTTP 403"
  let events? ← if refusalIsConnect then do
    let deadline ← peerDeadline clock 5000
    awaitPeerLog clock peer.events
      (fun entries => entries.contains "upgrade refused") deadline
  else
    pure none
  pure
    [ { name := "ws-upgrade-refusal-is-connect",
        holds := refusalIsConnect,
        detail := s!"the public Connection.startOn returned {renderAttempt result}; the description \
was {repr (connectDescription result)}" },
      { name := "ws-upgrade-refused-observed", holds := events?.isSome,
        detail := s!"the peer's log was {repr (events?.getD [])}" } ]

/-- `WS8`: the greeting deadline begins after the Upgrade and is driven by the
injected harness clock. The peer holds its 101 until the driver releases it, so
the 6000 ms advance happens while `Connection.startOn` is still in `Channel.connect`. -/
private def ws8Body {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : NatsTransportLeanInTest.ClientPeers.WsPeer) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let harness ← liftIOAsync LeanIn.Runtime.HarnessClock.new
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let cell ← liftIOAsync StartCell.new
  let config : Nats.Transport.LeanIn.Connection.Config :=
    { endpoint := .ws "127.0.0.1" peer.port, connectTimeoutMs := 5000 }
  let deadline ← peerDeadline clock 5000
  let _ ← Task.MonadAsync.spawn
    (attemptWithClockInto executor cell config (some (harnessClockOffLoop harness)))
  let outcome ← captureIO (heldUpgradeMeasure "ws" clock harness cell deadline
    peer.events peer.releaseUpgrade "connection ended"
    (do
      let observed ← peer.observation
      pure (observed.endSeen,
        s!"the socket ended: {observed.endSeen} (a Close frame was parsed: \
{observed.closeSeen})")))
  peer.releaseUpgrade
  match outcome with
  | .ok relations => pure relations
  | .error error =>
    pure (heldUpgradeFailureRelations "ws"
      s!"the held-Upgrade observations were not reached: {error}")

/-- Run a plaintext peer scenario on the caller's owning loop and stop the
runtime down afterwards. -/
private def plainWsScenario (tag : String) (mode : NatsTransportLeanInTest.ClientPeers.WsPeerMode)
    (body : Runtime.Executor 1024 →
      NatsTransportLeanInTest.ClientPeers.WsPeer → Task.EAsync IO.Error (List Relation)) :
    IO (List Relation) := do
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  match ← runOnOwnerLoop tag executor
      (NatsTransportLeanInTest.ClientPeers.WsPeer.start mode
        Http.WebSocket.Handshake.acceptKey)
      (fun executor peer => body executor peer) with
  | (_, .error error) => throw (IO.userError s!"{tag}: {error}")
  | (_, .ok relations) => pure relations

/-! ### `WSS2`–`WSS7` — verified route faults and the secure greeting timeout -/

/-- `WSS2`: an untrusted chain is a typed TLS establishment failure, and the
matching-trust control completes. -/
private def wss2Body {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (material : WssMaterial) (broker : Broker) :
    Task.EAsync IO.Error (List Relation) := do
  let failing ← attempt executor
    { endpoint := .wss "127.0.0.1" broker.port { caFile := some material.otherCa },
      connectTimeoutMs := 5000 }
  let control ← startFlushAttempt executor
    { endpoint := .wss "127.0.0.1" broker.port { caFile := some material.ca },
      connectTimeoutMs := 5000 }
  pure
    [ { name := "wss-untrusted-chain-is-tls", holds := tlsConnectRefusal failing,
        detail := s!"the public Connection.startOn returned {renderAttempt failing}; the description \
was {repr (connectDescription failing)}" },
      { name := "wss-trusted-control-succeeds", holds := control.succeeded,
        detail := renderControl control } ]

/-- `WSS3`: a certificate that does not name the configured address is a typed
TLS establishment failure, and the matching-address control completes. -/
private def wss3Body {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (material : WssMaterial) (broker : Broker) :
    Task.EAsync IO.Error (List Relation) := do
  let failing ← attempt executor
    { endpoint := .wss "0.0.0.0" broker.port { caFile := some material.ca },
      connectTimeoutMs := 5000 }
  let control ← startFlushAttempt executor
    { endpoint := .wss "127.0.0.1" broker.port { caFile := some material.ca },
      connectTimeoutMs := 5000 }
  pure
    [ { name := "wss-name-mismatch-is-tls", holds := tlsConnectRefusal failing,
        detail := s!"the public Connection.startOn returned {renderAttempt failing}; the description \
was {repr (connectDescription failing)}" },
      { name := "wss-matching-host-control-succeeds", holds := control.succeeded,
        detail := renderControl control } ]

/-- `WSS4`: a peer that ends the handshake with a fatal alert is a typed TLS
establishment failure, paired with an accepted control. -/
private def wss4Body {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (material : WssMaterial) (broker : Broker)
    (peer : NatsTransportLeanInTest.ClientPeers.TlsAlertPeer) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let control ← startFlushAttempt executor
    { endpoint := .wss "127.0.0.1" broker.port { caFile := some material.ca },
      connectTimeoutMs := 5000 }
  let failing ← attempt executor
    { endpoint := .wss "127.0.0.1" peer.port {}, connectTimeoutMs := 5000 }
  let hello ← liftIOAsync peer.helloBytes
  let helloOk := hello.size ≥ 5 && hello.get! 0 == (0x16 : UInt8) &&
    hello.get! 1 == (0x03 : UInt8)
  let events ← liftIOAsync peer.events
  pure
    [ { name := "wss-invalid-handshake-is-tls", holds := tlsConnectRefusal failing,
        detail := s!"the public Connection.startOn returned {renderAttempt failing}; the description \
was {repr (connectDescription failing)}" },
      { name := "wss-invalid-handshake-peer-observed", holds := helloOk,
        detail := s!"the peer read the client's TLS record header: {bytesHex hello}" },
      { name := "wss-invalid-handshake-alert-sent", holds := events.contains "alert sent",
        detail := s!"the peer's log was {repr events}" },
      { name := "wss-accepted-control-succeeds", holds := control.succeeded,
        detail := renderControl control } ]

/-- `WSS5`: a TLS-valid peer that refuses the Upgrade is a typed TLS
establishment failure, paired with an accepted control. -/
private def wss5Body {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (material : WssMaterial) (broker : Broker)
    (peer : NatsTransportLeanInTest.ClientPeers.WssPeer) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks clock)
  let control ← startFlushAttempt executor
    { endpoint := .wss "127.0.0.1" broker.port { caFile := some material.ca },
      connectTimeoutMs := 5000 }
  let failing ← attempt executor
    { endpoint := .wss "127.0.0.1" peer.port { caFile := some material.ca },
      connectTimeoutMs := 5000 }
  let refusalIsTls :=
    tlsConnectRefusal failing && (connectDescription failing).contains "HTTP 403"
  let events? ← if refusalIsTls then do
    let deadline ← peerDeadline clock 5000
    awaitPeerLog clock peer.events
      (fun entries => entries.contains "upgrade refused") deadline
  else
    pure none
  pure
    [ { name := "wss-upgrade-refusal-is-tls",
        holds := refusalIsTls,
        detail := s!"the public Connection.startOn returned {renderAttempt failing}; the description \
was {repr (connectDescription failing)}" },
      { name := "wss-upgrade-refused-observed", holds := events?.isSome,
        detail := s!"the peer's log was {repr (events?.getD [])}" },
      { name := "wss-accepted-control-succeeds", holds := control.succeeded,
        detail := renderControl control } ]

/-- `WSS6`: after a successful public start, cutting the secure stream without
`close_notify` keeps the nested WebSocket/transport cause. -/
private def wss6Body {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (material : WssMaterial)
    (peer : NatsTransportLeanInTest.ClientPeers.WssPeer) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks clock)
  match ← captureClient (startSession executor
      { endpoint := .wss "127.0.0.1" peer.port { caFile := some material.ca },
        connectTimeoutMs := 5000, allowReconnect := false }) with
  | .error error =>
    pure (startFailureRelations "wss-start-succeeds"
      ["wss-truncation-keeps-nested-transport", "wss-truncation-peer-observed"] error)
  | .ok client => do
    peer.cutNow
    let detailed ← detailedWithin clock 5000 client
    let deadline ← peerDeadline clock 5000
    let events? ← awaitPeerLog clock peer.events
      (fun entries => entries.contains "front closed") deadline
    let cutPerformed ← liftIOAsync (do return (← peer.observation).cutPerformed)
    pure
      [ { name := "wss-start-succeeds", holds := true,
          detail := "the public Connection.startOn returned the established connection" },
        { name := "wss-truncation-keeps-nested-transport",
          holds := detailedWebSocketTransportIo detailed,
          detail := renderDetailed detailed },
        { name := "wss-truncation-peer-observed",
          holds := cutPerformed && events?.isSome,
          detail := s!"the peer cut the connection: {cutPerformed}; its log was \
{repr (events?.getD [])}" } ]

/-- `WSS7`: the secure greeting deadline begins after the Upgrade and is driven
by the injected harness clock. The peer completes TLS, then holds its 101 until
the driver releases it, so the 6000 ms advance happens while `Connection.startOn` is
still in `Channel.connect`. -/
private def wss7Body {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (material : WssMaterial)
    (peer : NatsTransportLeanInTest.ClientPeers.WssPeer) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let harness ← liftIOAsync LeanIn.Runtime.HarnessClock.new
  let _ ← Task.MonadAsync.spawn (peer.serve hooks clock)
  let cell ← liftIOAsync StartCell.new
  let config : Nats.Transport.LeanIn.Connection.Config :=
    { endpoint := .wss "127.0.0.1" peer.port { caFile := some material.ca },
      connectTimeoutMs := 5000 }
  let deadline ← peerDeadline clock 10000
  let _ ← Task.MonadAsync.spawn
    (attemptWithClockInto executor cell config (some (harnessClockOffLoop harness)))
  let outcome ← captureIO (heldUpgradeMeasure "wss" clock harness cell deadline
    peer.events peer.releaseUpgrade "TLS child output ended"
    (do
      let observed ← peer.observation
      pure (observed.endSeen,
        s!"the TLS session ended: {observed.endSeen} (a Close frame was answered: \
{observed.closeAnswered})")))
  peer.releaseUpgrade
  match outcome with
  | .ok relations => pure relations
  | .error error =>
    pure (heldUpgradeFailureRelations "wss"
      s!"the held-Upgrade observations were not reached: {error}")

private def scenarioWs2 : IO (List Relation) :=
  plainWsScenario "WS2" .binaryDelivery ws2Body

private def scenarioWs3 : IO (List Relation) :=
  plainWsScenario "WS3" .textRefusal ws3Body

private def scenarioWs4 : IO (List Relation) :=
  plainWsScenario "WS4" .fragmentedMsg ws4Body

private def scenarioWs5 : IO (List Relation) :=
  plainWsScenario "WS5" .pingPong ws5Body

private def scenarioWs6 : IO (List Relation) :=
  plainWsScenario "WS6" .binaryDelivery ws6Body

private def scenarioWs7 : IO (List Relation) :=
  plainWsScenario "WS7" .refuseUpgrade ws7Body

private def scenarioWs8 : IO (List Relation) :=
  plainWsScenario "WS8" .heldUpgrade ws8Body

private def scenarioWss2 : IO (List Relation) :=
  withWssMaterial fun material =>
    withBroker "wss" material.cert material.key fun broker => do
      scenarioFrom "WSS2" fun executor => wss2Body executor material broker

private def scenarioWss3 : IO (List Relation) :=
  withWssMaterial fun material =>
    withBroker "wss" material.cert material.key fun broker => do
      scenarioFrom "WSS3" fun executor => wss3Body executor material broker

private def scenarioWss4 : IO (List Relation) :=
  withWssMaterial fun material =>
    withBroker "wss" material.cert material.key fun broker => do
      let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
      match ← runOnOwnerLoop "WSS4" executor
          NatsTransportLeanInTest.ClientPeers.TlsAlertPeer.start
          (fun executor peer => wss4Body executor material broker peer) with
      | (_, .error error) => throw (IO.userError s!"WSS4: {error}")
      | (_, .ok relations) => pure relations

private def scenarioWss5 : IO (List Relation) :=
  withWssMaterial fun material =>
    withBroker "wss" material.cert material.key fun broker => do
      let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
      let outcome ← runOnOwnerLoop "WSS5" executor
        (NatsTransportLeanInTest.ClientPeers.WssPeer.start
          .refuseUpgrade material.cert material.key Http.WebSocket.Handshake.acceptKey)
        (fun executor peer => wss5Body executor material broker peer)
        (fun peer => peer.shutdown)
      match outcome with
      | (_, .error error) => throw (IO.userError s!"WSS5: {error}")
      | (_, .ok relations) => pure relations

private def scenarioWss6 : IO (List Relation) :=
  withWssMaterial fun material => do
    let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
    let outcome ← runOnOwnerLoop "WSS6" executor
      (NatsTransportLeanInTest.ClientPeers.WssPeer.start
        .establishedCut material.cert material.key Http.WebSocket.Handshake.acceptKey)
      (fun executor peer => wss6Body executor material peer)
      (fun peer => peer.shutdown)
    match outcome with
    | (_, .error error) => throw (IO.userError s!"WSS6: {error}")
    | (_, .ok relations) => pure relations

private def scenarioWss7 : IO (List Relation) :=
  withWssMaterial fun material => do
    let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
    let outcome ← runOnOwnerLoop "WSS7" executor
      (NatsTransportLeanInTest.ClientPeers.WssPeer.start
        .heldUpgrade material.cert material.key Http.WebSocket.Handshake.acceptKey)
      (fun executor peer => wss7Body executor material peer)
      (fun peer => peer.shutdown)
    match outcome with
    | (_, .error error) => throw (IO.userError s!"WSS7: {error}")
    | (_, .ok relations) => pure relations

/-! ## `fetch` — a pull consumer's reply inbox and batch

The `fetch` selector drives public `Client.fetch` against a controlled loopback
peer and needs no broker. The peer parses the caller's `SUB` and `PUB`, answers
the consumer-next request on the inbox the request names, and records the
subjects and sids it parsed and the sids the caller withdrew. A reply's message
subject is the request's inbox, so the same scripted peer answers both the
public fetch and a request-style scaffold, and the relation binds the message
to that exact inbox rather than to an incidental stream subject. -/

/-- The inbox id the fetch scenarios configure, so the inboxes the peer must
parse are derived from the same value the client was started with. -/
private def fetchInboxId : String := "fetchcontracts"

/-- The stream a fetch request names. -/
private def fetchStreamName : String := "ORDERS"

/-- The consumer a fetch request names. -/
private def fetchConsumerName : String := "WORKERS"

/-- The consumer-next subject the production rule publishes for a stream and
consumer. -/
private def fetchRequestSubject (stream consumer : String) : String :=
  s!"$JS.API.CONSUMER.MSG.NEXT.{stream}.{consumer}"

/-- The reply inbox the production rule allocates for the `counter`-th fetch on
a client configured with `inboxId`. -/
private def fetchInbox (inboxId : String) (counter : Nat) : String :=
  s!"FETCH.{inboxId}.{counter}"

/-- One frame the controlled peer sends on a fetch's reply inbox. -/
private inductive FetchReply where
  /-- A status header with the code and description the server sent. -/
  | status (code : Nat) (description : String)
  /-- A delivery with its acknowledgement reply and body. -/
  | delivery (reply : Option String) (payload : ByteArray)

/-- One status frame on `subject`, routed to `sid`. -/
private def fetchStatusFrame (subject sid : String) (code : Nat)
    (description : String) : ByteArray :=
  let header := (s!"NATS/1.0 {code} {description}\r\n\r\n").toUTF8
  (s!"HMSG {subject} {sid} {header.size} {header.size}\r\n").toUTF8 ++ header ++
    "\r\n".toUTF8

/-- One delivery frame on `subject`, routed to `sid`. -/
private def fetchDeliveryFrame (subject sid : String) (reply : Option String)
    (payload : ByteArray) : ByteArray :=
  (s!"MSG {subject} {sid}" ++
    (match reply with
     | some reply => " " ++ reply
     | none => "") ++
    s!" {payload.size}\r\n").toUTF8 ++ payload ++ "\r\n".toUTF8

/-- The frame one scripted reply becomes on a fetch's reply inbox: the message
subject is the inbox the server publishes the reply on. -/
private def fetchFrameOf (reply : FetchReply) (inbox sid : String) : ByteArray :=
  match reply with
  | .status code description => fetchStatusFrame inbox sid code description
  | .delivery replyTo payload => fetchDeliveryFrame inbox sid replyTo payload

/-- The replies one request index is answered with. Index 0 is the bounded
batch (delivery, idle heartbeat, delivery); index 1 is the terminal status; any
later index is the local-deadline script, whose one delivery is followed by no
further reply until the caller withdraws the inbox. -/
private def fetchReplyScript (index : Nat) : List FetchReply :=
  match index with
  | 0 =>
    [ .delivery (some "ack.first") "first delivery".toUTF8,
      .status 100 "Idle",
      .delivery (some "ack.second") "second delivery".toUTF8 ]
  | 1 =>
    [ .delivery (some "ack.terminal") "terminal delivery".toUTF8,
      .status 404 "No Messages" ]
  | _ => []

/-- What the controlled peer has learned from the caller's commands. -/
private structure FetchPeerState where
  /-- Every parsed `SUB`, in wire order: subject and sid. -/
  subscriptions : List (String × String) := []
  /-- Every parsed `PUB` that named a reply, in wire order. -/
  publications : List (String × Option String) := []
  /-- Every parsed `UNSUB` sid, in wire order. -/
  unsubscribed : List String := []
  /-- How many consumer-next requests the peer has answered. -/
  requests : Nat := 0
  /-- The sid of the deadline script's one delivery, while it withholds the rest. -/
  deadlineSid : Option String := none
  /-- Whether the one deadline delivery has been sent after its probe. -/
  deliverySent : Bool := false
  /-- The C11 script's reply inbox, parsed from the `SUB`. -/
  c11Inbox : Option String := none
  /-- The C11 script's subscription sid, parsed from the `SUB`. -/
  c11Sid : Option String := none
  /-- Whether the C11 fixture has released its one reply. -/
  c11ReplySent : Bool := false
  /-- Whether the C11 peer has ended the connection after its PONG. -/
  c11Ended : Bool := false
  deriving Repr, Inhabited

/-- A controlled loopback peer for the fetch contracts. -/
private structure FetchPeer where
  listener : Runtime.Listener
  /-- The loopback port the listener accepted on. -/
  port : UInt16
  /-- The ordered events the peer learned, as text. -/
  log : Std.Mutex (List String)
  /-- The parsed subscriptions, publications and withdrawals. -/
  state : Std.Mutex FetchPeerState
  /-- Whether the peer sends the one deadline delivery on the fetch inbox's
  `SUB`, after a probe `PING`/`PONG` has shown the connection is being read. -/
  deliverOnSubscribe : Bool := false
  /-- Whether the first request is the C10 Given's one-message script. -/
  oneMessageGiven : Bool := false
  /-- Whether the scripted replies are sent on the subscription, before the
  request publish, so the fetch's reply is already queued when it receives. -/
  scriptOnSubscribe : Bool := false
  /-- Whether this peer sends one reply after the caller is parked and then
  ends the connection after the matching `PONG`. -/
  endAfterOneReply : Bool := false
  /-- The accepted connection, so the fixture can release its one reply late. -/
  conn : Std.Mutex (Option Runtime.Conn)
  /-- Resolved when the peer parses the consumer-next request, which the
  fetch's publish has put on the wire before its receive loop starts. -/
  requestCell : Task.Join Unit
  /-- The cancellation token paired with `requestCell`. -/
  requestToken : Task.Cancel
  /-- Resolved when the peer sends the one deadline delivery, before the
  client's acknowledgement that the delivery was routed. -/
  deliverySentCell : Task.Join Unit
  /-- The cancellation token paired with `deliverySentCell`. -/
  deliverySentToken : Task.Cancel
  /-- Resolved when the peer parses the `PONG` that follows its one deadline
  delivery, so the frame has been routed before the caller's deadline advances. -/
  deliveryCell : Task.Join Unit
  /-- The cancellation token paired with `deliveryCell`. -/
  deliveryToken : Task.Cancel
  /-- Resolved when the peer's read reaches the end of the connection, so the
  caller's final command log is complete before it is read. -/
  closedCell : Task.Join Unit
  /-- The cancellation token paired with `closedCell`. -/
  closedToken : Task.Cancel
  /-- Resolved when the peer parses the first `UNSUB`. -/
  withdrawnCell : Task.Join Unit
  /-- The cancellation token paired with `withdrawnCell`. -/
  withdrawnToken : Task.Cancel
  /-- Resolved when the peer parses the second `UNSUB`. -/
  withdrawnSecondCell : Task.Join Unit
  /-- The cancellation token paired with `withdrawnSecondCell`. -/
  withdrawnSecondToken : Task.Cancel

/-- Bind a loopback listener; nothing is served until `serve` runs. -/
private def FetchPeer.start : IO FetchPeer := do
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let port ← match ← Runtime.Listener.sockName listener with
    | .v4 addr => pure addr.port
    | .v6 _ =>
      throw (IO.userError "the fetch peer was bound to an IPv6 address")
  let requestCell ← (Task.Join.new : IO (Task.Join Unit))
  let requestToken ← (Task.Cancel.new : IO Task.Cancel)
  let deliverySentCell ← (Task.Join.new : IO (Task.Join Unit))
  let deliverySentToken ← (Task.Cancel.new : IO Task.Cancel)
  let deliveryCell ← (Task.Join.new : IO (Task.Join Unit))
  let deliveryToken ← (Task.Cancel.new : IO Task.Cancel)
  let closedCell ← (Task.Join.new : IO (Task.Join Unit))
  let closedToken ← (Task.Cancel.new : IO Task.Cancel)
  let withdrawnCell ← (Task.Join.new : IO (Task.Join Unit))
  let withdrawnToken ← (Task.Cancel.new : IO Task.Cancel)
  let withdrawnSecondCell ← (Task.Join.new : IO (Task.Join Unit))
  let withdrawnSecondToken ← (Task.Cancel.new : IO Task.Cancel)
  let conn ← (Std.Mutex.new (none : Option Runtime.Conn) :
    IO (Std.Mutex (Option Runtime.Conn)))
  return { listener, port,
           log := ← Std.Mutex.new ([] : List String),
           state := ← Std.Mutex.new {},
           conn,
           requestCell, requestToken,
           deliverySentCell, deliverySentToken,
           deliveryCell, deliveryToken,
           closedCell, closedToken,
           withdrawnCell, withdrawnToken,
           withdrawnSecondCell, withdrawnSecondToken }

/-- Append one event to the peer's ordered log. -/
private def FetchPeer.note (p : FetchPeer) (entry : String) : IO Unit :=
  p.log.atomically do set ((← get) ++ [entry])

/-- The peer's ordered log so far. -/
private def FetchPeer.events (p : FetchPeer) : IO (List String) :=
  p.log.atomically do return (← get)

/-- The peer's parsed commands so far. -/
private def FetchPeer.snapshot (p : FetchPeer) : IO FetchPeerState :=
  p.state.atomically do return (← get)

/-- Reveal a computation's failure as its `Except` value on the driver's
channel, as `captureClient` does for the client's channel. -/
private def capturePeer {α : Type} (a : Task.EAsync IO.Error α) :
    Task.EAsync IO.Error (Except IO.Error α) :=
  ⟨fun k ctx => a.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-- Send the C11 script's one reply, with its probe `PING`, after the caller's
fetch is parked.  The peer's own read loop ends the connection when it parses
the `PONG` that shows the reply was routed. -/
private def FetchPeer.releaseOneReply (p : FetchPeer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Bool := do
  let conn? ← liftIOAsync (p.conn.atomically do return (← get))
  let target ← liftIOAsync (p.state.atomically do
    let state ← get
    return (state.c11Inbox, state.c11Sid))
  match conn?, target with
  | some conn, (some inbox, some sid) => do
    let frame :=
      fetchDeliveryFrame inbox sid (some "ack.prefix") "prefix delivery".toUTF8 ++
        "PING\r\n".toUTF8
    match ← capturePeer (Runtime.Conn.send conn hooks frame) with
    | .error _ => do
      liftIOAsync (p.note "c11 reply send failed")
      pure false
    | .ok () => do
      liftIOAsync (p.state.atomically do
        let state ← get
        set { state with c11ReplySent := true })
      liftIOAsync (p.note "c11 reply sent")
      let push ← Task.EAsync.ofAsync Task.Async.push
      Task.EAsync.ofAsync (Task.Async.ofIO
        (Task.Join.resolveFirst p.deliverySentCell push ()))
      pure true
  | _, _ => pure false

/-- The `PUB` line's subject, reply field and declared size. -/
private def fetchPubFields (fields : List String) :
    Option (String × Option String × String) :=
  match fields with
  | ["PUB", subject, sizeField] => some (subject, none, sizeField)
  | ["PUB", subject, reply, sizeField] => some (subject, some reply, sizeField)
  | _ => none

/-- The sid the peer parsed for a subject. -/
private def fetchSidOf (subscriptions : List (String × String))
    (subject : String) : Option String :=
  (subscriptions.find? (fun pair => pair.1 == subject)).map (fun pair => pair.2)

/-- Answer one consumer-next request: send the scripted replies on the reply
inbox the request named. The index selects the script: the bounded batch or the
terminal status. The deadline peer sends its one delivery from the subscription
instead and withholds every PUB-triggered reply. -/
private def FetchPeer.answer (p : FetchPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (inbox sid : String) : Task.EAsync IO.Error Unit := do
  let index ← liftIOAsync (p.state.atomically do
    let state ← get
    set { state with requests := state.requests + 1 }
    return state.requests)
  if p.endAfterOneReply then do
    liftIOAsync (p.note "c11 request held for the fixture release")
    let push ← Task.EAsync.ofAsync Task.Async.push
    Task.EAsync.ofAsync (Task.Async.ofIO
      (Task.Join.resolveFirst p.requestCell push ()))
  else if p.deliverOnSubscribe then do
    liftIOAsync (p.note "request reply withheld")
    let push ← Task.EAsync.ofAsync Task.Async.push
    Task.EAsync.ofAsync (Task.Async.ofIO
      (Task.Join.resolveFirst p.requestCell push ()))
  else if p.scriptOnSubscribe then
    liftIOAsync (p.note "request reply already sent on subscribe")
  else do
    let script :=
      if p.oneMessageGiven && index == 0 then
        [ .delivery (some "ack.first") "first delivery".toUTF8 ]
      else fetchReplyScript index
    let frames := script.map
      (fun reply => fetchFrameOf reply inbox sid)
    let bytes := frames.foldl (fun acc frame => acc ++ frame) ByteArray.empty
    match ← capturePeer (Runtime.Conn.send conn hooks bytes) with
    | .ok () =>
      if index == 0 then do
        liftIOAsync (p.note "bounded script sent")
        liftIOAsync (p.note "idle heartbeat sent")
      else if index == 1 then
        liftIOAsync (p.note "terminal status sent")
      else
        liftIOAsync (p.note "unscripted request")
    | .error _ => liftIOAsync (p.note "reply send failed")

/-- Handle the caller's complete commands. A `PUB` body is taken by its declared
size; an incomplete body is left in the buffer for the next read. -/
private partial def FetchPeer.drive (p : FetchPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (buf : ByteArray) : Task.EAsync IO.Error ByteArray := do
  match Nats.Wire.lineEnd? buf with
  | none => pure buf
  | some eol =>
    let rest := buf.extract (eol + 2) buf.size
    match Nats.Wire.toLine (buf.extract 0 eol) with
    | .error _ => pure ByteArray.empty
    | .ok line =>
      let fields := line.splitOn " "
      if line.startsWith "CONNECT " then
        p.drive hooks conn rest
      else if line == "PING" then do
        match ← capturePeer (Runtime.Conn.send conn hooks "PONG\r\n".toUTF8) with
        | _ => pure ()
        p.drive hooks conn rest
      else if line == "PONG" then do
        let state ← liftIOAsync (p.state.atomically do return (← get))
        match state.deadlineSid with
        | some sid =>
          if !state.deliverySent then do
            let inbox :=
              ((state.subscriptions.find? (fun pair => pair.2 == sid)).map
                (fun pair => pair.1)).getD sid
            let frame := fetchDeliveryFrame inbox sid (some "ack.paced")
              "paced delivery".toUTF8
            match ← capturePeer (Runtime.Conn.send conn hooks
                (frame ++ "PING\r\n".toUTF8)) with
            | .ok () => do
              liftIOAsync (p.note "deadline delivery sent")
              liftIOAsync (p.state.atomically do
                let state ← get
                set { state with deliverySent := true })
              let push ← Task.EAsync.ofAsync Task.Async.push
              Task.EAsync.ofAsync (Task.Async.ofIO
                (Task.Join.resolveFirst p.deliverySentCell push ()))
            | .error _ => liftIOAsync (p.note "deadline delivery failed")
          else do
            let push ← Task.EAsync.ofAsync Task.Async.push
            Task.EAsync.ofAsync (Task.Async.ofIO
              (Task.Join.resolveFirst p.deliveryCell push ()))
            liftIOAsync (p.note "delivery acked")
        | none => pure ()
        if p.endAfterOneReply then do
          let current ← liftIOAsync (p.state.atomically do return (← get))
          if current.c11ReplySent && !current.c11Ended then do
            liftIOAsync (p.state.atomically do
              let state ← get
              set { state with c11Ended := true })
            match ← capturePeer (Runtime.Conn.shutdown conn hooks) with
            | _ => pure ()
            liftIOAsync (p.note "c11 peer ended after PONG")
            let push ← Task.EAsync.ofAsync Task.Async.push
            Task.EAsync.ofAsync (Task.Async.ofIO
              (Task.Join.resolveFirst p.deliveryCell push ()))
        p.drive hooks conn rest
      else
        match fields with
        | ["SUB", subject, sid] => do
          liftIOAsync (p.state.atomically do
            let state ← get
            set { state with
                    subscriptions := state.subscriptions ++ [(subject, sid)] })
          liftIOAsync (p.note s!"SUB {subject}")
          if p.endAfterOneReply then do
            liftIOAsync (p.state.atomically do
              let state ← get
              set { state with c11Inbox := some subject, c11Sid := some sid })
            liftIOAsync (p.note "c11 subscription parsed")
          if p.scriptOnSubscribe then do
            let count ← liftIOAsync (p.state.atomically do
              return (← get).subscriptions.length)
            let index := count - 1
            let script :=
              if p.oneMessageGiven && index == 0 then
                [ .delivery (some "ack.first") "first delivery".toUTF8 ]
              else fetchReplyScript index
            let frames := script.map
              (fun reply => fetchFrameOf reply subject sid)
            let bytes := frames.foldl (fun acc frame => acc ++ frame) ByteArray.empty
            match ← capturePeer (Runtime.Conn.send conn hooks bytes) with
            | .ok () => do
              liftIOAsync (p.note "script sent on subscribe")
              if index == 0 && !p.oneMessageGiven then
                liftIOAsync (p.note "idle heartbeat sent")
            | .error _ => liftIOAsync (p.note "script send on subscribe failed")
          if p.deliverOnSubscribe then do
            liftIOAsync (p.state.atomically do
              let state ← get
              set { state with deadlineSid := some sid })
            match ← capturePeer (Runtime.Conn.send conn hooks "PING\r\n".toUTF8) with
            | .ok () => liftIOAsync (p.note "probe PING sent")
            | .error _ => liftIOAsync (p.note "probe PING failed")
          p.drive hooks conn rest
        | ["UNSUB", sid] => do
          let (count, deadlineSid) ← liftIOAsync (p.state.atomically do
            let state ← get
            set { state with unsubscribed := state.unsubscribed ++ [sid] }
            return (state.unsubscribed.length, state.deadlineSid))
          liftIOAsync (p.note s!"UNSUB {sid}")
          if deadlineSid == some sid then
            liftIOAsync (p.note "deadline withheld until UNSUB")
          let push ← Task.EAsync.ofAsync Task.Async.push
          if count == 0 then
            Task.EAsync.ofAsync (Task.Async.ofIO
              (Task.Join.resolveFirst p.withdrawnCell push ()))
          else if count == 1 then
            Task.EAsync.ofAsync (Task.Async.ofIO
              (Task.Join.resolveFirst p.withdrawnSecondCell push ()))
          else pure ()
          p.drive hooks conn rest
        | _ =>
          match fetchPubFields fields with
          | none => p.drive hooks conn rest
          | some (subject, reply, sizeField) =>
            match Nats.Wire.parseNat sizeField with
            | .error _ => pure ByteArray.empty
            | .ok size =>
              match Nats.Wire.takeBody rest size with
              | .error _ => pure ByteArray.empty
              | .ok none => pure buf
              | .ok (some (_payload, after)) => do
                liftIOAsync (p.state.atomically do
                  let state ← get
                  set { state with
                          publications := state.publications ++ [(subject, reply)] })
                liftIOAsync (p.note s!"PUB {subject}")
                match reply with
                | some inbox =>
                  let subscriptions ← liftIOAsync (p.state.atomically do
                    return (← get).subscriptions)
                  match fetchSidOf subscriptions inbox with
                  | some sid => p.answer hooks conn inbox sid
                  | none => liftIOAsync (p.note "request named no parsed subscription")
                | none => pure ()
                p.drive hooks conn after

/-- Read the caller's bytes until the connection ends, keeping the bytes of an
incomplete command for the next read. -/
private partial def FetchPeer.readLoop (p : FetchPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) (buf : ByteArray) : Task.EAsync IO.Error Unit := do
  match ← capturePeer (Runtime.Conn.recv conn hooks 65536) with
  | .error _ => do
    let push ← Task.EAsync.ofAsync Task.Async.push
    Task.EAsync.ofAsync (Task.Async.ofIO
      (Task.Join.resolveFirst p.closedCell push ()))
  | .ok none => do
    let push ← Task.EAsync.ofAsync Task.Async.push
    Task.EAsync.ofAsync (Task.Async.ofIO
      (Task.Join.resolveFirst p.closedCell push ()))
  | .ok (some bytes) => do
    let rest ← p.drive hooks conn (buf ++ bytes)
    p.readLoop hooks conn rest

/-- Speak the peer's side: the greeting, then the connection's commands. -/
private def FetchPeer.serveConnection (p : FetchPeer) (hooks : Runtime.Hooks)
    (conn : Runtime.Conn) : Task.EAsync IO.Error Unit := do
  liftIOAsync (p.conn.atomically do set (some conn))
  match ← capturePeer (Runtime.Conn.send conn hooks
      "INFO {\"server_id\":\"transport-leanin-fetch-peer\",\"headers\":true}\r\n".toUTF8) with
  | .error _ => pure ()
  | .ok () => p.readLoop hooks conn ByteArray.empty

/-- **Serve until the runtime stops.** One accept at a time; each connection's
body is spawned so the next accept can run while it is open. -/
private partial def FetchPeer.serve (p : FetchPeer) (hooks : Runtime.Hooks) :
    Task.EAsync IO.Error Unit := do
  let conn ← Runtime.Listener.accept p.listener hooks
  let _ ← Task.MonadAsync.spawn (p.serveConnection hooks conn)
  p.serve hooks

/-- Poll the peer's parsed state until `accept` holds, at most until the
absolute instant `deadlineNs`. The observation is the parsed state, not a clock
value. -/
private partial def awaitFetchPeer (clock : Runtime.Clock) (peer : FetchPeer)
    (accept : FetchPeerState → Bool) (deadlineNs : Nat) :
    Task.EAsync IO.Error (Option FetchPeerState) := do
  let snapshot ← liftIOAsync peer.snapshot
  if accept snapshot then return some snapshot
  let now ← liftIOAsync clock.now
  if now ≥ deadlineNs then return none
  sleepMs clock 10
  awaitFetchPeer clock peer accept deadlineNs

/-- Invoke public `Client.fetch` and capture its typed failure as an `Except`
value for the relation, rather than throwing it as a setup failure. -/
private def fetchOutcome (client : Nats.Transport.LeanIn.Client) (batch : Nat)
    (timeoutMs : Nat) :
    Task.EAsync IO.Error
      (Except Nats.Transport.LeanIn.ConnectionError Nats.JetStream.Fetch.Batch) :=
  captureClient (Nats.Transport.LeanIn.Client.fetch client fetchStreamName
    fetchConsumerName { batch := batch } timeoutMs)

/-- Start one public connection and client handle on the controlled peer. -/
private def startFetchClient {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : FetchPeer) :
    Task.EAsync IO.Error ClientSession :=
  startClient executor { endpoint := .tcp "127.0.0.1" peer.port 65536,
                         connectTimeoutMs := 5000, inboxId := fetchInboxId }

/-- A message's subject, acknowledgement reply and payload, in text. -/
private def fetchMessageView (msg : Nats.Msg) : String × Option String × String :=
  (messageSubject msg,
   msg.reply.map (fun reply => (String.fromUTF8? reply.toByteArray).getD ""),
   messagePayload msg)

/-- A status description, as the server sent it. -/
private def fetchDescriptionText (description : Nats.Wire.View) : String :=
  (Nats.Wire.viewText? description).getD ""

/-- A status's description, as the server sent it. -/
private def fetchStatusText : Nats.JetStream.Fetch.Status → String
  | .noMessages description => fetchDescriptionText description
  | .requestTimeout description => fetchDescriptionText description
  | .consumerDeleted description => fetchDescriptionText description
  | .idleHeartbeat description => fetchDescriptionText description
  | .unknown _ description => fetchDescriptionText description

/-- A batch outcome in words, for a failure's explanation. -/
private def renderFetchOutcome :
    Except Nats.Transport.LeanIn.ConnectionError Nats.JetStream.Fetch.Batch → String
  | .error error => s!"Client.fetch failed: {error.message}"
  | .ok batch =>
    let messages := batch.messages.map fetchMessageView
    let status := match batch.status with
      | none => "none"
      | some status => s!"{repr (fetchStatusText status)}"
    s!"a batch of {batch.messages.length} message(s) {repr messages} with status {status}"

/-- A fetch outcome that may still be pending, in words. -/
private def renderFetchOutcomeOption :
    Option (Except Nats.Transport.LeanIn.ConnectionError
      Nats.JetStream.Fetch.Batch) → String
  | none => "still pending"
  | some outcome => renderFetchOutcome outcome

/-- The signals a fetch's wrapped clock and its result cell provide to the
manual driver: `armedOrReturned` resolves on the first deadline poll or the
fetch's return, and `returned` resolves only when the fetch has returned. -/
private structure FetchWait where
  armedOrReturned : Task.Join Unit
  armedOrReturnedToken : Task.Cancel
  returned : Task.Join Unit
  returnedToken : Task.Cancel
  /-- The fresh per-sleep event the driver installs before an advance. -/
  nextArm : Std.Mutex (Option (Task.Join Unit))

/-- An unresolved pair of fetch signals. -/
private def FetchWait.new : IO FetchWait := do
  return { armedOrReturned := ← (Task.Join.new : IO (Task.Join Unit)),
           armedOrReturnedToken := ← (Task.Cancel.new : IO Task.Cancel),
           returned := ← (Task.Join.new : IO (Task.Join Unit)),
           returnedToken := ← (Task.Cancel.new : IO Task.Cancel),
           nextArm := ← Std.Mutex.new none }

/-- The nanoseconds in one millisecond: `fetch` measures its local deadline and
the harness clock reports its virtual instant in this unit, while a `sleep`
offset is stated in milliseconds. -/
private def fetchNanosecondsPerMillisecond : Nat := 1000000

/-- Wrap a wake-capable harness clock so every deadline poll registers its
harness timer first and only then resolves the `armedOrReturned` signal. The
harness reading already is the nanoseconds `fetch` measures its deadline in;
the sleep stays in milliseconds, exactly as the harness clock schedules it. -/
private def fetchWaitClock (base : Runtime.Clock) (wait : FetchWait) : Runtime.Clock :=
  { base with
    now := base.now
    sleep := fun d => ⟨fun k ctx => do
      (base.sleep d).step k ctx
      let next ← wait.nextArm.atomically do
        let armed : Option (Task.Join Unit) ← get
        set (none : Option (Task.Join Unit))
        return armed
      match next with
      | some cell => Task.Join.resolveFirst cell ctx.resumeShared ()
      | none => pure ()
      Task.Join.resolveFirst wait.armedOrReturned ctx.resumeShared ()⟩ }

/-- The fetch computation's result, and the signals the manual driver waits on.
The cell is written and `returned` resolved only by the fetch computation. -/
private structure FetchRunCell where
  result : Std.Mutex (Option
    (Except Nats.Transport.LeanIn.ConnectionError Nats.JetStream.Fetch.Batch))
  wait : FetchWait

/-- The cell's current result, `none` while the fetch is still pending. -/
private def FetchRunCell.read (cell : FetchRunCell) : IO (Option
    (Except Nats.Transport.LeanIn.ConnectionError Nats.JetStream.Fetch.Batch)) :=
  cell.result.atomically do return (← get)

/-- Record the fetch's result and resolve both signals, first-wins. -/
private def FetchRunCell.write (cell : FetchRunCell)
    (value : Except Nats.Transport.LeanIn.ConnectionError
      Nats.JetStream.Fetch.Batch) : Task.EAsync IO.Error Unit := do
  liftIOAsync (cell.result.atomically do set (some value))
  let push ← Task.EAsync.ofAsync Task.Async.push
  Task.EAsync.ofAsync (Task.Async.ofIO do
    Task.Join.resolveFirst cell.wait.armedOrReturned push ()
    Task.Join.resolveFirst cell.wait.returned push ())

/-- One shared finite fuel for the live-event polls. A result-poll miss may
advance one actually registered 5 ms fetch poll tick, so 24 fuel is at most
24 x 5 ms = 120 ms of fake time against the 2,000 ms fetch timeout. Each turn
is the single-carrier driver's own `driveOnce true`, which caps its park at
100 ms, so the pump path is at most 24 x 100 ms = 2.4 s. Under the v0.34
scheduling the post-advance cleanup completes on the third polling turn, which
the old 16-turn budget left only two turns for; 24 leaves margin. There is no
elapsed-time assertion; exhaustion leaves the clock fixed. -/
private def fetchPollFuel : Nat := 24

/-- One deterministic no-clock turn: enqueue a marker on the executor's shared
inject and await its Join, which the marker itself resolves through the same
inject. FIFO delivery lets the peer continuations the pump queued run before
the marker and the poll continuation. The fetch clock is untouched. -/
private def pushMarker (push : Task.Item → BaseIO Unit) :
    Task.EAsync IO.Error Unit := do
  let cell ← (liftIOAsync (Task.Join.new : IO (Task.Join Unit)) :
    Task.EAsync IO.Error (Task.Join Unit))
  let token ← (liftIOAsync (Task.Cancel.new : IO Task.Cancel) :
    Task.EAsync IO.Error Task.Cancel)
  liftIOAsync (push (Task.Item.ofAction (Task.Join.resolveFirst cell push ())))
  Task.EAsync.ofAsync (Task.Async.await ⟨cell, token⟩)

/-- Poll a Join with the shared fuel. Each miss runs the single-carrier
driver's own `driveOnce true` (park capped at 100 ms), enqueues a marker on the
executor's shared inject, awaits the Join the marker resolves through the same
inject, then re-inspects the event. FIFO delivery runs the peer continuations
before the poll continuation. The fetch clock is never touched; `none` means
the 24-turn fuel expired with the event absent. -/
private partial def pollJoin {α : Type} (fuel : IO.Ref Nat)
    (push : Task.Item → BaseIO Unit) (join : Task.Join α) :
    Task.EAsync IO.Error (Option α) := do
  match ← liftIOAsync (Task.Join.value? join) with
  | some value => pure (some value)
  | none =>
    let remaining ← liftIOAsync fuel.get
    if remaining == 0 then pure none
    else do
      liftIOAsync (fuel.set (remaining - 1))
      let _ ← liftIOAsync (Runtime.Io.driveOnce true)
      pushMarker push
      pollJoin fuel push join

/-- Poll a fetch's result cell with the shared fuel. On a miss it may advance
only an actually registered 5 ms fetch poll tick; it never advances an
unregistered clock. The 24-turn fuel is at most 120 ms of fake time and bounds
the single-carrier pump path at 2.4 s; there is no elapsed-time assertion.
Exhaustion leaves the clock fixed and returns `none`. -/
private partial def pollJoinWake {α : Type} (fuel : IO.Ref Nat)
    (push : Task.Item → BaseIO Unit) (harness : Runtime.HarnessClock)
    (join : Task.Join α) : Task.EAsync IO.Error (Option α) := do
  match ← liftIOAsync (Task.Join.value? join) with
  | some value => pure (some value)
  | none =>
    let remaining ← liftIOAsync fuel.get
    if remaining == 0 then pure none
    else do
      liftIOAsync (fuel.set (remaining - 1))
      let _ ← liftIOAsync (Runtime.Io.driveOnce true)
      pushMarker push
      let timers ← liftIOAsync (Runtime.HarnessClock.pending harness)
      if timers > 0 then
        let _ ← liftIOAsync (Runtime.HarnessClock.advance harness)
        pure ()
      else pure ()
      pollJoinWake fuel push harness join

/-- C8: one public fetch asks for two messages; the peer sends a delivery, a
status-100 idle heartbeat and a second delivery on the same reply inbox. The
fetch clock is the fixture's harness clock; `pollJoinWake` may advance only an
actually registered 5 ms fetch poll tick on a miss (at most 24 ticks, 120 ms),
and the peer's UNSUB is observed with the shared marker poll. -/
private def fetchBody {cap : Nat} (peer : FetchPeer)
    (harness : Runtime.HarnessClock)
    (executor : Sched.Executor LeanIn.Task.Item cap) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let client ←
    match ← captureClient
        (startSessionWithFetchClock executor
          { endpoint := .tcp "127.0.0.1" peer.port 65536,
            connectTimeoutMs := 5000, inboxId := fetchInboxId }
          (harnessClockOffLoop harness)) with
    | .ok client => pure client
    | .error error =>
      throw (IO.userError s!"the fetch client did not start: {error.message}")
  let fuel ← liftIOAsync (IO.mkRef fetchPollFuel)
  let push := Runtime.sharedPush executor
  let resultCell ← (liftIOAsync (Task.Join.new : IO
      (Task.Join (Except Nats.Transport.LeanIn.ConnectionError
        Nats.JetStream.Fetch.Batch))) :
    Task.EAsync IO.Error (Task.Join (Except Nats.Transport.LeanIn.ConnectionError
      Nats.JetStream.Fetch.Batch)))
  let _ ← Task.MonadAsync.spawn do
    let outcome ← fetchOutcome client 2 2000
    let cellPush ← Task.EAsync.ofAsync Task.Async.push
    Task.EAsync.ofAsync (Task.Async.ofIO
      (Task.Join.resolveFirst resultCell cellPush outcome))
  let result? ← pollJoinWake fuel push harness resultCell
  let withdrawn ← pollJoin fuel push peer.withdrawnCell
  let snapshot ← liftIOAsync peer.snapshot
  let events ← liftIOAsync peer.events
  closeClient client
  let inbox0 := fetchInbox fetchInboxId 0
  let requestSubject := fetchRequestSubject fetchStreamName fetchConsumerName
  let expected : List (String × Option String × String) :=
    [(inbox0, some "ack.first", "first delivery"),
     (inbox0, some "ack.second", "second delivery")]
  let batch :=
    match result? with
    | some (.ok value) => some value
    | _ => none
  let bindingHolds :=
    snapshot.subscriptions.map (fun pair => pair.1) == [inbox0] &&
    snapshot.publications == [(requestSubject, some inbox0)]
  let orderedHolds :=
    match batch with
    | some value =>
      value.messages.map fetchMessageView == expected &&
      value.messages.length == 2 && value.status == none
    | none => false
  let heartbeatHolds :=
    events.contains "idle heartbeat sent" &&
    (match batch with
     | some value =>
       value.messages.length == 2 &&
       value.messages.all (fun msg => msg.headers == none)
     | none => false)
  let withdrawnHolds :=
    withdrawn.isSome &&
    (match snapshot.subscriptions with
     | [(subject, sid)] =>
       subject == inbox0 && snapshot.unsubscribed == [sid]
     | _ => false)
  pure
    [ { name := "c5-fetch-inbox-binding", holds := bindingHolds,
        detail := s!"the peer parsed SUB subject {repr (snapshot.subscriptions.map (fun pair => pair.1))} and PUB {repr snapshot.publications}; the expected reply inbox is {repr inbox0} on {repr requestSubject}" },
      { name := "c5-fetch-ordered-bounded", holds := orderedHolds,
        detail := s!"the two-message fetch returned {renderFetchOutcomeOption result?}; the expected ordered messages are {repr expected} within the requested bound of 2" },
      { name := "c5-fetch-idle-heartbeat-ignored", holds := heartbeatHolds,
        detail := s!"the peer sent a status-100 idle heartbeat between the two deliveries; the two-message fetch returned {renderFetchOutcomeOption result?}" },
      { name := "c5-fetch-inbox-withdrawn", holds := withdrawnHolds,
        detail := s!"the peer parsed UNSUB sids {repr snapshot.unsubscribed} for the SUB {repr (snapshot.subscriptions.map (fun pair => pair.2))}; the withdrawal event was observed: {withdrawn.isSome}" } ]

/-- C10: Given a completed one-message fetch on the same client, one
terminal-status fetch asks for three messages; the peer sends one delivery and
a terminal 404 on the second inbox. The fetch clock is the fixture's harness
clock; `pollJoinWake` may advance only an actually registered 5 ms fetch poll
tick on a miss (at most 24 ticks, 120 ms), and the second UNSUB is observed with
the shared marker poll. -/
private def fetchBodyTerminal {cap : Nat} (peer : FetchPeer)
    (harness : Runtime.HarnessClock)
    (executor : Sched.Executor LeanIn.Task.Item cap) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let client ←
    match ← captureClient
        (startSessionWithFetchClock executor
          { endpoint := .tcp "127.0.0.1" peer.port 65536,
            connectTimeoutMs := 5000, inboxId := fetchInboxId }
          (harnessClockOffLoop harness)) with
    | .ok client => pure client
    | .error error =>
      throw (IO.userError s!"the fetch client did not start: {error.message}")
  let fuel ← liftIOAsync (IO.mkRef fetchPollFuel)
  let push := Runtime.sharedPush executor
  let priorCell ← (liftIOAsync (Task.Join.new : IO
      (Task.Join (Except Nats.Transport.LeanIn.ConnectionError
        Nats.JetStream.Fetch.Batch))) :
    Task.EAsync IO.Error (Task.Join (Except Nats.Transport.LeanIn.ConnectionError
      Nats.JetStream.Fetch.Batch)))
  let _ ← Task.MonadAsync.spawn do
    let outcome ← fetchOutcome client 1 2000
    let cellPush ← Task.EAsync.ofAsync Task.Async.push
    Task.EAsync.ofAsync (Task.Async.ofIO
      (Task.Join.resolveFirst priorCell cellPush outcome))
  let prior? ← pollJoinWake fuel push harness priorCell
  let priorWithdrawn ← pollJoin fuel push peer.withdrawnCell
  let priorHolds :=
    match prior? with
    | some (.ok _) => true
    | _ => false
  if !priorHolds || priorWithdrawn.isNone then
    throw (IO.userError
      "C10 Given: the one-message fetch did not complete and withdraw inbox0")
  let terminalCell ← (liftIOAsync (Task.Join.new : IO
      (Task.Join (Except Nats.Transport.LeanIn.ConnectionError
        Nats.JetStream.Fetch.Batch))) :
    Task.EAsync IO.Error (Task.Join (Except Nats.Transport.LeanIn.ConnectionError
      Nats.JetStream.Fetch.Batch)))
  let _ ← Task.MonadAsync.spawn do
    let outcome ← fetchOutcome client 3 2000
    let cellPush ← Task.EAsync.ofAsync Task.Async.push
    Task.EAsync.ofAsync (Task.Async.ofIO
      (Task.Join.resolveFirst terminalCell cellPush outcome))
  let terminal? ← pollJoinWake fuel push harness terminalCell
  let withdrawn ← pollJoin fuel push peer.withdrawnSecondCell
  let snapshot ← liftIOAsync peer.snapshot
  let events ← liftIOAsync peer.events
  closeClient client
  let inbox0 := fetchInbox fetchInboxId 0
  let inbox1 := fetchInbox fetchInboxId 1
  let requestSubject := fetchRequestSubject fetchStreamName fetchConsumerName
  let expectedTerminal : List (String × Option String × String) :=
    [(inbox1, some "ack.terminal", "terminal delivery")]
  let terminalBatch :=
    match terminal? with
    | some (.ok value) => some value
    | _ => none
  let bindingHolds :=
    snapshot.subscriptions.map (fun pair => pair.1) == [inbox0, inbox1] &&
    snapshot.publications ==
      [(requestSubject, some inbox0), (requestSubject, some inbox1)]
  let terminalHolds :=
    match terminalBatch with
    | some value =>
      value.messages.map fetchMessageView == expectedTerminal &&
      (match value.status with
       | some (.noMessages description) =>
         fetchDescriptionText description == "No Messages"
       | _ => false)
    | none => false
  let withdrawnHolds :=
    withdrawn.isSome &&
    (match snapshot.subscriptions with
     | [(subject0, sid0), (subject1, sid1)] =>
       subject0 == inbox0 && subject1 == inbox1 &&
         snapshot.unsubscribed == [sid0, sid1]
     | _ => false)
  pure
    [ { name := "c10-fetch-terminal-binding", holds := bindingHolds,
        detail := s!"the peer parsed SUB subjects {repr (snapshot.subscriptions.map (fun pair => pair.1))} and PUBs {repr snapshot.publications}; the expected second reply inbox is {repr inbox1} on {repr requestSubject}" },
      { name := "c10-fetch-terminal-status", holds := terminalHolds,
        detail := s!"the terminal fetch returned {renderFetchOutcomeOption terminal?}; the expected terminal status is a 404 with description {repr "No Messages"} on {repr inbox1}" },
      { name := "c10-fetch-terminal-withdrawn", holds := withdrawnHolds,
        detail := s!"the peer parsed UNSUB sids {repr snapshot.unsubscribed}; the second SUB sid belongs to {repr inbox1}; the withdrawal event was observed: {withdrawn.isSome}; the peer log was {repr events}" } ]

/-- The local deadline the harness scenario configures, in milliseconds: one
idle poll's quantum, so the single manual advance reaches it exactly. -/
private def fetchDeadlineMs : Nat := 5

/-- The deadline body: one public `Client.fetch` asks for three messages with the
configured local deadline on the caller-supplied clock. The peer sends one
delivery after a probe `PING`/`PONG`, and the driver polls the live events with
one shared fuel; when the fetch poll timer is registered and the fetch is still
pending, it advances the clock once to the deadline and observes the return and
the inbox withdrawal. -/
private def fetchDeadlineBody {cap : Nat} (peer : FetchPeer)
    (harness : Runtime.HarnessClock)
    (executor : Sched.Executor LeanIn.Task.Item cap)
    (fetchClock : Runtime.Clock) (wait : FetchWait) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let result ← liftIOAsync (Std.Mutex.new
    (none : Option (Except Nats.Transport.LeanIn.ConnectionError
      Nats.JetStream.Fetch.Batch)))
  let cell : FetchRunCell := { result, wait }
  let fuel ← liftIOAsync (IO.mkRef fetchPollFuel)
  let push := Runtime.sharedPush executor
  let config : Nats.Transport.LeanIn.Connection.Config :=
    { endpoint := .tcp "127.0.0.1" peer.port 65536,
      connectTimeoutMs := 5000, inboxId := fetchInboxId }
  let client ←
    match ← captureClient
        (startSessionWithFetchClock executor config fetchClock) with
    | .ok client => pure client
    | .error error =>
      throw (IO.userError s!"the harness client did not start: {error.message}")
  let _ ← Task.MonadAsync.spawn do
    let outcome ← fetchOutcome client 3 fetchDeadlineMs
    cell.write outcome
  let sent ← pollJoin fuel push peer.deliverySentCell
  let sentHolds := sent.isSome
  let acked ← pollJoin fuel push peer.deliveryCell
  let ackHolds := sentHolds && acked.isSome
  let requestSeen ← pollJoin fuel push peer.requestCell
  let requestHolds := requestSeen.isSome
  let armed ← pollJoin fuel push wait.armedOrReturned
  let armHolds := ackHolds && requestHolds && armed.isSome
  let pending ← liftIOAsync cell.read
  let pendingHolds := armHolds && pending.isNone
  let nowBeforeNs ← liftIOAsync (Runtime.HarnessClock.now harness)
  let timers ← liftIOAsync (Runtime.HarnessClock.pending harness)
  let deadlineReady := pendingHolds && timers > 0
  let (returned, rearmed, horizon) ←
    if deadlineReady then do
      let armCell ← (liftIOAsync (Task.Join.new : IO (Task.Join Unit)) :
        Task.EAsync IO.Error (Task.Join Unit))
      liftIOAsync (wait.nextArm.atomically do
        set (some armCell : Option (Task.Join Unit)))
      if ← (liftIOAsync (Runtime.HarnessClock.advance harness) :
          Task.EAsync IO.Error Bool) then do
        let returned? ← pollJoin fuel push wait.returned
        let rearmed? ←
          if returned?.isNone then pollJoin fuel push armCell else pure none
        match returned?, rearmed? with
        | some _, _ => pure (true, false, false)
        | none, some _ => pure (false, true, false)
        | none, none => pure (false, false, true)
      else pure (false, false, false)
    else pure (false, false, false)
  let outcome? ← liftIOAsync cell.read
  let returnedNs ← liftIOAsync (Runtime.HarnessClock.now harness)
  closeClient client
  let closed? ← pollJoin fuel push peer.closedCell
  let closedHolds := closed?.isSome
  let unsubNs ← liftIOAsync (Runtime.HarnessClock.now harness)
  let snapshot ← liftIOAsync peer.snapshot
  let events ← liftIOAsync peer.events
  let inbox := fetchInbox fetchInboxId 0
  let requestSubject := fetchRequestSubject fetchStreamName fetchConsumerName
  let bindingHolds :=
    snapshot.subscriptions.map (fun pair => pair.1) == [inbox] &&
    snapshot.publications == [(requestSubject, some inbox)]
  let partialHolds :=
    armHolds && returned && !rearmed && !horizon &&
    match outcome? with
    | some (.ok batch) =>
      batch.messages.map fetchMessageView ==
        [(inbox, some "ack.paced", "paced delivery")] &&
      batch.messages.length == 1 && batch.status == none &&
      returnedNs >= fetchDeadlineMs * fetchNanosecondsPerMillisecond
    | _ => false
  let withdrawnHolds :=
    closedHolds &&
    (match snapshot.subscriptions with
     | [(_, sid)] => snapshot.unsubscribed == [sid]
     | _ => false) &&
    events.contains "deadline delivery sent" &&
    events.contains "deadline withheld until UNSUB" &&
    unsubNs >= fetchDeadlineMs * fetchNanosecondsPerMillisecond
  pure
    [ { name := "c5-fetch-deadline-pending-before-advance", holds := pendingHolds,
        detail := s!"after the peer acknowledged the one delivery and before any HarnessClock advance, the fetch result was {renderFetchOutcomeOption pending} at HarnessClock {nowBeforeNs / fetchNanosecondsPerMillisecond} ms; fetch poll timers pending: {timers}" },
      { name := "c5-fetch-deadline-binding", holds := bindingHolds,
        detail := s!"the peer parsed SUB subject {repr (snapshot.subscriptions.map (fun pair => pair.1))} and PUB {repr snapshot.publications}; the expected reply inbox is {repr inbox} on {repr requestSubject}" },
      { name := "c5-fetch-deadline-partial", holds := partialHolds,
        detail := s!"the three-message fetch with a {fetchDeadlineMs} ms local deadline returned {renderFetchOutcomeOption outcome?} at HarnessClock {returnedNs / fetchNanosecondsPerMillisecond} ms; one delivery was sent and the remainder withheld; re-armed instead of returning: {rearmed}; fuel expired without a return: {horizon}" },
      { name := "c5-fetch-deadline-withdraws-inbox", holds := withdrawnHolds,
        detail := s!"the peer withheld the remaining replies until it parsed UNSUB {repr snapshot.unsubscribed} for the SUB sid at HarnessClock {unsubNs / fetchNanosecondsPerMillisecond} ms; connection-end fuel expired: {!closedHolds}; its log was {repr events}" } ]

/-- C11's local deadline, in milliseconds: the fetch clock jumps from the
pre-deadline instant to exactly this reading. -/
private def fetchEndedDeadlineMs : Nat := 20

/-- The pre-deadline reading the one-shot jump returns while it advances the
harness clock to the deadline. -/
private def fetchEndedPreDeadlineMs : Nat := 10

/-- The batch C11 asks for; the peer supplies only its one-message prefix. -/
private def fetchEndedBatch : Nat := 2

/-- C11's one reply and its acknowledgement subject. -/
private def fetchEndedReplyAck : String := "ack.prefix"
private def fetchEndedReplyPayload : String := "prefix delivery"

/-- C11: one public fetch of two messages with a 20 ms local deadline against
a peer that supplies one reply and then ends the connection.  The fixture
releases that reply only after the receive poll is armed, waits for the client
to end under the peer's EOF, then fires the armed poll so the next iteration
takes the queued prefix and reaches the ended mailbox.  The one-shot clock
jump makes the ended branch's deadline re-read see 20 ms. -/
private def fetchEndedBody {cap : Nat} (peer : FetchPeer)
    (harness : Runtime.HarnessClock)
    (executor : Sched.Executor LeanIn.Task.Item cap) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let pollArmed ← (liftIOAsync (Task.Join.new : IO (Task.Join Unit)) :
    Task.EAsync IO.Error (Task.Join Unit))
  let phase ← liftIOAsync (IO.mkRef 0)
  let base := harnessClockOffLoop harness
  let clock : Runtime.Clock :=
    { now := do
        let current ← phase.get
        if current == 1 then do
          phase.set 2
          Runtime.HarnessClock.now harness
        else if current == 2 then do
          phase.set 3
          Runtime.HarnessClock.schedule harness
            (fetchEndedDeadlineMs * fetchNanosecondsPerMillisecond) (pure ())
          let _ ← Runtime.HarnessClock.advance harness
          pure (fetchEndedPreDeadlineMs * fetchNanosecondsPerMillisecond)
        else
          Runtime.HarnessClock.now harness
      sleep := fun d => ⟨fun k ctx => do
          (base.sleep d).step k ctx
          Task.Join.resolveFirst pollArmed ctx.resumeShared ()⟩
      schedule := fun _ _ _ => pure ()
      scheduleCancel := fun _ _ _ _ => pure (pure ())
      swept := false }
  let fuel ← liftIOAsync (IO.mkRef fetchPollFuel)
  let push := Runtime.sharedPush executor
  let resultCell ← (liftIOAsync (Task.Join.new : IO
      (Task.Join (Except Nats.Transport.LeanIn.ConnectionError
        Nats.JetStream.Fetch.Batch))) :
    Task.EAsync IO.Error (Task.Join (Except Nats.Transport.LeanIn.ConnectionError
      Nats.JetStream.Fetch.Batch)))
  let config : Nats.Transport.LeanIn.Connection.Config :=
    { endpoint := .tcp "127.0.0.1" peer.port 65536,
      connectTimeoutMs := 5000, inboxId := fetchInboxId,
      allowReconnect := false }
  let client ←
    match ← captureClient
        (startSessionWithFetchClock executor config clock) with
    | .ok client => pure client
    | .error error =>
      throw (IO.userError s!"the C11 client did not start: {error.message}")
  let _ ← Task.MonadAsync.spawn do
    let outcome ← fetchOutcome client fetchEndedBatch fetchEndedDeadlineMs
    let cellPush ← Task.EAsync.ofAsync Task.Async.push
    Task.EAsync.ofAsync (Task.Async.ofIO
      (Task.Join.resolveFirst resultCell cellPush outcome))
  let requestSeen ← pollJoin fuel push peer.requestCell
  let armedSeen ← pollJoin fuel push pollArmed
  let released ← peer.releaseOneReply hooks
  let watcher ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Connection.waitClosedDetailed client))
  let ended ← pollJoin fuel push watcher.cell
  let pendingBefore ← liftIOAsync (Runtime.HarnessClock.pending harness)
  liftIOAsync (phase.set 1)
  let advanced ← liftIOAsync (Runtime.HarnessClock.advance harness)
  let result? ← pollJoin fuel push resultCell
  let snapshot ← liftIOAsync peer.snapshot
  let events ← liftIOAsync peer.events
  let _ ← captureClient (Nats.Transport.LeanIn.Connection.close client)
  let inbox := fetchInbox fetchInboxId 0
  let requestSubject := fetchRequestSubject fetchStreamName fetchConsumerName
  let bindingHolds :=
    (match snapshot.subscriptions with
     | [(subject, _)] => subject == inbox
     | _ => false) &&
    snapshot.publications == [(requestSubject, some inbox)] &&
    events.contains "c11 reply sent"
  let partialHolds :=
    requestSeen.isSome && armedSeen.isSome && released && ended.isSome &&
    (match result? with
     | some (.ok batch) =>
       batch.messages.map fetchMessageView ==
         [(inbox, some fetchEndedReplyAck, fetchEndedReplyPayload)] &&
       batch.messages.length == 1 && batch.status == none
     | _ => false)
  pure
    [ { name := "c11-fetch-partial-batch", holds := partialHolds,
        detail := s!"the {fetchEndedBatch}-message fetch with a {fetchEndedDeadlineMs} ms local deadline returned {renderFetchOutcomeOption result?} after the peer ended the connection; the ended watcher fired: {ended.isSome}; the armed poll timer count before the advance was {pendingBefore}; the advance fired: {advanced}" },
      { name := "c11-fetch-exact-inbox", holds := bindingHolds,
        detail := s!"the peer parsed SUB subjects {repr (snapshot.subscriptions.map (fun pair => pair.1))} and PUB {repr snapshot.publications}; the expected reply inbox is {repr inbox} on {repr requestSubject}; the reply was released: {released}" } ]

/-- Run the ended-inbox deadline tie on the fixture harness clock. -/
private def scenarioFetchEnded : IO (List Relation) := do
  let harness ← Runtime.HarnessClock.new
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  match ← runOnOwnerLoop "C5/fetch-ended" executor
      (do
        let peer ← FetchPeer.start
        pure ({ peer with endAfterOneReply := true } : FetchPeer))
      (fun executor peer => fetchEndedBody peer harness executor) with
  | (_, .error error) => throw (IO.userError s!"C5/fetch-ended: {error}")
  | (_, .ok relations) => pure relations

/-- Run the bounded-batch contract with registered 5 ms poll-tick advancement. -/
private def scenarioFetch : IO (List Relation) := do
  let harness ← Runtime.HarnessClock.new
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  match ← runOnOwnerLoop "C5/fetch" executor
      (do
        let peer ← FetchPeer.start
        pure ({ peer with scriptOnSubscribe := true } : FetchPeer))
      (fun executor peer => fetchBody peer harness executor) with
  | (_, .error error) => throw (IO.userError s!"C5/fetch: {error}")
  | (_, .ok relations) => pure relations

/-- Run the terminal-status contract with registered 5 ms poll-tick advancement. -/
private def scenarioFetchTerminal : IO (List Relation) := do
  let harness ← Runtime.HarnessClock.new
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  match ← runOnOwnerLoop "C5/fetch-terminal" executor
      (do
        let peer ← FetchPeer.start
        pure ({ peer with scriptOnSubscribe := true,
                           oneMessageGiven := true } : FetchPeer))
      (fun executor peer => fetchBodyTerminal peer harness executor) with
  | (_, .error error) => throw (IO.userError s!"C5/fetch-terminal: {error}")
  | (_, .ok relations) => pure relations

/-- Run the local-deadline contract on the manually advanced harness clock. -/
private def scenarioFetchDeadline : IO (List Relation) := do
  let harness ← Runtime.HarnessClock.new
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let wait ← FetchWait.new
  let base := harnessClockOffLoopWithWake harness
    (Runtime.sharedPush executor)
  let fetchClock := fetchWaitClock base wait
  match ← runOnOwnerLoop "C5/fetch-deadline" executor
      (do
        let peer ← FetchPeer.start
        pure ({ peer with deliverOnSubscribe := true } : FetchPeer))
      (fun executor peer => fetchDeadlineBody peer harness executor fetchClock wait) with
  | (_, .error error) => throw (IO.userError s!"C5/fetch-deadline: {error}")
  | (_, .ok relations) => pure relations

/-! ## `cross-call` — the session outlives the call that drove it

The client is opened on a carrier loop the caller keeps with
`Runtime.withCarrierLoop`, and its controlled peer is bound only after that loop
exists. The two exchanges run in two separate `Runtime.runOn` calls on the same
executor and loop; the peer publishes each parsed request as an event cell, so
the run waits on the parse and the typed result rather than sampling a clock. -/

/-- The subject both requests name. -/
private def crossCallSubject : String := "l4.cross-call.service"

/-- The first request's payload. -/
private def crossCallFirstPayload : String := "cross-call-one"

/-- The distinct answer the peer sends to the first request's inbox. -/
private def crossCallFirstReply : String := "answer-cross-call-one"

/-- The second request's payload. -/
private def crossCallSecondPayload : String := "cross-call-two"

/-- The distinct answer the peer sends to the second request's inbox. -/
private def crossCallSecondReply : String := "answer-cross-call-two"

/-- How long one exchange is watched before its absence is reported as a setup
failure; the request's own deadline is 5000 ms, so this only catches a run that
never reaches its observations. -/
private def crossCallWatchdogMs : Nat := 8000

/-- The first driven call: serve the peer, start the public client on the carrier
loop the caller keeps, issue the first request, answer it on the inbox the peer
parsed, and hand the client to the later call. -/
private def crossCallFirstBody {cap : Nat}
    (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : NatsTransportLeanInTest.ClientPeers.S3Peer) :
    Task.EAsync IO.Error (ClientSession ×
      (String × String × String) × Option RequestOutcome) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let client ← startClient executor
    { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000 }
  let handle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Client.request client crossCallSubject
      crossCallFirstPayload.toUTF8 (some 5000)))
  let parsed? ← awaitHandle clock crossCallWatchdogMs
    (← liftIOAsync (peer.requestParsed 1))
  let parsed ← match parsed? with
    | some request => pure request
    | none => throw (IO.userError
        "cross-call: the peer did not parse the first request")
  peer.sendReply parsed.2.1 crossCallFirstReply.toUTF8
  let result? ← awaitHandle clock crossCallWatchdogMs handle
  if result?.isNone then
    throw (IO.userError "cross-call: the first request did not settle")
  pure (client, parsed, result?)

/-- The second driven call on the same client and loop: issue the second request,
answer it on its own parsed inbox, and return the typed result. -/
private def crossCallSecondBody
    (peer : NatsTransportLeanInTest.ClientPeers.S3Peer)
    (client : ClientSession) :
    Task.EAsync IO.Error ((String × String × String) × Option RequestOutcome) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let handle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Client.request client crossCallSubject
      crossCallSecondPayload.toUTF8 (some 5000)))
  let parsed? ← awaitHandle clock crossCallWatchdogMs
    (← liftIOAsync (peer.requestParsed 2))
  let parsed ← match parsed? with
    | some request => pure request
    | none => throw (IO.userError
        "cross-call: the peer did not parse the second request")
  peer.sendReply parsed.2.1 crossCallSecondReply.toUTF8
  let result? ← awaitHandle clock crossCallWatchdogMs handle
  if result?.isNone then
    throw (IO.userError "cross-call: the second request did not settle")
  pure (parsed, result?)

/-! ## `C23` — a publish on a client whose owning loop was released

The client is started inside `Runtime.withCarrierLoop`, so its connection
records that loop; the loop is released when the continuation returns. The
controlled peer is served on a carrier loop of its own, so the handshake is
completed by a peer that does not depend on the caller's loop. The post-release
publish runs under `Runtime.runFresh`: the caller has a loop to run on and reads
the public publish's own typed outcome. -/

/-- The subject the released-loop publish names. -/
private def c23Subject : String := "l4.released-loop.publish"

/-- The payload the released-loop publish carries. -/
private def c23Payload : String := "released-loop-marker"

/-- Start the public client inside the caller's owning loop. -/
private def c23OpenBody {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : NatsTransportLeanInTest.ClientPeers.ReleasedLoopPeer) :
    Task.EAsync IO.Error ClientSession := do
  startClient executor
    { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000 }

/-- Issue the public publish on the released-loop client handle and await its
result on a fresh loop. The bound only keeps a missing result from hanging the
run; the `Then` is the typed result it reads. -/
private def c23PublishBody (client : ClientSession) :
    Task.EAsync IO.Error (Option UnitOutcome) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let handle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Client.publish client c23Subject
      c23Payload.toUTF8))
  let result? ← awaitHandle clock 8000 handle
  if result?.isNone then
    throw (IO.userError
      "C23: the released-loop publish did not return within the observation bound")
  pure result?

/-- Whether the publish reported the transport's typed closed cause. -/
private def releasedPublishClosed : Option UnitOutcome → Bool
  | some (.ok (.error (.transport (.transport .closed)))) => true
  | _ => false

/-- The typed cause the publish reported, in the relation's words. -/
private def releasedPublishDetail : Option UnitOutcome → String
  | none => "the publish returned no result"
  | some (.ok (.ok ())) => "the publish was accepted on a released loop"
  | some (.ok (.error (.transport (.transport .closed)))) =>
    "the publish reported the transport's typed closed cause"
  | some (.ok (.error (.transport (.transport (.io message))))) =>
    s!"the publish reported the transport's io cause {repr message}"
  | some (.ok (.error (.transport (.transport _)))) =>
    "the publish reported another transport cause"
  | some (.ok (.error (.transport (.websocket _)))) =>
    "the publish reported a WebSocket cause"
  | some (.ok (.error other)) => s!"the publish reported {other.message}"
  | some (.error error) => s!"the publish computation raised {error}"

/-- Run the released-loop publish: start the client on an owning loop, let that
loop return, then publish on the same client from a fresh loop. -/
private def scenarioC23 : IO (List Relation) := do
  let peer ← NatsTransportLeanInTest.ClientPeers.ReleasedLoopPeer.start
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  try
    let opened ← Runtime.withCarrierLoop fun lp =>
      Runtime.runOn lp executor (c23OpenBody executor peer)
    match opened with
    | .error error =>
      throw (IO.userError s!"C23: the client did not start: {error}")
    | .ok client =>
      let published ← runClientFresh "C23" executor (c23PublishBody client)
      match published with
      | .error error =>
        throw (IO.userError
          s!"C23: the released-loop publish could not be observed: {error}")
      | .ok result => do
        let events ← NatsTransportLeanInTest.ClientPeers.ReleasedLoopPeer.events peer
        pure
          [ { name := "released-publish-closed",
              holds := releasedPublishClosed result,
              detail := s!"{releasedPublishDetail result}; the peer recorded \
{repr events}" } ]
  finally
    NatsTransportLeanInTest.ClientPeers.ReleasedLoopPeer.stop peer

/-- Issue the public close on the released-loop client and await its result on a
fresh loop. The bound only keeps a missing result from hanging the run; the
`Then` is the typed result it reads. -/
private def c24CloseBody (client : ClientSession) :
    Task.EAsync IO.Error (Option UnitOutcome) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let handle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Connection.close client))
  let result? ← awaitHandle clock 8000 handle
  if result?.isNone then
    throw (IO.userError
      "C24: the released-loop close did not return within the observation bound")
  pure result?

/-- Whether the close reported the transport's typed closed cause. -/
private def releasedCloseClosed : Option UnitOutcome → Bool
  | some (.ok (.error (.transport (.transport .closed)))) => true
  | _ => false

/-- The typed cause the close reported, in the relation's words. -/
private def releasedCloseDetail : Option UnitOutcome → String
  | none => "the close returned no result"
  | some (.ok (.ok ())) => "the close was accepted on a released loop"
  | some (.ok (.error (.transport (.transport .closed)))) =>
    "the close reported the transport's typed closed cause"
  | some (.ok (.error (.transport (.transport (.io message))))) =>
    s!"the close reported the transport's io cause {repr message}"
  | some (.ok (.error (.transport (.transport _)))) =>
    "the close reported another transport cause"
  | some (.ok (.error (.transport (.websocket _)))) =>
    "the close reported a WebSocket cause"
  | some (.ok (.error other)) => s!"the close reported {other.message}"
  | some (.error error) => s!"the close computation raised {error}"

/-- Run the released-loop close: start the client on an owning loop, let that
loop return, then close the same client from a fresh loop. -/
private def scenarioC24 : IO (List Relation) := do
  let peer ← NatsTransportLeanInTest.ClientPeers.ReleasedLoopPeer.start
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  try
    let opened ← Runtime.withCarrierLoop fun lp =>
      Runtime.runOn lp executor (c23OpenBody executor peer)
    match opened with
    | .error error =>
      throw (IO.userError s!"C24: the client did not start: {error}")
    | .ok client =>
      let closed ← runClientFresh "C24" executor (c24CloseBody client)
      match closed with
      | .error error =>
        throw (IO.userError
          s!"C24: the released-loop close could not be observed: {error}")
      | .ok result => do
        let events ← NatsTransportLeanInTest.ClientPeers.ReleasedLoopPeer.events peer
        pure
          [ { name := "released-close-closed",
              holds := releasedCloseClosed result,
              detail := s!"{releasedCloseDetail result}; the peer recorded \
{repr events}" } ]
  finally
    NatsTransportLeanInTest.ClientPeers.ReleasedLoopPeer.stop peer

/-! ## A released-loop peer that fails before it publishes its port

The released-loop peer normally publishes its bound port on the readiness
promise; its serving program can also end first, carrying the bind or
address-inspection cause. The shared `awaitStartup` wait decides between those
two and, when the serving task wins while readiness is unresolved, stops the
executor, awaits the task, and reports the cause it carried. This internal
check drives that same wait with a real `Runtime.run` serving task that fails on
a sentinel before it could publish a port, so the failure branch is reached
without a listener failure in the run. When the wait itself does not return
before the bound, the probe resolves readiness with that same sentinel failure
so a readiness-only wait returns, stops the executor, and awaits the task; it
never resolves a port or a success. The bound only keeps a regression to a
parked readiness wait from hanging the selector; the relations are the failure
the wait reported and the executor and task state it left. -/

/-- The unique cause the startup failure probe's serving program carries. -/
private def releasedStartupSentinel : String :=
  "released-loop startup sentinel 3f7c1d92"

/-- The serving task the startup failure probe hands the shared wait: a real
`Runtime.run` computation that fails on the sentinel before publishing a port. -/
private def releasedStartupFailureTask (executor : Runtime.Executor 1024) :
    IO (_root_.Task (Except IO.Error (Except IO.Error Unit))) :=
  IO.asTask
    (Runtime.run executor
      (throw (IO.userError releasedStartupSentinel) : Task.EAsync IO.Error Unit))
    _root_.Task.Priority.dedicated

/-- Wait for the shared startup wait, bounded so a parked readiness wait
reports a failure instead of hanging the selector. `none` is the bound winning,
never a value the wait produced. -/
private def releasedStartupObservation (executor : Runtime.Executor 1024)
    (ready : IO.Promise (Except IO.Error UInt16))
    (serving : _root_.Task (Except IO.Error (Except IO.Error Unit))) :
    IO (Option (Except IO.Error UInt16)) := do
  let action : _root_.Task (Sum (Except IO.Error UInt16) Unit) :=
    _root_.Task.map (fun result => Sum.inl result)
      (← IO.asTask
        (NatsTransportLeanInTest.ClientPeers.ReleasedLoopPeer.awaitStartup
          executor ready serving)
        _root_.Task.Priority.dedicated)
  let watchdog : _root_.Task (Sum (Except IO.Error UInt16) Unit) :=
    _root_.Task.map (fun _ => Sum.inr ())
      (← IO.asTask (do IO.sleep 5000) _root_.Task.Priority.dedicated)
  match ← IO.waitAny' [action, watchdog] with
  | (Sum.inl result, _) => pure (some result)
  | (Sum.inr (), _) =>
    -- The bound won: settle the readiness wait with the same failure the
    -- serving task carries, then stop the executor and await cleanup. The
    -- resolved value is the sentinel failure, never a port or a success.
    IO.Promise.resolve (.error (IO.userError releasedStartupSentinel)) ready
    executor.stop
    let _ ← IO.wait action
    let _ ← IO.wait serving
    pure none

/-- Drive the shared startup wait with a serving task that fails before it
publishes a port, and read the cause it reports and the state it leaves. -/
private def scenarioReleasedStartupFailure : IO (List Relation) := do
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let ready ←
    (IO.Promise.new : IO (IO.Promise (Except IO.Error UInt16)))
  let serving ← releasedStartupFailureTask executor
  let observation ← releasedStartupObservation executor ready serving
  let stopped ← executor.isStopping
  let settled ← IO.hasFinished serving
  match observation with
  | none =>
    pure
      [ { name := "released-startup-failure-bounded",
          holds := false,
          detail := s!"the startup wait did not return within the bound while \
readiness stayed unresolved and the serving task carried {releasedStartupSentinel}" } ]
  | some (.ok port) =>
    pure
      [ { name := "released-startup-failure-bounded",
          holds := false,
          detail := s!"the startup wait returned port {port} while readiness \
stayed unresolved and the serving task carried {releasedStartupSentinel}" } ]
  | some (.error error) =>
    let message := s!"{error}"
    pure
      [ { name := "released-startup-failure-context",
          holds := message.contains releasedStartupSentinel,
          detail := s!"the startup wait reported {message}" },
        { name := "released-startup-executor-stopped",
          holds := stopped,
          detail := s!"the startup executor was stopping after the failure: \
{stopped}" },
        { name := "released-startup-task-settled",
          holds := settled,
          detail := s!"the serving task had settled when the failure was \
reported: {settled}" } ]

/-- Run the cross-call contract: one client opened under
`Runtime.withCarrierLoop` and two requests issued through separate
`Runtime.runOn` calls. -/
private def scenarioCrossCall : IO (List Relation) := do
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  Runtime.withCarrierLoop fun lp => do
    -- The peer is bound only after this loop exists: a listener bound first
    -- would give the peer the default-context loop instead.
    let peer ← NatsTransportLeanInTest.ClientPeers.S3Peer.startObserving 2
    match ← Runtime.runOn lp executor (crossCallFirstBody executor peer) with
    | .error error =>
      throw (IO.userError s!"cross-call: the first driven call failed: {error}")
    | .ok (client, firstRequest, firstResult) =>
      match ← Runtime.runOn lp executor (crossCallSecondBody peer client) with
      | .error error =>
        throw (IO.userError
          s!"cross-call: the second driven call failed: {error}")
      | .ok (secondRequest, secondResult) =>
        let firstPayload := firstRequest.1
        let firstInbox := firstRequest.2.1
        let secondPayload := secondRequest.1
        let secondInbox := secondRequest.2.1
        pure
          [ { name := "cross-call-first-exchange",
              holds := firstPayload == crossCallFirstPayload &&
                answeredAs firstInbox crossCallFirstReply firstResult,
              detail := s!"the first request carried {repr firstPayload} on inbox \
{repr firstInbox} and returned {renderRequest firstResult}" },
            { name := "cross-call-second-exchange",
              holds := secondPayload == crossCallSecondPayload &&
                secondInbox != firstInbox &&
                answeredAs secondInbox crossCallSecondReply secondResult,
              detail := s!"a later Runtime.runOn call issued the second request on \
{repr secondPayload} with inbox {repr secondInbox}, distinct from the first; it returned \
{renderRequest secondResult} against its own answer {repr crossCallSecondReply}" } ]

/-! ## `worker-local` — worker identity, one connection per worker, handle pinning

The WC2 scenarios run on two distinct worker lanes, each with its own executor
and carrier loop on its own dedicated OS thread, against a loopback peer that
accepts several concurrent connections and records every accepted connection
and parsed command with the connection it belongs to. -/

private abbrev WorkerPeerView := NatsTransportLeanInTest.ClientPeers.WorkerPeerView
private abbrev WorkerObservation := NatsTransportLeanInTest.ClientPeers.WorkerObservation
private abbrev WorkerEvent := NatsTransportLeanInTest.ClientPeers.WorkerEvent

/-- The typed refusals the worker-lane contracts expect from the public client. -/
private def wc2ConnectionExistsResult {α : Type}
    (result : Except Nats.Transport.LeanIn.ConnectionError α) : Bool :=
  match result with
  | .error .connectionExists => true
  | _ => false

private def wc2WrongWorkerResult {α : Type}
    (result : Except Nats.Transport.LeanIn.ConnectionError α) : Bool :=
  match result with
  | .error .wrongWorker => true
  | _ => false

private def wc2WorkerUnboundResult {α : Type}
    (result : Except Nats.Transport.LeanIn.ConnectionError α) : Bool :=
  match result with
  | .error .workerUnbound => true
  | _ => false

/-- The public connection and client handle start the worker-lane scenarios
use. -/
private def wc2Start {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (config : Nats.Transport.LeanIn.Connection.Config) :
    Task.EAsync Nats.Transport.LeanIn.ConnectionError ClientSession :=
  startSession executor config

/-- Start a connection on a worker lane and reveal a typed refusal as the value. -/
private def laneStartResult (lane : WorkerLane) (tag : String)
    (config : Nats.Transport.LeanIn.Connection.Config) :
    IO (Except Nats.Transport.LeanIn.ConnectionError ClientSession) := do
  match ← lane.submit fun executor => captureClient (wc2Start executor config) with
  | .ok result => pure result
  | .error error => throw (IO.userError s!"{tag}: the worker lane raised {error}")

/-- Run one public operation on a worker lane and reveal its typed refusal. -/
private def laneCapture {α : Type} (lane : WorkerLane) (tag : String)
    (action : Task.EAsync Nats.Transport.LeanIn.ConnectionError α) :
    IO (Except Nats.Transport.LeanIn.ConnectionError α) := do
  match ← lane.submit fun _ => captureClient action with
  | .ok result => pure result
  | .error error => throw (IO.userError s!"{tag}: the worker lane raised {error}")

/-- Close a connection on its own lane during cleanup, ignoring its typed
result. -/
private def closeOnLaneQuietly (lane : WorkerLane)
    (client? : Option ClientSession) : IO Unit := do
  match client? with
  | none => pure ()
  | some client => do
    let _ ← try lane.submit fun _ =>
        captureClient (Nats.Transport.LeanIn.Connection.close client)
      catch _ => pure (.ok (.ok ()))
    pure ()

/-- Render one typed operation result for a relation detail. -/
private def renderWc2Result {α : Type} (result : Except Nats.Transport.LeanIn.ConnectionError α) :
    String :=
  match result with
  | .ok _ => "ok"
  | .error error => s!"error ({error.message})"

private def renderWc2Error (error : Nats.Transport.LeanIn.ConnectionError) : String :=
  s!"error ({error.message})"

private def renderWc2TryNext
    (result : Except Nats.Transport.LeanIn.ConnectionError
      Nats.Transport.LeanIn.Subscription.TryNextResult) : String :=
  match result with
  | .error error => s!"error ({error.message})"
  | .ok .empty => "ok empty"
  | .ok .ended => "ok ended"
  | .ok (.message msg) =>
    s!"ok message subject {repr (messageSubject msg)} payload {repr (messagePayload msg)}"

private def workerCount (obs : WorkerObservation) (connection : Nat) (kind : String) : Nat :=
  (obs.events.filter fun e => e.connection == connection && e.kind == kind).length

private def workerPubCount (obs : WorkerObservation) (subject : String) : Nat :=
  (obs.events.filter fun e => e.kind == "PUB" && e.subject == some subject).length

private def workerPubCountOn (obs : WorkerObservation) (connection : Nat)
    (subject : String) : Nat :=
  (obs.events.filter fun e =>
    e.connection == connection && e.kind == "PUB" &&
      e.subject == some subject).length

private def workerSubSid (obs : WorkerObservation) (connection : Nat)
    (subject : String) : Option String :=
  match obs.events.find? (fun e =>
      e.connection == connection && e.kind == "SUB" && e.subject == some subject) with
  | some event => event.sid
  | none => none

private partial def awaitWorkerObs (tag : String) (view : WorkerPeerView)
    (accept : WorkerObservation → Bool) : Nat → IO WorkerObservation
  | 0 => do
    let obs ← view.observation
    throw (IO.userError s!"{tag}: the worker peer did not reach the expected observation; \
events were {repr obs.events}")
  | fuel + 1 => do
    let obs ← view.observation
    if accept obs then pure obs
    else do
      IO.sleep 10
      awaitWorkerObs tag view accept fuel

/-- Drive the steps a synthetic unbound context's push route holds, and drive
the client's worker lane so an owner-side continuation can run, until the
operation reports its value or the watchdog expires. The watchdog only bounds
setup. -/
private partial def driveUnbound {α : Type} (lane : WorkerLane)
    (pending : Std.Mutex (List Task.Item))
    (result : Std.Mutex (Option (Except Nats.Transport.LeanIn.ConnectionError α))) :
    Nat → IO (Except Nats.Transport.LeanIn.ConnectionError α)
  | 0 => throw (IO.userError "WC2d: the unbound operation did not settle within the watchdog")
  | fuel + 1 => do
    match ← result.atomically do return (← get) with
    | some value => pure value
    | none => do
      let items ← pending.atomically do
        let items ← get
        set ([] : List Task.Item)
        return items
      for item in items do
        try item.fire catch _ => pure ()
      let _ ← lane.submit fun _ => (pure () : Task.EAsync IO.Error Unit)
      match ← result.atomically do return (← get) with
      | some value => pure value
      | none => do
        IO.sleep 5
        driveUnbound lane pending result fuel

/-- Step one public client operation under a public `Task.Ctx.unbound` context
with no owner lane, using a harness-local push route to drive its resumed steps. -/
private def runUnderUnbound {α : Type} (tag : String) (lane : WorkerLane)
    (action : Task.EAsync Nats.Transport.LeanIn.ConnectionError α) :
    IO (Except Nats.Transport.LeanIn.ConnectionError α) := do
  let cancel ← Task.Cancel.new
  let pending ← Std.Mutex.new ([] : List Task.Item)
  let result ← Std.Mutex.new
    (none : Option (Except Nats.Transport.LeanIn.ConnectionError α))
  let push : Task.Item → BaseIO Unit := fun item => do
    pending.atomically do
      let items ← get
      set (items ++ [item])
  let ctx := Task.Ctx.unbound cancel push
  let record : Except Nats.Transport.LeanIn.ConnectionError α → Task.Ctx → IO Unit :=
    fun value _ => do
      result.atomically do set (some value)
  try
    action.step record ctx
  catch error =>
    throw (IO.userError s!"{tag}: stepping under the unbound context raised {error}")
  driveUnbound lane pending result 1000

private def withWc2Peer {α : Type} (tag : String)
    (body : WorkerPeerView → IO α) : IO α := do
  let peerExecutor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  withPeerThread tag peerExecutor
    NatsTransportLeanInTest.ClientPeers.WorkerPeer.start
    (fun peer hooks stop => peer.serveUntil hooks stop)
    (fun peer => peer.view)
    body

/-- WC2a: worker A starts once and refuses a second live start; worker B starts
once; each accepted worker flushes on its own connection. -/
private def scenarioWc2a : IO (List Relation) :=
  withWc2Peer "WC2a" fun view =>
    withWorkerPair "WC2a" fun laneA laneB => do
      let config : Nats.Transport.LeanIn.Connection.Config :=
        { endpoint := .tcp "127.0.0.1" view.port 65536, connectTimeoutMs := 5000 }
      let firstA ← laneStartResult laneA "WC2a A start" config
      let secondA ← laneStartResult laneA "WC2a A second start" config
      let startB ← laneStartResult laneB "WC2a B start" config
      let flushARes ← match firstA with
        | .ok client => do
          let result ← laneCapture laneA "WC2a A flush"
            (Nats.Transport.LeanIn.Connection.flush client 5000)
          pure (some result)
        | .error _ => pure none
      let flushBRes ← match startB with
        | .ok client => do
          let result ← laneCapture laneB "WC2a B flush"
            (Nats.Transport.LeanIn.Connection.flush client 5000)
          pure (some result)
        | .error _ => pure none
      let obs ← awaitWorkerObs "WC2a" view (fun obs =>
        (obs.events.filter fun e => e.kind == "PING").length >= 4) 500
      let aConn := 0
      let bConn := if obs.accepted > 0 then obs.accepted - 1 else 0
      let aConnect := workerCount obs aConn "CONNECT"
      let aPings := workerCount obs aConn "PING"
      let bConnect := workerCount obs bConn "CONNECT"
      let bPings := workerCount obs bConn "PING"
      let firstOk := match firstA with | .ok _ => true | _ => false
      let bOk := match startB with | .ok _ => true | _ => false
      let flushAOk := match flushARes with | some (.ok ()) => true | _ => false
      let flushBOk := match flushBRes with | some (.ok ()) => true | _ => false
      let oneConnHolds := firstOk && bOk && flushAOk && flushBOk &&
        obs.accepted == 2 && aConn != bConn &&
        aConnect == 1 && aPings == 2 &&
        bConnect == 1 && bPings == 2
      let secondRefused := wc2ConnectionExistsResult secondA
      let noThird := obs.accepted == 2 &&
        !(obs.events.any fun e => e.connection >= 2)
      let secondHolds := secondRefused && noThird && firstOk && bOk
      closeOnLaneQuietly laneA (match firstA with | .ok c => some c | _ => none)
      closeOnLaneQuietly laneA (match secondA with | .ok c => some c | _ => none)
      closeOnLaneQuietly laneB (match startB with | .ok c => some c | _ => none)
      pure
        [ { name := "wc2a-one-connection-per-worker", holds := oneConnHolds,
            detail := s!"worker A start {renderWc2Result firstA}, flush \
{match flushARes with | some r => renderWc2Result r | none => "not attempted"}; worker B start \
{renderWc2Result startB}, flush {match flushBRes with | some r => renderWc2Result r | none => "not attempted"}; \
the peer accepted {obs.accepted} connection(s); connection {aConn} has {aConnect} CONNECT and \
{aPings} PING, connection {bConn} has {bConnect} CONNECT and {bPings} PING" },
          { name := "wc2a-second-start-refused", holds := secondHolds,
            detail := s!"worker A's second start returned {renderWc2Result secondA}; the peer \
accepted {obs.accepted} connection(s) and recorded connection ids \
{repr (obs.events.map fun e => e.connection)}" } ]

/-- WC2b: worker B publishes on worker A's client handle, while worker A's
on-worker control publish and flush show the same detector live. -/
private def scenarioWc2b : IO (List Relation) :=
  withWc2Peer "WC2b" fun view =>
    withWorkerPair "WC2b" fun laneA laneB => do
      let config : Nats.Transport.LeanIn.Connection.Config :=
        { endpoint := .tcp "127.0.0.1" view.port 65536, connectTimeoutMs := 5000 }
      let startA ← laneStartResult laneA "WC2b A start" config
      match startA with
      | .error error =>
        pure
          [ { name := "wc2b-off-worker-publish-refused", holds := false,
              detail := s!"worker A's client did not start: {renderWc2Error error}" } ]
      | .ok clientA => do
        let controlSubject := "wc2.b.control"
        let controlPayload : ByteArray := "wc2b-control".toUTF8
        let offSubject := "wc2.b.offworker"
        let offPayload : ByteArray := "wc2b-offworker".toUTF8
        let control2Subject := "wc2.b.control2"
        let control2Payload : ByteArray := "wc2b-control2".toUTF8
        let controlRes ← laneCapture laneA "WC2b control"
          (Nats.Transport.LeanIn.Client.publish clientA controlSubject controlPayload)
        let flushControl ← laneCapture laneA "WC2b control flush"
          (Nats.Transport.LeanIn.Connection.flush clientA 5000)
        let _ ← awaitWorkerObs "WC2b" view (fun obs =>
          workerCount obs 0 "CONNECT" >= 1 &&
            workerPubCountOn obs 0 controlSubject == 1 &&
            workerCount obs 0 "PING" >= 2) 500
        let offRes ← laneCapture laneB "WC2b off-worker"
          (Nats.Transport.LeanIn.Client.publish clientA offSubject offPayload)
        let control2Res ← laneCapture laneA "WC2b control2"
          (Nats.Transport.LeanIn.Client.publish clientA control2Subject control2Payload)
        let flush2 ← laneCapture laneA "WC2b control2 flush"
          (Nats.Transport.LeanIn.Connection.flush clientA 5000)
        let obs ← awaitWorkerObs "WC2b" view (fun obs =>
          workerPubCountOn obs 0 control2Subject == 1 &&
            workerCount obs 0 "PING" >= 3) 500
        let refused := wc2WrongWorkerResult offRes
        let offPubs := workerPubCount obs offSubject
        let controlPubs := workerPubCountOn obs 0 controlSubject
        let control2Pubs := workerPubCountOn obs 0 control2Subject
        let pubRows := obs.events.filter fun e => e.kind == "PUB"
        let holds := refused && offPubs == 0 && obs.accepted == 1 &&
          controlPubs == 1 && control2Pubs == 1 &&
          controlRes.isOk && flushControl.isOk && control2Res.isOk && flush2.isOk
        closeOnLaneQuietly laneA (some clientA)
        pure
          [ { name := "wc2b-off-worker-publish-refused", holds := holds,
              detail := s!"worker B's publish on worker A's client returned \
{renderWc2Result offRes}; the peer parsed {offPubs} PUB row(s) for subject {repr offSubject} \
and {repr (pubRows.filter fun e => e.subject == some offSubject)}; on worker A the control \
publish returned {renderWc2Result controlRes}, its flush {renderWc2Result flushControl}, the \
second control publish {renderWc2Result control2Res} and its flush \
{renderWc2Result flush2}; the peer accepted {obs.accepted} connection(s); connection 0 parsed \
{controlPubs} PUB row(s) for {repr controlSubject} and {control2Pubs} for \
{repr control2Subject}" } ]

/-- WC2c: worker B's subscription read on worker A's handle is refused without
consuming the mailbox. -/
private def scenarioWc2c : IO (List Relation) :=
  withWc2Peer "WC2c" fun view =>
    withWorkerPair "WC2c" fun laneA laneB => do
      let config : Nats.Transport.LeanIn.Connection.Config :=
        { endpoint := .tcp "127.0.0.1" view.port 65536, connectTimeoutMs := 5000 }
      let startA ← laneStartResult laneA "WC2c A start" config
      match startA with
      | .error error =>
        pure
          [ { name := "wc2c-off-worker-subscription-read-refused", holds := false,
              detail := s!"worker A's client did not start: {renderWc2Error error}" } ]
      | .ok clientA => do
        let subject := "wc2.c.subject"
        let payload : ByteArray := "wc2c-payload".toUTF8
        let subRes ← laneCapture laneA "WC2c subscribe"
          (Nats.Transport.LeanIn.Client.subscribe clientA subject)
        match subRes with
        | .error error => do
          closeOnLaneQuietly laneA (some clientA)
          throw (IO.userError s!"WC2c: worker A's subscribe failed: {renderWc2Error error}")
        | .ok subscription => do
          let obsSub ← awaitWorkerObs "WC2c" view (fun obs =>
            (workerSubSid obs 0 subject) == some subscription.sid) 500
          let peerSid := workerSubSid obsSub 0 subject
          view.requestMessage 0 subject subscription.sid payload
          let flushRes ← laneCapture laneA "WC2c flush"
            (Nats.Transport.LeanIn.Connection.flush clientA 5000)
          let _ ← awaitWorkerObs "WC2c" view (fun obs =>
            workerCount obs 0 "PING" >= 2 &&
              obs.events.any (fun e => e.connection == 0 && e.kind == "MSG" &&
                e.subject == some subject && e.sid == some subscription.sid)) 500
          let tryRes ← laneCapture laneB "WC2c off-worker read"
            (Nats.Transport.LeanIn.Subscription.tryNext subscription)
          if !wc2WrongWorkerResult tryRes then do
            let obs ← view.observation
            let unsubs := obs.events.filter (fun e =>
              e.kind == "UNSUB" && e.sid == some subscription.sid)
            closeOnLaneQuietly laneA (some clientA)
            pure
              [ { name := "wc2c-off-worker-subscription-read-refused", holds := false,
                  detail := s!"worker B's tryNext on worker A's handle returned \
{renderWc2TryNext tryRes}; the peer parsed SUB sid {repr peerSid} on connection 0, sent one \
MSG for {repr subject} with payload {repr (payloadText payload)}, and recorded \
{unsubs.length} UNSUB row(s) for that sid" } ]
          else do
            let onMsg ← laneNext laneA "WC2c on-worker read" 3000 subscription
            let obs ← view.observation
            let unsubs := obs.events.filter (fun e =>
              e.kind == "UNSUB" && e.sid == some subscription.sid)
            let holds := matchesNext subject (payloadText payload) onMsg &&
              unsubs.isEmpty && flushRes.isOk &&
              peerSid == some subscription.sid
            closeOnLaneQuietly laneA (some clientA)
            pure
              [ { name := "wc2c-off-worker-subscription-read-refused", holds := holds,
                  detail := s!"worker B's tryNext returned {renderWc2TryNext tryRes}; worker \
A's on-worker next returned {renderNext onMsg}; the peer parsed SUB sid {repr peerSid} on \
connection 0, sent one MSG for {repr subject} with payload {repr (payloadText payload)}, and \
recorded {unsubs.length} UNSUB row(s) for that sid; worker A's flush returned \
{renderWc2Result flushRes}" } ]

/-- WC2d: a public client publish stepped under an unbound `Task.Ctx` is refused
with no wire effect, while the same-run on-worker control publish reaches the
peer on worker A's connection. -/
private def scenarioWc2d : IO (List Relation) :=
  withWc2Peer "WC2d" fun view =>
    withWorkerPair "WC2d" fun laneA _laneB => do
      let config : Nats.Transport.LeanIn.Connection.Config :=
        { endpoint := .tcp "127.0.0.1" view.port 65536, connectTimeoutMs := 5000 }
      let startA ← laneStartResult laneA "WC2d A start" config
      match startA with
      | .error error =>
        pure
          [ { name := "wc2d-unbound-context-refused", holds := false,
              detail := s!"worker A's client did not start: {renderWc2Error error}" } ]
      | .ok clientA => do
        let _ ← awaitWorkerObs "WC2d" view (fun obs =>
          workerCount obs 0 "CONNECT" >= 1 && workerCount obs 0 "PING" >= 1) 500
        let unboundSubject := "wc2.d.unbound"
        let unboundPayload : ByteArray := "wc2d-unbound".toUTF8
        let controlSubject := "wc2.d.control"
        let controlPayload : ByteArray := "wc2d-control".toUTF8
        let unboundRes ← runUnderUnbound "WC2d" laneA
          (Nats.Transport.LeanIn.Client.publish clientA unboundSubject unboundPayload)
        let controlRes ← laneCapture laneA "WC2d control"
          (Nats.Transport.LeanIn.Client.publish clientA controlSubject controlPayload)
        let flushRes ← laneCapture laneA "WC2d control flush"
          (Nats.Transport.LeanIn.Connection.flush clientA 5000)
        let obs ← awaitWorkerObs "WC2d" view (fun obs =>
          workerPubCount obs controlSubject == 1 &&
            workerCount obs 0 "PING" >= 2) 500
        let refused := wc2WorkerUnboundResult unboundRes
        let offPubs := workerPubCount obs unboundSubject
        let controlPubs := obs.events.filter (fun e =>
          e.connection == 0 && e.kind == "PUB" && e.subject == some controlSubject)
        let holds := refused && offPubs == 0 &&
          controlRes.isOk && flushRes.isOk && controlPubs.length == 1
        closeOnLaneQuietly laneA (some clientA)
        pure
          [ { name := "wc2d-unbound-context-refused", holds := holds,
              detail := s!"the unbound-context publish returned \
{renderWc2Result unboundRes}; the peer parsed {offPubs} PUB row(s) for subject \
{repr unboundSubject}; the same-run on-worker control publish returned \
{renderWc2Result controlRes}, its flush {renderWc2Result flushRes}, and the peer parsed \
{controlPubs.length} PUB row(s) for {repr controlSubject} on connection 0" } ]

/-- WC2e: the executor-taking start and typed worker-refusal surface exists on
the public client source, and no old-signature `start` remains. -/
private def scenarioWc2e : IO (List Relation) := do
  let sourceResult ← try
      pure (Except.ok (← IO.FS.readFile "NatsTransport/LeanIn/Connection.lean"))
    catch error =>
      pure (.error s!"cannot read NatsTransport/LeanIn/Connection.lean: {error}")
  match sourceResult with
  | .error message => throw (IO.userError s!"WC2e: {message}")
  | .ok source => do
    let startOn := source.contains "def startOn {cap : Nat} (e : LeanIn.Runtime.Executor cap)"
    let fetchClock := source.contains
      "def startWithFetchClock {cap : Nat} (e : LeanIn.Runtime.Executor cap)"
    let recoveryClock := source.contains
      "def startWithRecoveryClock {cap : Nat} (e : LeanIn.Runtime.Executor cap)"
    let oldStartAbsent := !(source.contains "def start (")
    let workerUnbound := source.contains "| workerUnbound"
    let wrongWorker := source.contains "| wrongWorker"
    let connectionExists := source.contains "| connectionExists"
    pure
      [ { name := "wc2e-executor-start-surface",
          holds := startOn && fetchClock && recoveryClock && oldStartAbsent,
          detail := s!"Connection.lean has startOn={startOn}, startWithFetchClock={fetchClock}, \
startWithRecoveryClock={recoveryClock}, and no old-signature `def start (`: {oldStartAbsent}" },
        { name := "wc2e-typed-refusal-vocabulary",
          holds := workerUnbound && wrongWorker && connectionExists,
          detail := s!"Connection.lean declares workerUnbound={workerUnbound}, \
wrongWorker={wrongWorker}, connectionExists={connectionExists}" } ]

private def runWorkerLocal : IO UInt32 := do
  let failedRef ← IO.mkRef false
  try
    for action in
      [scenarioWc2a, scenarioWc2b, scenarioWc2c, scenarioWc2d, scenarioWc2e] do
      let relations ← action
      for relation in relations do
        IO.println relation.render
      if relations.any (fun relation => !relation.holds) then
        failedRef.set true
    stopRuntime "worker-local"
    if ← failedRef.get then
      IO.println "CLIENT|result|FAIL|worker-local"
      (← IO.getStdout).flush
      return 1
    else
      IO.println "CLIENT|result|PASS|worker-local"
      (← IO.getStdout).flush
      return 0
  catch error =>
    let _ := try stopRuntime "worker-local" catch _ => pure ()
    setupFailure s!"worker-local: {error}"

/-! ## `worker-reconnect` and `worker-carriers` — worker-lane reconnect and carriers

The WC4 and WC8 scenarios run one worker lane with its own executor and carrier
loop on its own dedicated OS thread against a controlled loopback peer. The
peer records the connection-tagged NATS commands, TLS completions, greeting,
drop and client-end events its own loop learned. -/

private abbrev CarrierPeerView := NatsTransportLeanInTest.ClientPeers.WorkerCarrierPeerView
private abbrev CarrierObservation :=
  NatsTransportLeanInTest.ClientPeers.WorkerCarrierObservation
private abbrev CarrierCommand := NatsTransportLeanInTest.ClientPeers.WorkerCarrierCommand
private abbrev CarrierScheme := NatsTransportLeanInTest.ClientPeers.WorkerCarrierScheme

/-- The non-firing transport bound the recoverable scenarios configure. -/
private def workerLiveConnectTimeoutMs : Nat := 1000000000000

private def runLane {α : Type} (lane : WorkerLane) (tag : String)
    (action : Runtime.Executor 1024 → Task.EAsync IO.Error α) : IO α := do
  match ← lane.submit action with
  | .ok result => pure result
  | .error error => throw (IO.userError s!"{tag}: the worker lane raised {error}")

private def withWorkerLane {α : Type} (tag : String)
    (body : WorkerLane → IO α) : IO α := do
  let lane ← WorkerLane.start tag
  try
    let result ← body lane
    lane.stop
    pure result
  catch error => do
    let _ := try lane.stop catch stopError =>
      IO.eprintln s!"{tag}: stopping the worker lane failed: {stopError}"
    throw error

/-- Start one client operation on a worker lane from a background OS thread so
the lane's `Runtime.runOn` keeps driving its executor while it is pending. The
returned promise resolves after the operation's first step returned, which for
a queued flush is after its command reached the owner queue. -/
private def spawnClientAction (lane : WorkerLane)
    (action : Runtime.Executor 1024 →
      Task.EAsync Nats.Transport.LeanIn.ConnectionError Unit) :
    IO (IO.Promise Unit ×
      _root_.Task (Except IO.Error
        (Except IO.Error (Except Nats.Transport.LeanIn.ConnectionError Unit)))) := do
  let started ← IO.Promise.new (α := Unit)
  let task ← IO.asTask
    (lane.submit fun executor =>
      let wrapped : Task.EAsync IO.Error
          (Except Nats.Transport.LeanIn.ConnectionError Unit) :=
        ⟨fun k ctx => do
          (action executor).step (fun result ctx' => k (.ok result) ctx') ctx
          IO.Promise.resolve () started⟩
      wrapped)
    _root_.Task.Priority.dedicated
  pure (started, task)

private def awaitPromiseUnit (tag : String) (promise : IO.Promise Unit)
    (milliseconds : Nat) : IO Unit := do
  let ready : _root_.Task (Sum (Option Unit) Unit) :=
    _root_.Task.map (fun value => Sum.inl value) (IO.Promise.result? promise)
  let sleepTask ← IO.asTask (IO.sleep milliseconds.toUInt32)
    _root_.Task.Priority.dedicated
  let timer : _root_.Task (Sum (Option Unit) Unit) :=
    _root_.Task.map (fun _ => Sum.inr ()) sleepTask
  match ← IO.waitAny' [ready, timer] with
  | (Sum.inl (some ()), _) => pure ()
  | (Sum.inl none, _) =>
    throw (IO.userError s!"{tag}: the computation published no start")
  | (Sum.inr (), _) =>
    throw (IO.userError s!"{tag}: the computation did not start within {milliseconds} ms")

private def awaitSpawnedClient (tag : String)
    (task : _root_.Task (Except IO.Error
      (Except IO.Error (Except Nats.Transport.LeanIn.ConnectionError Unit))))
    (milliseconds : Nat) : IO (Except Nats.Transport.LeanIn.ConnectionError Unit) := do
  let ready : _root_.Task
      (Sum (Option (Except IO.Error
        (Except IO.Error (Except Nats.Transport.LeanIn.ConnectionError Unit)))) Unit) :=
    _root_.Task.map (fun value => Sum.inl (some value)) task
  let sleepTask ← IO.asTask (IO.sleep milliseconds.toUInt32)
    _root_.Task.Priority.dedicated
  let timer : _root_.Task
      (Sum (Option (Except IO.Error
        (Except IO.Error (Except Nats.Transport.LeanIn.ConnectionError Unit)))) Unit) :=
    _root_.Task.map (fun _ => Sum.inr ()) sleepTask
  match ← IO.waitAny' [ready, timer] with
  | (Sum.inl (some (.ok (.ok result))), _) => pure result
  | (Sum.inl (some (.ok (.error error))), _) =>
    throw (IO.userError s!"{tag}: the lane task failed: {error}")
  | (Sum.inl (some (.error error)), _) =>
    throw (IO.userError s!"{tag}: the lane raised {error}")
  | (Sum.inl none, _) =>
    throw (IO.userError s!"{tag}: the lane task published no result")
  | (Sum.inr (), _) =>
    throw (IO.userError s!"{tag}: the lane task did not finish within {milliseconds} ms")

private partial def awaitCarrierObsUntil (tag : String) (view : CarrierPeerView)
    (accept : CarrierObservation → Bool) : Nat → IO (Option CarrierObservation)
  | 0 => pure none
  | fuel + 1 => do
    let obs ← view.observation
    if accept obs then pure (some obs)
    else do
      IO.sleep 10
      awaitCarrierObsUntil tag view accept fuel

private def awaitCarrierObs (tag : String) (view : CarrierPeerView)
    (accept : CarrierObservation → Bool) (fuel : Nat) : IO CarrierObservation := do
  match ← awaitCarrierObsUntil tag view accept fuel with
  | some obs => pure obs
  | none => do
    let obs ← view.observation
    throw (IO.userError s!"{tag}: the worker-carrier peer did not reach the expected \
observation; accepted {obs.accepted}, dropped {obs.dropped}, events {repr (← view.events)}")

private def carrierKindCount (obs : CarrierObservation) (connection : Nat)
    (kind : String) : Nat :=
  (obs.commands.filter fun command =>
    command.connection == connection && command.kind == kind).length

private def carrierCommandsOn (obs : CarrierObservation) (connection : Nat) :
    List CarrierCommand :=
  obs.commands.filter fun command => command.connection == connection

private def carrierFind (obs : CarrierObservation) (connection : Nat) (kind : String)
    (subject? : Option String := none) : Option CarrierCommand :=
  obs.commands.find? fun command =>
    command.connection == connection && command.kind == kind &&
      (match subject? with
       | some subject => command.subject == some subject
       | none => true)

private def carrierPayloadText (payload : Option ByteArray) : String :=
  match payload with
  | none => "none"
  | some bytes => s!"{repr ((String.fromUTF8? bytes).getD "<not UTF-8>")}"

private def renderCarrierCommand (command : CarrierCommand) : String :=
  s!"connection {command.connection} {command.kind}" ++
    (match command.subject with | some subject => s!" subject {repr subject}" | none => "") ++
    (match command.sid with | some sid => s!" sid {repr sid}" | none => "") ++
    (match command.payload with
     | some _ => s!" payload {carrierPayloadText command.payload}"
     | none => "")

private def renderWc4Result {α : Type}
    (result : Except Nats.Transport.LeanIn.ConnectionError α) : String :=
  match result with
  | .ok _ => "ok"
  | .error error => s!"error ({error.message})"

private def renderWc4Closed
    (result : Except Nats.Transport.LeanIn.ConnectionError
      (Option Nats.Transport.LeanIn.ConnectionError)) : String :=
  match result with
  | .ok none => "ok none"
  | .ok (some error) => s!"ok some ({error.message})"
  | .error error => s!"error ({error.message})"

private def wc4ConnectionExistsResult {α : Type}
    (result : Except Nats.Transport.LeanIn.ConnectionError α) : Bool :=
  match result with
  | .error .connectionExists => true
  | _ => false

private def workerClientStartOn {cap : Nat}
    (executor : Sched.Executor LeanIn.Task.Item cap)
    (config : Nats.Transport.LeanIn.Connection.Config) :
    Task.EAsync Nats.Transport.LeanIn.ConnectionError ClientSession :=
  startSession executor config

private def workerClientStartWithRecovery {cap : Nat}
    (executor : Sched.Executor LeanIn.Task.Item cap)
    (config : Nats.Transport.LeanIn.Connection.Config)
    (recovery : Nats.Transport.LeanIn.Connection.Testing.RecoveryClock) :
    Task.EAsync Nats.Transport.LeanIn.ConnectionError ClientSession :=
  startSessionWithRecoveryClock executor config recovery

private def laneStartOnResult (lane : WorkerLane) (tag : String)
    (config : Nats.Transport.LeanIn.Connection.Config) :
    IO (Except Nats.Transport.LeanIn.ConnectionError ClientSession) := do
  runLane lane tag fun executor =>
    captureClient (workerClientStartOn executor config)

private def laneStartWithRecoveryResult (lane : WorkerLane) (tag : String)
    (config : Nats.Transport.LeanIn.Connection.Config)
    (recovery : Nats.Transport.LeanIn.Connection.Testing.RecoveryClock) :
    IO (Except Nats.Transport.LeanIn.ConnectionError ClientSession) := do
  runLane lane tag fun executor =>
    captureClient (workerClientStartWithRecovery executor config recovery)

private structure Wc4Gates where
  retry : Task.Sync.Semaphore
  greeting : Task.Sync.Semaphore
  virtualMs : IO.Ref Nat

private def Wc4Gates.new : IO Wc4Gates := do
  return { retry := ← Task.Sync.Semaphore.new 0,
           greeting := ← Task.Sync.Semaphore.new 0,
           virtualMs := ← IO.mkRef 0 }

private def Wc4Gates.clock (gates : Wc4Gates) :
    Nats.Transport.LeanIn.Connection.Testing.RecoveryClock :=
  { nowMs := gates.virtualMs.get
    sleep := fun duration =>
      if duration < Std.Time.Millisecond.Offset.ofNat 3000 then
        Task.Sync.Semaphore.acquire gates.retry
      else
        Task.Sync.Semaphore.acquire gates.greeting
    jitterBelow := fun _ => pure 0 }

private def Wc4Gates.releaseRetryWith (gates : Wc4Gates)
    (push : Task.Item → BaseIO Unit) : IO Unit := do
  let now ← gates.virtualMs.get
  gates.virtualMs.set (now + 1)
  Task.Sync.Semaphore.release gates.retry push

private def withCarrierPeer {α : Type} (tag : String) (scheme : CarrierScheme)
    (holdReplacementGreeting : Bool) (cert key : System.FilePath)
    (body : CarrierPeerView → IO α) : IO α := do
  let peerExecutor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let start : IO NatsTransportLeanInTest.ClientPeers.WorkerCarrierPeer :=
    match scheme with
    | .tcp =>
      NatsTransportLeanInTest.ClientPeers.WorkerCarrierPeer.startTcp
        holdReplacementGreeting Http.WebSocket.Handshake.acceptKey
    | .tls =>
      NatsTransportLeanInTest.ClientPeers.WorkerCarrierPeer.startTls
        holdReplacementGreeting cert key Http.WebSocket.Handshake.acceptKey
    | .wss =>
      NatsTransportLeanInTest.ClientPeers.WorkerCarrierPeer.startWss
        holdReplacementGreeting cert key Http.WebSocket.Handshake.acceptKey
  withPeerThread tag peerExecutor start
    (fun peer hooks stop =>
      NatsTransportLeanInTest.ClientPeers.WorkerCarrierPeer.serveUntil peer hooks stop)
    (fun peer => NatsTransportLeanInTest.ClientPeers.WorkerCarrierPeer.view peer)
    body

/-- WC4a: one worker connection reconnects through the typed episode exit,
refuses a second start while reconnecting, replays retained state and releases
its lane after a clean close. -/
private def scenarioWc4a : IO (List Relation) :=
  withCarrierPeer "WC4a" .tcp false "" "" fun view =>
    withWorkerLane "WC4a" fun lane => do
      let gates ← Wc4Gates.new
      let config : Nats.Transport.LeanIn.Connection.Config :=
        { endpoint := .tcp "127.0.0.1" view.port 65536,
          connectTimeoutMs := workerLiveConnectTimeoutMs }
      let first ← laneStartWithRecoveryResult lane "WC4a start" config gates.clock
      match first with
      | .error error =>
        throw (IO.userError s!"WC4a: the initial client start failed: {error.message}")
      | .ok client => do
        match ← laneCapture lane "WC4a subscribe"
            (Nats.Transport.LeanIn.Client.subscribe client "wc4.retained") with
        | .error error =>
          closeOnLaneQuietly lane (some client)
          throw (IO.userError s!"WC4a: subscribe failed: {error.message}")
        | .ok subscription => do
          let _ ← awaitCarrierObs "WC4a" view (fun obs =>
            carrierKindCount obs 0 "CONNECT" >= 1 &&
            carrierKindCount obs 0 "SUB" >= 1) 2000
          match ← laneCapture lane "WC4a initial flush"
              (Nats.Transport.LeanIn.Connection.flush client 5000) with
          | .error error =>
            closeOnLaneQuietly lane (some client)
            throw (IO.userError s!"WC4a: the initial flush failed: {error.message}")
          | .ok () =>
            let _ ← awaitCarrierObs "WC4a" view (fun obs =>
              carrierKindCount obs 0 "PING" >= 2) 1000
            let barrier ← laneCapture lane "WC4a loss barrier flush"
              (Nats.Transport.LeanIn.Connection.flush client 5000)
            if barrier.isOk then
              throw (IO.userError
                "WC4a: the loss-barrier flush succeeded instead of failing after the drop")
            let _ ← awaitCarrierObs "WC4a" view (fun obs => obs.dropped) 1000
            let pubRes ← laneCapture lane "WC4a buffered publish"
              (Nats.Transport.LeanIn.Client.publish client "wc4.replay"
                "wc4-replay-payload".toUTF8)
            if !pubRes.isOk then
              throw (IO.userError
                s!"WC4a: the offline publish was refused: {renderWc4Result pubRes}")
            let second ← laneStartWithRecoveryResult lane "WC4a second start" config gates.clock
            let obsAfterSecond ← view.observation
            let acceptedAfterSecond := obsAfterSecond.accepted
            let refusalOk := wc4ConnectionExistsResult second
            if !refusalOk then do
              closeOnLaneQuietly lane (some client)
              closeOnLaneQuietly lane (match second with | .ok c => some c | _ => none)
              pure
                [ { name := "wc4-second-start-refused", holds := false,
                    detail := s!"worker W's second start while reconnecting returned \
{renderWc4Result second}; the peer accepted {acceptedAfterSecond} connection(s) before the \
retry wait was released" },
                  { name := "wc4-one-connection-per-episode", holds := false,
                    detail := s!"the peer accepted {acceptedAfterSecond} connection(s) while the \
initial connection was reconnecting (the second start was accepted, not refused)" },
                  { name := "wc4-retained-replay-order", holds := false,
                    detail := "not observed: the second start was accepted instead of refused" },
                  { name := "wc4-final-flush", holds := false,
                    detail := "not observed: the second start was accepted instead of refused" },
                  { name := "wc4-close-observed", holds := false,
                    detail := "not observed: the second start was accepted instead of refused" },
                  { name := "wc4-lane-released", holds := false,
                    detail := "not observed: the second start was accepted instead of refused" } ]
            else do
              let (flushStarted, flushTask) ← spawnClientAction lane
                (fun _ => Nats.Transport.LeanIn.Connection.flush client 5000)
              awaitPromiseUnit "WC4a final flush" flushStarted 10000
              gates.releaseRetryWith (Runtime.sharedPush lane.executor)
              let flushResult ← awaitSpawnedClient "WC4a final flush" flushTask 20000
              let obsAfterFlush ← awaitCarrierObs "WC4a" view (fun obs =>
                obs.accepted >= 2 &&
                carrierKindCount obs 1 "SUB" >= 1 &&
                carrierKindCount obs 1 "PUB" >= 1) 2000
              let closeRes ← laneCapture lane "WC4a close"
                (Nats.Transport.LeanIn.Connection.close client)
              let obsClose? ← awaitCarrierObsUntil "WC4a" view
                (fun obs => obs.eofConnections.contains 1) 1000
              let obsBefore := match obsClose? with | some obs => obs | none => obsAfterFlush
              let closedDetailed ← laneCapture lane "WC4a waitClosedDetailed"
                (Nats.Transport.LeanIn.Connection.waitClosedDetailed client)
              let acceptedBeforeControl := obsBefore.accepted
              let postStart ← laneStartOnResult lane "WC4a post-close start" config
              let obsPost? ← match postStart with
                | .ok newClient => do
                  let obs? ← awaitCarrierObsUntil "WC4a" view (fun obs =>
                    obs.accepted >= 3 && carrierKindCount obs 2 "CONNECT" >= 1) 1000
                  closeOnLaneQuietly lane (some newClient)
                  pure obs?
                | .error _ => pure none
              let initialSub := carrierFind obsBefore 0 "SUB" (some "wc4.retained")
              let replacementSub := carrierFind obsBefore 1 "SUB" (some "wc4.retained")
              let replacementCommands := carrierCommandsOn obsBefore 1
              let subIndex := replacementCommands.findIdx? fun command => command.kind == "SUB"
              let pubIndex := replacementCommands.findIdx? fun command => command.kind == "PUB"
              let pubs := obsBefore.commands.filter fun command =>
                command.kind == "PUB" && command.subject == some "wc4.replay"
              let matchingPubs := pubs.filter fun command =>
                command.connection == 1 &&
                  command.payload == some "wc4-replay-payload".toUTF8
              let subMatches := match initialSub, replacementSub with
                | some firstSub, some laterSub =>
                  firstSub.subject == laterSub.subject &&
                    firstSub.subject == some "wc4.retained" &&
                    firstSub.sid == laterSub.sid &&
                    firstSub.sid == some subscription.sid
                | _, _ => false
              let orderHolds := match subIndex, pubIndex with
                | some sub, some pub => sub < pub
                | _, _ => false
              let pingAfterPub := match pubIndex with
                | some pub => (replacementCommands.drop (pub + 1)).any fun command =>
                    command.kind == "PING"
                | none => false
              let flushOk := match flushResult with
                | .ok () => true
                | .error _ => false
              let secondHolds := refusalOk && acceptedAfterSecond == 1
              let oneConnHolds := refusalOk && acceptedAfterSecond == 1 &&
                acceptedBeforeControl == 2 &&
                carrierKindCount obsBefore 0 "CONNECT" >= 1 &&
                carrierKindCount obsBefore 1 "CONNECT" >= 1 &&
                obsBefore.greeted.contains 0 && obsBefore.greeted.contains 1
              let replayHolds := subMatches && orderHolds &&
                pubs.length == 1 && matchingPubs.length == 1
              let closeHolds := closeRes.isOk &&
                obsBefore.eofConnections.contains 1 &&
                (match closedDetailed with | .ok none => true | _ => false)
              let laneReleasedHolds := match postStart, obsPost? with
                | .ok _, some obs =>
                  obs.accepted == 3 &&
                    carrierKindCount obs 2 "CONNECT" >= 1 &&
                    obs.greeted.contains 2
                | _, _ => false
              closeOnLaneQuietly lane (match postStart with
                | .ok c => some c
                | .error _ => none)
              pure
                [ { name := "wc4-second-start-refused", holds := secondHolds,
                    detail := s!"worker W's second start while reconnecting returned \
{renderWc4Result second}; the peer accepted {acceptedAfterSecond} connection(s) before the retry \
wait was released" },
                  { name := "wc4-one-connection-per-episode", holds := oneConnHolds,
                    detail := s!"the peer accepted {acceptedAfterSecond} connection(s) at the \
second start and {acceptedBeforeControl} before the post-close control; connection 0 parsed \
{carrierKindCount obsBefore 0 "CONNECT"} CONNECT and connection 1 parsed \
{carrierKindCount obsBefore 1 "CONNECT"} CONNECT; greeted {repr obsBefore.greeted}" },
                  { name := "wc4-retained-replay-order", holds := replayHolds,
                    detail := s!"the initial SUB was {match initialSub with | some c => renderCarrierCommand c | none => "none"}; \
the replacement SUB was {match replacementSub with | some c => renderCarrierCommand c | none => "none"} \
(client sid {repr subscription.sid}); on connection 1 the SUB index was {repr subIndex} and the PUB index \
{repr pubIndex}; the trace carried {pubs.length} PUB(s) for wc4.replay and {matchingPubs.length} with \
connection 1's exact subject and payload" },
                  { name := "wc4-final-flush", holds := flushOk && pingAfterPub,
                    detail := s!"the final public flush returned {renderWc4Result flushResult}; \
connection 1 parsed a PING after the replay PUB: {pingAfterPub}" },
                  { name := "wc4-close-observed", holds := closeHolds,
                    detail := s!"Connection.close returned {renderWc4Result closeRes}; the peer \
recorded EOF on connection 1: {obsBefore.eofConnections.contains 1}; waitClosedDetailed \
returned {renderWc4Closed closedDetailed}" },
                  { name := "wc4-lane-released", holds := laneReleasedHolds,
                    detail := s!"the post-close start on the same worker returned \
{renderWc4Result postStart}; the peer accepted {match obsPost? with | some obs => repr obs.accepted | none => "no new connection"} \
connection(s) and connection 2 parsed {match obsPost? with | some obs => carrierKindCount obs 2 "CONNECT" | none => 0} CONNECT" } ]

/-- WC4b: the reconnect episode path and the retired per-client engine source
anchors, with same-detector affirmative controls on the existing declarations. -/
private def scenarioWc4b : IO (List Relation) := do
  let clientSource ← try
      pure (Except.ok (← IO.FS.readFile "NatsTransport/LeanIn/Client.lean"))
    catch error => pure (.error s!"cannot read NatsTransport/LeanIn/Client.lean: {error}")
  let dispatchSource ← try
      pure (Except.ok (← IO.FS.readFile "NatsTransport/LeanIn/Dispatch.lean"))
    catch error => pure (.error s!"cannot read NatsTransport/LeanIn/Dispatch.lean: {error}")
  match clientSource, dispatchSource with
  | .error message, _ => throw (IO.userError s!"WC4b: {message}")
  | _, .error message => throw (IO.userError s!"WC4b: {message}")
  | .ok client, .ok dispatch => do
    let connectPinned := dispatch.contains "LeanIn.Runtime.connectPinned"
    let doneHandled := dispatch.contains ".ok (.done _)"
    let lostHandled := dispatch.contains ".ok (.lost"
    let recoveryAnchors := dispatch.contains "private def recoveryDriver" &&
      dispatch.contains "private def completeReplacement"
    let controls := client.contains "namespace Nats.Transport.LeanIn" &&
      client.contains "def publish" &&
      dispatch.contains "namespace Nats.Transport.LeanIn.Dispatch" &&
      dispatch.contains "structure Config"
    let noOldEngine := !(client.contains "Channel.connect")
    pure
      [ { name := "wc4-connectpinned-redial",
          holds := connectPinned && doneHandled && lostHandled && recoveryAnchors && controls,
          detail := s!"Dispatch.lean has LeanIn.Runtime.connectPinned={connectPinned}, \
.ok (.done _)={doneHandled}, .ok (.lost={lostHandled}, recoveryDriver and completeReplacement \
anchors={recoveryAnchors}; same-detector controls (Client namespace and def publish, Dispatch \
namespace and structure Config)={controls}" },
        { name := "wc4-no-old-client-engine",
          holds := noOldEngine && controls,
          detail := s!"Client.lean contains no Channel.connect: {noOldEngine}; same-detector \
controls={controls}" } ]

/-- One carrier scenario body for WC8a (`tls://`) and WC8b (`wss://`). -/
private def scenarioWc8 (tag subjectPrefix : String) (scheme : CarrierScheme)
    (cert key : System.FilePath) : IO (List Relation) := do
  withCarrierPeer tag scheme true cert key fun view =>
    withWorkerLane tag fun lane => do
      let config : Nats.Transport.LeanIn.Connection.Config :=
        { endpoint :=
            (match scheme with
             | .tcp => .tcp "127.0.0.1" view.port 65536
             | .tls => .tls "127.0.0.1" view.port { caFile := some cert } 65536
             | .wss => .wss "127.0.0.1" view.port { caFile := some cert }),
          connectTimeoutMs := workerLiveConnectTimeoutMs }
      let retainedSubject := s!"{subjectPrefix}.retained"
      let exchangeSubject := s!"{subjectPrefix}.exchange"
      let exchangePayload : ByteArray := s!"{subjectPrefix}-exchange-payload".toUTF8
      let replaySubject := s!"{subjectPrefix}.replay"
      let replayPayload : ByteArray := s!"{subjectPrefix}-replay-payload".toUTF8
      let start ← laneStartOnResult lane s!"{tag} start" config
      match start with
      | .error error =>
        throw (IO.userError s!"{tag}: the client start failed: {error.message}")
      | .ok client => do
        match ← laneCapture lane s!"{tag} subscribe"
            (Nats.Transport.LeanIn.Client.subscribe client retainedSubject) with
        | .error error =>
          closeOnLaneQuietly lane (some client)
          throw (IO.userError s!"{tag}: subscribe failed: {error.message}")
        | .ok subscription => do
          let _ ← awaitCarrierObs tag view (fun obs =>
            obs.accepted >= 1 && carrierKindCount obs 0 "CONNECT" >= 1 &&
            carrierKindCount obs 0 "SUB" >= 1 &&
            obs.tlsCompleted.contains 0) 2000
          match ← laneCapture lane s!"{tag} exchange publish"
              (Nats.Transport.LeanIn.Client.publish client exchangeSubject exchangePayload) with
          | .error error =>
            closeOnLaneQuietly lane (some client)
            throw (IO.userError s!"{tag}: the initial publish failed: {error.message}")
          | .ok () =>
            match ← laneCapture lane s!"{tag} initial flush"
                (Nats.Transport.LeanIn.Connection.flush client 5000) with
            | .error error =>
              closeOnLaneQuietly lane (some client)
              throw (IO.userError s!"{tag}: the initial flush failed: {error.message}")
            | .ok () =>
              let _ ← awaitCarrierObs tag view (fun obs =>
                carrierKindCount obs 0 "PING" >= 2 &&
                (obs.commands.any fun command =>
                  command.connection == 0 && command.kind == "PUB" &&
                    command.subject == some exchangeSubject &&
                    command.payload == some exchangePayload)) 1500
              let barrier ← laneCapture lane s!"{tag} loss barrier flush"
                (Nats.Transport.LeanIn.Connection.flush client 5000)
              if barrier.isOk then
                throw (IO.userError
                  s!"{tag}: the loss-barrier flush succeeded instead of failing after the drop")
              let _ ← awaitCarrierObs tag view (fun obs => obs.dropped) 1000
              let pubRes ← laneCapture lane s!"{tag} buffered publish"
                (Nats.Transport.LeanIn.Client.publish client replaySubject replayPayload)
              if !pubRes.isOk then
                throw (IO.userError
                  s!"{tag}: the offline publish was refused: {renderWc4Result pubRes}")
              let (flushStarted, flushTask) ← spawnClientAction lane
                (fun _ => Nats.Transport.LeanIn.Connection.flush client 5000)
              awaitPromiseUnit s!"{tag} final flush" flushStarted 10000
              let _ ← awaitCarrierObs tag view (fun obs => obs.accepted >= 2) 4000
              view.releaseGreeting
              let flushResult ← awaitSpawnedClient s!"{tag} final flush" flushTask 20000
              let obsAfterFlush ← awaitCarrierObs tag view (fun obs =>
                obs.accepted >= 2 &&
                carrierKindCount obs 1 "SUB" >= 1 &&
                carrierKindCount obs 1 "PUB" >= 1) 2000
              let closeRes ← laneCapture lane s!"{tag} close"
                (Nats.Transport.LeanIn.Connection.close client)
              let obsClose? ← awaitCarrierObsUntil tag view
                (fun obs => obs.eofConnections.contains 1) 1000
              let obs := match obsClose? with | some obs => obs | none => obsAfterFlush
              let initialSub := carrierFind obs 0 "SUB" (some retainedSubject)
              let replacementSub := carrierFind obs 1 "SUB" (some retainedSubject)
              let replacementCommands := carrierCommandsOn obs 1
              let subIndex := replacementCommands.findIdx? fun command => command.kind == "SUB"
              let pubIndex := replacementCommands.findIdx? fun command => command.kind == "PUB"
              let matchingPubs := obs.commands.filter fun command =>
                command.kind == "PUB" && command.subject == some replaySubject
              let exactPubs := matchingPubs.filter fun command =>
                command.connection == 1 && command.payload == some replayPayload
              let subMatches := match initialSub, replacementSub with
                | some firstSub, some laterSub =>
                  firstSub.subject == laterSub.subject &&
                    firstSub.subject == some retainedSubject &&
                    firstSub.sid == laterSub.sid &&
                    firstSub.sid == some subscription.sid
                | _, _ => false
              let orderHolds := match subIndex, pubIndex with
                | some sub, some pub => sub < pub
                | _, _ => false
              let flushOk := match flushResult with
                | .ok () => true
                | .error _ => false
              let replayHolds := subMatches && orderHolds &&
                matchingPubs.length == 1 && exactPubs.length == 1 && flushOk
              let oneConnHolds := obs.accepted == 2 &&
                carrierKindCount obs 0 "CONNECT" >= 1 &&
                carrierKindCount obs 1 "CONNECT" >= 1 &&
                obs.tlsCompleted.contains 0 && obs.tlsCompleted.contains 1 &&
                obs.greeted.contains 0 && obs.greeted.contains 1
              let closeHolds := closeRes.isOk && obs.eofConnections.contains 1 &&
                (match obsClose? with | some _ => true | none => false)
              let sourceClient ← try
                  pure (Except.ok (← IO.FS.readFile "NatsTransport/LeanIn/Client.lean"))
                catch error => pure (.error s!"cannot read Client.lean: {error}")
              let sourceDispatch ← try
                  pure (Except.ok (← IO.FS.readFile "NatsTransport/LeanIn/Dispatch.lean"))
                catch error => pure (.error s!"cannot read Dispatch.lean: {error}")
              let sourceTls ← try
                  pure (Except.ok (← IO.FS.readFile "NatsTransport/LeanIn/Tls.lean"))
                catch error => pure (.error s!"cannot read Tls.lean: {error}")
              match sourceClient, sourceDispatch, sourceTls with
              | .error message, _, _ => throw (IO.userError s!"{tag}: {message}")
              | _, .error message, _ => throw (IO.userError s!"{tag}: {message}")
              | _, _, .error message => throw (IO.userError s!"{tag}: {message}")
              | .ok clientSource, .ok dispatchSource, .ok tlsSource => do
                let anchorsOk :=
                  clientSource.contains "namespace Nats.Transport.LeanIn" &&
                  clientSource.contains "def publish" &&
                  dispatchSource.contains "namespace Nats.Transport.LeanIn.Dispatch" &&
                  dispatchSource.contains "structure Config" &&
                  tlsSource.contains "def start (pc : LeanIn.Net.Tcp.PinnedClient)" &&
                  tlsSource.contains "def readPreface (pc : LeanIn.Net.Tcp.PinnedClient)"
                let clientChannel := clientSource.contains "Channel.connect"
                let dispatchChannel := dispatchSource.contains "Channel.connect"
                let noChannelConnect := !clientChannel && !dispatchChannel
                let tlsBridge :=
                  dispatchSource.contains "Tls.readPrefaceOn bridgeTransport bridge" &&
                  dispatchSource.contains "Tls.startOn bridgeTransport bridge" &&
                  dispatchSource.contains "LeanIn.Runtime.connectPinned"
                let wssBridge :=
                  dispatchSource.contains "setupWebSocketChannel" &&
                  dispatchSource.contains "WebSocket.connect" &&
                  dispatchSource.contains "WebSocket.Config" &&
                  dispatchSource.contains "wsConnectionBody" &&
                  dispatchSource.contains "wsConnectionReader" &&
                  dispatchSource.contains "LeanIn.Task.Async.spawn" &&
                  !dispatchSource.contains "WebSocket.connect (Tls.Stream.transport stream)" &&
                  !dispatchSource.contains "WebSocket.connect bridgeTransport"
                let namePrefix := subjectPrefix
                let oneName := s!"{namePrefix}-one-connection-per-episode"
                let replayName := s!"{namePrefix}-retained-replay"
                let closeName := s!"{namePrefix}-close-observed"
                let noChannelName := s!"{namePrefix}-no-channel-connect"
                let bridgeName := s!"{namePrefix}-{if scheme == .wss then "wss" else "tls"}-bridge"
                let bridgeHolds := if scheme == .wss then wssBridge else tlsBridge
                pure
                  [ { name := oneName, holds := oneConnHolds,
                      detail := s!"the peer accepted {obs.accepted} connection(s); \
connection 0 parsed {carrierKindCount obs 0 "CONNECT"} CONNECT, connection 1 parsed \
{carrierKindCount obs 1 "CONNECT"} CONNECT; TLS completed on {repr obs.tlsCompleted}; greeted \
{repr obs.greeted}" },
                    { name := replayName, holds := replayHolds,
                      detail := s!"the initial SUB was {match initialSub with | some c => renderCarrierCommand c | none => "none"}; \
the replacement SUB was {match replacementSub with | some c => renderCarrierCommand c | none => "none"} \
(client sid {repr subscription.sid}); connection 1 SUB index {repr subIndex}, PUB index \
{repr pubIndex}; {matchingPubs.length} PUB(s) for {repr replaySubject}, {exactPubs.length} exact; \
final flush {renderWc4Result flushResult}" },
                    { name := closeName, holds := closeHolds,
                      detail := s!"Connection.close returned {renderWc4Result closeRes}; the peer \
recorded EOF on connection {repr obs.eofConnections}" },
                    { name := noChannelName, holds := noChannelConnect && anchorsOk,
                      detail := s!"Client.lean carries Channel.connect={clientChannel}, \
Dispatch.lean carries Channel.connect={dispatchChannel}; same-detector controls={anchorsOk}" },
                    { name := bridgeName, holds := bridgeHolds && anchorsOk,
                      detail := s!"Dispatch.lean has the carrier source anchors: \
{(if scheme == .wss then wssBridge else tlsBridge)}; same-detector controls={anchorsOk}" } ]

private def scenarioWc8a : IO (List Relation) := do
  IO.FS.withTempDir fun directory => do
    match ← generateCertificate directory with
    | none => throw (IO.userError "openssl could not create the worker-carrier test certificate")
    | some (cert, key) => scenarioWc8 "WC8a" "wc8a" .tls cert key

private def scenarioWc8b : IO (List Relation) := do
  IO.FS.withTempDir fun directory => do
    match ← generateCertificate directory with
    | none => throw (IO.userError "openssl could not create the worker-carrier test certificate")
    | some (cert, key) => scenarioWc8 "WC8b" "wc8b" .wss cert key

/-- WC8c: the additive generic `Tls.startOn`/`readPrefaceOn` entry surface, the
unchanged `PinnedClient` wrappers and the preserved public types. -/
private def scenarioWc8c : IO (List Relation) := do
  let source ← try
      pure (Except.ok (← IO.FS.readFile "NatsTransport/LeanIn/Tls.lean"))
    catch error => pure (.error s!"cannot read NatsTransport/LeanIn/Tls.lean: {error}")
  match source with
  | .error message => throw (IO.userError s!"WC8c: {message}")
  | .ok source => do
    let readPrefaceEntry := source.contains
      "def readPrefaceOn {α : Type} (transport : LeanIn.Net.Transport α) (handle : α)\n    (limit : UInt64 := 65536)"
    let startEntry := source.contains
      "def startOn {α : Type} (transport : LeanIn.Net.Transport α) (handle : α) (host : String)\n    (config : Config := {})\n    (timeout : Std.Time.Millisecond.Offset := 10000)"
    let wrappers :=
      source.contains "def readPreface (pc : LeanIn.Net.Tcp.PinnedClient) (limit : UInt64 := 65536)" &&
      source.contains "readPrefaceOn LeanIn.Net.Tcp.PinnedClient.transport pc limit" &&
      source.contains "def readPrefaceUntil (pc : LeanIn.Net.Tcp.PinnedClient) (limit : UInt64) (deadlineMs : Nat)" &&
      source.contains "readPrefaceGo LeanIn.Net.Tcp.PinnedClient.transport pc limit ByteArray.empty hooks clock (some deadlineMs)" &&
      source.contains "def start (pc : LeanIn.Net.Tcp.PinnedClient) (host : String) (config : Config := {})" &&
      source.contains "startOn LeanIn.Net.Tcp.PinnedClient.transport pc host config timeout" &&
      source.contains "def startWithClock (pc : LeanIn.Net.Tcp.PinnedClient) (host : String) (config : Config)" &&
      source.contains "establish LeanIn.Net.Tcp.PinnedClient.transport pc host config"
    let publicTypes :=
      source.contains "structure Config where\n  /-- The CA bundle to add to the platform trust store, or `none` for the platform store alone. -/\n  caFile : Option System.FilePath := none" &&
      source.contains "inductive Error where" &&
      source.contains "| connect (message : String)" &&
      source.contains "| timeout" &&
      source.contains "| io (message : String)" &&
      source.contains "structure Stream where\n  private mk ::\n  private impl : Impl" &&
      !(source.contains "structure Stream (") &&
      source.contains "def Stream.transport : Stream → LeanIn.Net.Transport Stream" &&
      source.contains "def Stream.connectedStream : LeanIn.Net.ConnectedStream NetError Stream"
    pure
      [ { name := "wc8c-generic-tls-entry", holds := readPrefaceEntry && startEntry,
          detail := s!"Tls.lean has the generic readPrefaceOn entry={readPrefaceEntry} and the generic startOn entry={startEntry}" },
        { name := "wc8c-pinnedclient-wrappers", holds := wrappers,
          detail := s!"Tls.lean keeps the readPreface/readPrefaceUntil/start/startWithClock PinnedClient wrappers delegating through PinnedClient.transport: {wrappers}" },
        { name := "wc8c-public-types-preserved", holds := publicTypes,
          detail := s!"Tls.lean keeps the non-generic Stream, Config and Error types and Stream.transport/connectedStream: {publicTypes}" } ]

/-! ## Selector entry points -/

/-- Emit one scenario's relations, remembering whether any failed. -/
private def emitScenario (failedRef : IO.Ref Bool) (relations : List Relation) : IO Unit := do
  for relation in relations do
    IO.println relation.render
  if relations.any (fun relation => !relation.holds) then failedRef.set true

/-- The relations a selector accumulated, with the failure folded in. -/
private def finishAccumulated (name : String) (failedRef : IO.Ref Bool) :
    IO UInt32 := do
  if ← failedRef.get then
    IO.println s!"CLIENT|result|FAIL|{name}"
    (← IO.getStdout).flush
    return 1
  else
    IO.println s!"CLIENT|result|PASS|{name}"
    (← IO.getStdout).flush
    return 0

/-- Run one scenario, emit its relations as they complete, and keep going. -/
private def step (failedRef : IO.Ref Bool) (action : IO (List Relation)) : IO Unit := do
  emitScenario failedRef (← action)

/-- The `worker-reconnect` selector: per-worker connection reconnect through the
typed episode exit, retained-state replay, lane release and source conformance. -/
private def runWorkerReconnect : IO UInt32 := do
  let failedRef ← IO.mkRef false
  try
    step failedRef scenarioWc4a
    step failedRef scenarioWc4b
    finishAccumulated "worker-reconnect" failedRef
  catch error =>
    setupFailure s!"worker-reconnect: {error}"

/-- The `worker-carriers` selector: the `tls://` and `wss://` carriers on the
worker's own connection, the additive generic `Tls` entry surface and source
conformance. -/
private def runWorkerCarriers : IO UInt32 := do
  let failedRef ← IO.mkRef false
  try
    step failedRef scenarioWc8a
    step failedRef scenarioWc8b
    step failedRef scenarioWc8c
    finishAccumulated "worker-carriers" failedRef
  catch error =>
    setupFailure s!"worker-carriers: {error}"

/-- The `fetch` selector: the bounded batch and the local deadline against
controlled peers, with no broker. -/
private def runFetch : IO UInt32 := do
  let failedRef ← IO.mkRef false
  try
    step failedRef scenarioFetch
    step failedRef scenarioFetchTerminal
    step failedRef scenarioFetchDeadline
    step failedRef scenarioFetchEnded
    finishAccumulated "fetch" failedRef
  catch error =>
    setupFailure s!"fetch: {error}"

/-- The `released-loop` selector: a public publish and a public close on clients
whose owning carrier loop was released, each started on its own loop. -/
private def runReleasedLoop : IO UInt32 := do
  let failedRef ← IO.mkRef false
  try
    step failedRef scenarioC23
    step failedRef scenarioC24
    step failedRef scenarioReleasedStartupFailure
    finishAccumulated "released-loop" failedRef
  catch error =>
    setupFailure s!"released-loop: {error}"

/-- The `cross-call` selector: one public client opened under a carrier loop and
used by two separate driven calls. -/
private def runCrossCall : IO UInt32 := do
  let failedRef ← IO.mkRef false
  try
    step failedRef scenarioCrossCall
    finishAccumulated "cross-call" failedRef
  catch error =>
    setupFailure s!"cross-call: {error}"

/-- The `tcp` selector: the accepted route, the plaintext control, the WebSocket
refusals, the gated handshake, the no-greeting deadline, the held transition's
wire order, the real broker's per-subscription deliveries, the grouped request's
single delivery, the header-carrying publish, and the real pull consumer's short
stored message. -/
private def runTcp : IO UInt32 := do
  unless ← checkBrokerVersion do return 2
  let failedRef ← IO.mkRef false
  try
    step failedRef scenarioC1Tcp
    step failedRef scenarioC1Control
    step failedRef scenarioC2Tcp
    step failedRef scenarioC3Tcp
    step failedRef scenarioC4
    step failedRef scenarioC5Tcp
    step failedRef scenarioQueueGroup
    step failedRef scenarioC7Tcp
    step failedRef scenarioC2LargeReply
    step failedRef scenarioC2LargeReplyTcp32
    step failedRef scenarioC21Tcp
    step failedRef scenarioC16
    finishAccumulated "tcp" failedRef
  catch error =>
    setupFailure s!"tcp: {error}"

/-- The `ws` selector: the binary, text, fragmentation, ping/pong, bounded
close, Upgrade-refusal and greeting-deadline contracts over `ws://`. -/
private def runWs : IO UInt32 := do
  unless ← checkBrokerVersion do return 2
  let failedRef ← IO.mkRef false
  try
    step failedRef scenarioWs1
    step failedRef scenarioWs2
    step failedRef scenarioWs3
    step failedRef scenarioWs4
    step failedRef scenarioWs5
    step failedRef scenarioWs6
    step failedRef scenarioWs7
    step failedRef scenarioWs8
    finishAccumulated "ws" failedRef
  catch error =>
    setupFailure s!"ws: {error}"

/-- The `wss` selector: the verified route and the chain, name, handshake,
Upgrade-refusal, truncation and greeting-deadline contracts over `wss://`. -/
private def runWss : IO UInt32 := do
  unless ← checkBrokerVersion do return 2
  let failedRef ← IO.mkRef false
  try
    step failedRef scenarioWss1
    step failedRef scenarioWss2
    step failedRef scenarioWss3
    step failedRef scenarioWss4
    step failedRef scenarioWss5
    step failedRef scenarioWss6
    step failedRef scenarioWss7
    finishAccumulated "wss" failedRef
  catch error =>
    setupFailure s!"wss: {error}"

/-! ## Direct-TLS refusal, tail, truncation and passive-close relations

These relations state the direct-TLS failure surface at the public `Client`
boundary: an untrusted chain and a certificate naming another address are
typed TLS stage refusals with their exact wording; a plaintext suffix after
`INFO` is refused before TLS; an abruptly killed broker fails a pending flush
as the nested transport operation cause; and an idle verified client reports a
passive close as that same typed cause rather than a clean end. -/

/-- The exact chain-refusal wording the TLS stage reports. -/
private def chainRefusalText : String :=
  "the server's certificate chain did not verify"

/-- The exact host-mismatch wording for an endpoint naming `127.0.0.1`. -/
private def nameRefusalText : String :=
  "the server's certificate does not match 127.0.0.1"

/-- Whether a start result is a typed TLS stage refusal carrying `text`. -/
private def tlsConnectText
    (text : String) : Except Nats.Transport.LeanIn.ConnectionError Unit → Bool
  | .error (.tls (.connect message)) => message.contains text
  | _ => false

/-- `TLS2`: an unrelated authority is a typed chain refusal with no `CONNECT`,
and the trusted authority's control client completes in the same run. -/
private def scenarioTls2 : IO (List Relation) := do
  withWssMaterial fun material =>
    withBroker "tls" material.cert material.key fun broker => do
      let failing ← runClient "TLS2" fun executor => attempt executor
        { endpoint := .tls "127.0.0.1" broker.port { caFile := some material.otherCa } 65536,
          connectTimeoutMs := 5000 }
      match failing with
      | .error error => throw (IO.userError s!"TLS2: {error}")
      | .ok failingResult => do
        let rowsBefore ← traceRows <$> broker.log
        let noConnectBefore := !rowsBefore.any TraceRow.connect
        let control ← runClient "TLS2 control" fun executor => startFlushAttempt executor
          { endpoint := .tls "127.0.0.1" broker.port { caFile := some material.ca } 65536,
            connectTimeoutMs := 5000 }
        match control with
        | .error error => throw (IO.userError s!"TLS2 control: {error}")
        | .ok controlResult => do
          let rows ← pollTrace broker (fun rows => rows.any TraceRow.connect) 3000
          let connectRows := rows.filter TraceRow.connect
          let typed :=
            match failingResult with
            | .error (.tls (.connect message)) => !message.isEmpty
            | _ => false
          pure
            [ { name := "tls-untrusted-chain-is-tls", holds := typed,
                detail := s!"the public Connection.startOn returned {renderAttempt failingResult}" },
              { name := "tls-untrusted-chain-exact-text",
                holds := tlsConnectText chainRefusalText failingResult,
                detail := s!"the public Connection.startOn returned {renderAttempt failingResult}; \
the chain-refusal text is {repr chainRefusalText}" },
              { name := "tls-untrusted-no-connect",
                holds := noConnectBefore && connectRows.length == 1,
                detail := s!"after the refused attempt the broker's trace carried \
{rowsBefore.filter TraceRow.connect |>.length} CONNECT row(s); after the trusted control it \
carried {connectRows.length} CONNECT row(s)" },
              { name := "tls-trusted-control-succeeds", holds := controlResult.succeeded,
                detail := renderControl controlResult } ]

/-- `TLS3`: a trusted leaf naming only `127.0.0.2` is refused for `127.0.0.1`
with the exact identity wording, while the same listener reached at `127.0.0.2`
completes. -/
private def scenarioTls3 : IO (List Relation) := do
  IO.FS.withTempDir fun directory => do
    let authority ← makeAuthority directory "ca"
    let (cert, key) ← makeLeaf directory "server" authority "IP:127.0.0.2"
    withBrokerOn "0.0.0.0" "tls" cert key fun broker => do
      let failing ← runClient "TLS3" fun executor => attempt executor
        { endpoint := .tls "127.0.0.1" broker.port
            { caFile := some authority.certificate } 65536,
          connectTimeoutMs := 5000 }
      match failing with
      | .error error => throw (IO.userError s!"TLS3: {error}")
      | .ok failingResult => do
        let rowsBefore ← traceRows <$> broker.log
        let noConnectBefore := !rowsBefore.any TraceRow.connect
        let control ← runClient "TLS3 control" fun executor => startFlushAttempt executor
          { endpoint := .tls "127.0.0.2" broker.port
              { caFile := some authority.certificate } 65536,
            connectTimeoutMs := 5000 }
        match control with
        | .error error => throw (IO.userError s!"TLS3 control: {error}")
        | .ok controlResult => do
          let rows ← pollTrace broker (fun rows => rows.any TraceRow.connect) 3000
          let connectRows := rows.filter TraceRow.connect
          let typed :=
            match failingResult with
            | .error (.tls (.connect message)) => !message.isEmpty
            | _ => false
          pure
            [ { name := "tls-host-mismatch-is-tls", holds := typed,
                detail := s!"the public Connection.startOn returned {renderAttempt failingResult}" },
              { name := "tls-host-mismatch-exact-text",
                holds := tlsConnectText nameRefusalText failingResult,
                detail := s!"the public Connection.startOn returned {renderAttempt failingResult}; \
the name-refusal text is {repr nameRefusalText}" },
              { name := "tls-host-mismatch-no-connect",
                holds := noConnectBefore && connectRows.length == 1,
                detail := s!"after the refused attempt the broker's trace carried \
{rowsBefore.filter TraceRow.connect |>.length} CONNECT row(s); after the matching-address \
control it carried {connectRows.length} CONNECT row(s)" },
              { name := "tls-matching-address-control-succeeds",
                holds := controlResult.succeeded, detail := renderControl controlResult } ]

/-- Poll the TLS-tail peer's send-completion observation at 5 ms spacing until it
is observed or the bounded fuel is spent, returning the last observation. -/
private partial def awaitPeerSentTail (clock : Runtime.Clock)
    (peer : NatsTransportLeanInTest.ClientPeers.TlsTailPeer) (fuel : Nat) :
    Task.EAsync IO.Error Bool := do
  let sent ← Task.EAsync.ofAsync (Task.Async.ofIO peer.sentTail)
  if sent then return true
  match fuel with
  | 0 => return sent
  | fuel + 1 =>
    sleepMs clock 5
    awaitPeerSentTail clock peer fuel

/-- `TLS5`: a plaintext suffix after `INFO` is refused at the TLS establishment
stage, before any TLS byte, while the peer records the combined buffer it sent. -/
private def scenarioTls5 : IO (List Relation) := do
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  match ← runOnOwnerLoop "TLS5" executor
      NatsTransportLeanInTest.ClientPeers.TlsTailPeer.start
      (fun executor peer => do
        let hooks ← Task.EAsync.ofAsync (Task.Async.ofIO Runtime.Hooks.new)
        let clock := Runtime.Clock.live hooks
        let _ ← Task.MonadAsync.spawn (peer.serve hooks)
        let result ← captureClient (Nats.Transport.LeanIn.Connection.startOn executor
          { endpoint := .tls "127.0.0.1" peer.port {} 65536, connectTimeoutMs := 5000 })
        let accepted ← Task.EAsync.ofAsync (Task.Async.ofIO peer.acceptedCount)
        let sent ← awaitPeerSentTail clock peer 200
        match result with
        | .ok connection => do
          let _ ← captureClient (Nats.Transport.LeanIn.Connection.close connection)
          pure
            [ { name := "tls-plaintext-tail-is-tls", holds := false,
                detail := "the public Connection.startOn accepted the plaintext tail and established a connection" },
              { name := "tls-plaintext-tail-peer-observed", holds := accepted == 1 && sent,
                detail := s!"the peer accepted {accepted} connection(s) and sent its \
combined INFO-and-tail buffer: {sent}" } ]
        | .error error =>
          let typed :=
            match error with
            | .tls (.connect message) => !message.isEmpty
            | _ => false
          pure
            [ { name := "tls-plaintext-tail-is-tls", holds := typed,
                detail := s!"the public Connection.startOn returned {renderAttempt (.error error)}" },
              { name := "tls-plaintext-tail-peer-observed", holds := accepted == 1 && sent,
                detail := s!"the peer accepted {accepted} connection(s) and sent its \
combined INFO-and-tail buffer: {sent}" } ])
  with
  | (_, .error error) => throw (IO.userError s!"TLS5: {error}")
  | (_, .ok relations) => pure relations

/-- Whether a flush result is the typed nested transport operation failure the
established direct-TLS channel reports after an abrupt cut. -/
private def flushTransportIo : Option (Except IO.Error
    (Except Nats.Transport.LeanIn.ConnectionError Unit)) → Bool
  | some (.ok (.error (.transport (.transport (.io message))))) => !message.isEmpty
  | _ => false

/-- Render one bounded flush observation. -/
private def renderFlush :
    Option (Except IO.Error (Except Nats.Transport.LeanIn.ConnectionError Unit)) → String
  | none => "the flush did not settle within the bound"
  | some (.error error) => s!"the flush raised {error}"
  | some (.ok (.ok ())) => "the flush succeeded"
  | some (.ok (.error error)) => s!"the flush failed with {error.message}"

/-- `TLS8`: a verified direct-TLS flush held in flight when the broker is killed
with `SIGKILL` fails as the nested transport operation cause, not a clean end. -/
private def scenarioTls8 : IO (List Relation) := do
  withWssMaterial fun material =>
    withBroker "tls" material.cert material.key fun broker => do
      let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
      match ← runOnOwnerLoop "TLS8" executor
          (NatsTransportLeanInTest.ClientPeers.TlsRelay.start broker.port)
          (fun executor relay => do
            let hooks ← Task.EAsync.ofAsync (Task.Async.ofIO Runtime.Hooks.new)
            let clock := Runtime.Clock.live hooks
            let _ ← Task.MonadAsync.spawn (relay.serve hooks)
            match ← captureClient (Nats.Transport.LeanIn.Connection.startOn executor
                { endpoint := .tls "127.0.0.1" relay.port
                    { caFile := some material.ca } 65536,
                  connectTimeoutMs := 5000, allowReconnect := false }) with
            | .error error =>
              pure
                [ { name := "tls-flush-start-succeeds", holds := false,
                    detail := renderAttempt (.error error) },
                  { name := "tls-flush-broker-parsed-ping", holds := false,
                    detail := "the start was refused, so no flush was in flight" },
                  { name := "tls-flush-truncation-is-transport-io", holds := false,
                    detail := "the start was refused, so no flush outcome existed" } ]
            | .ok connection => do
              let _ ← Task.EAsync.ofAsync (Task.Async.ofIO relay.hold)
              let flushHandle ← Task.MonadAsync.spawn
                (captureClient (Nats.Transport.LeanIn.Connection.flush connection 30000))
              let rows ← Task.EAsync.ofAsync (Task.Async.ofIO
                (pollTrace broker (fun rows =>
                  rows.any TraceRow.connect &&
                    rows.any (fun row => row.text == "<<- [PING]")) 3000))
              let pingSeen := rows.any (fun row => row.text == "<<- [PING]")
              let _ ← Task.EAsync.ofAsync (Task.Async.ofIO broker.abruptStop)
              let _ ← relay.cutNow
              let flushResult ← awaitHandle clock 5000 flushHandle
              let _ ← captureClient (Nats.Transport.LeanIn.Connection.close connection)
              pure
                [ { name := "tls-flush-start-succeeds", holds := true,
                    detail := "the public Connection.startOn returned the established verified connection" },
                  { name := "tls-flush-broker-parsed-ping", holds := pingSeen,
                    detail := s!"the broker's trace recorded the flush PING before termination: \
{pingSeen}" },
                  { name := "tls-flush-truncation-is-transport-io",
                    holds := flushTransportIo flushResult,
                    detail := renderFlush flushResult } ])
      with
      | (_, .error error) => throw (IO.userError s!"TLS8: {error}")
      | (_, .ok relations) => pure relations

/-- Whether a detailed terminal result is a typed transport operation failure
with a non-empty diagnostic. -/
private def detailedTransportIoMessage : Option DetailedOutcome → Bool :=
  detailedMatches fun
    | .transport (.transport (.io message)) => !message.isEmpty
    | _ => false

/-- `TLS9`: an idle verified direct-TLS client whose broker was killed reports
the passive close as the nested transport operation cause within five seconds. -/
private def scenarioTls9 : IO (List Relation) := do
  withWssMaterial fun material =>
    withBroker "tls" material.cert material.key fun broker => do
      match ← runClient "TLS9" fun executor => do
          let hooks ← Task.EAsync.ofAsync (Task.Async.ofIO Runtime.Hooks.new)
          let clock := Runtime.Clock.live hooks
          match ← captureClient (Nats.Transport.LeanIn.Connection.startOn executor
              { endpoint := .tls "127.0.0.1" broker.port
                  { caFile := some material.ca } 65536,
                connectTimeoutMs := 5000, allowReconnect := false }) with
          | .error error =>
            pure
              [ { name := "tls-idle-start-succeeds", holds := false,
                  detail := renderAttempt (.error error) },
                { name := "tls-idle-passive-close-is-transport-io", holds := false,
                  detail := "the start was refused, so no idle client existed" } ]
          | .ok connection => do
            let _ ← Task.EAsync.ofAsync (Task.Async.ofIO broker.abruptStop)
            let detailed? ← detailedWithin clock 5000 connection
            let _ ← captureClient (Nats.Transport.LeanIn.Connection.close connection)
            pure
              [ { name := "tls-idle-start-succeeds", holds := true,
                  detail := "the public Connection.startOn returned the established verified connection" },
                { name := "tls-idle-passive-close-is-transport-io",
                  holds := detailedTransportIoMessage detailed?,
                  detail := s!"within 5000 ms after SIGKILL the client reported \
{renderDetailed detailed?}" } ] with
      | .error error => throw (IO.userError s!"TLS9: {error}")
      | .ok relations => pure relations

/-- The `tls` selector: the accepted direct-TLS route, the gated handshake, the
no-greeting preface deadline, the real broker's per-subscription deliveries
over direct TLS, and the TLS2/3/5/8/9 relations ported from the TCP contract. -/
private def runTls : IO UInt32 := do
  unless ← checkBrokerVersion do return 2
  let failedRef ← IO.mkRef false
  try
    step failedRef scenarioC1Tls
    step failedRef scenarioC2Tls
    step failedRef scenarioC3Tls
    step failedRef scenarioC5Tls
    step failedRef scenarioC7Tls
    step failedRef scenarioC2LargeReplyTls
    step failedRef scenarioC2LargeReplyTls32
    step failedRef scenarioC21Tls
    step failedRef scenarioTls2
    step failedRef scenarioTls3
    step failedRef scenarioTls5
    step failedRef scenarioTls8
    step failedRef scenarioTls9
    finishAccumulated "tls" failedRef
  catch error =>
    setupFailure s!"tls: {error}"

/-- The `lifecycle` selector: unsubscribe ends its own mailbox without touching
control, and recoverable and queue-pressure events arrive through `nextEvent`.
Both scenarios use controlled loopback peers and need no broker. -/
private def runLifecycle : IO UInt32 := do
  let failedRef ← IO.mkRef false
  try
    step failedRef scenarioC6
    step failedRef scenarioC14
    step failedRef scenarioC8
    step failedRef scenarioC9
    step failedRef scenarioC10
    step failedRef scenarioC11
    step failedRef c11AcknowledgedFlushSurvivesTerminal
    step failedRef scenarioC12
    step failedRef scenarioC13
    step failedRef c13CloseFailureReported
    finishAccumulated "lifecycle" failedRef
  catch error =>
    setupFailure s!"lifecycle: {error}"

/-- The `errors` selector: typed transport, TLS and protocol failures, a
malformed-frame terminal, a refused command with no wire effect, and the client
and WebSocket cancellation renderings. -/
private def runErrors : IO UInt32 := do
  let failedRef ← IO.mkRef false
  try
    step failedRef c15ConnectRefusal
    step failedRef c15ReadReset
    step failedRef c15WriteReset
    step failedRef c15TlsTruncation
    step failedRef c15StartPostOpenError
    step failedRef c15StartTcpGreetingError
    step failedRef c15StartTcpPongError
    step failedRef c15StartTlsPongError
    step failedRef c16TlsEstablishment
    step failedRef c17Malformed
    step failedRef c18InvalidCommand
    step failedRef c19PeerClose
    step failedRef c19TransportCause
    step failedRef c19TerminalWaitReplay
    step failedRef c19CleanClose
    step failedRef c19CleanDrain
    step failedRef c19DrainCloseErrorReported
    step failedRef c19DrainEffectCleanupErrorReported
    step failedRef c19PeerCloseCleanupErrorRetrieved
    step failedRef c20ProtocolTerminal
    let detectorControl ← c20PostTerminalByteDetectorControl
    emitScenario failedRef detectorControl
    if detectorControl.any (fun relation => !relation.holds) then
      throw (IO.userError "C20: the raw post-terminal-byte detector control failed")
    step failedRef c20TransportTerminal
    step failedRef c28CancellationRenderings
    finishAccumulated "errors" failedRef
  catch error =>
    setupFailure s!"errors: {error}"

/-! ## `connection-handle` — connection ownership, close and the program registry

The CN1 and CN2 contracts run on two dedicated worker lanes against a
controlled loopback peer that records every accepted connection, every parsed
command tagged with its accepted connection, and each connection's end. -/

private def cnClosedRefusal {α : Type}
    (result : Except Nats.Transport.LeanIn.ConnectionError α) : Bool :=
  match result with
  | .error (.command (.phase (.closed _))) => true
  | .error .workerUnbound => true
  | .error .wrongWorker => true
  | .error .peerClosed => true
  | .error (.transport _) => true
  | .error (.protocol _) => true
  | .error .handleClosed => true
  | _ => false

private def workerEndedOn (obs : WorkerObservation) (connection : Nat) :
    Option WorkerEvent :=
  obs.events.find? (fun e => e.connection == connection && e.kind == "ended")

private def workerEndedCount (obs : WorkerObservation) : Nat :=
  (obs.events.filter (fun e => e.kind == "ended")).length

private def workerEndedPayloads (obs : WorkerObservation) (connection : Nat) :
    List (Option String) :=
  (obs.events.filter (fun e => e.connection == connection && e.kind == "ended")).map
    (fun e => e.payload)

private def workerSubCountOn (obs : WorkerObservation) (connection : Nat)
    (subject sid : String) : Nat :=
  (obs.events.filter (fun e =>
    e.connection == connection && e.kind == "SUB" &&
      e.subject == some subject && e.sid == some sid)).length

/-- Hold a worker lane's driver active on a parked computation until the
caller releases its gate, so a program-registry operation can schedule work
onto that lane while it is idle and observe every scheduled computation
finish. Returns the readiness cell, the release gate, and the lane job. -/
private def cnKeepLaneDriving (lane : WorkerLane) :
    IO (IO.Promise Unit × IO.Promise (Except IO.Error Unit) ×
      _root_.Task (Except IO.Error (Except IO.Error Unit))) := do
  let ready ← IO.Promise.new (α := Unit)
  let gate ← IO.Promise.new (α := Except IO.Error Unit)
  let action : Runtime.Executor 1024 → Task.EAsync IO.Error Unit := fun _ => do
    let _ ← liftIOAsync (IO.Promise.resolve () ready)
    let hooks ← liftIOAsync Runtime.Hooks.new
    let _ ← Runtime.Leaf.awaitPromiseE hooks gate
    pure ()
  let task ← IO.asTask (lane.submit action) _root_.Task.Priority.dedicated
  pure (ready, gate, task)

private def cn1UnavailableRelations (detail : String) : List Relation :=
  [ { name := "cn1-one-connection-per-worker", holds := false, detail := detail },
    { name := "cn1-second-start-refused", holds := false, detail := detail },
    { name := "cn1-close-ends-only-that-worker-connection", holds := false,
      detail := detail },
    { name := "cn1-close-ends-worker-registrations", holds := false,
      detail := detail },
    { name := "cn1-sibling-worker-serves", holds := false, detail := detail } ]

private def scenarioCN1 : IO (List Relation) :=
  withWc2Peer "CN1" fun view =>
    withWorkerPair "CN1" fun laneA laneB => do
      let config : Nats.Transport.LeanIn.Connection.Config :=
        { endpoint := .tcp "127.0.0.1" view.port 65536, connectTimeoutMs := 5000 }
      let startA ← laneStartResult laneA "CN1 A start" config
      let startB ← laneStartResult laneB "CN1 B start" config
      match startA, startB with
      | .ok sessionA, .ok sessionB => do
        try
          let markerASubject := "cn1.a.marker"
          let markerAPayloadText := "cn1-a"
          let markerBSubject := "cn1.b.marker"
          let markerBPayloadText := "cn1-b"
          let pubA ← laneCapture laneA "CN1 A marker publish"
            (Nats.Transport.LeanIn.Client.publish sessionA.client markerASubject
              markerAPayloadText.toUTF8)
          let pubB ← laneCapture laneB "CN1 B marker publish"
            (Nats.Transport.LeanIn.Client.publish sessionB.client markerBSubject
              markerBPayloadText.toUTF8)
          let flushA ← laneCapture laneA "CN1 A marker flush"
            (Nats.Transport.LeanIn.Connection.flush sessionA.connection 5000)
          let flushB ← laneCapture laneB "CN1 B marker flush"
            (Nats.Transport.LeanIn.Connection.flush sessionB.connection 5000)
          let obs1 ← awaitWorkerObs "CN1" view (fun obs =>
            obs.accepted >= 2 &&
              workerPubCount obs markerASubject == 1 &&
              workerPubCount obs markerBSubject == 1 &&
              (obs.events.filter (fun e => e.kind == "PING")).length >= 4) 500
          let aPub? := obs1.events.find? (fun e =>
            e.kind == "PUB" && e.subject == some markerASubject &&
              e.payload == some markerAPayloadText)
          let bPub? := obs1.events.find? (fun e =>
            e.kind == "PUB" && e.subject == some markerBSubject &&
              e.payload == some markerBPayloadText)
          let aConn? := aPub?.map (fun e => e.connection)
          let bConn? := bPub?.map (fun e => e.connection)
          let aConn := aConn?.getD 0
          let bConn := bConn?.getD 0
          let aBound := aConn?.isSome
          let bBound := bConn?.isSome
          let oneConnHolds :=
            pubA.isOk && pubB.isOk && flushA.isOk && flushB.isOk &&
              obs1.accepted == 2 && aBound && bBound && aConn != bConn &&
              aConn < obs1.accepted && bConn < obs1.accepted &&
              workerCount obs1 aConn "CONNECT" == 1 &&
              workerCount obs1 bConn "CONNECT" == 1 &&
              workerPubCountOn obs1 aConn markerASubject == 1 &&
              workerPubCountOn obs1 bConn markerBSubject == 1 &&
              workerPubCountOn obs1 bConn markerASubject == 0 &&
              workerPubCountOn obs1 aConn markerBSubject == 0 &&
              !(obs1.events.any (fun e => e.connection >= 2))
          let secondA ← laneStartResult laneA "CN1 A second start" config
          match secondA with
          | .ok secondSession => do
            let _ ← laneCapture laneA "CN1 A second close"
              (Nats.Transport.LeanIn.Connection.close secondSession.connection)
            pure ()
          | .error _ => pure ()
          let obsSecond ← view.observation
          let secondRefused := wc2ConnectionExistsResult secondA
          let secondHolds := secondRefused && obsSecond.accepted == 2 &&
            !(obsSecond.events.any (fun e => e.connection >= 2)) &&
            pubA.isOk && pubB.isOk && aBound && bBound &&
            aConn != bConn
          let aInvocations ← IO.mkRef (0 : Nat)
          let handlerA : Nats.Transport.LeanIn.WorkerEngine.HandlerCallback :=
            fun _message =>
              LeanIn.Task.Async.ofIO do
                let current ← aInvocations.get
                aInvocations.set (current + 1)
                pure ([] : List Nats.Transport.LeanIn.WorkerEngine.HandlerCompletion)
          let handlerB : Nats.Transport.LeanIn.WorkerEngine.HandlerCallback :=
            fun _message =>
              LeanIn.Task.Async.ofIO
                (pure ([] : List Nats.Transport.LeanIn.WorkerEngine.HandlerCompletion))
          let durableASubject := "cn1.a.durable"
          let durableBSubject := "cn1.b.durable"
          let regA ← laneCapture laneA "CN1 A register"
            (Nats.Transport.LeanIn.Client.registerHandler sessionA.client durableASubject
              handlerA)
          let regB ← laneCapture laneB "CN1 B register"
            (Nats.Transport.LeanIn.Client.registerHandler sessionB.client durableBSubject
              handlerB)
          let aSid? : Option String :=
            match regA with
            | .ok registration =>
              some (Nats.Transport.LeanIn.WorkerEngine.HandlerRegistration.sid registration)
            | .error _ => none
          let bSid? : Option String :=
            match regB with
            | .ok registration =>
              some (Nats.Transport.LeanIn.WorkerEngine.HandlerRegistration.sid registration)
            | .error _ => none
          let obsReg ← match aSid?, bSid? with
            | some aSid, some bSid =>
              awaitWorkerObs "CN1" view (fun obs =>
                workerSubCountOn obs aConn durableASubject aSid == 1 &&
                  workerSubCountOn obs bConn durableBSubject bSid == 1) 500
            | _, _ => view.observation
          let closeA ← laneCapture laneA "CN1 A close"
            (Nats.Transport.LeanIn.Connection.close sessionA.connection)
          let _ ← awaitWorkerObs "CN1" view (fun obs =>
            (workerEndedOn obs aConn).isSome) 500
          let postCloseOp ← laneCapture laneA "CN1 A post-close publish"
            (Nats.Transport.LeanIn.Client.publish sessionA.client "cn1.a.after"
              "cn1-a-after".toUTF8)
          let aAfter ← aInvocations.get
          let markerBLaterSubject := "cn1.b.later"
          let markerBLaterPayloadText := "cn1-b-later"
          let pubLaterB ← laneCapture laneB "CN1 B later publish"
            (Nats.Transport.LeanIn.Client.publish sessionB.client markerBLaterSubject
              markerBLaterPayloadText.toUTF8)
          let flushLaterB ← laneCapture laneB "CN1 B later flush"
            (Nats.Transport.LeanIn.Connection.flush sessionB.connection 5000)
          let obsFinal ← awaitWorkerObs "CN1" view (fun obs =>
            obs.events.any (fun e =>
              e.kind == "PUB" && e.connection == bConn &&
                e.subject == some markerBLaterSubject &&
                e.payload == some markerBLaterPayloadText)) 500
          let aEndedFinal := (workerEndedOn obsFinal aConn).isSome
          let bEndedFinal := (workerEndedOn obsFinal bConn).isSome
          let bLaterPubBound := obsFinal.events.any (fun e =>
            e.kind == "PUB" && e.connection == bConn &&
              e.subject == some markerBLaterSubject &&
              e.payload == some markerBLaterPayloadText)
          let noThirdFinal := obsFinal.accepted == 2 &&
            !(obsFinal.events.any (fun e => e.connection >= 2))
          let aPubRows := obsFinal.events.filter (fun e =>
            e.connection == aConn && e.kind == "PUB")
          let aSubObserved := match aSid? with
            | some aSid => workerSubCountOn obsReg aConn durableASubject aSid == 1
            | none => false
          let bSubObserved := match bSid? with
            | some bSid => workerSubCountOn obsReg bConn durableBSubject bSid == 1
            | none => false
          let closeOnlyHolds := closeA.isOk && aEndedFinal && !bEndedFinal &&
            pubLaterB.isOk && flushLaterB.isOk && bLaterPubBound && noThirdFinal
          let registrationsHolds :=
            regA.isOk && regB.isOk && aSubObserved && bSubObserved &&
              aAfter == 0 && closeA.isOk && aEndedFinal &&
              cnClosedRefusal postCloseOp && aPubRows.length == 1
          let siblingHolds := closeA.isOk && pubLaterB.isOk && flushLaterB.isOk &&
            bLaterPubBound && !bEndedFinal && noThirdFinal
          pure
            [ { name := "cn1-one-connection-per-worker", holds := oneConnHolds,
                detail := s!"worker A start ok, marker publish {renderWc2Result pubA}, \
flush {renderWc2Result flushA}; worker B start ok, marker publish \
{renderWc2Result pubB}, flush {renderWc2Result flushB}; peer accepted {obs1.accepted} \
connection(s); A marker subject {repr markerASubject} payload {repr markerAPayloadText} \
observed on connection {aConn} (bound={aBound}) with {workerCount obs1 aConn "CONNECT"} \
CONNECT and {workerPubCountOn obs1 aConn markerASubject} PUB; B marker subject \
{repr markerBSubject} payload {repr markerBPayloadText} observed on connection {bConn} \
(bound={bBound}) with {workerCount obs1 bConn "CONNECT"} CONNECT and \
{workerPubCountOn obs1 bConn markerBSubject} PUB" },
              { name := "cn1-second-start-refused", holds := secondHolds,
                detail := s!"worker A's second Connection.startOn returned \
{renderWc2Result secondA}; peer accepted {obsSecond.accepted} connection(s) with ids \
{repr (obsSecond.events.map (fun e => e.connection))}; the first markers returned \
{renderWc2Result pubA} and {renderWc2Result pubB} on connections {aConn} and {bConn}" },
              { name := "cn1-close-ends-only-that-worker-connection",
                holds := closeOnlyHolds,
                detail := s!"Connection.close on worker A returned {renderWc2Result closeA}; \
peer accepted {obs1.accepted} before and {obsFinal.accepted} after; connection {aConn} \
ended={(workerEndedOn obsFinal aConn).isSome}, connection {bConn} \
ended={bEndedFinal}; after the close, worker B's marker {repr markerBLaterSubject} \
payload {repr markerBLaterPayloadText} publish returned {renderWc2Result pubLaterB}, \
flush {renderWc2Result flushLaterB}, and the peer parsed \
{workerPubCountOn obsFinal bConn markerBLaterSubject} PUB on connection {bConn}" },
              { name := "cn1-close-ends-worker-registrations",
                holds := registrationsHolds,
                detail := s!"worker A register {renderWc2Result regA} with SUB on connection \
{aConn} sid {repr aSid?} observed={aSubObserved}; worker A handler invocations \
{aAfter}; Connection.close A returned {renderWc2Result closeA}; peer ended connection \
{aConn}: {aEndedFinal}; post-close publish on A's handle returned \
{renderWc2Result postCloseOp}; worker B register {renderWc2Result regB} keeps its SUB on \
connection {bConn} sid {repr bSid?} observed={bSubObserved}; A connection PUB rows \
{aPubRows.length}" },
              { name := "cn1-sibling-worker-serves", holds := siblingHolds,
                detail := s!"after worker A's close returned {renderWc2Result closeA}, \
worker B's Connection.flush returned {renderWc2Result flushLaterB} and Client.publish \
returned {renderWc2Result pubLaterB}; connection {bConn} ended={bEndedFinal} and the peer \
parsed {workerPubCountOn obsFinal bConn markerBLaterSubject} PUB for \
{repr markerBLaterSubject} on connection {bConn}; peer accepted {obsFinal.accepted} \
connection(s)" } ]
        finally
          closeOnLaneQuietly laneA (some sessionA)
          closeOnLaneQuietly laneB (some sessionB)
      | _, _ =>
        closeOnLaneQuietly laneA
          (match startA with | .ok session => some session | .error _ => none)
        closeOnLaneQuietly laneB
          (match startB with | .ok session => some session | .error _ => none)
        pure (cn1UnavailableRelations
          s!"worker A start returned {renderWc2Result startA}; worker B start returned \
{renderWc2Result startB}")

private def cn2CloseAllRelation : IO Relation :=
  withWc2Peer "CN2 closeAll" fun view =>
    withWorkerPair "CN2 closeAll" fun laneA laneB => do
      let config : Nats.Transport.LeanIn.Connection.Config :=
        { endpoint := .tcp "127.0.0.1" view.port 65536, connectTimeoutMs := 5000 }
      let startA ← laneStartResult laneA "CN2 closeAll A start" config
      let startB ← laneStartResult laneB "CN2 closeAll B start" config
      match startA, startB with
      | .ok sessionA, .ok sessionB => do
        try
          let markerASubject := "cn2.closeall.a.marker"
          let markerAPayloadText := "cn2-closeall-a"
          let markerBSubject := "cn2.closeall.b.marker"
          let markerBPayloadText := "cn2-closeall-b"
          let pubA ← laneCapture laneA "CN2 closeAll A marker publish"
            (Nats.Transport.LeanIn.Client.publish sessionA.client markerASubject
              markerAPayloadText.toUTF8)
          let pubB ← laneCapture laneB "CN2 closeAll B marker publish"
            (Nats.Transport.LeanIn.Client.publish sessionB.client markerBSubject
              markerBPayloadText.toUTF8)
          let flushA ← laneCapture laneA "CN2 closeAll A marker flush"
            (Nats.Transport.LeanIn.Connection.flush sessionA.connection 5000)
          let flushB ← laneCapture laneB "CN2 closeAll B marker flush"
            (Nats.Transport.LeanIn.Connection.flush sessionB.connection 5000)
          let obsBefore ← awaitWorkerObs "CN2 closeAll" view (fun obs =>
            obs.accepted >= 2 &&
              workerPubCount obs markerASubject == 1 &&
              workerPubCount obs markerBSubject == 1 &&
              (obs.events.filter (fun e => e.kind == "PING")).length >= 4) 500
          let aPub? := obsBefore.events.find? (fun e =>
            e.kind == "PUB" && e.subject == some markerASubject &&
              e.payload == some markerAPayloadText)
          let bPub? := obsBefore.events.find? (fun e =>
            e.kind == "PUB" && e.subject == some markerBSubject &&
              e.payload == some markerBPayloadText)
          let aConn? := aPub?.map (fun e => e.connection)
          let bConn? := bPub?.map (fun e => e.connection)
          let aConn := aConn?.getD 0
          let bConn := bConn?.getD 0
          let aBound := aConn?.isSome
          let bBound := bConn?.isSome
          let bound := aBound && bBound && aConn != bConn &&
            obsBefore.accepted == 2 &&
            workerCount obsBefore aConn "CONNECT" == 1 &&
            workerCount obsBefore bConn "CONNECT" == 1 &&
            workerPubCountOn obsBefore aConn markerASubject == 1 &&
            workerPubCountOn obsBefore bConn markerBSubject == 1 &&
            !(obsBefore.events.any (fun e => e.connection >= 2))
          let (parkReady, parkGate, parkTask) ← cnKeepLaneDriving laneB
          match ← IO.wait parkReady.result? with
          | some () => pure ()
          | none => throw (IO.userError "CN2 closeAll: worker B's driver did not start")
          let closeAllRes ← try
            laneCapture laneA "CN2 closeAll" Nats.Transport.LeanIn.Connection.closeAll
          finally
            let _ ← IO.Promise.resolve (.ok () : Except IO.Error Unit) parkGate
            let _ ← IO.wait parkTask
          let obsAfter ← match aConn?, bConn? with
            | some aIndex, some bIndex =>
              awaitWorkerObs "CN2 closeAll" view (fun obs =>
                (workerEndedOn obs aIndex).isSome &&
                  (workerEndedOn obs bIndex).isSome) 500
            | _, _ => view.observation
          let postA ← laneCapture laneA "CN2 closeAll A post publish"
            (Nats.Transport.LeanIn.Client.publish sessionA.client "cn2.closeall.a.after"
              "cn2-closeall-a-after".toUTF8)
          let postB ← laneCapture laneB "CN2 closeAll B post publish"
            (Nats.Transport.LeanIn.Client.publish sessionB.client "cn2.closeall.b.after"
              "cn2-closeall-b-after".toUTF8)
          let aEndCount := match aConn? with
            | some index => workerCount obsAfter index "ended"
            | none => 0
          let bEndCount := match bConn? with
            | some index => workerCount obsAfter index "ended"
            | none => 0
          let aEndPayloads := match aConn? with
            | some index => workerEndedPayloads obsAfter index
            | none => []
          let bEndPayloads := match bConn? with
            | some index => workerEndedPayloads obsAfter index
            | none => []
          let noThird := obsAfter.accepted == 2 &&
            !(obsAfter.events.any (fun e => e.connection >= 2))
          let holds := bound && pubA.isOk && pubB.isOk && flushA.isOk &&
            flushB.isOk && closeAllRes.isOk && aEndCount == 1 &&
            bEndCount == 1 && workerEndedCount obsAfter == 2 &&
            cnClosedRefusal postA && cnClosedRefusal postB && noThird
          pure
            { name := "cn2-closeall-ends-all-worker-connections", holds := holds,
              detail := s!"Connection.closeAll on lane A returned \
{renderWc2Result closeAllRes}; peer accepted {obsBefore.accepted} connection(s) before and \
{obsAfter.accepted} after; markers bound to connection {aConn} (bound={aBound}) and \
connection {bConn} (bound={bBound}); peer recorded {workerEndedCount obsAfter} end event(s), \
connection {aConn} ends={aEndCount} payloads {repr aEndPayloads}, connection {bConn} \
ends={bEndCount} payloads {repr bEndPayloads}; post-close publishes returned \
{renderWc2Result postA} on A and {renderWc2Result postB} on B" }
        finally
          closeOnLaneQuietly laneA (some sessionA)
          closeOnLaneQuietly laneB (some sessionB)
      | _, _ =>
        let detail :=
          s!"worker A start returned {renderWc2Result startA}; worker B start returned \
{renderWc2Result startB}"
        closeOnLaneQuietly laneA
          (match startA with | .ok session => some session | .error _ => none)
        closeOnLaneQuietly laneB
          (match startB with | .ok session => some session | .error _ => none)
        pure
          { name := "cn2-closeall-ends-all-worker-connections", holds := false,
            detail := detail }

private def cn2DrainAllRelation : IO Relation :=
  withWc2Peer "CN2 drainAll" fun view =>
    withWorkerPair "CN2 drainAll" fun laneA laneB => do
      let config : Nats.Transport.LeanIn.Connection.Config :=
        { endpoint := .tcp "127.0.0.1" view.port 65536, connectTimeoutMs := 5000 }
      let startA ← laneStartResult laneA "CN2 drainAll A start" config
      let startB ← laneStartResult laneB "CN2 drainAll B start" config
      match startA, startB with
      | .ok sessionA, .ok sessionB => do
        try
          let markerASubject := "cn2.drainall.a.marker"
          let markerAPayloadText := "cn2-drainall-a"
          let markerBSubject := "cn2.drainall.b.marker"
          let markerBPayloadText := "cn2-drainall-b"
          let pubA ← laneCapture laneA "CN2 drainAll A marker publish"
            (Nats.Transport.LeanIn.Client.publish sessionA.client markerASubject
              markerAPayloadText.toUTF8)
          let pubB ← laneCapture laneB "CN2 drainAll B marker publish"
            (Nats.Transport.LeanIn.Client.publish sessionB.client markerBSubject
              markerBPayloadText.toUTF8)
          let flushA ← laneCapture laneA "CN2 drainAll A marker flush"
            (Nats.Transport.LeanIn.Connection.flush sessionA.connection 5000)
          let flushB ← laneCapture laneB "CN2 drainAll B marker flush"
            (Nats.Transport.LeanIn.Connection.flush sessionB.connection 5000)
          let obsBefore ← awaitWorkerObs "CN2 drainAll" view (fun obs =>
            obs.accepted >= 2 &&
              workerPubCount obs markerASubject == 1 &&
              workerPubCount obs markerBSubject == 1 &&
              (obs.events.filter (fun e => e.kind == "PING")).length >= 4) 500
          let aPub? := obsBefore.events.find? (fun e =>
            e.kind == "PUB" && e.subject == some markerASubject &&
              e.payload == some markerAPayloadText)
          let bPub? := obsBefore.events.find? (fun e =>
            e.kind == "PUB" && e.subject == some markerBSubject &&
              e.payload == some markerBPayloadText)
          let aConn? := aPub?.map (fun e => e.connection)
          let bConn? := bPub?.map (fun e => e.connection)
          let aConn := aConn?.getD 0
          let bConn := bConn?.getD 0
          let aBound := aConn?.isSome
          let bBound := bConn?.isSome
          let bound := aBound && bBound && aConn != bConn &&
            obsBefore.accepted == 2 &&
            workerCount obsBefore aConn "CONNECT" == 1 &&
            workerCount obsBefore bConn "CONNECT" == 1 &&
            workerPubCountOn obsBefore aConn markerASubject == 1 &&
            workerPubCountOn obsBefore bConn markerBSubject == 1 &&
            !(obsBefore.events.any (fun e => e.connection >= 2))
          let (parkReady, parkGate, parkTask) ← cnKeepLaneDriving laneB
          match ← IO.wait parkReady.result? with
          | some () => pure ()
          | none => throw (IO.userError "CN2 drainAll: worker B's driver did not start")
          let drainAllRes ← try
            laneCapture laneA "CN2 drainAll"
              (Nats.Transport.LeanIn.Connection.drainAll 1000)
          finally
            let _ ← IO.Promise.resolve (.ok () : Except IO.Error Unit) parkGate
            let _ ← IO.wait parkTask
          let obsAfter ← match aConn?, bConn? with
            | some aIndex, some bIndex =>
              awaitWorkerObs "CN2 drainAll" view (fun obs =>
                (workerEndedOn obs aIndex).isSome &&
                  (workerEndedOn obs bIndex).isSome) 500
            | _, _ => view.observation
          let aEndCount := match aConn? with
            | some index => workerCount obsAfter index "ended"
            | none => 0
          let bEndCount := match bConn? with
            | some index => workerCount obsAfter index "ended"
            | none => 0
          let aEndPayloads := match aConn? with
            | some index => workerEndedPayloads obsAfter index
            | none => []
          let bEndPayloads := match bConn? with
            | some index => workerEndedPayloads obsAfter index
            | none => []
          let aClean := match aConn? with
            | some index =>
              let ends := obsAfter.events.filter (fun e =>
                e.connection == index && e.kind == "ended")
              ends.length == 1 && ends.all (fun e => e.payload.isNone)
            | none => false
          let bClean := match bConn? with
            | some index =>
              let ends := obsAfter.events.filter (fun e =>
                e.connection == index && e.kind == "ended")
              ends.length == 1 && ends.all (fun e => e.payload.isNone)
            | none => false
          let noThird := obsAfter.accepted == 2 &&
            !(obsAfter.events.any (fun e => e.connection >= 2))
          let holds := bound && pubA.isOk && pubB.isOk && flushA.isOk &&
            flushB.isOk && drainAllRes.isOk && aEndCount == 1 &&
            bEndCount == 1 && workerEndedCount obsAfter == 2 &&
            aClean && bClean && noThird
          pure
            { name := "cn2-drainall-ends-all-worker-connections", holds := holds,
              detail := s!"Connection.drainAll 1000 on lane A returned \
{renderWc2Result drainAllRes}; peer accepted {obsBefore.accepted} connection(s) before and \
{obsAfter.accepted} after; markers bound to connection {aConn} (bound={aBound}) and \
connection {bConn} (bound={bBound}); peer recorded {workerEndedCount obsAfter} end event(s), \
connection {aConn} ends={aEndCount} payloads {repr aEndPayloads} clean={aClean}, connection \
{bConn} ends={bEndCount} payloads {repr bEndPayloads} clean={bClean}" }
        finally
          closeOnLaneQuietly laneA (some sessionA)
          closeOnLaneQuietly laneB (some sessionB)
      | _, _ =>
        let detail :=
          s!"worker A start returned {renderWc2Result startA}; worker B start returned \
{renderWc2Result startB}"
        closeOnLaneQuietly laneA
          (match startA with | .ok session => some session | .error _ => none)
        closeOnLaneQuietly laneB
          (match startB with | .ok session => some session | .error _ => none)
        pure
          { name := "cn2-drainall-ends-all-worker-connections", holds := false,
            detail := detail }

private def cn2EmptyRegistryRelation : IO Relation :=
  withWorkerLane "CN2 empty registry" fun lane => do
    let result ← laneCapture lane "CN2 empty registry closeAll"
      Nats.Transport.LeanIn.Connection.closeAll
    pure
      { name := "cn2-empty-registry-closeall-succeeds",
        holds := result.isOk,
        detail := s!"with every registered connection ended, public Connection.closeAll \
returned {renderWc2Result result}" }

private def scenarioCN2 : IO (List Relation) := do
  let closeAllRelation ← cn2CloseAllRelation
  let drainAllRelation ← cn2DrainAllRelation
  let emptyRelation ← cn2EmptyRegistryRelation
  pure [closeAllRelation, drainAllRelation, emptyRelation]

/-- The `connection-handle` selector: connection ownership and one connection
per worker, close ending only its worker connection and its registrations, a
sibling worker still serving, and the program registry's closeAll/drainAll
across two worker connections with an empty registry closeAll succeeding. -/
private def runConnectionHandle : IO UInt32 := do
  let failedRef ← IO.mkRef false
  try
    step failedRef scenarioCN1
    step failedRef scenarioCN2
    finishAccumulated "connection-handle" failedRef
  catch error =>
    setupFailure s!"connection-handle: {error}"

/-! ## `client-handle` — Client handle defaults, binding and close isolation

The CH1, CH2 and CH3 contracts drive public `Connection.client` handles over
one worker connection: per-handle defaults layered over each call, worker
binding of creation and every operation, and close isolation that releases only
that handle's subscriptions, registrations and in-flight callers while the
connection and sibling handles keep serving. -/

private abbrev ChClientConfig := Nats.Transport.LeanIn.Client.Config

private def chConnectionConfig (port : UInt16) : Nats.Transport.LeanIn.Connection.Config :=
  { endpoint := .tcp "127.0.0.1" port 65536, connectTimeoutMs := 5000 }

private def chHeaders (pairs : List (String × String)) : Nats.Headers.HeaderBlock :=
  { status := none,
    fields := pairs.map (fun pair =>
      (Nats.Wire.viewOfString pair.1, Nats.Wire.viewOfString pair.2)) }

private def chDefaultHeaders : Nats.Headers.HeaderBlock :=
  chHeaders [("A", "1"), ("B", "2"), ("A", "3"), ("c", "4")]

private def chCallHeaders : Nats.Headers.HeaderBlock :=
  chHeaders [("A", "9"), ("b", "8"), ("A", "7")]

private def chMergedHeaders : Nats.Headers.HeaderBlock :=
  chHeaders [("B", "2"), ("c", "4"), ("A", "9"), ("b", "8"), ("A", "7")]

private def chWrongWorker {α : Type}
    (result : Except Nats.Transport.LeanIn.ConnectionError α) : Bool :=
  match result with
  | .error .wrongWorker => true
  | _ => false

private def chWorkerUnbound {α : Type}
    (result : Except Nats.Transport.LeanIn.ConnectionError α) : Bool :=
  match result with
  | .error .workerUnbound => true
  | _ => false

private def chTryNextEmpty
    (result : Except Nats.Transport.LeanIn.ConnectionError
      Nats.Transport.LeanIn.Subscription.TryNextResult) : Bool :=
  match result with
  | .ok .empty => true
  | _ => false

private def renderChTryNext
    (result : Except Nats.Transport.LeanIn.ConnectionError
      Nats.Transport.LeanIn.Subscription.TryNextResult) : String :=
  renderWc2TryNext result

private def chRequestHandleClosed : Option RequestOutcome → Bool
  | some (.ok (.error .handleClosed)) => true
  | _ => false

private def workerUnsubCountOn (obs : WorkerObservation) (connection : Nat)
    (sid : String) : Nat :=
  (obs.events.filter (fun e =>
    e.connection == connection && e.kind == "UNSUB" && e.sid == some sid)).length

private def workerMsgCountOn (obs : WorkerObservation) (connection : Nat)
    (subject sid : String) : Nat :=
  (obs.events.filter (fun e =>
    e.connection == connection && e.kind == "MSG" &&
      e.subject == some subject && e.sid == some sid)).length

private def workerPubBoundOn (obs : WorkerObservation) (connection : Nat)
    (subject payload : String) : Bool :=
  obs.events.any (fun e =>
    e.connection == connection && e.kind == "PUB" &&
      e.subject == some subject && e.payload == some payload)

private def workerInboxSubs (obs : WorkerObservation) (connection : Nat) :
    List (String × String) :=
  obs.events.filterMap (fun e =>
    if e.connection == connection && e.kind == "SUB" then
      match e.subject, e.sid with
      | some subject, some sid =>
        if subject.startsWith "INBOX." then some (subject, sid) else none
      | _, _ => none
    else none)

private def chNewInboxSub (before after : List (String × String)) :
    Option (String × String) :=
  after.find? (fun pair =>
    !before.any (fun old => old.1 == pair.1 && old.2 == pair.2))

private def chStartConnection (lane : WorkerLane) (tag : String)
    (config : Nats.Transport.LeanIn.Connection.Config) :
    IO Nats.Transport.LeanIn.Connection := do
  match ← lane.submit fun executor =>
      captureClient (Nats.Transport.LeanIn.Connection.startOn executor config) with
  | .ok (.ok connection) => pure connection
  | .ok (.error error) =>
    throw (IO.userError s!"{tag}: Connection.startOn failed: {error.message}")
  | .error error =>
    throw (IO.userError s!"{tag}: the worker lane raised {error}")

private def chCreateHandle (lane : WorkerLane) (tag : String)
    (connection : Nats.Transport.LeanIn.Connection)
    (config : ChClientConfig := {}) : IO Nats.Transport.LeanIn.Client := do
  match ← laneCapture lane tag
      (Nats.Transport.LeanIn.Connection.client connection config) with
  | .ok handle => pure handle
  | .error error =>
    throw (IO.userError s!"{tag}: Connection.client failed: {error.message}")

private def chCloseHandleQuietly (lane : WorkerLane) (tag : String)
    (handle? : Option Nats.Transport.LeanIn.Client) : IO Unit := do
  match handle? with
  | none => pure ()
  | some handle => do
    try
      let _ ← laneCapture lane tag (Nats.Transport.LeanIn.Client.close handle)
      pure ()
    catch _ => pure ()

private def chCloseConnectionQuietly (lane : WorkerLane) (tag : String)
    (connection? : Option Nats.Transport.LeanIn.Connection) : IO Unit := do
  match connection? with
  | none => pure ()
  | some connection => do
    try
      let _ ← laneCapture lane tag (Nats.Transport.LeanIn.Connection.close connection)
      pure ()
    catch _ => pure ()

private def chWithConnection {α : Type} (lane : WorkerLane) (tag : String)
    (config : Nats.Transport.LeanIn.Connection.Config)
    (body : Nats.Transport.LeanIn.Connection → IO α) : IO α := do
  let connection ← chStartConnection lane tag config
  try
    body connection
  finally
    chCloseConnectionQuietly lane tag (some connection)

private def chWithHandle {α : Type} (lane : WorkerLane) (tag : String)
    (connection : Nats.Transport.LeanIn.Connection)
    (config : ChClientConfig := {})
    (body : Nats.Transport.LeanIn.Client → IO α) : IO α := do
  let handle ← chCreateHandle lane tag connection config
  try
    body handle
  finally
    chCloseHandleQuietly lane tag (some handle)

private def chSubscribeRaw (lane : WorkerLane) (tag : String)
    (client : Nats.Transport.LeanIn.Client) (subject : String)
    (options : Option Nats.Options := none)
    (queueGroup : Option String := none) :
    IO (Except Nats.Transport.LeanIn.ConnectionError
      Nats.Transport.LeanIn.Subscription) :=
  laneCapture lane tag
    (Nats.Transport.LeanIn.Client.subscribe client subject options queueGroup)

private def chRequireSubscription (tag : String)
    (result : Except Nats.Transport.LeanIn.ConnectionError
      Nats.Transport.LeanIn.Subscription) :
    IO Nats.Transport.LeanIn.Subscription := do
  match result with
  | .ok subscription => pure subscription
  | .error error =>
    throw (IO.userError s!"{tag}: Client.subscribe failed: {error.message}")

private def chSpawnRequest (lane : WorkerLane) (tag : String)
    (client : Nats.Transport.LeanIn.Client)
    (connection : Nats.Transport.LeanIn.Connection)
    (subject : String) (payload : ByteArray)
    (timeoutMs : Option Nat := none)
    (headers : Option Nats.Headers.HeaderBlock := none) : IO RequestHandle := do
  laneRun lane tag fun _ => do
    let handle ← Task.MonadAsync.spawn
      (captureClient
        (Nats.Transport.LeanIn.Client.request client subject payload timeoutMs headers))
    match ← captureClient (Nats.Transport.LeanIn.Connection.flush connection 5000) with
    | .ok () => pure handle
    | .error error =>
      throw (IO.userError s!"{tag}: the request was not sent before flush: {error.message}")

private def chAwaitRequestBounded (lane : WorkerLane) (tag : String)
    (milliseconds : Nat) (handle : RequestHandle) : IO (Option RequestOutcome) :=
  laneRun lane tag fun _ => do
    let hooks ← liftIOAsync Runtime.Hooks.new
    let clock := Runtime.Clock.live hooks
    awaitHandle clock milliseconds handle

/-! ### CH1 — Client handle defaults and isolation -/

private def ch1PublishDefaultHeaderMerge : IO Relation := do
  withBroker "tcp" "" "" fun broker => do
    withWorkerPair "CH1 publish" fun subscriberLane publisherLane => do
      let connectionConfig := chConnectionConfig broker.port
      chWithConnection subscriberLane "CH1 publish subscriber" connectionConfig
          fun subscriberConnection =>
        chWithHandle subscriberLane "CH1 publish subscriber" subscriberConnection {}
            fun subscriber =>
          chWithConnection publisherLane "CH1 publish publisher" connectionConfig
              fun publisherConnection =>
            chWithHandle publisherLane "CH1 publish publisher" publisherConnection
                { defaultHeaders := chDefaultHeaders } fun publisher => do
              let subject := "l2.s2.ch1.publish.headers"
              let payload : ByteArray := "ch1-publish-payload".toUTF8
              let subRes ← chSubscribeRaw subscriberLane "CH1 publish subscribe"
                subscriber subject none none
              let subscription ← chRequireSubscription "CH1 publish" subRes
              let subRows ← pollTrace broker
                (fun rows => subscriptionBound rows subscription) 3000
              unless subscriptionBound subRows subscription do
                throw (IO.userError "CH1 publish: the broker did not record the subscription")
              let publishRes ← laneCapture publisherLane "CH1 publish"
                (Nats.Transport.LeanIn.Client.publish publisher subject payload
                  (some chCallHeaders))
              let delivered ← laneNext subscriberLane "CH1 publish subscriber" 5000 subscription
              let received := match nextMsg delivered with
                | some msg =>
                  messageSubject msg == subject && msg.payload.toByteArray == payload &&
                    msg.headers == some chMergedHeaders
                | none => false
              let headerText := match nextMsg delivered with
                | some msg => repr msg.headers
                | none => "no delivered message"
              pure
                { name := "ch1-publish-default-header-merge",
                  holds := publishRes.isOk && received,
                  detail := s!"the publisher handle's defaults {repr chDefaultHeaders} \
merged with call headers {repr chCallHeaders} produced publish {renderWc2Result publishRes}; the \
subscriber's next returned {renderNext delivered} with headers {headerText}; the expected merged \
block is {repr chMergedHeaders} for subject {repr subject} and payload \
{repr (payloadText payload)}" }

private def ch1RequestDefaultHeaderMerge : IO Relation := do
  withBroker "tcp" "" "" fun broker => do
    withWorkerPair "CH1 request" fun responderLane callerLane => do
      let connectionConfig := chConnectionConfig broker.port
      chWithConnection responderLane "CH1 request responder" connectionConfig
          fun responderConnection =>
        chWithHandle responderLane "CH1 request responder" responderConnection {}
            fun responder =>
          chWithConnection callerLane "CH1 request caller" connectionConfig
              fun callerConnection =>
            chWithHandle callerLane "CH1 request caller" callerConnection
                { defaultHeaders := chDefaultHeaders } fun caller => do
              let subject := "l2.s2.ch1.request.headers"
              let requestPayload : ByteArray := "ch1-request-payload".toUTF8
              let replyPayload : ByteArray := "ch1-request-reply".toUTF8
              let subRes ← chSubscribeRaw responderLane "CH1 request subscribe"
                responder subject none none
              let subscription ← chRequireSubscription "CH1 request" subRes
              let subRows ← pollTrace broker
                (fun rows => subscriptionBound rows subscription) 3000
              unless subscriptionBound subRows subscription do
                throw (IO.userError "CH1 request: the broker did not record the subscription")
              let requestHandle ← chSpawnRequest callerLane "CH1 request caller" caller
                callerConnection subject requestPayload none (some chCallHeaders)
              let delivered ← laneNext responderLane "CH1 request responder" 5000 subscription
              match nextMsg delivered with
              | some msg =>
                let responderHolds := messageSubject msg == subject &&
                  msg.payload.toByteArray == requestPayload &&
                  msg.headers == some chMergedHeaders
                match messageReply msg with
                | some inbox => do
                  let replyRes ← laneCapture responderLane "CH1 request reply"
                    (Nats.Transport.LeanIn.Client.publish responder inbox replyPayload)
                  let callerResult ← chAwaitRequestBounded callerLane
                    "CH1 request caller" 6000 requestHandle
                  pure
                    { name := "ch1-request-default-header-merge",
                      holds := responderHolds && replyRes.isOk &&
                        answeredAs inbox (payloadText replyPayload) callerResult,
                      detail := s!"the responder's delivered request had headers \
{repr msg.headers} for subject {repr (messageSubject msg)} and payload \
{repr (messagePayload msg)}; expected merged block {repr chMergedHeaders}; the responder replied \
on {repr inbox} with publish {renderWc2Result replyRes}; the caller's request returned \
{renderRequest callerResult} and must settle on inbox {repr inbox} with payload \
{repr (payloadText replyPayload)}" }
                | none => do
                  let callerResult ← chAwaitRequestBounded callerLane
                    "CH1 request caller" 6000 requestHandle
                  pure
                    { name := "ch1-request-default-header-merge", holds := false,
                      detail := s!"the responder's delivered request carried no reply inbox: \
{renderNext delivered}; the caller's request returned {renderRequest callerResult}" }
              | none => do
                let callerResult ← chAwaitRequestBounded callerLane
                  "CH1 request caller" 6000 requestHandle
                pure
                  { name := "ch1-request-default-header-merge", holds := false,
                    detail := s!"the responder did not receive the request: {renderNext delivered}; \
the caller's request returned {renderRequest callerResult}" }

private def ch1DefaultRequestTimeout : IO Relation :=
  withWc2Peer "CH1 timeout" fun view =>
    withWorkerLane "CH1 timeout" fun lane =>
      chWithConnection lane "CH1 timeout" (chConnectionConfig view.port)
          fun connection =>
        chWithHandle lane "CH1 timeout" connection
            { defaultRequestTimeoutMs := 0 } fun handle => do
          let defaultSubject := "l2.s2.ch1.timeout.default"
          let defaultPayload : ByteArray := "ch1-timeout-default".toUTF8
          let overrideSubject := "l2.s2.ch1.timeout.override"
          let overridePayload : ByteArray := "ch1-timeout-override".toUTF8
          let replyPayload : ByteArray := "ch1-timeout-reply".toUTF8
          let defaultHandle ← chSpawnRequest lane "CH1 timeout default" handle connection
            defaultSubject defaultPayload none none
          let defaultResult ← chAwaitRequestBounded lane "CH1 timeout default" 6000 defaultHandle
          let obsDefault ← awaitWorkerObs "CH1 timeout default" view (fun obs =>
            workerPubBoundOn obs 0 defaultSubject (payloadText defaultPayload)) 500
          let inboxesBefore := workerInboxSubs obsDefault 0
          let overrideHandle ← chSpawnRequest lane "CH1 timeout override" handle connection
            overrideSubject overridePayload (some 5000) none
          let obsOverride ← awaitWorkerObs "CH1 timeout override" view (fun obs =>
            workerPubBoundOn obs 0 overrideSubject (payloadText overridePayload)) 500
          let inboxesAfter := workerInboxSubs obsOverride 0
          let defaultParsed := workerPubBoundOn obsDefault 0 defaultSubject
            (payloadText defaultPayload) && !(inboxesBefore.isEmpty)
          let (overrideHolds, overrideDetail) ← match chNewInboxSub inboxesBefore inboxesAfter with
            | some (inboxSubject, inboxSid) => do
              view.requestMessage 0 inboxSubject inboxSid replyPayload
              let overrideResult ← chAwaitRequestBounded lane "CH1 timeout override" 6000
                overrideHandle
              let obsMsg ← awaitWorkerObs "CH1 timeout override" view (fun obs =>
                obs.events.any (fun e =>
                  e.connection == 0 && e.kind == "MSG" &&
                    e.subject == some inboxSubject && e.sid == some inboxSid &&
                    e.payload == some (payloadText replyPayload))) 500
              let msgRecorded := obsMsg.events.any (fun e =>
                e.connection == 0 && e.kind == "MSG" &&
                  e.subject == some inboxSubject && e.sid == some inboxSid &&
                  e.payload == some (payloadText replyPayload))
              let holds := answeredAs inboxSubject (payloadText replyPayload) overrideResult &&
                msgRecorded &&
                (Nats.Transport.LeanIn.Client.config handle).defaultRequestTimeoutMs == 0
              pure (holds, s!"the override request returned {renderRequest overrideResult} on \
inbox {repr inboxSubject} with reply {repr (payloadText replyPayload)}; the peer recorded the \
scripted MSG={msgRecorded}")
            | none => do
              let overrideResult ← chAwaitRequestBounded lane "CH1 timeout override" 6000
                overrideHandle
              pure (false, s!"the peer did not record a new request inbox after the override \
request: {renderRequest overrideResult}")
          pure
            { name := "ch1-default-request-timeout",
              holds := requestTimedOut defaultResult && defaultParsed && overrideHolds,
              detail := s!"the default timeout 0 handle's request with timeoutMs none returned \
{renderRequest defaultResult}; the peer parsed the request PUB={defaultParsed} with inboxes \
{repr inboxesBefore}; the override request with timeoutMs some 5000: {overrideDetail}" }

private def ch1SubscriptionOptionsDefault : IO Relation :=
  withWc2Peer "CH1 subscription options" fun view =>
    withWorkerLane "CH1 subscription options" fun lane =>
      chWithConnection lane "CH1 subscription options" (chConnectionConfig view.port)
          fun connection =>
        let defaultOptions : Nats.Options :=
          { queueCapacity := 1, queuePolicy := .dropNewest }
        let overrideOptions : Nats.Options := { queueCapacity := 4 }
        chWithHandle lane "CH1 subscription options" connection
            { defaultSubscriptionOptions := defaultOptions } fun handleDefault =>
          chWithHandle lane "CH1 subscription options" connection
              { defaultSubscriptionOptions := defaultOptions } fun handleOverride => do
            let subjectDefault := "l2.s2.ch1.options.default"
            let subjectOverride := "l2.s2.ch1.options.override"
            let firstPayload : ByteArray := "ch1-options-first".toUTF8
            let secondPayload : ByteArray := "ch1-options-second".toUTF8
            let subDefaultRes ← chSubscribeRaw lane "CH1 options default"
              handleDefault subjectDefault none none
            let subDefault ← chRequireSubscription "CH1 options default" subDefaultRes
            let subOverrideRes ← chSubscribeRaw lane "CH1 options override"
              handleOverride subjectOverride (some overrideOptions) none
            let subOverride ← chRequireSubscription "CH1 options override" subOverrideRes
            let _ ← awaitWorkerObs "CH1 subscription options" view (fun obs =>
              workerSubCountOn obs 0 subjectDefault subDefault.sid == 1 &&
                workerSubCountOn obs 0 subjectOverride subOverride.sid == 1) 500
            view.requestMessage 0 subjectDefault subDefault.sid firstPayload
            view.requestMessage 0 subjectDefault subDefault.sid secondPayload
            view.requestMessage 0 subjectOverride subOverride.sid firstPayload
            view.requestMessage 0 subjectOverride subOverride.sid secondPayload
            let flushRes ← laneCapture lane "CH1 subscription options flush"
              (Nats.Transport.LeanIn.Connection.flush connection 5000)
            let obsMsgs ← awaitWorkerObs "CH1 subscription options" view (fun obs =>
              workerMsgCountOn obs 0 subjectDefault subDefault.sid == 2 &&
                workerMsgCountOn obs 0 subjectOverride subOverride.sid == 2 &&
                workerCount obs 0 "PING" >= 2) 500
            let defaultFirst ← laneNext lane "CH1 options default next" 3000 subDefault
            let defaultTryRes ← laneCapture lane "CH1 options default tryNext"
              (Nats.Transport.LeanIn.Subscription.tryNext subDefault)
            let overrideFirst ← laneNext lane "CH1 options override next" 3000 subOverride
            let overrideSecond ← laneNext lane "CH1 options override next" 3000 subOverride
            let holds := subDefault.subject == subjectDefault &&
              subOverride.subject == subjectOverride &&
              matchesNext subjectDefault (payloadText firstPayload) defaultFirst &&
              chTryNextEmpty defaultTryRes &&
              matchesNext subjectOverride (payloadText firstPayload) overrideFirst &&
              matchesNext subjectOverride (payloadText secondPayload) overrideSecond &&
              workerSubCountOn obsMsgs 0 subjectDefault subDefault.sid == 1 &&
              workerSubCountOn obsMsgs 0 subjectOverride subOverride.sid == 1 &&
              workerMsgCountOn obsMsgs 0 subjectDefault subDefault.sid == 2 &&
              workerMsgCountOn obsMsgs 0 subjectOverride subOverride.sid == 2 &&
              flushRes.isOk &&
              (Nats.Transport.LeanIn.Client.config handleDefault).defaultSubscriptionOptions ==
                defaultOptions
            pure
              { name := "ch1-subscription-options-default", holds := holds,
                detail := s!"default subscription subject {repr subDefault.subject} sid \
{repr subDefault.sid} returned first {renderNext defaultFirst} then tryNext \
{renderChTryNext defaultTryRes} under cap 1 dropNewest; override subscription subject \
{repr subOverride.subject} sid {repr subOverride.sid} returned {renderNext overrideFirst} then \
{renderNext overrideSecond}; peer MSG rows: default \
{workerMsgCountOn obsMsgs 0 subjectDefault subDefault.sid}, override \
{workerMsgCountOn obsMsgs 0 subjectOverride subOverride.sid}; flush \
{renderWc2Result flushRes}" }

private def ch1SubjectPrefixApplicationSubjects : IO Relation := do
  withBroker "tcp" "" "" fun broker => do
    withWorkerPair "CH1 prefix" fun prefixedLane responderLane => do
      let connectionConfig := chConnectionConfig broker.port
      chWithConnection prefixedLane "CH1 prefix caller" connectionConfig
          fun prefixedConnection =>
        chWithHandle prefixedLane "CH1 prefix caller" prefixedConnection
            { subjectPrefix := some "pre" } fun prefixed =>
          chWithConnection responderLane "CH1 prefix responder" connectionConfig
              fun responderConnection =>
            chWithHandle responderLane "CH1 prefix responder" responderConnection {}
                fun responder => do
              let publishPayload : ByteArray := "ch1-prefix-publish".toUTF8
              let requestPayload : ByteArray := "ch1-prefix-request".toUTF8
              let replyPayload : ByteArray := "ch1-prefix-reply".toUTF8
              let subRes ← chSubscribeRaw prefixedLane "CH1 prefix subscribe"
                prefixed "y" none none
              let subscription ← chRequireSubscription "CH1 prefix" subRes
              let subscriptionSubjectOk := subscription.subject == "pre.y"
              let subRows ← pollTrace broker
                (fun rows => subscriptionBound rows subscription) 3000
              let subParsed := subscriptionBound subRows subscription
              let publishRes ← laneCapture prefixedLane "CH1 prefix publish"
                (Nats.Transport.LeanIn.Client.publish prefixed "x" publishPayload)
              let pubRows ← pollTrace broker
                (fun rows => publicationPresent rows "pre.x" publishPayload) 3000
              let pubParsed := publicationPresent pubRows "pre.x" publishPayload
              let pubCid? := (pubRows.find? (fun row =>
                match row.publication with
                | some (subject, size) => subject == "pre.x" && size == publishPayload.size
                | none => false)).map (fun row => row.cid)
              let responderSubRes ← chSubscribeRaw responderLane "CH1 prefix responder subscribe"
                responder "pre.svc" none none
              let responderSubscription ← chRequireSubscription "CH1 prefix responder"
                responderSubRes
              let responderSubRows ← pollTrace broker
                (fun rows => subscriptionBound rows responderSubscription) 3000
              unless subscriptionBound responderSubRows responderSubscription do
                throw (IO.userError "CH1 prefix: the broker did not record the responder subscription")
              let requestHandle ← chSpawnRequest prefixedLane "CH1 prefix request"
                prefixed prefixedConnection "svc" requestPayload none none
              let requestRows ← pollTrace broker (fun rows =>
                rows.any (fun row =>
                  match row.publication with
                  | some (subject, size) =>
                    subject == "pre.svc" && size == requestPayload.size
                  | none => false)) 3000
              let requestPubBound := match pubCid? with
                | some cid => requestRows.any (fun row =>
                    row.cid == cid &&
                      match row.publication with
                      | some (subject, size) =>
                        subject == "pre.svc" && size == requestPayload.size
                      | none => false)
                | none => false
              let delivered ← laneNext responderLane "CH1 prefix responder" 5000
                responderSubscription
              match nextMsg delivered with
              | some msg =>
                let deliveredOk := messageSubject msg == "pre.svc" &&
                  messagePayload msg == payloadText requestPayload
                match messageReply msg with
                | some inbox => do
                  let replyRes ← laneCapture responderLane "CH1 prefix reply"
                    (Nats.Transport.LeanIn.Client.publish responder inbox replyPayload)
                  let callerResult ← chAwaitRequestBounded prefixedLane
                    "CH1 prefix caller" 6000 requestHandle
                  let holds := (Nats.Transport.LeanIn.Client.config prefixed).subjectPrefix ==
                      some "pre" &&
                    subscriptionSubjectOk && subParsed && publishRes.isOk && pubParsed &&
                    requestPubBound && responderSubscription.subject == "pre.svc" &&
                    deliveredOk && replyRes.isOk &&
                    answeredAs inbox (payloadText replyPayload) callerResult
                  pure
                    { name := "ch1-subject-prefix-application-subjects", holds := holds,
                      detail := s!"the prefixed subscribe handle yielded subject \
{repr subscription.subject} with broker SUB={subParsed}; the publish returned \
{renderWc2Result publishRes} with parsed PUB pre.x={pubParsed}; the request parsed subject \
pre.svc bound to the same connection={requestPubBound}; the responder delivered subject \
{repr (messageSubject msg)} payload {repr (messagePayload msg)}; it replied on {repr inbox} \
with {renderWc2Result replyRes}; the caller's request returned {renderRequest callerResult}" }
                | none => do
                  let callerResult ← chAwaitRequestBounded prefixedLane
                    "CH1 prefix caller" 6000 requestHandle
                  pure
                    { name := "ch1-subject-prefix-application-subjects", holds := false,
                      detail := s!"the responder's delivered request carried no reply inbox: \
{renderNext delivered}; the caller's request returned {renderRequest callerResult}" }
              | none => do
                let callerResult ← chAwaitRequestBounded prefixedLane
                  "CH1 prefix caller" 6000 requestHandle
                pure
                  { name := "ch1-subject-prefix-application-subjects", holds := false,
                    detail := s!"the responder did not receive the prefixed request: \
{renderNext delivered}; the caller's request returned {renderRequest callerResult}" }

private def ch1IndependentClientDefaults : IO Relation := do
  withBroker "tcp" "" "" fun broker => do
    withWorkerPair "CH1 independent" fun publisherLane subscriberLane => do
      let connectionConfig := chConnectionConfig broker.port
      chWithConnection publisherLane "CH1 independent publisher" connectionConfig
          fun publisherConnection => do
        chWithConnection subscriberLane "CH1 independent subscriber" connectionConfig
            fun subscriberConnection => do
          chWithHandle subscriberLane "CH1 independent subscriber" subscriberConnection {}
              fun subscriber => do
            let headerA := chHeaders [("X", "A")]
            let headerB := chHeaders [("X", "B")]
            let configA : ChClientConfig :=
              { defaultHeaders := headerA, subjectPrefix := some "a" }
            let configB : ChClientConfig :=
              { defaultHeaders := headerB, subjectPrefix := some "b" }
            chWithHandle publisherLane "CH1 independent publisher" publisherConnection
                configA fun handleA => do
              chWithHandle publisherLane "CH1 independent publisher" publisherConnection
                  configB fun handleB => do
                let payloadA : ByteArray := "ch1-independent-a".toUTF8
                let payloadB : ByteArray := "ch1-independent-b".toUTF8
                let subARes ← chSubscribeRaw subscriberLane "CH1 independent subscribe"
                  subscriber "a.x" none none
                let subA ← chRequireSubscription "CH1 independent" subARes
                let subBRes ← chSubscribeRaw subscriberLane "CH1 independent subscribe"
                  subscriber "b.x" none none
                let subB ← chRequireSubscription "CH1 independent" subBRes
                let subRows ← pollTrace broker (fun rows =>
                  subscriptionBound rows subA && subscriptionBound rows subB) 3000
                unless subscriptionBound subRows subA && subscriptionBound subRows subB do
                  throw (IO.userError "CH1 independent: the broker did not record both subscriptions")
                let pubARes ← laneCapture publisherLane "CH1 independent publish"
                  (Nats.Transport.LeanIn.Client.publish handleA "x" payloadA)
                let pubBRes ← laneCapture publisherLane "CH1 independent publish"
                  (Nats.Transport.LeanIn.Client.publish handleB "x" payloadB)
                let flushRes ← laneCapture publisherLane "CH1 independent flush"
                  (Nats.Transport.LeanIn.Connection.flush publisherConnection 5000)
                let deliveredA ← laneNext subscriberLane "CH1 independent subscriber" 5000 subA
                let deliveredB ← laneNext subscriberLane "CH1 independent subscriber" 5000 subB
                let headersA := match nextMsg deliveredA with
                  | some msg => msg.headers == some headerA && msg.headers != some headerB
                  | none => false
                let headersB := match nextMsg deliveredB with
                  | some msg => msg.headers == some headerB && msg.headers != some headerA
                  | none => false
                let configAOk :=
                  (Nats.Transport.LeanIn.Client.config handleA).defaultHeaders == headerA &&
                    (Nats.Transport.LeanIn.Client.config handleA).subjectPrefix == some "a"
                let configBOk :=
                  (Nats.Transport.LeanIn.Client.config handleB).defaultHeaders == headerB &&
                    (Nats.Transport.LeanIn.Client.config handleB).subjectPrefix == some "b"
                let holds := pubARes.isOk && pubBRes.isOk && flushRes.isOk &&
                  matchesNext "a.x" (payloadText payloadA) deliveredA && headersA &&
                  matchesNext "b.x" (payloadText payloadB) deliveredB && headersB &&
                  configAOk && configBOk &&
                  subA.subject == "a.x" && subB.subject == "b.x"
                pure
                  { name := "ch1-independent-client-defaults", holds := holds,
                    detail := s!"handle A published {renderWc2Result pubARes} and its delivery \
returned {renderNext deliveredA} with headers block {repr headerA} match={headersA}; handle B \
published {renderWc2Result pubBRes} and its delivery returned {renderNext deliveredB} with \
headers block {repr headerB} match={headersB}; flush {renderWc2Result flushRes}; subscriptions \
a.x={repr subA.subject} and b.x={repr subB.subject}; config A field match={configAOk}, config B \
field match={configBOk}" }

private def scenarioCH1 : IO (List Relation) := do
  let r1 ← ch1PublishDefaultHeaderMerge
  let r2 ← ch1RequestDefaultHeaderMerge
  let r3 ← ch1DefaultRequestTimeout
  let r4 ← ch1SubscriptionOptionsDefault
  let r5 ← ch1SubjectPrefixApplicationSubjects
  let r6 ← ch1IndependentClientDefaults
  pure [r1, r2, r3, r4, r5, r6]

/-! ### CH2 — worker-bound handle creation, operation binding and connection independence -/

private def ch2CreateUnboundRefused : IO Relation :=
  withWc2Peer "CH2 create unbound" fun view =>
    withWorkerLane "CH2 create unbound" fun lane =>
      chWithConnection lane "CH2 create unbound" (chConnectionConfig view.port)
          fun connection => do
        let unbound ← runUnderUnbound "CH2 create unbound" lane
          (Nats.Transport.LeanIn.Connection.client connection {})
        let unboundHandle? := match unbound with
          | .ok handle => some handle
          | .error _ => none
        let control ← laneCapture lane "CH2 create unbound control"
          (Nats.Transport.LeanIn.Connection.client connection {})
        let controlHandle? := match control with
          | .ok handle => some handle
          | .error _ => none
        let configOk := match controlHandle? with
          | some handle =>
            let config := Nats.Transport.LeanIn.Client.config handle
            config.defaultHeaders.fields.isEmpty && config.subjectPrefix == none
          | none => false
        let obs ← view.observation
        chCloseHandleQuietly lane "CH2 create unbound" unboundHandle?
        chCloseHandleQuietly lane "CH2 create unbound" controlHandle?
        pure
          { name := "ch2-create-unbound-refused",
            holds := chWorkerUnbound unbound && control.isOk && configOk && obs.accepted == 1,
            detail := s!"Connection.client under an unbound Task.Ctx returned \
{renderWc2Result unbound}; the owning-lane control returned {renderWc2Result control} with default \
config intact={configOk}; the peer accepted {obs.accepted} connection(s)" }

private def ch2CreateWrongWorkerRefused : IO Relation :=
  withWc2Peer "CH2 create wrong worker" fun view =>
    withWorkerPair "CH2 create wrong worker" fun laneA laneB =>
      chWithConnection laneA "CH2 create wrong worker" (chConnectionConfig view.port)
          fun connection => do
        let wrong ← laneCapture laneB "CH2 create wrong worker"
          (Nats.Transport.LeanIn.Connection.client connection {})
        let wrongHandle? := match wrong with
          | .ok handle => some handle
          | .error _ => none
        let control ← laneCapture laneA "CH2 create wrong worker control"
          (Nats.Transport.LeanIn.Connection.client connection {})
        let controlHandle? := match control with
          | .ok handle => some handle
          | .error _ => none
        let obs ← view.observation
        chCloseHandleQuietly laneB "CH2 create wrong worker" wrongHandle?
        chCloseHandleQuietly laneA "CH2 create wrong worker" controlHandle?
        pure
          { name := "ch2-create-wrong-worker-refused",
            holds := chWrongWorker wrong && control.isOk && obs.accepted == 1,
            detail := s!"Connection.client on worker B for worker A's Connection returned \
{renderWc2Result wrong}; the owning-lane control returned {renderWc2Result control}; the peer \
accepted {obs.accepted} connection(s)" }

private def ch2OperationWrongWorkerRefused : IO Relation :=
  withWc2Peer "CH2 operation wrong worker" fun view =>
    withWorkerPair "CH2 operation wrong worker" fun laneA laneB =>
      chWithConnection laneA "CH2 operation wrong worker" (chConnectionConfig view.port)
          fun connection =>
        chWithHandle laneA "CH2 operation wrong worker" connection {} fun handle => do
          let controlSubject := "l2.s2.ch2.wrong.control"
          let controlPayload : ByteArray := "ch2-control".toUTF8
          let offSubject := "l2.s2.ch2.wrong.offworker"
          let offPayload : ByteArray := "ch2-offworker".toUTF8
          let control2Subject := "l2.s2.ch2.wrong.control2"
          let control2Payload : ByteArray := "ch2-control2".toUTF8
          let controlRes ← laneCapture laneA "CH2 wrong worker control"
            (Nats.Transport.LeanIn.Client.publish handle controlSubject controlPayload)
          let flush1 ← laneCapture laneA "CH2 wrong worker control flush"
            (Nats.Transport.LeanIn.Connection.flush connection 5000)
          let _ ← awaitWorkerObs "CH2 operation wrong worker" view (fun obs =>
            workerPubBoundOn obs 0 controlSubject (payloadText controlPayload)) 500
          let offRes ← laneCapture laneB "CH2 wrong worker off-worker"
            (Nats.Transport.LeanIn.Client.publish handle offSubject offPayload)
          let control2Res ← laneCapture laneA "CH2 wrong worker control2"
            (Nats.Transport.LeanIn.Client.publish handle control2Subject control2Payload)
          let flush2 ← laneCapture laneA "CH2 wrong worker control2 flush"
            (Nats.Transport.LeanIn.Connection.flush connection 5000)
          let obs ← awaitWorkerObs "CH2 operation wrong worker" view (fun obs =>
            workerPubBoundOn obs 0 control2Subject (payloadText control2Payload)) 500
          let holds := chWrongWorker offRes &&
            workerPubCountOn obs 0 offSubject == 0 &&
            controlRes.isOk && flush1.isOk && control2Res.isOk && flush2.isOk &&
            workerPubBoundOn obs 0 controlSubject (payloadText controlPayload) &&
            workerPubBoundOn obs 0 control2Subject (payloadText control2Payload) &&
            obs.accepted == 1
          pure
            { name := "ch2-operation-wrong-worker-refused", holds := holds,
              detail := s!"worker B's publish on worker A's handle returned \
{renderWc2Result offRes}; the peer parsed {workerPubCountOn obs 0 offSubject} PUB row(s) for \
{repr offSubject}; on worker A the control publish returned {renderWc2Result controlRes}, first \
flush {renderWc2Result flush1}, second control {renderWc2Result control2Res}, second flush \
{renderWc2Result flush2}; the peer bound both control PUBs on connection 0 and accepted \
{obs.accepted} connection(s)" }

private def ch2ReboundTaskRefused : IO Relation :=
  withWc2Peer "CH2 rebound task" fun view =>
    withWorkerLane "CH2 rebound task" fun laneA =>
      chWithConnection laneA "CH2 rebound task" (chConnectionConfig view.port)
          fun connection =>
        chWithHandle laneA "CH2 rebound task" connection {} fun handle => do
          let ctxRef ← IO.mkRef (none : Option Task.Ctx)
          laneRun laneA "CH2 rebound capture" fun _ =>
            (show Task.EAsync IO.Error Unit from
              ⟨fun k ctx => do
                ctxRef.set (some ctx)
                k (.ok ()) ctx⟩)
          let controlSubject := "l2.s2.ch2.rebound.control"
          let controlPayload : ByteArray := "ch2-rebound-control".toUTF8
          let controlRes ← laneCapture laneA "CH2 rebound control"
            (Nats.Transport.LeanIn.Client.publish handle controlSubject controlPayload)
          let flush1 ← laneCapture laneA "CH2 rebound control flush"
            (Nats.Transport.LeanIn.Connection.flush connection 5000)
          let _ ← awaitWorkerObs "CH2 rebound task" view (fun obs =>
            workerPubBoundOn obs 0 controlSubject (payloadText controlPayload)) 500
          let reboundSubject := "l2.s2.ch2.rebound.subject"
          let reboundPayload : ByteArray := "ch2-rebound".toUTF8
          let reboundRes? ← match ← ctxRef.get with
            | some ctxA => do
              let rebound := Task.Ctx.rebind ctxA 1
              laneRun laneA "CH2 rebound step" fun _ =>
                liftIOAsync do
                  let resultRef ←
                    IO.mkRef (none : Option (Except Nats.Transport.LeanIn.ConnectionError Unit))
                  let record : Except Nats.Transport.LeanIn.ConnectionError Unit →
                      Task.Ctx → IO Unit :=
                    fun value _ => resultRef.set (some value)
                  (show Task.EAsync Nats.Transport.LeanIn.ConnectionError Unit from
                    Nats.Transport.LeanIn.Client.publish handle reboundSubject
                      reboundPayload).step record rebound
                  resultRef.get
            | none => pure (none : Option
                (Except Nats.Transport.LeanIn.ConnectionError Unit))
          let control2Subject := "l2.s2.ch2.rebound.control2"
          let control2Payload : ByteArray := "ch2-rebound-control2".toUTF8
          let control2Res ← laneCapture laneA "CH2 rebound control2"
            (Nats.Transport.LeanIn.Client.publish handle control2Subject control2Payload)
          let flush2 ← laneCapture laneA "CH2 rebound control2 flush"
            (Nats.Transport.LeanIn.Connection.flush connection 5000)
          let obs ← awaitWorkerObs "CH2 rebound task" view (fun obs =>
            workerPubBoundOn obs 0 control2Subject (payloadText control2Payload)) 500
          let reboundRefused := match reboundRes? with
            | some (.error .wrongWorker) => true
            | _ => false
          let reboundRender := match reboundRes? with
            | none => "the rebound publish did not settle"
            | some result => renderWc2Result result
          let holds := reboundRefused &&
            workerPubCountOn obs 0 reboundSubject == 0 &&
            controlRes.isOk && flush1.isOk && control2Res.isOk && flush2.isOk &&
            workerPubBoundOn obs 0 controlSubject (payloadText controlPayload) &&
            workerPubBoundOn obs 0 control2Subject (payloadText control2Payload) &&
            obs.accepted == 1
          pure
            { name := "ch2-rebound-task-refused", holds := holds,
              detail := s!"the task captured on lane A and rebound to worker lane index 1 \
published with result {reboundRender}; the peer parsed \
{workerPubCountOn obs 0 reboundSubject} PUB row(s) for {repr reboundSubject}; the owning-lane \
controls returned {renderWc2Result controlRes} then {renderWc2Result control2Res} with flushes \
{renderWc2Result flush1}/{renderWc2Result flush2}, and both PUBs were bound on connection 0" }

private def ch2UnboundOperationRefused : IO Relation :=
  withWc2Peer "CH2 unbound operation" fun view =>
    withWorkerLane "CH2 unbound operation" fun lane =>
      chWithConnection lane "CH2 unbound operation" (chConnectionConfig view.port)
          fun connection =>
        chWithHandle lane "CH2 unbound operation" connection {} fun handle => do
          let unboundSubject := "l2.s2.ch2.unbound"
          let unboundPayload : ByteArray := "ch2-unbound".toUTF8
          let controlSubject := "l2.s2.ch2.unbound.control"
          let controlPayload : ByteArray := "ch2-unbound-control".toUTF8
          let unboundRes ← runUnderUnbound "CH2 unbound operation" lane
            (Nats.Transport.LeanIn.Client.publish handle unboundSubject unboundPayload)
          let controlRes ← laneCapture lane "CH2 unbound operation control"
            (Nats.Transport.LeanIn.Client.publish handle controlSubject controlPayload)
          let flushRes ← laneCapture lane "CH2 unbound operation control flush"
            (Nats.Transport.LeanIn.Connection.flush connection 5000)
          let obs ← awaitWorkerObs "CH2 unbound operation" view (fun obs =>
            workerPubBoundOn obs 0 controlSubject (payloadText controlPayload)) 500
          let holds := chWorkerUnbound unboundRes &&
            workerPubCountOn obs 0 unboundSubject == 0 &&
            controlRes.isOk && flushRes.isOk &&
            workerPubBoundOn obs 0 controlSubject (payloadText controlPayload) &&
            obs.accepted == 1
          pure
            { name := "ch2-unbound-operation-refused", holds := holds,
              detail := s!"the unbound-context publish returned {renderWc2Result unboundRes}; \
the peer parsed {workerPubCountOn obs 0 unboundSubject} PUB row(s) for {repr unboundSubject}; \
the same-run on-worker control publish returned {renderWc2Result controlRes}, flush \
{renderWc2Result flushRes}, and its PUB was bound on connection 0 with {obs.accepted} connection(s)" }

private def ch2HandlesCannotCloseOrDrainConnection : IO Relation :=
  withWc2Peer "CH2 handles cannot close connection" fun view =>
    withWorkerLane "CH2 handles cannot close connection" fun lane =>
      chWithConnection lane "CH2 handles cannot close connection" (chConnectionConfig view.port)
          fun connection =>
        chWithHandle lane "CH2 handles cannot close connection" connection {} fun handleA =>
          chWithHandle lane "CH2 handles cannot close connection" connection {} fun handleB => do
            let closeA ← laneCapture lane "CH2 handles cannot close connection"
              (Nats.Transport.LeanIn.Client.close handleA)
            let markerSubject := "l2.s2.ch2.close.marker"
            let markerPayload : ByteArray := "ch2-close-marker".toUTF8
            let pubB ← laneCapture lane "CH2 handles cannot close connection"
              (Nats.Transport.LeanIn.Client.publish handleB markerSubject markerPayload)
            let flushB ← laneCapture lane "CH2 handles cannot close connection"
              (Nats.Transport.LeanIn.Connection.flush connection 5000)
            let obsBefore ← awaitWorkerObs "CH2 handles cannot close connection" view
              (fun obs => workerPubBoundOn obs 0 markerSubject (payloadText markerPayload) &&
                workerCount obs 0 "PING" >= 2) 500
            let noEndBefore := workerEndedCount obsBefore == 0
            let connClose ← laneCapture lane "CH2 handles cannot close connection"
              (Nats.Transport.LeanIn.Connection.close connection)
            let obsAfter ← awaitWorkerObs "CH2 handles cannot close connection" view
              (fun obs => workerEndedCount obs >= 1) 500
            let endCount := workerEndedCount obsAfter
            let endOnConnection := workerCount obsAfter 0 "ended"
            let sourceResult ← try
                pure (Except.ok (← IO.FS.readFile "NatsTransport/LeanIn/Client.lean"))
              catch error =>
                pure (.error s!"cannot read NatsTransport/LeanIn/Client.lean: {error}")
            let (surfaceOk, surfaceDetail) := match sourceResult with
              | .ok source =>
                let hasHandleClose := source.contains "def close (client : Client)"
                let noDrain := !(source.contains "def drain")
                let noConnectionClose := !(source.contains "Connection.close")
                let noConnectionDrain := !(source.contains "Connection.drain")
                (hasHandleClose && noDrain && noConnectionClose && noConnectionDrain,
                  s!"Client.lean has handle close={hasHandleClose}, no drain={noDrain}, \
no Connection.close={noConnectionClose}, no Connection.drain={noConnectionDrain}")
              | .error message => (false, message)
            let holds := closeA.isOk && pubB.isOk && flushB.isOk && noEndBefore &&
              connClose.isOk && endCount == 1 && endOnConnection == 1 && surfaceOk &&
              obsBefore.accepted == 1 && obsAfter.accepted == 1
            pure
              { name := "ch2-handles-cannot-close-or-drain-connection", holds := holds,
                detail := s!"Client.close on handle A returned {renderWc2Result closeA}; sibling \
handle B publish returned {renderWc2Result pubB}, flush {renderWc2Result flushB}, and the peer \
bound its PUB on connection 0 with {workerEndedCount obsBefore} end event before cleanup; public \
Connection.close returned {renderWc2Result connClose} and the peer recorded {endCount} end \
event(s) on the positive-control close ({endOnConnection} on connection 0); surface: \
{surfaceDetail}" }

private def scenarioCH2 : IO (List Relation) := do
  let r1 ← ch2CreateUnboundRefused
  let r2 ← ch2CreateWrongWorkerRefused
  let r3 ← ch2OperationWrongWorkerRefused
  let r4 ← ch2ReboundTaskRefused
  let r5 ← ch2UnboundOperationRefused
  let r6 ← ch2HandlesCannotCloseOrDrainConnection
  pure [r1, r2, r3, r4, r5, r6]

/-! ### CH3 — close isolation while the connection and siblings keep serving -/

private def ch3CloseReleasesOwnSubscription : IO Relation :=
  withWc2Peer "CH3 close subscription" fun view =>
    withWorkerLane "CH3 close subscription" fun lane =>
      chWithConnection lane "CH3 close subscription" (chConnectionConfig view.port)
          fun connection =>
        chWithHandle lane "CH3 close subscription" connection {} fun handleA =>
          chWithHandle lane "CH3 close subscription" connection {} fun handleB => do
            let subjectA := "l2.s5.ch3.close.sub.a"
            let subjectB := "l2.s5.ch3.close.sub.b"
            let payloadA : ByteArray := "ch3-close-a-queued".toUTF8
            let payloadB : ByteArray := "ch3-close-b-live".toUTF8
            let subARes ← chSubscribeRaw lane "CH3 close subscription" handleA subjectA none none
            let subA ← chRequireSubscription "CH3 close subscription" subARes
            let subBRes ← chSubscribeRaw lane "CH3 close subscription" handleB subjectB none none
            let subB ← chRequireSubscription "CH3 close subscription" subBRes
            let _ ← awaitWorkerObs "CH3 close subscription" view (fun obs =>
              workerSubCountOn obs 0 subjectA subA.sid == 1 &&
                workerSubCountOn obs 0 subjectB subB.sid == 1) 500
            view.requestMessage 0 subjectA subA.sid payloadA
            let flush1 ← laneCapture lane "CH3 close subscription flush"
              (Nats.Transport.LeanIn.Connection.flush connection 5000)
            let _ ← awaitWorkerObs "CH3 close subscription" view (fun obs =>
              workerMsgCountOn obs 0 subjectA subA.sid == 1) 500
            let closeA ← laneCapture lane "CH3 close subscription"
              (Nats.Transport.LeanIn.Client.close handleA)
            let obsClosed ← awaitWorkerObs "CH3 close subscription" view (fun obs =>
              workerUnsubCountOn obs 0 subA.sid >= 1) 500
            let unsubA := workerUnsubCountOn obsClosed 0 subA.sid
            let unsubB := workerUnsubCountOn obsClosed 0 subB.sid
            let queuedPrefix ← laneNext lane "CH3 close subscription" 3000 subA
            let after ← laneNext lane "CH3 close subscription" 3000 subA
            view.requestMessage 0 subjectB subB.sid payloadB
            let flush2 ← laneCapture lane "CH3 close subscription flush"
              (Nats.Transport.LeanIn.Connection.flush connection 5000)
            let deliveredB ← laneNext lane "CH3 close subscription" 3000 subB
            let obsFinal ← awaitWorkerObs "CH3 close subscription" view (fun obs =>
              workerMsgCountOn obs 0 subjectB subB.sid == 1) 500
            let holds := closeA.isOk && unsubA == 1 && unsubB == 0 &&
              matchesNext subjectA (payloadText payloadA) queuedPrefix && endedNext after &&
              matchesNext subjectB (payloadText payloadB) deliveredB &&
              flush1.isOk && flush2.isOk &&
              workerSubCountOn obsFinal 0 subjectB subB.sid == 1 &&
              workerEndedCount obsFinal == 0 && obsFinal.accepted == 1
            pure
              { name := "ch3-close-releases-own-subscription", holds := holds,
                detail := s!"Client.close on handle A returned {renderWc2Result closeA}; the peer \
recorded {unsubA} UNSUB for A sid {repr subA.sid} and {unsubB} for B sid {repr subB.sid}; A's \
subscription returned {renderNext queuedPrefix} then {renderNext after}; B's live subscription returned \
{renderNext deliveredB}; flushes {renderWc2Result flush1}/{renderWc2Result flush2}; connection \
end events={workerEndedCount obsFinal}" }

private def ch3CloseSettlesInFlightCaller : IO Relation :=
  withWc2Peer "CH3 close in-flight" fun view =>
    withWorkerLane "CH3 close in-flight" fun lane =>
      chWithConnection lane "CH3 close in-flight" (chConnectionConfig view.port)
          fun connection =>
        chWithHandle lane "CH3 close in-flight" connection {} fun handleA =>
          chWithHandle lane "CH3 close in-flight" connection {} fun handleB => do
            let subject := "l2.s5.ch3.inflight"
            let payload : ByteArray := "ch3-inflight-request".toUTF8
            let (closeRes, requestRes?) ← laneRun lane "CH3 close in-flight" fun _ => do
              let hooks ← liftIOAsync Runtime.Hooks.new
              let clock := Runtime.Clock.live hooks
              let handle ← Task.MonadAsync.spawn
                (captureClient (Nats.Transport.LeanIn.Client.request handleA subject payload
                  (timeoutMs := some 30000) (headers := none)))
              match ← captureClient (Nats.Transport.LeanIn.Connection.flush connection 5000) with
              | .ok () => pure ()
              | .error error =>
                throw (IO.userError s!"CH3 close in-flight: flush failed: {error.message}")
              let closeRes ← captureClient (Nats.Transport.LeanIn.Client.close handleA)
              let requestRes? ← awaitHandle clock 5000 handle
              pure (closeRes, requestRes?)
            let obsReq ← awaitWorkerObs "CH3 close in-flight" view (fun obs =>
              workerPubBoundOn obs 0 subject (payloadText payload) &&
                !(workerInboxSubs obs 0).isEmpty) 500
            let inboxes := workerInboxSubs obsReq 0
            let bSubject := "l2.s5.ch3.inflight.b"
            let bPayload : ByteArray := "ch3-inflight-b".toUTF8
            let pubB ← laneCapture lane "CH3 close in-flight"
              (Nats.Transport.LeanIn.Client.publish handleB bSubject bPayload)
            let flushB ← laneCapture lane "CH3 close in-flight"
              (Nats.Transport.LeanIn.Connection.flush connection 5000)
            let obsFinal ← awaitWorkerObs "CH3 close in-flight" view (fun obs =>
              workerPubBoundOn obs 0 bSubject (payloadText bPayload)) 500
            let noInboxPub := !(obsFinal.events.any (fun e =>
              e.connection == 0 && e.kind == "PUB" &&
                match e.subject with
                | some published => inboxes.any (fun pair => pair.1 == published)
                | none => false))
            let holds := closeRes.isOk && chRequestHandleClosed requestRes? &&
              workerPubCountOn obsFinal 0 subject == 1 && noInboxPub &&
              pubB.isOk && flushB.isOk &&
              workerPubBoundOn obsFinal 0 bSubject (payloadText bPayload) &&
              workerEndedCount obsFinal == 0 && obsFinal.accepted == 1
            pure
              { name := "ch3-close-settles-in-flight-caller", holds := holds,
                detail := s!"Client.close A returned {renderWc2Result closeRes}; the in-flight \
request settled as {renderRequest requestRes?}; the peer parsed \
{workerPubCountOn obsFinal 0 subject} request PUB for {repr subject} on connection 0 with \
request inboxes {repr inboxes} and no PUB on an inbox={noInboxPub}; sibling B publish returned \
{renderWc2Result pubB} with flush {renderWc2Result flushB}; connection end events=\
{workerEndedCount obsFinal}, accepted={obsFinal.accepted}" }

private def ch3CloseWithdrawsOwnRegistration : IO Relation :=
  withWc2Peer "CH3 close registration" fun view =>
    withWorkerLane "CH3 close registration" fun lane =>
      chWithConnection lane "CH3 close registration" (chConnectionConfig view.port)
          fun connection =>
        chWithHandle lane "CH3 close registration" connection {} fun handleA =>
          chWithHandle lane "CH3 close registration" connection {} fun handleB => do
            let invocationsA ← IO.mkRef (0 : Nat)
            let invocationsB ← IO.mkRef (0 : Nat)
            let handlerA : Nats.Transport.LeanIn.WorkerEngine.HandlerCallback :=
              fun _message =>
                LeanIn.Task.Async.ofIO do
                  let current ← invocationsA.get
                  invocationsA.set (current + 1)
                  pure ([] : List Nats.Transport.LeanIn.WorkerEngine.HandlerCompletion)
            let handlerB : Nats.Transport.LeanIn.WorkerEngine.HandlerCallback :=
              fun _message =>
                LeanIn.Task.Async.ofIO do
                  let current ← invocationsB.get
                  invocationsB.set (current + 1)
                  pure ([] : List Nats.Transport.LeanIn.WorkerEngine.HandlerCompletion)
            let subjectA := "l2.s5.ch3.close.reg.a"
            let subjectB := "l2.s5.ch3.close.reg.b"
            let regARes ← laneCapture lane "CH3 close registration"
              (Nats.Transport.LeanIn.Client.registerHandler handleA subjectA handlerA none none)
            let regA ← match regARes with
              | .ok registration => pure registration
              | .error error =>
                throw (IO.userError s!"CH3 close registration: register A failed: {error.message}")
            let regBRes ← laneCapture lane "CH3 close registration"
              (Nats.Transport.LeanIn.Client.registerHandler handleB subjectB handlerB none none)
            let regB ← match regBRes with
              | .ok registration => pure registration
              | .error error =>
                throw (IO.userError s!"CH3 close registration: register B failed: {error.message}")
            let sidA := Nats.Transport.LeanIn.WorkerEngine.HandlerRegistration.sid regA
            let sidB := Nats.Transport.LeanIn.WorkerEngine.HandlerRegistration.sid regB
            let _ ← awaitWorkerObs "CH3 close registration" view (fun obs =>
              workerSubCountOn obs 0 subjectA sidA == 1 &&
                workerSubCountOn obs 0 subjectB sidB == 1) 500
            let closeA ← laneCapture lane "CH3 close registration"
              (Nats.Transport.LeanIn.Client.close handleA)
            let obsClosed ← awaitWorkerObs "CH3 close registration" view (fun obs =>
              workerUnsubCountOn obs 0 sidA >= 1) 500
            let unsubA := workerUnsubCountOn obsClosed 0 sidA
            let unsubB := workerUnsubCountOn obsClosed 0 sidB
            view.requestMessage 0 subjectB sidB "ch3-reg-b-live".toUTF8
            let flushRes ← laneCapture lane "CH3 close registration"
              (Nats.Transport.LeanIn.Connection.flush connection 5000)
            let _ ← awaitWorkerObs "CH3 close registration" view (fun obs =>
              workerMsgCountOn obs 0 subjectB sidB == 1) 500
            let obsPost ← view.observation
            let afterInvocationsA ← invocationsA.get
            let afterInvocationsB ← invocationsB.get
            let noPub := (obsPost.events.filter (fun e => e.kind == "PUB")).isEmpty
            let holds := regARes.isOk && regBRes.isOk && closeA.isOk &&
              unsubA == 1 && unsubB == 0 && afterInvocationsA == 0 &&
              afterInvocationsB == 1 && noPub && flushRes.isOk &&
              workerSubCountOn obsPost 0 subjectB sidB == 1 &&
              workerEndedCount obsPost == 0 && obsPost.accepted == 1
            pure
              { name := "ch3-close-withdraws-own-registration", holds := holds,
                detail := s!"handle A's registration sid {repr sidA} and handle B's sid \
{repr sidB} were parsed; Client.close A returned {renderWc2Result closeA}; the peer recorded \
{unsubA} UNSUB for A sid and {unsubB} for B sid; after a post-close MSG on B's live sid the A \
handler invocations were {afterInvocationsA} and B's handler invocations were \
{afterInvocationsB} with no PUB={noPub}; B's registration SUB remains on the \
connection={workerSubCountOn obsPost 0 subjectB sidB == 1}; flush \
{renderWc2Result flushRes}" }

private def ch3SiblingAndConnectionKeepServing : IO Relation :=
  withWc2Peer "CH3 sibling serves" fun view =>
    withWorkerLane "CH3 sibling serves" fun lane =>
      chWithConnection lane "CH3 sibling serves" (chConnectionConfig view.port)
          fun connection =>
        chWithHandle lane "CH3 sibling serves" connection {} fun handleA =>
          chWithHandle lane "CH3 sibling serves" connection {} fun handleB => do
            let closeA ← laneCapture lane "CH3 sibling serves"
              (Nats.Transport.LeanIn.Client.close handleA)
            let pubSubject := "l2.s5.ch3.sibling.publish"
            let pubPayload : ByteArray := "ch3-sibling-publish".toUTF8
            let pubRes ← laneCapture lane "CH3 sibling serves"
              (Nats.Transport.LeanIn.Client.publish handleB pubSubject pubPayload)
            let flush1 ← laneCapture lane "CH3 sibling serves"
              (Nats.Transport.LeanIn.Connection.flush connection 5000)
            let obsPub ← awaitWorkerObs "CH3 sibling serves" view (fun obs =>
              workerPubBoundOn obs 0 pubSubject (payloadText pubPayload)) 500
            let inboxesBefore := workerInboxSubs obsPub 0
            let reqSubject := "l2.s5.ch3.sibling.request"
            let reqPayload : ByteArray := "ch3-sibling-request".toUTF8
            let replyPayload : ByteArray := "ch3-sibling-reply".toUTF8
            let requestHandle ← chSpawnRequest lane "CH3 sibling serves" handleB connection
              reqSubject reqPayload (some 5000) none
            let obsReq ← awaitWorkerObs "CH3 sibling serves" view (fun obs =>
              workerPubBoundOn obs 0 reqSubject (payloadText reqPayload)) 500
            let inboxesAfter := workerInboxSubs obsReq 0
            let (requestHolds, requestDetail) ←
              match chNewInboxSub inboxesBefore inboxesAfter with
              | some (inboxSubject, inboxSid) => do
                view.requestMessage 0 inboxSubject inboxSid replyPayload
                let callerResult ← chAwaitRequestBounded lane "CH3 sibling serves" 6000
                  requestHandle
                let flush2 ← laneCapture lane "CH3 sibling serves"
                  (Nats.Transport.LeanIn.Connection.flush connection 5000)
                let _ ← awaitWorkerObs "CH3 sibling serves" view (fun obs =>
                  workerMsgCountOn obs 0 inboxSubject inboxSid == 1) 500
                pure (answeredAs inboxSubject (payloadText replyPayload) callerResult &&
                  flush2.isOk,
                  s!"B's request returned {renderRequest callerResult} on inbox \
{repr inboxSubject} with flush {renderWc2Result flush2}")
              | none => do
                let callerResult ← chAwaitRequestBounded lane "CH3 sibling serves" 6000
                  requestHandle
                pure (false, s!"the peer recorded no new request inbox: \
{renderRequest callerResult}")
            let obsFinal ← view.observation
            let holds := closeA.isOk && pubRes.isOk && flush1.isOk &&
              workerPubBoundOn obsPub 0 pubSubject (payloadText pubPayload) &&
              requestHolds &&
              workerPubBoundOn obsFinal 0 pubSubject (payloadText pubPayload) &&
              obsFinal.accepted == 1 && workerCount obsFinal 0 "CONNECT" == 1 &&
              workerEndedCount obsFinal == 0
            pure
              { name := "ch3-sibling-and-connection-keep-serving", holds := holds,
                detail := s!"after Client.close A returned {renderWc2Result closeA}, sibling B's \
publish returned {renderWc2Result pubRes} with flush {renderWc2Result flush1} and its PUB was \
bound on connection 0; {requestDetail}; the peer accepted {obsFinal.accepted} connection(s), \
recorded {workerCount obsFinal 0 "CONNECT"} CONNECT on connection 0 and \
{workerEndedCount obsFinal} end event(s)" }

private def ch3SecondCloseSucceeds : IO Relation :=
  withWc2Peer "CH3 second close" fun view =>
    withWorkerLane "CH3 second close" fun lane =>
      chWithConnection lane "CH3 second close" (chConnectionConfig view.port)
          fun connection =>
        chWithHandle lane "CH3 second close" connection {} fun handleA => do
          let first ← laneCapture lane "CH3 second close"
            (Nats.Transport.LeanIn.Client.close handleA)
          let second ← laneCapture lane "CH3 second close"
            (Nats.Transport.LeanIn.Client.close handleA)
          let obs ← view.observation
          pure
            { name := "ch3-second-close-succeeds",
              holds := first.isOk && second.isOk && workerEndedCount obs == 0,
              detail := s!"the first Client.close returned {renderWc2Result first} and the second \
Client.close on the owning lane returned {renderWc2Result second}; the connection recorded \
{workerEndedCount obs} end event(s)" }

private def ch3WrongWorkerCloseRefused : IO Relation :=
  withWc2Peer "CH3 wrong worker close" fun view =>
    withWorkerPair "CH3 wrong worker close" fun laneA laneB =>
      chWithConnection laneA "CH3 wrong worker close" (chConnectionConfig view.port)
          fun connection =>
        chWithHandle laneA "CH3 wrong worker close" connection {} fun handleA =>
          chWithHandle laneA "CH3 wrong worker close" connection {} fun handleB => do
            let handlerA : Nats.Transport.LeanIn.WorkerEngine.HandlerCallback :=
              fun _message =>
                LeanIn.Task.Async.ofIO
                  (pure ([] : List Nats.Transport.LeanIn.WorkerEngine.HandlerCompletion))
            let handlerB : Nats.Transport.LeanIn.WorkerEngine.HandlerCallback :=
              fun _message =>
                LeanIn.Task.Async.ofIO
                  (pure ([] : List Nats.Transport.LeanIn.WorkerEngine.HandlerCompletion))
            let subjA := "l2.s5.ch3.ww.a"
            let subjRegA := "l2.s5.ch3.ww.a.reg"
            let subjB := "l2.s5.ch3.ww.b"
            let subjRegB := "l2.s5.ch3.ww.b.reg"
            let subA ← chRequireSubscription "CH3 wrong worker close"
              (← chSubscribeRaw laneA "CH3 wrong worker close" handleA subjA none none)
            let regARes ← laneCapture laneA "CH3 wrong worker close"
              (Nats.Transport.LeanIn.Client.registerHandler handleA subjRegA handlerA none none)
            let regA ← match regARes with
              | .ok registration => pure registration
              | .error error =>
                throw (IO.userError s!"CH3 wrong worker close: register A failed: {error.message}")
            let sidAReg := Nats.Transport.LeanIn.WorkerEngine.HandlerRegistration.sid regA
            let _ ← awaitWorkerObs "CH3 wrong worker close" view (fun obs =>
              workerSubCountOn obs 0 subjA subA.sid == 1 &&
                workerSubCountOn obs 0 subjRegA sidAReg == 1) 500
            let closeA ← laneCapture laneA "CH3 wrong worker close"
              (Nats.Transport.LeanIn.Client.close handleA)
            let _ ← awaitWorkerObs "CH3 wrong worker close" view (fun obs =>
              workerUnsubCountOn obs 0 subA.sid == 1 &&
                workerUnsubCountOn obs 0 sidAReg == 1) 500
            let subB ← chRequireSubscription "CH3 wrong worker close"
              (← chSubscribeRaw laneA "CH3 wrong worker close" handleB subjB none none)
            let regBRes ← laneCapture laneA "CH3 wrong worker close"
              (Nats.Transport.LeanIn.Client.registerHandler handleB subjRegB handlerB none none)
            let regB ← match regBRes with
              | .ok registration => pure registration
              | .error error =>
                throw (IO.userError s!"CH3 wrong worker close: register B failed: {error.message}")
            let sidBReg := Nats.Transport.LeanIn.WorkerEngine.HandlerRegistration.sid regB
            let _ ← awaitWorkerObs "CH3 wrong worker close" view (fun obs =>
              workerSubCountOn obs 0 subjB subB.sid == 1 &&
                workerSubCountOn obs 0 subjRegB sidBReg == 1) 500
            let wrongClose ← laneCapture laneB "CH3 wrong worker close"
              (Nats.Transport.LeanIn.Client.close handleB)
            let pubSubject := "l2.s5.ch3.ww.publish"
            let pubPayload : ByteArray := "ch3-ww-publish".toUTF8
            let pubRes ← laneCapture laneA "CH3 wrong worker close"
              (Nats.Transport.LeanIn.Client.publish handleB pubSubject pubPayload)
            let flushRes ← laneCapture laneA "CH3 wrong worker close"
              (Nats.Transport.LeanIn.Connection.flush connection 5000)
            let obsFinal ← awaitWorkerObs "CH3 wrong worker close" view (fun obs =>
              workerPubBoundOn obs 0 pubSubject (payloadText pubPayload)) 500
            let aUnsubSub := workerUnsubCountOn obsFinal 0 subA.sid
            let aUnsubReg := workerUnsubCountOn obsFinal 0 sidAReg
            let bUnsubSub := workerUnsubCountOn obsFinal 0 subB.sid
            let bUnsubReg := workerUnsubCountOn obsFinal 0 sidBReg
            let holds := chWrongWorker wrongClose && closeA.isOk &&
              aUnsubSub == 1 && aUnsubReg == 1 && bUnsubSub == 0 && bUnsubReg == 0 &&
              workerSubCountOn obsFinal 0 subjA subA.sid == 1 &&
              workerSubCountOn obsFinal 0 subjRegA sidAReg == 1 &&
              workerSubCountOn obsFinal 0 subjB subB.sid == 1 &&
              workerSubCountOn obsFinal 0 subjRegB sidBReg == 1 &&
              pubRes.isOk && flushRes.isOk &&
              workerPubBoundOn obsFinal 0 pubSubject (payloadText pubPayload) &&
              workerEndedCount obsFinal == 0 && obsFinal.accepted == 1
            pure
              { name := "ch3-wrong-worker-close-refused", holds := holds,
                detail := s!"Client.close B from worker B returned \
{renderWc2Result wrongClose}; after A closed, A's subscription/registration UNSUB counts were \
{aUnsubSub}/{aUnsubReg} and remained so; B's UNSUB counts were {bUnsubSub}/{bUnsubReg} with its \
SUB rows still on the connection; B still published on the owning lane with \
{renderWc2Result pubRes} and flush {renderWc2Result flushRes}, its PUB bound on connection 0; \
the peer accepted {obsFinal.accepted} connection(s) with {workerEndedCount obsFinal} end event(s)" }

private def scenarioCH3 : IO (List Relation) := do
  let r1 ← ch3CloseReleasesOwnSubscription
  let r2 ← ch3CloseSettlesInFlightCaller
  let r3 ← ch3CloseWithdrawsOwnRegistration
  let r4 ← ch3SiblingAndConnectionKeepServing
  let r5 ← ch3SecondCloseSucceeds
  let r6 ← ch3WrongWorkerCloseRefused
  pure [r1, r2, r3, r4, r5, r6]

/-- The `client-handle` selector: Client handle defaults layered over calls,
worker-bound creation and operations, close isolation for subscriptions,
registrations and in-flight callers, and sibling/connection continuation. -/
private def runClientHandle : IO UInt32 := do
  let failedRef ← IO.mkRef false
  try
    step failedRef scenarioCH1
    step failedRef scenarioCH2
    step failedRef scenarioCH3
    finishAccumulated "client-handle" failedRef
  catch error =>
    setupFailure s!"client-handle: {error}"

/-! ## `C25` — public client TLS configuration over direct TLS

`C25` drives the public `Connection.startOn` boundary with the direct-TLS
configuration fields: a client certificate and key for mTLS, a server-name
override, the refused insecure-skip-verify switch, and the preserved custom-root
and untrusted-chain controls. Every authority and leaf is generated into the
run's temporary directory by the pinned OpenSSL; brokers listen on loopback only
and are stopped before the scenario returns. -/

/-- The exact wording the TLS layer reports for a refused insecure-skip-verify
switch. -/
private def c25InsecureText : String :=
  "the insecure-skip-verify switch is not supported: the pinned TLS session always verifies the server certificate and name"

/-- A `tls` configuration block carrying extra listener fields. -/
private def c25TlsBlockFields (certFile keyFile : System.FilePath) (fields : String) :
    String :=
  "tls {\n  cert_file: \"" ++ certFile.toString ++ "\"\n  key_file: \"" ++
    keyFile.toString ++ "\"\n" ++ fields ++ "}\n"

/-- Run `action` against a freshly started loopback broker with the given TLS
configuration block, stopping the server on every exit. -/
private def withConfiguredTlsBrokerC {α : Type} (tlsConfig : String)
    (action : Broker → IO α) : IO α :=
  IO.FS.withTempDir fun directory => do
    let logFile := directory / "nats.log"
    let configPath := directory / "nats.conf"
    IO.FS.writeFile configPath
      ("host: \"127.0.0.1\"\nport: -1\ndebug: true\ntrace: true\n" ++
        "log_file: \"" ++ logFile.toString ++ "\"\n" ++ tlsConfig)
    let child ← IO.Process.spawn
      { cmd := "nats-server"
        args := #["-c", toString configPath, "--ports_file_dir", toString directory]
        stdout := .null
        stderr := .null }
    let stopped ← IO.mkRef false
    let stop : IO Unit := do
      if ← stopped.get then return ()
      stopped.set true
      match ← child.tryWait with
      | some _ => pure ()
      | none => do
        child.kill
        unless ← brokerAwaitExit child 40 do
          let _ ← IO.Process.output { cmd := "kill", args := #["-9", toString child.pid] }
          unless ← brokerAwaitExit child 100 do
            throw <| IO.userError s!"the broker (pid {child.pid}) did not exit within 5 s of a \
forced kill and may still be running"
    let log : IO String := do
      try
        IO.FS.readFile logFile
      catch error =>
        match error with
        | .noFileOrDirectory .. => pure ""
        | _ => throw <| IO.userError s!"cannot read the broker log {logFile}: {error}"
    try
      let port ← waitForPort directory logFile child (schemeUrlPrefix "tls") 1500
      action { port, log, stop, abruptStop := stop }
    finally
      stop

/-- Sign one client-authentication leaf with the given authority. -/
private def makeClientLeaf (directory : System.FilePath) (stem : String)
    (authority : Authority) (cn : String) :
    IO (System.FilePath × System.FilePath) := do
  let key := directory / s!"{stem}.key"
  let request := directory / s!"{stem}.csr"
  let certificate := directory / s!"{stem}.pem"
  let extensions := directory / s!"{stem}.ext"
  IO.FS.writeFile extensions <|
    "basicConstraints=critical,CA:FALSE\n" ++
    "keyUsage=critical,digitalSignature,keyEncipherment\n" ++
    "extendedKeyUsage=clientAuth\n"
  runTool "openssl" #["req", "-new", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", key.toString, "-out", request.toString, "-subj", s!"/CN={cn}"]
  runTool "openssl" #["x509", "-req", "-in", request.toString,
    "-CA", authority.certificate.toString, "-CAkey", authority.key.toString,
    "-CAserial", (directory / s!"{stem}.srl").toString, "-CAcreateserial",
    "-days", "2", "-sha256", "-out", certificate.toString,
    "-extfile", extensions.toString]
  return (certificate, key)

private partial def c25Poll {α : Type} (clock : Runtime.Clock) (fuel : Nat)
    (probe : IO (Option α)) : Task.EAsync IO.Error (Option α) := do
  match ← liftIOAsync probe with
  | some value => pure (some value)
  | none =>
    if fuel == 0 then pure none
    else do
      sleepMs clock 10
      c25Poll clock (fuel - 1) probe

/-- Whether a start result is a TLS-stage connect refusal with exactly `text`. -/
private def c25TlsConnectExact (text : String)
    (result : Except Nats.Transport.LeanIn.ConnectionError Unit) : Bool :=
  match result with
  | .error (.tls (.connect message)) => message == text
  | _ => false

/-- The accepted-route relations: the start/publish/flush succeeded, the broker
completed TLS before parsing `CONNECT` on the same connection, and the same
connection carried the publication and the sent `PONG`. -/
private def c25AcceptedRelations (tagPrefix : String) (attempt : ControlAttempt)
    (rows : List TraceRow) : List Relation :=
  let connectRow := rows.find? TraceRow.connect
  let cid := match connectRow with | some row => row.cid | none => 0
  let bound := rowsOf rows cid
  let handshakeIndex := firstIndexOf bound TraceRow.tlsComplete
  let connectIndex := firstIndexOf bound TraceRow.connect
  let handshakeFirst := match handshakeIndex, connectIndex with
    | some handshake, some connect => decide (handshake < connect)
    | _, _ => false
  let pubOk := bound.any (fun row => match row.publication with
    | some (subject, size) =>
        subject == "l3.control.publish" && size == "control".toUTF8.size
    | none => false)
  let pongOk := bound.any TraceRow.pongSent
  [ { name := s!"{tagPrefix}-accepted", holds := attempt.succeeded,
      detail := renderControl attempt },
    { name := s!"{tagPrefix}-handshake-before-connect", holds := handshakeFirst,
      detail := s!"on accepted connection {cid} the broker completed TLS at index \
{handshakeIndex} and parsed CONNECT at index {connectIndex}" },
    { name := s!"{tagPrefix}-publish-flush", holds := pubOk && pongOk,
      detail := s!"on accepted connection {cid} the broker parsed the caller's PUB and \
sent the PONG: PUB={pubOk}, PONG={pongOk}" } ]

private def c25MtlsPart (broker : Broker) (ca : Authority)
    (clientCert clientKey : System.FilePath) : IO (List Relation) := do
  let absent ← runClient "C25 absent" fun executor => attempt executor
    { endpoint := .tls "127.0.0.1" broker.port { caFile := some ca.certificate } 65536,
      connectTimeoutMs := 5000 }
  match absent with
  | .error error => throw (IO.userError s!"C25 absent: {error}")
  | .ok absentResult => do
    let rowsBefore ← traceRows <$> broker.log
    let noConnectBefore := !rowsBefore.any TraceRow.connect
    let noPongBefore := !rowsBefore.any TraceRow.pongSent
    let absentTyped := match absentResult with
      | .error _ => true
      | .ok () => false
    let accepted ← runClient "C25 mtls" fun executor => startFlushAttempt executor
      { endpoint := .tls "127.0.0.1" broker.port
          { caFile := some ca.certificate, clientCertFile := some clientCert,
            clientKeyFile := some clientKey } 65536,
        connectTimeoutMs := 5000 }
    match accepted with
    | .error error => throw (IO.userError s!"C25 mtls: {error}")
    | .ok acceptedAttempt => do
      let rows ← pollTrace broker (fun rows => rows.any TraceRow.connect) 3000
      let connectRows := rows.filter TraceRow.connect
      pure ([
        { name := "c25-mtls-absent-refused", holds := absentTyped,
          detail := s!"the endpoint without a client certificate returned \
{renderAttempt absentResult}; expected a typed start failure, not a live connection" },
        { name := "c25-mtls-absent-no-exchange",
          holds := noConnectBefore && noPongBefore,
          detail := s!"before the accepted call the broker trace carried no CONNECT = \
{noConnectBefore} and no sent PONG = {noPongBefore}" },
        { name := "c25-mtls-only-accepted-connect",
          holds := noConnectBefore && connectRows.length == 1,
          detail := s!"before the accepted call the broker trace carried no CONNECT = \
{noConnectBefore}; after it carried {connectRows.length} CONNECT row(s)" }]
        ++ c25AcceptedRelations "c25-mtls" acceptedAttempt rows)

private def c25NamePart (broker : Broker) (ca : Authority) : IO (List Relation) := do
  let mismatch ← runClient "C25 name mismatch" fun executor => attempt executor
    { endpoint := .tls "127.0.0.1" broker.port { caFile := some ca.certificate } 65536,
      connectTimeoutMs := 5000 }
  match mismatch with
  | .error error => throw (IO.userError s!"C25 name mismatch: {error}")
  | .ok mismatchResult => do
    let rowsBefore ← traceRows <$> broker.log
    let noConnectBefore := !rowsBefore.any TraceRow.connect
    let accepted ← runClient "C25 name override" fun executor => startFlushAttempt executor
      { endpoint := .tls "127.0.0.1" broker.port
          { caFile := some ca.certificate, serverName := some "nats.test.invalid" } 65536,
        connectTimeoutMs := 5000 }
    match accepted with
    | .error error => throw (IO.userError s!"C25 name override: {error}")
    | .ok acceptedAttempt => do
      let rows ← pollTrace broker (fun rows => rows.any TraceRow.connect) 3000
      let connectRows := rows.filter TraceRow.connect
      pure ([
        { name := "c25-server-name-mismatch-refused",
          holds := c25TlsConnectExact nameRefusalText mismatchResult,
          detail := s!"the endpoint without an override returned \
{renderAttempt mismatchResult}; expected Error.tls (.connect {repr nameRefusalText})" },
        { name := "c25-server-name-only-accepted-connect",
          holds := noConnectBefore && connectRows.length == 1,
          detail := s!"before the accepted call the broker trace carried no CONNECT = \
{noConnectBefore}; after it carried {connectRows.length} CONNECT row(s)" }]
        ++ c25AcceptedRelations "c25-server-name" acceptedAttempt rows)

private def c25TrustedPart (broker : Broker) (ca otherCa : Authority) :
    IO (List Relation) := do
  let untrusted ← runClient "C25 untrusted" fun executor => attempt executor
    { endpoint := .tls "127.0.0.1" broker.port
        { caFile := some otherCa.certificate, insecureSkipVerify := false } 65536,
      connectTimeoutMs := 5000 }
  match untrusted with
  | .error error => throw (IO.userError s!"C25 untrusted: {error}")
  | .ok untrustedResult => do
    let rowsBefore ← traceRows <$> broker.log
    let noConnectBefore := !rowsBefore.any TraceRow.connect
    let accepted ← runClient "C25 trusted" fun executor => startFlushAttempt executor
      { endpoint := .tls "127.0.0.1" broker.port
          { caFile := some ca.certificate, insecureSkipVerify := false } 65536,
        connectTimeoutMs := 5000 }
    match accepted with
    | .error error => throw (IO.userError s!"C25 trusted: {error}")
    | .ok acceptedAttempt => do
      let rows ← pollTrace broker (fun rows => rows.any TraceRow.connect) 3000
      let connectRows := rows.filter TraceRow.connect
      pure ([
        { name := "c25-untrusted-chain-refused",
          holds := c25TlsConnectExact chainRefusalText untrustedResult,
          detail := s!"the unrelated trust anchor returned {renderAttempt untrustedResult}; \
expected Error.tls (.connect {repr chainRefusalText})" },
        { name := "c25-default-false-accepted", holds := acceptedAttempt.succeeded,
          detail := s!"the trusted endpoint with insecureSkipVerify := false: \
{renderControl acceptedAttempt}" },
        { name := "c25-custom-root-only-accepted-connect",
          holds := noConnectBefore && connectRows.length == 1,
          detail := s!"before the accepted call the broker trace carried no CONNECT = \
{noConnectBefore}; after it carried {connectRows.length} CONNECT row(s)" }]
        ++ c25AcceptedRelations "c25-custom-root" acceptedAttempt rows)

private def c25InsecureBody {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : NatsTransportLeanInTest.ClientPeers.TlsTailPeer) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let result ← captureClient (Nats.Transport.LeanIn.Connection.startOn executor
    { endpoint := .tls "127.0.0.1" peer.port { insecureSkipVerify := true } 65536,
      connectTimeoutMs := 5000 })
  match result with
  | .ok connection => do
      let _ ← captureClient (Nats.Transport.LeanIn.Connection.close connection)
      pure ()
  | .error _ => pure ()
  sleepMs clock 100
  let accepts ← liftIOAsync peer.acceptedCount
  let controlResult ← attempt executor
    { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 1000 }
  let controlAccepted ← c25Poll clock 200 (do
    let count ← peer.acceptedCount
    if count >= 1 then pure (some count) else pure none)
  let typed := match result with
    | .error (.tls .insecureSkipVerify) => true
    | _ => false
  let messageOk := match result with
    | .error error => error.message == c25InsecureText
    | .ok _ => false
  let detail := match result with
    | .error error =>
        s!"the public Connection.startOn returned {renderAttempt (.error error)}"
    | .ok _ => "the public Connection.startOn returned an established connection"
  pure [
    { name := "c25-insecure-refused", holds := typed, detail := detail },
    { name := "c25-insecure-message", holds := messageOk,
      detail := s!"the public Connection.startOn message equals \
{repr c25InsecureText} = {messageOk}" },
    { name := "c25-insecure-zero-accepts", holds := accepts == 0 && typed,
      detail := s!"the counting listener recorded {accepts} accepted connection(s) after \
the insecure call returned" },
    { name := "c25-counting-listener-control", holds := controlAccepted.isSome,
      detail := s!"after one public TCP connection the counting listener recorded \
{repr controlAccepted}; control start result {renderAttempt controlResult}" } ]

private def c25InsecurePart : IO (List Relation) := do
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  match ← runOnOwnerLoop "C25 insecure" executor
      NatsTransportLeanInTest.ClientPeers.TlsTailPeer.start
      (fun executor peer => c25InsecureBody executor peer) with
  | (_, .error error) => throw (IO.userError s!"C25 insecure: {error}")
  | (_, .ok relations) => pure relations

private def scenarioC25 : IO (List Relation) := do
  IO.FS.withTempDir fun directory => do
    let ca ← makeAuthority directory "ca"
    let other ← makeAuthority directory "other-ca"
    let clientCa ← makeAuthority directory "client-ca"
    let (serverCert, serverKey) ← makeLeaf directory "server" ca "IP:127.0.0.1"
    let (nameCert, nameKey) ← makeLeaf directory "name-server" ca "DNS:nats.test.invalid"
    let (clientCert, clientKey) ← makeClientLeaf directory "client" clientCa "c25-client"
    let mtlsTls := c25TlsBlockFields serverCert serverKey
      ("  ca_file: \"" ++ clientCa.certificate.toString ++ "\"\n  verify: true\n")
    let nameTls := c25TlsBlockFields nameCert nameKey ""
    let trustedTls := c25TlsBlockFields serverCert serverKey ""
    withConfiguredTlsBrokerC mtlsTls fun mtlsBroker =>
      withConfiguredTlsBrokerC nameTls fun nameBroker =>
        withConfiguredTlsBrokerC trustedTls fun trustedBroker => do
          let mtls ← c25MtlsPart mtlsBroker ca clientCert clientKey
          let name ← c25NamePart nameBroker ca
          let trusted ← c25TrustedPart trustedBroker ca other
          let insecure ← c25InsecurePart
          pure (mtls ++ name ++ trusted ++ insecure)

/-- The `client-tls-config` selector: C25 public client TLS configuration over
direct TLS. -/
private def runClientTlsConfig : IO UInt32 := do
  unless ← checkBrokerVersion do return 2
  let failedRef ← IO.mkRef false
  try
    step failedRef scenarioC25
    finishAccumulated "client-tls-config" failedRef
  catch error =>
    setupFailure s!"client-tls-config: {error}"

/-! ## `C26` — public client TLS configuration over secure WebSocket

`C26` drives the public `Connection.startOn` boundary over `wss://` with the
client TLS configuration fields: a client certificate and key for mTLS, a
server-name override, the refused insecure-skip-verify and pair-only
configurations before any dial, and the preserved custom-root control. Every
authority and leaf is generated into the run's temporary directory by the
pinned OpenSSL; brokers listen on loopback only and are stopped before the
scenario returns. -/

/-- A loopback WebSocket TLS listener block carrying extra listener fields. -/
private def c26WssTlsBlockFields (certFile keyFile : System.FilePath)
    (fields : String) : String :=
  "websocket {\n  host: \"127.0.0.1\"\n  port: -1\n  tls {\n    cert_file: \"" ++
    certFile.toString ++ "\"\n    key_file: \"" ++ keyFile.toString ++ "\"\n" ++
    fields ++ "  }\n}\n"

/-- Run `action` against a freshly started loopback WSS broker with the given
TLS listener block, stopping the server on every exit. -/
private def withConfiguredWssBrokerC {α : Type} (wssConfig : String)
    (action : Broker → IO α) : IO α :=
  IO.FS.withTempDir fun directory => do
    let logFile := directory / "nats.log"
    let configPath := directory / "nats.conf"
    IO.FS.writeFile configPath
      ("host: \"127.0.0.1\"\nport: -1\ndebug: true\ntrace: true\n" ++
        "log_file: \"" ++ logFile.toString ++ "\"\n" ++ wssConfig)
    let child ← IO.Process.spawn
      { cmd := "nats-server"
        args := #["-c", toString configPath, "--ports_file_dir", toString directory]
        stdout := .null
        stderr := .null }
    let stopped ← IO.mkRef false
    let stop : IO Unit := do
      if ← stopped.get then return ()
      stopped.set true
      match ← child.tryWait with
      | some _ => pure ()
      | none => do
        child.kill
        unless ← brokerAwaitExit child 40 do
          let _ ← IO.Process.output { cmd := "kill", args := #["-9", toString child.pid] }
          unless ← brokerAwaitExit child 100 do
            throw <| IO.userError s!"the broker (pid {child.pid}) did not exit within 5 s of a \
forced kill and may still be running"
    let log : IO String := do
      try
        IO.FS.readFile logFile
      catch error =>
        match error with
        | .noFileOrDirectory .. => pure ""
        | _ => throw <| IO.userError s!"cannot read the broker log {logFile}: {error}"
    try
      let port ← waitForPort directory logFile child (schemeUrlPrefix "wss") 1500
      action { port, log, stop, abruptStop := stop }
    finally
      stop

/-- Whether a broker trace row records the accepted WebSocket connection. -/
private def TraceRow.c26ConnectionCreated (row : TraceRow) : Bool :=
  row.text.startsWith "Client connection created"

/-- Whether the broker log records its secure WebSocket listener line for the
endpoint port the caller used. -/
private def c26WssListenerLogged (broker : Broker) : IO Bool := do
  let raw ← broker.log
  let line := s!"Listening for websocket clients on wss://127.0.0.1:{broker.port}"
  pure ((raw.splitOn "\n").any (fun entry => (entry.splitOn line).length > 1))

/-- The exact wording for a client certificate/key pair with only one side. -/
private def c26PairText : String :=
  "the TLS client certificate and private key must be supplied together"

/-- The accepted WSS control's relations: the start/publish/flush succeeded,
the broker logged its wss listener and created the WebSocket connection before
the parsed `CONNECT` on the same accepted connection, and the same connection
carried the publication and the sent `PONG`. -/
private def c26AcceptedRelations (tagPrefix : String) (attempt : ControlAttempt)
    (rows : List TraceRow) (listenerOk : Bool) : List Relation :=
  let connectRow := rows.find? TraceRow.connect
  let cid := match connectRow with | some row => row.cid | none => 0
  let bound := rowsOf rows cid
  let createdIndex := firstIndexOf bound TraceRow.c26ConnectionCreated
  let connectIndex := firstIndexOf bound TraceRow.connect
  let createdFirst := match createdIndex, connectIndex with
    | some created, some connect => decide (created < connect)
    | _, _ => false
  let pubOk := bound.any (fun row => match row.publication with
    | some (subject, size) =>
        subject == "l3.control.publish" && size == "control".toUTF8.size
    | none => false)
  let pongOk := bound.any TraceRow.pongSent
  [ { name := s!"{tagPrefix}-accepted", holds := attempt.succeeded,
      detail := renderControl attempt },
    { name := s!"{tagPrefix}-wss-trace",
      holds := listenerOk && createdFirst,
      detail := s!"the broker logged its wss listener = {listenerOk}; on accepted \
connection {cid} it created the WebSocket connection at index {createdIndex} and parsed CONNECT \
at index {connectIndex}" },
    { name := s!"{tagPrefix}-publish-flush", holds := pubOk && pongOk,
      detail := s!"on accepted connection {cid} the broker parsed the caller's PUB and \
sent the PONG: PUB={pubOk}, PONG={pongOk}" } ]

private def c26MtlsPart (broker : Broker) (ca : Authority)
    (clientCert clientKey : System.FilePath) : IO (List Relation) := do
  let absent ← runClient "C26 absent" fun executor => attempt executor
    { endpoint := .wss "127.0.0.1" broker.port { caFile := some ca.certificate },
      connectTimeoutMs := 5000 }
  match absent with
  | .error error => throw (IO.userError s!"C26 absent: {error}")
  | .ok absentResult => do
    IO.sleep 150
    let rowsBefore ← traceRows <$> broker.log
    let noConnectBefore := !rowsBefore.any TraceRow.connect
    let noPongBefore := !rowsBefore.any TraceRow.pongSent
    let absentTyped := match absentResult with
      | .error _ => true
      | .ok () => false
    let accepted ← runClient "C26 mtls" fun executor => startFlushAttempt executor
      { endpoint := .wss "127.0.0.1" broker.port
          { caFile := some ca.certificate, clientCertFile := some clientCert,
            clientKeyFile := some clientKey },
        connectTimeoutMs := 5000 }
    match accepted with
    | .error error => throw (IO.userError s!"C26 mtls: {error}")
    | .ok acceptedAttempt => do
      let rows ← pollTrace broker (fun rows => rows.any TraceRow.connect) 3000
      let connectRows := rows.filter TraceRow.connect
      let listenerOk ← c26WssListenerLogged broker
      pure ([
        { name := "c26-mtls-absent-refused", holds := absentTyped,
          detail := s!"the endpoint without a client certificate returned \
{renderAttempt absentResult}; expected a typed start failure, not a live connection" },
        { name := "c26-mtls-absent-no-exchange",
          holds := noConnectBefore && noPongBefore,
          detail := s!"before the accepted call the broker trace carried no CONNECT = \
{noConnectBefore} and no sent PONG = {noPongBefore}" },
        { name := "c26-mtls-only-accepted-connect",
          holds := noConnectBefore && connectRows.length == 1,
          detail := s!"before the accepted call the broker trace carried no CONNECT = \
{noConnectBefore}; after it carried {connectRows.length} CONNECT row(s)" }]
        ++ c26AcceptedRelations "c26-mtls" acceptedAttempt rows listenerOk)

private def c26NamePart (broker : Broker) (ca : Authority) : IO (List Relation) := do
  let mismatch ← runClient "C26 name mismatch" fun executor => attempt executor
    { endpoint := .wss "127.0.0.1" broker.port { caFile := some ca.certificate },
      connectTimeoutMs := 5000 }
  match mismatch with
  | .error error => throw (IO.userError s!"C26 name mismatch: {error}")
  | .ok mismatchResult => do
    IO.sleep 150
    let rowsBefore ← traceRows <$> broker.log
    let noConnectBefore := !rowsBefore.any TraceRow.connect
    let accepted ← runClient "C26 name override" fun executor => startFlushAttempt executor
      { endpoint := .wss "127.0.0.1" broker.port
          { caFile := some ca.certificate, serverName := some "nats.test.invalid" },
        connectTimeoutMs := 5000 }
    match accepted with
    | .error error => throw (IO.userError s!"C26 name override: {error}")
    | .ok acceptedAttempt => do
      let rows ← pollTrace broker (fun rows => rows.any TraceRow.connect) 3000
      let connectRows := rows.filter TraceRow.connect
      let listenerOk ← c26WssListenerLogged broker
      pure ([
        { name := "c26-server-name-mismatch-refused",
          holds := c25TlsConnectExact nameRefusalText mismatchResult,
          detail := s!"the endpoint without an override returned \
{renderAttempt mismatchResult}; expected Error.tls (.connect {repr nameRefusalText})" },
        { name := "c26-server-name-only-accepted-connect",
          holds := noConnectBefore && connectRows.length == 1,
          detail := s!"before the accepted call the broker trace carried no CONNECT = \
{noConnectBefore}; after it carried {connectRows.length} CONNECT row(s)" }]
        ++ c26AcceptedRelations "c26-server-name" acceptedAttempt rows listenerOk)

private def c26TrustedPart (broker : Broker) (ca : Authority) :
    IO (List Relation) := do
  let accepted ← runClient "C26 custom root" fun executor => startFlushAttempt executor
    { endpoint := .wss "127.0.0.1" broker.port
        { caFile := some ca.certificate, insecureSkipVerify := false },
      connectTimeoutMs := 5000 }
  match accepted with
  | .error error => throw (IO.userError s!"C26 custom root: {error}")
  | .ok acceptedAttempt => do
    let rows ← pollTrace broker (fun rows => rows.any TraceRow.connect) 3000
    let listenerOk ← c26WssListenerLogged broker
    pure (c26AcceptedRelations "c26-custom-root" acceptedAttempt rows listenerOk)

private def c26PreflightBody {cap : Nat} (executor : Sched.Executor LeanIn.Task.Item cap)
    (peer : NatsTransportLeanInTest.ClientPeers.TlsTailPeer)
    (someCert someKey : System.FilePath) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let insecureResult ← captureClient (Nats.Transport.LeanIn.Connection.startOn executor
    { endpoint := .wss "127.0.0.1" peer.port { insecureSkipVerify := true },
      connectTimeoutMs := 5000 })
  match insecureResult with
  | .ok connection => do
      let _ ← captureClient (Nats.Transport.LeanIn.Connection.close connection)
      pure ()
  | .error _ => pure ()
  let pairCertResult ← captureClient (Nats.Transport.LeanIn.Connection.startOn executor
    { endpoint := .wss "127.0.0.1" peer.port { clientCertFile := some someCert },
      connectTimeoutMs := 5000 })
  match pairCertResult with
  | .ok connection => do
      let _ ← captureClient (Nats.Transport.LeanIn.Connection.close connection)
      pure ()
  | .error _ => pure ()
  let pairKeyResult ← captureClient (Nats.Transport.LeanIn.Connection.startOn executor
    { endpoint := .wss "127.0.0.1" peer.port { clientKeyFile := some someKey },
      connectTimeoutMs := 5000 })
  match pairKeyResult with
  | .ok connection => do
      let _ ← captureClient (Nats.Transport.LeanIn.Connection.close connection)
      pure ()
  | .error _ => pure ()
  sleepMs clock 100
  let accepts ← liftIOAsync peer.acceptedCount
  let controlResult ← attempt executor
    { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 1000 }
  let controlAccepted ← c25Poll clock 200 (do
    let count ← peer.acceptedCount
    if count >= 1 then pure (some count) else pure none)
  let insecureTyped := match insecureResult with
    | .error (.tls .insecureSkipVerify) => true
    | _ => false
  let insecureMessageOk := match insecureResult with
    | .error error => error.message == c25InsecureText
    | .ok _ => false
  let pairCertTyped := match pairCertResult with
    | .error (.tls .clientIdentityPair) => true
    | _ => false
  let pairKeyTyped := match pairKeyResult with
    | .error (.tls .clientIdentityPair) => true
    | _ => false
  let pairMessageOk :=
    (match pairCertResult with
      | .error error => error.message == c26PairText
      | .ok _ => false) &&
    (match pairKeyResult with
      | .error error => error.message == c26PairText
      | .ok _ => false)
  let detailOf : Except Nats.Transport.LeanIn.ConnectionError
      Nats.Transport.LeanIn.Connection → String :=
    fun result => match result with
      | .error error => renderAttempt (.error error)
      | .ok _ => "the public Connection.startOn returned an established connection"
  pure [
    { name := "c26-insecure-refused", holds := insecureTyped,
      detail := detailOf insecureResult },
    { name := "c26-insecure-message", holds := insecureMessageOk,
      detail := s!"the public Connection.startOn message equals \
{repr c25InsecureText} = {insecureMessageOk}" },
    { name := "c26-pair-cert-refused", holds := pairCertTyped,
      detail := detailOf pairCertResult },
    { name := "c26-pair-key-refused", holds := pairKeyTyped,
      detail := detailOf pairKeyResult },
    { name := "c26-pair-message", holds := pairMessageOk,
      detail := s!"the pair-only starts carry the exact pair wording {repr c26PairText} = \
{pairMessageOk}" },
    { name := "c26-preflight-zero-accepts",
      holds := accepts == 0 && insecureTyped && pairCertTyped && pairKeyTyped,
      detail := s!"the counting listener recorded {accepts} accepted connection(s) after \
the insecure and pair-only calls returned; typed results = \
{insecureTyped && pairCertTyped && pairKeyTyped}" },
    { name := "c26-counting-listener-control", holds := controlAccepted.isSome,
      detail := s!"after one public TCP connection the counting listener recorded \
{repr controlAccepted}; control start result {renderAttempt controlResult}" } ]

private def c26PreflightPart (someCert someKey : System.FilePath) :
    IO (List Relation) := do
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  match ← runOnOwnerLoop "C26 preflight" executor
      NatsTransportLeanInTest.ClientPeers.TlsTailPeer.start
      (fun executor peer => c26PreflightBody executor peer someCert someKey) with
  | (_, .error error) => throw (IO.userError s!"C26 preflight: {error}")
  | (_, .ok relations) => pure relations

private def scenarioC26 : IO (List Relation) := do
  IO.FS.withTempDir fun directory => do
    let ca ← makeAuthority directory "ca"
    let clientCa ← makeAuthority directory "client-ca"
    let (serverCert, serverKey) ← makeLeaf directory "server" ca "IP:127.0.0.1"
    let (nameCert, nameKey) ← makeLeaf directory "name-server" ca "DNS:nats.test.invalid"
    let (clientCert, clientKey) ← makeClientLeaf directory "client" clientCa "c26-client"
    let mtlsTls := c26WssTlsBlockFields serverCert serverKey
      ("    ca_file: \"" ++ clientCa.certificate.toString ++ "\"\n    verify: true\n")
    withConfiguredWssBrokerC mtlsTls fun mtlsBroker =>
      withBroker "wss" nameCert nameKey fun nameBroker =>
        withBroker "wss" serverCert serverKey fun trustedBroker => do
          let mtls ← c26MtlsPart mtlsBroker ca clientCert clientKey
          let name ← c26NamePart nameBroker ca
          let trusted ← c26TrustedPart trustedBroker ca
          let preflight ← c26PreflightPart clientCert clientKey
          pure (mtls ++ name ++ trusted ++ preflight)

/-- The `client-wss-config` selector: C26 public client TLS configuration over
secure WebSocket. -/
private def runClientWssConfig : IO UInt32 := do
  unless ← checkBrokerVersion do return 2
  let failedRef ← IO.mkRef false
  try
    step failedRef scenarioC26
    finishAccumulated "client-wss-config" failedRef
  catch error =>
    setupFailure s!"client-wss-config: {error}"

/-! ## `C24` — the public client states its attached carrier's TLS facts

`C24` starts one public `Connection.startOn` per route — direct TLS, secure
WebSocket, both with and without a server-name override, plaintext TCP and
plaintext WebSocket — reads the public lane-free `Connection.tlsFacts?` while
the carrier is attached, closes the connection, and reads the accessor again
after the terminal end. Every authority and leaf is generated into the run's
temporary directory by the pinned OpenSSL; brokers listen on loopback only and
are stopped before the scenario returns. -/

/-- One route's facts observation: after `Connection.startOn` returns, read
`Connection.tlsFacts?`, close, and read it again; bind the secure routes' broker
trace to an accepted connection. -/
private def c24RouteBody {cap : Nat} (tag : String)
    (executor : Sched.Executor LeanIn.Task.Item cap)
    (config : Nats.Transport.LeanIn.Connection.Config)
    (expected : Option Nats.Transport.LeanIn.Tls.Facts)
    (broker? : Option Broker) (requireTls : Bool) :
    Task.EAsync IO.Error (List Relation) := do
  match ← captureClient (startSession executor config) with
  | .error error =>
      pure [
        { name := s!"{tag}-facts", holds := false,
          detail := s!"the public Connection.startOn returned {renderAttempt (.error error)}; \
no connection value existed to read Connection.tlsFacts?" },
        { name := s!"{tag}-after-close-none", holds := false,
          detail := "no connection value existed to close or read facts after close" } ]
  | .ok session => do
      let attached ← liftIOAsync
        (Nats.Transport.LeanIn.Connection.tlsFacts? session.connection)
      let closeResult ← captureClient
        (Nats.Transport.LeanIn.Connection.close session.connection)
      let afterClose ← liftIOAsync
        (Nats.Transport.LeanIn.Connection.tlsFacts? session.connection)
      let closeText := match closeResult with
        | .ok () => "the close succeeded"
        | .error error => s!"the close failed: {error.message}"
      let traceRelations ← match broker? with
        | none => pure []
        | some broker => do
          let rows ← liftIOAsync (pollTrace broker
            (fun rows => rows.any TraceRow.connect &&
              (!requireTls || rows.any TraceRow.tlsComplete)) 3000)
          let connectOk := rows.any TraceRow.connect
          let handshakeOk := rows.any TraceRow.tlsComplete
          pure [ { name := s!"{tag}-broker-accepted",
                   holds := connectOk && (!requireTls || handshakeOk),
                   detail := s!"the broker trace carried parsed CONNECT = {connectOk} and \
completed TLS handshake = {handshakeOk} for the route (TLS handshake required = \
{requireTls})" } ]
      pure ([
        { name := s!"{tag}-facts", holds := attached == expected,
          detail := s!"the public Connection.tlsFacts? after start returned {repr attached}; \
expected {repr expected}" },
        { name := s!"{tag}-after-close-none", holds := closeResult.isOk && afterClose == none,
          detail := s!"after Connection.close ({closeText}) the public \
Connection.tlsFacts? returned {repr afterClose}; expected none" } ] ++ traceRelations)

private def c24SecureRoute (tag scheme : String) (certFile keyFile : System.FilePath)
    (configOf : UInt16 → Nats.Transport.LeanIn.Connection.Config)
    (expected : Option Nats.Transport.LeanIn.Tls.Facts) (requireTls : Bool) :
    IO (List Relation) := do
  withBroker scheme certFile keyFile fun broker => do
    match ← runClient tag fun executor =>
        c24RouteBody tag executor (configOf broker.port) expected (some broker) requireTls with
    | .error error => throw (IO.userError s!"{tag}: {error}")
    | .ok relations => pure relations

private def c24PlainRoute (tag scheme : String)
    (configOf : UInt16 → Nats.Transport.LeanIn.Connection.Config) :
    IO (List Relation) := do
  withBroker scheme "" "" fun broker => do
    match ← runClient tag fun executor =>
        c24RouteBody tag executor (configOf broker.port) none none false with
    | .error error => throw (IO.userError s!"{tag}: {error}")
    | .ok relations => pure relations

private def c24Config (endpoint : Nats.Transport.LeanIn.Endpoint) :
    Nats.Transport.LeanIn.Connection.Config :=
  { endpoint := endpoint, connectTimeoutMs := 5000 }

private def scenarioConnectionTlsFacts : IO (List Relation) := do
  IO.FS.withTempDir fun directory => do
    let ca ← makeAuthority directory "ca"
    let other ← makeAuthority directory "other-ca"
    let (serverCert, serverKey) ← makeLeaf directory "server" ca "IP:127.0.0.1"
    let (nameCert, nameKey) ← makeLeaf directory "name-server" ca "DNS:nats.test.invalid"
    let defaultFacts : Option Nats.Transport.LeanIn.Tls.Facts :=
      some { serverName := "127.0.0.1", verified := true }
    let overrideFacts : Option Nats.Transport.LeanIn.Tls.Facts :=
      some { serverName := "nats.test.invalid", verified := true }
    let tlsRels ← c24SecureRoute "c24-tls" "tls" serverCert serverKey
      (fun port => c24Config (.tls "127.0.0.1" port
        { caFile := some ca.certificate } 65536)) defaultFacts true
    let wssRels ← c24SecureRoute "c24-wss" "wss" serverCert serverKey
      (fun port => c24Config (.wss "127.0.0.1" port
        { caFile := some ca.certificate })) defaultFacts false
    let tlsNameRels ← c24SecureRoute "c24-tls-override" "tls" nameCert nameKey
      (fun port => c24Config (.tls "127.0.0.1" port
        { caFile := some ca.certificate, serverName := some "nats.test.invalid" } 65536))
      overrideFacts true
    let wssNameRels ← c24SecureRoute "c24-wss-override" "wss" nameCert nameKey
      (fun port => c24Config (.wss "127.0.0.1" port
        { caFile := some ca.certificate, serverName := some "nats.test.invalid" }))
      overrideFacts false
    let tcpRels ← c24PlainRoute "c24-tcp" "tcp"
      (fun port => c24Config (.tcp "127.0.0.1" port 65536))
    let wsRels ← c24PlainRoute "c24-ws" "ws"
      (fun port => c24Config (.ws "127.0.0.1" port))
    withBroker "tls" serverCert serverKey fun broker => do
      let failed? ← runClient "c24-failed-start" fun executor => do
        match ← captureClient (Nats.Transport.LeanIn.Connection.startOn executor
            { endpoint := .tls "127.0.0.1" broker.port
                { caFile := some other.certificate } 65536,
              connectTimeoutMs := 5000 }) with
        | .ok connection => do
            let _ ← captureClient (Nats.Transport.LeanIn.Connection.close connection)
            pure [ { name := "c24-failed-start-no-connection", holds := false,
                     detail := "the public Connection.startOn returned a connection for an \
unrelated trust anchor" } ]
        | .error error =>
            let holds := match error with
              | .tls (.connect message) => message == chainRefusalText
              | _ => false
            pure [ { name := "c24-failed-start-no-connection", holds := holds,
                     detail := s!"the public Connection.startOn returned \
{renderAttempt (.error error)}; expected Error.tls (.connect {repr chainRefusalText}) with no \
connection value" } ]
      let failedRels ← match failed? with
        | .error error => throw (IO.userError s!"c24-failed-start: {error}")
        | .ok relations => pure relations
      pure (tlsRels ++ wssRels ++ tlsNameRels ++ wssNameRels ++ tcpRels ++ wsRels ++
        failedRels)

/-- The `connection-tls-facts` selector: C24 public client TLS facts. -/
private def runConnectionTlsFacts : IO UInt32 := do
  unless ← checkBrokerVersion do return 2
  let failedRef ← IO.mkRef false
  try
    step failedRef scenarioConnectionTlsFacts
    finishAccumulated "connection-tls-facts" failedRef
  catch error =>
    setupFailure s!"connection-tls-facts: {error}"

/-! ## `C23` — a plain `tcp://` connection to a `tls_required` broker is refused

`C23` drives public `Connection.startOn` with a plain `Endpoint.tcp` against a
real loopback `nats-server` 2.15.3 direct-TLS listener and audits the broker's
debug/trace log: the start returns `ConnectionError.handshake .tlsRequired` with
its exact message while the accepted plaintext connection carries no parsed
`CONNECT` or `PONG` and no completed TLS handshake; a direct-TLS control `start`
on the same broker and listener succeeds with the handshake before `CONNECT`.
The refusal path is preserved from the core, not changed by this package. -/

/-- The exact wording a `tls_required` greeting produces on a plaintext carrier. -/
private def c23MessageText : String :=
  "the server requires TLS, but the endpoint did not establish it"

private def scenarioTlsRequired : IO (List Relation) := do
  IO.FS.withTempDir fun directory => do
    let ca ← makeAuthority directory "ca"
    let (serverCert, serverKey) ← makeLeaf directory "server" ca "IP:127.0.0.1"
    withBroker "tls" serverCert serverKey fun broker => do
      let plain? ← runClient "tls-required plain" fun executor => do
        match ← captureClient (Nats.Transport.LeanIn.Connection.startOn executor
            { endpoint := .tcp "127.0.0.1" broker.port 65536,
              connectTimeoutMs := 5000, allowReconnect := false }) with
        | .ok connection => do
            let _ ← captureClient (Nats.Transport.LeanIn.Connection.close connection)
            pure (.ok () : Except Nats.Transport.LeanIn.ConnectionError Unit)
        | .error error =>
            pure (.error error : Except Nats.Transport.LeanIn.ConnectionError Unit)
      let plainResult ← match plain? with
        | .error error => throw (IO.userError s!"tls-required plain: {error}")
        | .ok result => pure result
      let rowsBefore ← pollTrace broker
        (fun rows => rows.any TraceRow.c26ConnectionCreated) 3000
      let createdRows := rowsBefore.filter TraceRow.c26ConnectionCreated
      let plainCid := match createdRows with
        | row :: _ => some row.cid
        | [] => none
      let plainBound := match plainCid with
        | some cid => rowsOf rowsBefore cid
        | none => []
      let plainCreated := plainCid.isSome && !plainBound.isEmpty
      let plainHasConnect := plainBound.any TraceRow.connect
      let plainHasPong := plainBound.any TraceRow.pongSent
      let plainHasTls := plainBound.any TraceRow.tlsComplete
      let typed := match plainResult with
        | .error (.handshake .tlsRequired) => true
        | _ => false
      let messageOk := match plainResult with
        | .error error => error.message == c23MessageText
        | .ok () => false
      let refusalDetail := match plainResult with
        | .error error =>
            s!"the public Connection.startOn returned {renderAttempt (.error error)}"
        | .ok () =>
            "the public Connection.startOn returned a live connection for a tls_required broker"
      let control? ← runClient "tls-required control" fun executor =>
        startFlushAttempt executor
          { endpoint := .tls "127.0.0.1" broker.port
              { caFile := some ca.certificate } 65536,
            connectTimeoutMs := 5000 }
      let control ← match control? with
        | .error error => throw (IO.userError s!"tls-required control: {error}")
        | .ok attempt => pure attempt
      let rowsAfter ← pollTrace broker (fun rows =>
        (rows.filter TraceRow.connect).any (fun row =>
          match plainCid with
          | some plain => row.cid != plain
          | none => true)) 3000
      let controlConnect := rowsAfter.find? (fun row => row.connect &&
        match plainCid with
        | some plain => row.cid != plain
        | none => true)
      let controlCid := match controlConnect with
        | some row => some row.cid
        | none => none
      let controlBound := match controlCid with
        | some cid => rowsOf rowsAfter cid
        | none => []
      let handshakeIdx := firstIndexOf controlBound TraceRow.tlsComplete
      let connectIdx := firstIndexOf controlBound TraceRow.connect
      let handshakeFirst := match handshakeIdx, connectIdx with
        | some handshake, some connect => decide (handshake < connect)
        | _, _ => false
      let controlDifferent := match plainCid, controlCid with
        | some plain, some control => plain != control
        | _, _ => false
      pure [
        { name := "tls-required-refusal", holds := typed, detail := refusalDetail },
        { name := "tls-required-exact-message", holds := messageOk,
          detail := s!"the public Connection.startOn message equals \
{repr c23MessageText} = {messageOk}" },
        { name := "tls-required-plaintext-accepted",
          holds := plainCreated,
          detail := s!"the broker trace recorded {createdRows.length} accepted connection \
row(s) before the control; plaintext connection id = {repr plainCid}" },
        { name := "tls-required-no-connect",
          holds := plainCreated && !plainHasConnect && !plainHasPong && !plainHasTls,
          detail := s!"on plaintext connection {repr plainCid} the broker trace carried parsed \
CONNECT = {plainHasConnect}, sent PONG = {plainHasPong}, completed TLS handshake = {plainHasTls}" },
        { name := "tls-required-control-succeeds",
          holds := control.succeeded, detail := renderControl control },
        { name := "tls-required-control-handshake-before-connect",
          holds := controlDifferent && handshakeFirst,
          detail := s!"the direct-TLS control ran on connection {repr controlCid} distinct from \
plaintext {repr plainCid}; TLS handshake complete at index {handshakeIdx} and parsed CONNECT \
at index {connectIdx}" } ]

/-- The `tls-required` selector: C23 plain `tcp://` refusal against a
`tls_required` broker. -/
private def runTlsRequired : IO UInt32 := do
  unless ← checkBrokerVersion do return 2
  let failedRef ← IO.mkRef false
  try
    step failedRef scenarioTlsRequired
    finishAccumulated "tls-required" failedRef
  catch error =>
    setupFailure s!"tls-required: {error}"

end NatsTransportLeanInTest.ContractClient

open NatsTransportLeanInTest.ContractClient

/-- Run each contract in order and keep the worst exit status. -/
private partial def runAll : List (String × IO UInt32) → UInt32 → IO UInt32
  | [], worst => pure worst
  | (name, action) :: rest, worst => do
    let code ← action
    IO.println s!"client-contract|{name}|exit={code}"
    let next : UInt32 :=
      if code == 2 || worst == 2 then 2
      else if code == 1 || worst == 1 then 1
      else 0
    runAll rest next

/-- The driver's entry point: a named selector runs that one scenario family. -/
def main (args : List String) : IO UInt32 :=
  match args with
  | [] => runAll [("tcp", runTcp), ("tls", runTls), ("lifecycle", runLifecycle),
                  ("errors", runErrors)] 0
  | ["tcp"] => runTcp
  | ["fetch"] => runFetch
  | ["ws"] => runWs
  | ["wss"] => runWss
  | ["tls"] => runTls
  | ["client-tls-config"] => runClientTlsConfig
  | ["client-wss-config"] => runClientWssConfig
  | ["connection-tls-facts"] => runConnectionTlsFacts
  | ["tls-required"] => runTlsRequired
  | ["lifecycle"] => runLifecycle
  | ["cross-call"] => runCrossCall
  | ["released-loop"] => runReleasedLoop
  | ["worker-local"] => runWorkerLocal
  | ["worker-reconnect"] => runWorkerReconnect
  | ["worker-carriers"] => runWorkerCarriers
  | ["errors"] => runErrors
  | ["connection-handle"] => runConnectionHandle
  | ["client-handle"] => runClientHandle
  | ["reconnect-replay"] => NatsTransportLeanInTest.ContractReconnectReplay.run
  | ["reconnect-controls"] => NatsTransportLeanInTest.ContractReconnectPolicies.run []
  | ["reconnect-controls", "l6"] =>
    NatsTransportLeanInTest.ContractReconnectPolicies.run ["l6"]
  | ["reconnect-controls", "l7"] =>
    NatsTransportLeanInTest.ContractReconnectPolicies.run ["l7"]
  | selector => do
    IO.eprintln s!"client-contract|setup|unknown selector {selector}"
    return 2
