import NatsTransport.LeanIn.Client
import NatsTransportLeanInTest.ClientPeers

/-!
# The `transport-leanin` client contract driver

Each selector is one behavior contract at the public client boundary: a caller
builds a `Nats.Transport.LeanIn.Config`, calls `Nats.Transport.LeanIn.Client.start`
and reads the typed result. The `tcp` selector drives the accepted plaintext
route against a real loopback `nats-server` 2.15.3, the refusal of the two
WebSocket routes against separate loopback servers, one controlled peer that
withholds the handshake `PONG`, and one controlled peer that accepts and never
greets. The `tls` selector drives the same startup behavior over direct TLS,
including a controlled peer that relays its socket to a pinned `openssl s_server`
child.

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

/-- Whether a character is an ASCII digit. -/
private def isAsciiDigit (char : Char) : Bool :=
  decide ('0' ≤ char ∧ char ≤ '9')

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

/-- The server configuration for one scheme. -/
private def brokerConfiguration (scheme : String) (certFile keyFile : System.FilePath)
    (logFile : System.FilePath) : String :=
  "host: \"127.0.0.1\"\nport: -1\ndebug: true\ntrace: true\n" ++
    "log_file: \"" ++ logFile.toString ++ "\"\n" ++
    match scheme with
    | "tcp" => ""
    | "tls" => tlsBlock certFile keyFile
    | "ws" => websocketBlock "" ""
    | "wss" => websocketBlock certFile keyFile
    | _ => ""

/-- The URL marker the scheme's listener reports in the ports file. -/
private def schemeUrlPrefix : String → String
  | "tcp" => "nats://127.0.0.1:"
  | "tls" => "tls://127.0.0.1:"
  | "ws" => "ws://127.0.0.1:"
  | "wss" => "wss://127.0.0.1:"
  | _ => ""

/-- Wait for the server's ports file, then read the scheme's port from it. -/
private partial def waitForPort {cfg : IO.Process.StdioConfig} (directory : System.FilePath)
    (child : IO.Process.Child cfg) (marker : String) : Nat → IO UInt16
  | 0 => throw (IO.userError "nats-server did not write a ports file within the deadline")
  | fuel + 1 => do
    let entries ← directory.readDir
    match entries.find? (fun entry => entry.fileName.endsWith ".ports") with
    | some entry =>
      let ports ← IO.FS.readFile (IO.FS.DirEntry.path entry)
      match portAfter ports marker with
      | some port => return port
      | none =>
        throw (IO.userError s!"nats-server wrote a ports file with no {marker} URL: {ports}")
    | none =>
      match ← child.tryWait with
      | some code =>
        throw (IO.userError s!"nats-server exited with status {code} before writing its ports file")
      | none =>
        IO.sleep 20
        waitForPort directory child marker fuel

/-- Run `action` against a freshly started broker of `scheme`, and stop the
broker afterwards however the action ends. -/
private def withBroker {α : Type} (scheme : String) (certFile keyFile : System.FilePath)
    (action : Broker → IO α) : IO α :=
  IO.FS.withTempDir fun directory => do
    let logFile := directory / "nats.log"
    let configPath := directory / "nats.conf"
    IO.FS.writeFile configPath (brokerConfiguration scheme certFile keyFile logFile)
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
        IO.sleep 100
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
      let port ← waitForPort directory child (schemeUrlPrefix scheme) 500
      action { port, log, stop }
    finally
      stop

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

/-- The accepted connection ids the log names, in the order the log names them. -/
private def acceptedIds (rows : List TraceRow) : List Nat :=
  rows.foldl (fun acc row =>
    if acc.contains row.cid then acc else acc ++ [row.cid]) []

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

/-- Poll the broker's log until it names at least one accepted connection, then
return the accepted-id set it names. -/
private def acceptedIdsOf (broker : Broker) (milliseconds : Nat) : IO (List Nat) := do
  let rows ← pollTrace broker (fun rows => !(acceptedIds rows).isEmpty) milliseconds
  pure (acceptedIds rows)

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
    (a : Task.EAsync Nats.Transport.LeanIn.ClientError α) :
    Task.EAsync IO.Error (Except Nats.Transport.LeanIn.ClientError α) :=
  ⟨fun k ctx => a.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-- Reveal a channel establishment failure as its `Except` value. -/
private def captureChannel {α : Type}
    (a : Task.EAsync Nats.Transport.LeanIn.Error α) :
    Task.EAsync IO.Error (Except Nats.Transport.LeanIn.Error α) :=
  ⟨fun k ctx => a.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-- Reveal a channel operation failure as its `Except` value. -/
private def captureOperation {α : Type}
    (a : Task.EAsync Nats.Transport.LeanIn.OperationError α) :
    Task.EAsync IO.Error (Except Nats.Transport.LeanIn.OperationError α) :=
  ⟨fun k ctx => a.step (fun result ctx' => k (.ok result) ctx') ctx⟩

/-- Stop the runtime loop for cleanup. A stopped loop that reports a failure is a
setup failure with its scenario tag, never a cleanup detail to drop. -/
private def stopRuntime (tag : String) : IO Unit := do
  try Runtime.Io.stop
  catch error =>
    throw (IO.userError s!"{tag}: the runtime loop could not be stopped: {error}")

/-- Run one client scenario on a fresh executor and stop its loop afterwards on
every path. -/
private def runClient {α : Type} (tag : String) (body : Task.EAsync IO.Error α) :
    IO (Except IO.Error α) := do
  let executor ← Sched.Executor.new LeanIn.Task.Item 1024 4
  let outcome ← try Runtime.run executor body finally stopRuntime tag
  pure outcome

/-- Await a handle with a bound. `none` is the bound winning, never a value. -/
private def awaitHandle {α : Type} (clock : Runtime.Clock) (milliseconds : Nat)
    (handle : Task.Task α) : Task.EAsync IO.Error (Option α) := do
  match ← Task.EAsync.ofAsync
      (Runtime.withTimeout clock
        (Std.Time.Millisecond.Offset.ofNat milliseconds) (Task.Async.await handle)) with
  | none => pure none
  | some value => pure (some value)

/-- Sleep on the installed clock. -/
private def sleepMs (clock : Runtime.Clock) (milliseconds : Nat) :
    Task.EAsync IO.Error Unit :=
  Task.EAsync.ofAsync (Runtime.sleep clock (Std.Time.Millisecond.Offset.ofNat milliseconds))

/-- The result of one public `Client.start` attempt: the client it handed back is
closed again, so `ok` means the handshake completed and the release succeeded. -/
private def attempt (config : Nats.Transport.LeanIn.Config) :
    Task.EAsync IO.Error (Except Nats.Transport.LeanIn.ClientError Unit) := do
  match ← captureClient (Nats.Transport.LeanIn.Client.start config) with
  | .error error => pure (.error error)
  | .ok client =>
    match ← captureClient (Nats.Transport.LeanIn.Client.close client) with
    | .error error => pure (.error error)
    | .ok () => pure (.ok ())

/-- Render an attempt's result for a detail line. -/
private def renderAttempt : Except Nats.Transport.LeanIn.ClientError Unit → String
  | .ok () => "the client started and released"
  | .error error => s!"the client refused the attempt: {error.message}"

/-- Whether the attempt refused the named scheme before connecting. -/
private def unsupportedOf (scheme : String) :
    Except Nats.Transport.LeanIn.ClientError Unit → Bool
  | .error (.unsupportedScheme refused) => refused == scheme
  | _ => false

/-! ## `C1/TCP` and `C1/TLS` — the accepted routes -/

/-- The relations the accepted plaintext route states: the caller's start and
release both succeeded, and the broker parsed the `CONNECT` the handshake sent. -/
private def c1TcpRelations (result : Except Nats.Transport.LeanIn.ClientError Unit)
    (rows : List TraceRow) : List Relation :=
  [ { name := "start-succeeds", holds := result.isOk,
      detail := renderAttempt result },
    { name := "connect-parsed", holds := rows.any TraceRow.connect,
      detail := "the broker's trace carries the caller's parsed CONNECT" } ]

/-- The relations the accepted direct-TLS route states: the caller's start and
release both succeeded, the broker's trace parsed the `CONNECT`, and on that
same accepted connection the TLS handshake completed first. -/
private def c1TlsRelations (result : Except Nats.Transport.LeanIn.ClientError Unit)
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
    let outcome ← runClient "C1/TCP" (attempt
      { endpoint := .tcp "127.0.0.1" broker.port 65536, connectTimeoutMs := 5000 })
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
        let outcome ← runClient "C1/TLS" (attempt
          { endpoint := .tls "127.0.0.1" broker.port { caFile := some cert } 65536,
            connectTimeoutMs := 5000 })
        match outcome with
        | .error error => throw (IO.userError s!"C1/TLS: {error}")
        | .ok result =>
          let rows ← pollTrace broker
            (fun rows => rows.any TraceRow.connect && rows.any TraceRow.tlsComplete) 3000
          pure (c1TlsRelations result rows)

/-! ## `C1/TCP` — the WebSocket routes are refused before a socket exists -/

/-- Read one `INFO` line from a fixture-only `Channel.connect` probe and release
it. The probe is the WebSocket listener's same-run positive control: it proves
the listener upgrades and greets before the public refusal is required not to
reach it. -/
private def probeInforms (endpoint : Nats.Transport.LeanIn.Endpoint) :
    Task.EAsync IO.Error Unit := do
  match ← captureChannel (Nats.Transport.LeanIn.Channel.connect endpoint) with
  | .error _ => throw (IO.userError "the fixture probe could not establish a channel")
  | .ok channel =>
    match ← captureOperation (Nats.Transport.LeanIn.Channel.read? channel) with
    | .error _ => throw (IO.userError "the fixture probe's read failed")
    | .ok none => throw (IO.userError "the fixture probe's listener ended before its INFO")
    | .ok (some bytes) =>
      let text := (String.fromUTF8? bytes).getD ""
      let greeted := text.startsWith "INFO "
      match ← captureOperation (Nats.Transport.LeanIn.Channel.close channel) with
      | .error _ => throw (IO.userError "the fixture probe's close failed")
      | .ok () =>
        if greeted then pure ()
        else throw (IO.userError s!"the fixture probe read {repr text}, not an INFO line")

/-- Connect both WebSocket listeners through the fixture-only probe. -/
private def probeBody (wsPort wssPort : UInt16) (cert : System.FilePath) :
    Task.EAsync IO.Error Unit := do
  probeInforms (.ws "127.0.0.1" wsPort)
  probeInforms (.wss "127.0.0.1" wssPort { caFile := some cert })

/-- The control and the two refusals, all through the public boundary: one
successful plaintext start/release, then the exact unsupported-scheme results. -/
private def refusalBody (tcpPort wsPort wssPort : UInt16) (cert : System.FilePath) :
    Task.EAsync IO.Error
      (Except Nats.Transport.LeanIn.ClientError Unit ×
       Except Nats.Transport.LeanIn.ClientError Unit ×
       Except Nats.Transport.LeanIn.ClientError Unit) := do
  let control ← attempt
    { endpoint := .tcp "127.0.0.1" tcpPort 65536, connectTimeoutMs := 5000 }
  let ws ← attempt { endpoint := .ws "127.0.0.1" wsPort, connectTimeoutMs := 5000 }
  let wss ← attempt
    { endpoint := .wss "127.0.0.1" wssPort { caFile := some cert }, connectTimeoutMs := 5000 }
  pure (control, ws, wss)

/-- The relations the unsupported-route contract states: the plaintext control
succeeds, each WebSocket scheme is refused with its own name, and each listener's
accepted-id set equals the baseline its fixture probe established. -/
private def refusalRelations
    (control ws wss : Except Nats.Transport.LeanIn.ClientError Unit)
    (wsBase wssBase wsFinal wssFinal : List Nat) : List Relation :=
  [ { name := "tcp-control-succeeds", holds := control.isOk,
      detail := renderAttempt control },
    { name := "ws-refused", holds := unsupportedOf "ws" ws,
      detail := renderAttempt ws },
    { name := "wss-refused", holds := unsupportedOf "wss" wss,
      detail := renderAttempt wss },
    { name := "ws-listener-no-new-accept", holds := wsFinal == wsBase,
      detail := s!"the ws listener's accepted ids were {repr wsBase} before the refusal and \
{repr wsFinal} after it" },
    { name := "wss-listener-no-new-accept", holds := wssFinal == wssBase,
      detail := s!"the wss listener's accepted ids were {repr wssBase} before the refusal and \
{repr wssFinal} after it" } ]

/-- Run the unsupported-route contract against three separate brokers: a
plaintext control, a WebSocket listener and a secure WebSocket listener. -/
private def scenarioC1Unsupported : IO (List Relation) := do
  IO.FS.withTempDir fun directory => do
    match ← generateCertificate directory with
    | none => throw (IO.userError "openssl could not create the secure WebSocket test certificate")
    | some (cert, key) =>
      withBroker "tcp" "" "" fun tcpBroker =>
        withBroker "ws" "" "" fun wsBroker =>
          withBroker "wss" cert key fun wssBroker => do
            match ← runClient "C1/WebSocket probes" (probeBody wsBroker.port wssBroker.port cert) with
            | .error error => throw (IO.userError s!"the WebSocket fixture probe failed: {error}")
            | .ok () => pure ()
            let wsBase ← acceptedIdsOf wsBroker 3000
            let wssBase ← acceptedIdsOf wssBroker 3000
            unless wsBase.length >= 1 do
              throw (IO.userError "the ws listener recorded no accepted connection for its probe")
            unless wssBase.length >= 1 do
              throw (IO.userError "the wss listener recorded no accepted connection for its probe")
            match ← runClient "C1/WebSocket refusals"
                (refusalBody tcpBroker.port wsBroker.port wssBroker.port cert) with
            | .error error => throw (IO.userError s!"the WebSocket refusal scenario failed: {error}")
            | .ok (control, ws, wss) =>
              IO.sleep 750
              let wsFinal := acceptedIds (traceRows (← wsBroker.log))
              let wssFinal := acceptedIds (traceRows (← wssBroker.log))
              pure (refusalRelations control ws wss wsBase wssBase wsFinal wssFinal)

/-! ## `C2/TCP` and `C2/TLS` — the parsed CONNECT precedes the start return -/

/-- Start once and record the moment it returned in the peer's shared list. The
returned client stays open: the caller holds the connection across the held
`PONG`, observes the peer's recorded response, and releases it as cleanup. -/
private def startRecorded (note : String → IO Unit)
    (config : Nats.Transport.LeanIn.Config) :
    Task.EAsync IO.Error
      (Except Nats.Transport.LeanIn.ClientError Nats.Transport.LeanIn.Client) := do
  match ← captureClient (Nats.Transport.LeanIn.Client.start config) with
  | .error error =>
    Task.EAsync.ofAsync (Task.Async.ofIO (note "start failed"))
    pure (.error error)
  | .ok client =>
    Task.EAsync.ofAsync (Task.Async.ofIO (note "start returned"))
    pure (.ok client)

/-- The held-`PONG` observation relation: neither start outcome appears in the
log read 100 ms into the hold. -/
private def pendingRelation (before : List String) : Relation :=
  { name := "start-pending-while-pong-held",
    holds := !before.contains "start returned" && !before.contains "start failed",
    detail := s!"after 100 ms with the PONG still withheld the shared sequence was \
{repr before}" }

/-- The ordered-sequence relation for the observed log and the required order. -/
private def sequenceRelation (required events : List String) : Relation :=
  { name := "c2-ordered-sequence", holds := events == required,
    detail := s!"the observed sequence was {repr events}; the required order is \
{repr required}" }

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
private def c2Body (peer : NatsTransportLeanInTest.ClientPeers.PeerView)
    (config : Nats.Transport.LeanIn.Config) (pongEvent : String)
    (required : List String) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← Task.EAsync.ofAsync (Task.Async.ofIO Runtime.Hooks.new)
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks clock)
  let handle ← Task.MonadAsync.spawn (startRecorded peer.note config)
  let pingCell ← Task.EAsync.ofAsync (Task.Async.ofIO peer.pingEvent)
  match ← awaitHandle clock 5000 pingCell with
  | none =>
    peer.openGate
    let _ ← awaitHandle clock 7000 handle
    throw (IO.userError "the controlled peer did not parse the caller's PING")
  | some () =>
    sleepMs clock 100
    let before ← Task.EAsync.ofAsync (Task.Async.ofIO peer.events)
    peer.openGate
    let gateOpened ← Task.EAsync.ofAsync (Task.Async.ofIO clock.now)
    match ← awaitHandle clock 7000 handle with
    | none =>
      throw (IO.userError "the public start did not return after the PONG gate was opened")
    | some (.error error) => throw (IO.userError s!"the start computation failed: {error}")
    | some (.ok (.error error)) =>
      let after ← Task.EAsync.ofAsync (Task.Async.ofIO peer.events)
      pure
        [ pendingRelation before,
          { name := "c2-start-succeeds",
            holds := false, detail := renderAttempt (.error error) },
          sequenceRelation required after ]
    | some (.ok (.ok client)) =>
      -- The peer's response may be recorded just after the start returned, so
      -- hold the connection open until it is observed; a marker that never
      -- arrives is a fixture failure, not a behavior observation.
      match ← awaitPeerEvent clock peer.events pongEvent
          (gateOpened + 5000000000) with
      | none =>
        throw (IO.userError s!"the peer recorded no {pongEvent} within 5000 ms of the \
PONG gate being opened")
      | some _ =>
        -- The outer match already observed the successful public `Client.start`
        -- outcome that produced this client, so the relation is decided there.
        -- The release is cleanup and says nothing about start, but a release
        -- that fails is a setup failure rather than a detail to drop.
        match ← captureClient (Nats.Transport.LeanIn.Client.close client) with
        | .error error =>
          throw (IO.userError s!"C2 cleanup: the established client could not be closed \
after the PONG gate was released: {error.message}")
        | .ok () =>
          let after ← Task.EAsync.ofAsync (Task.Async.ofIO peer.events)
          pure
            [ pendingRelation before,
              { name := "c2-start-succeeds", holds := true,
                detail := "the public Client.start returned the established client after the \
PONG gate was released" },
              sequenceRelation required after ]

/-- Run the plaintext gated-handshake contract. -/
private def scenarioC2Tcp : IO (List Relation) := do
  let peer ← NatsTransportLeanInTest.ClientPeers.PongPeer.start
  match ← runClient "C2/TCP" (c2Body peer.view
      { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000 }
      "PONG send completed"
      ["CONNECT parsed", "PING parsed", "PONG send completed", "start returned"]) with
  | .error error => throw (IO.userError s!"C2/TCP: {error}")
  | .ok relations => pure relations

/-- Run the direct-TLS gated-handshake contract. -/
private def scenarioC2Tls : IO (List Relation) := do
  IO.FS.withTempDir fun directory => do
    match ← generateCertificate directory with
    | none => throw (IO.userError "openssl could not create the gated TLS test certificate")
    | some (cert, key) =>
      let peer ← NatsTransportLeanInTest.ClientPeers.TlsPongPeer.start cert key
      let outcome ← runClient "C2/TLS" (c2Body peer.view
        { endpoint := .tls "127.0.0.1" peer.port { caFile := some cert } 65536,
          connectTimeoutMs := 5000 }
        "PONG forwarded"
        ["TLS complete", "CONNECT parsed", "PING parsed", "PONG forwarded", "start returned"])
      peer.shutdown
      match outcome with
      | .error error => throw (IO.userError s!"C2/TLS: {error}")
      | .ok relations => pure relations

/-! ## `C3/TCP` and `C3/TLS` — the no-greeting deadline closes the accepted socket -/

/-- What one no-greeting attempt observed. -/
private structure SilentOutcome where
  /-- The start result; a failure is the expected shape. -/
  result : Except Nats.Transport.LeanIn.ClientError Unit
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
private def silentBody (peer : NatsTransportLeanInTest.ClientPeers.SilentPeer)
    (config : Nats.Transport.LeanIn.Config) (timeoutMs : Nat) :
    Task.EAsync IO.Error SilentOutcome := do
  let hooks ← Task.EAsync.ofAsync (Task.Async.ofIO Runtime.Hooks.new)
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let began ← Task.EAsync.ofAsync (Task.Async.ofIO IO.monoMsNow)
  let start ← captureClient (Nats.Transport.LeanIn.Client.start config)
  let ended ← Task.EAsync.ofAsync (Task.Async.ofIO IO.monoMsNow)
  let result : Except Nats.Transport.LeanIn.ClientError Unit :=
    match start with
    | .ok _ => .ok ()
    | .error error => .error error
  match start with
  | .ok client =>
    let _ ← captureClient (Nats.Transport.LeanIn.Client.close client)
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
  let peer ← NatsTransportLeanInTest.ClientPeers.SilentPeer.start
  match ← runClient "C3/TCP" (silentBody peer
      { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 1000 } 1000) with
  | .error error => throw (IO.userError s!"C3/TCP: {error}")
  | .ok observed => pure (silentRelations 1000 false observed)

/-- Run the direct-TLS no-greeting preface contract. -/
private def scenarioC3Tls : IO (List Relation) := do
  let peer ← NatsTransportLeanInTest.ClientPeers.SilentPeer.start
  match ← runClient "C3/TLS" (silentBody peer
      { endpoint := .tls "127.0.0.1" peer.port {} 65536, connectTimeoutMs := 1000 } 1000) with
  | .error error => throw (IO.userError s!"C3/TLS: {error}")
  | .ok observed => pure (silentRelations 1000 true observed)

/-! ## Shared observations for the S2 scenarios -/

/-- Lift one `IO` action onto the driver's error channel. -/
private def liftIOAsync {α : Type} (act : IO α) : Task.EAsync IO.Error α :=
  Task.EAsync.ofAsync (Task.Async.ofIO act)

/-- One bounded `Subscription.next` observation: `none` the bound expired. -/
private abbrev NextOutcome :=
  Except IO.Error
    (Except Nats.Transport.LeanIn.ClientError (Option Nats.Msg))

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
    (Except Nats.Transport.LeanIn.ClientError (Option Nats.Event))

/-- Await one `nextEvent` under a bound. -/
private def eventWithin (clock : Runtime.Clock) (milliseconds : Nat)
    (client : Nats.Transport.LeanIn.Client) :
    Task.EAsync IO.Error (Option EventOutcome) := do
  let handle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Client.nextEvent client))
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

/-- Start one public client, reporting a refused start as a scenario failure. -/
private def startClient (config : Nats.Transport.LeanIn.Config) :
    Task.EAsync IO.Error Nats.Transport.LeanIn.Client := do
  match ← captureClient (Nats.Transport.LeanIn.Client.start config) with
  | .ok client => pure client
  | .error error =>
    throw (IO.userError s!"the public Client.start failed: {error.message}")

/-- Subscribe through the public boundary. -/
private def subscribeClient (client : Nats.Transport.LeanIn.Client)
    (subject : String) (options : Nats.Options := {}) :
    Task.EAsync IO.Error Nats.Transport.LeanIn.Subscription := do
  match ← captureClient (Nats.Transport.LeanIn.Client.subscribe client subject options) with
  | .ok subscription => pure subscription
  | .error error =>
    throw (IO.userError s!"the public Client.subscribe failed: {error.message}")

/-- Publish through the public boundary. -/
private def publishClient (client : Nats.Transport.LeanIn.Client)
    (subject : String) (payload : ByteArray) :
    Task.EAsync IO.Error Unit := do
  match ← captureClient (Nats.Transport.LeanIn.Client.publish client subject payload) with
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

/-- Close a client as cleanup, reporting a refused close as a scenario failure. -/
private def closeClient (client : Nats.Transport.LeanIn.Client) :
    Task.EAsync IO.Error Unit := do
  match ← captureClient (Nats.Transport.LeanIn.Client.close client) with
  | .ok () => pure ()
  | .error error =>
    throw (IO.userError s!"the public Client.close failed: {error.message}")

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
private def c4Body (peer : NatsTransportLeanInTest.ClientPeers.C4Peer)
    (config : Nats.Transport.LeanIn.Config) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let startHandle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Client.start config))
  match ← awaitHandle clock 5000 startHandle with
  | none => throw (IO.userError "C4: the public start did not return")
  | some (.error error) => throw (IO.userError s!"C4: the public start raised {error}")
  | some (.ok (.error error)) =>
    throw (IO.userError s!"C4: the public start failed: {error.message}")
  | some (.ok (.ok client)) => do
    -- The seam is armed only now, so the startup handshake stays outside it.
    liftIOAsync (setC4Mode "batch-and-hold")
    peer.sendPings
    let firstDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
    match ← awaitPeerLog clock peer.events (fun entries => entries.contains "PONG") firstDeadline with
    | none => do
      liftIOAsync clearC4Mode
      let _ ← captureClient (Nats.Transport.LeanIn.Client.close client)
      throw (IO.userError "C4: the peer never parsed the first PONG")
    | some _ => do
      let publishHandle ← Task.MonadAsync.spawn
        (captureClient (Nats.Transport.LeanIn.Client.publish client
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
        closeClient client
        pure [ { name := "c4-no-interleave", holds := observed == c4Required,
                 detail := s!"the peer parsed {repr observed}; the required order is \
{repr c4Required}" } ]

/-- Run the ordering contract against its controlled peer. -/
private def scenarioC4 : IO (List Relation) := do
  let peer ← NatsTransportLeanInTest.ClientPeers.C4Peer.start
  match ← runClient "C4/TCP" (c4Body peer
      { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000 }) with
  | .error error => throw (IO.userError s!"C4/TCP: {error}")
  | .ok relations => pure relations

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
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let subscriber ← startClient { endpoint := endpoint, connectTimeoutMs := 5000 }
  let target ← subscribeClient subscriber "l2.s2.c5.target"
  let decoy ← subscribeClient subscriber "l2.s2.c5.decoy"
  let publisher ← startClient { endpoint := endpoint, connectTimeoutMs := 5000 }
  let subRows ← liftIOAsync (pollTrace broker
    (fun rows => subscriptionBound rows target && subscriptionBound rows decoy) 3000)
  unless subscriptionBound subRows target && subscriptionBound subRows decoy do
    throw (IO.userError "C5: the broker's trace did not record both subscriptions' subject and sid")
  let targetFirst : ByteArray := "target-first".toUTF8
  let targetSecond : ByteArray := "target-second".toUTF8
  let decoyFirst : ByteArray := "decoy-first".toUTF8
  let decoySecond : ByteArray := "decoy-second".toUTF8
  -- The two handles are on one connection and the two subjects are distinct, so
  -- interleaving the publishes makes the broker's order the only right one.
  publishClient publisher target.subject targetFirst
  publishClient publisher decoy.subject decoyFirst
  publishClient publisher target.subject targetSecond
  publishClient publisher decoy.subject decoySecond
  let deliveryRows ← liftIOAsync (pollTrace broker
    (fun rows => deliveriesRecorded rows target decoy
      targetFirst targetSecond decoyFirst decoySecond) 5000)
  let traced := deliveriesRecorded deliveryRows target decoy
    targetFirst targetSecond decoyFirst decoySecond
  let tracedDeliveries :=
    match subscriptionRow deliveryRows target with
    | some row => (rowsOf deliveryRows row.cid).filterMap TraceRow.delivery
    | none => []
  let targetOne ← nextWithin clock 3000 target
  let targetTwo ← nextWithin clock 3000 target
  let decoyOne ← nextWithin clock 3000 decoy
  let decoyTwo ← nextWithin clock 3000 decoy
  closeClient subscriber
  closeClient publisher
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
    match ← runClient "C5/TCP" (c5Body (.tcp "127.0.0.1" broker.port 65536) broker) with
    | .error error => throw (IO.userError s!"C5/TCP: {error}")
    | .ok relations => pure relations

/-- Run the direct-TLS delivery contract against one real broker. -/
private def scenarioC5Tls : IO (List Relation) := do
  IO.FS.withTempDir fun directory => do
    match ← generateCertificate directory with
    | none => throw (IO.userError "openssl could not create the direct-TLS delivery certificate")
    | some (cert, key) =>
      withBroker "tls" cert key fun broker => do
        match ← runClient "C5/TLS" (c5Body
            (.tls "127.0.0.1" broker.port { caFile := some cert } 65536) broker) with
        | .error error => throw (IO.userError s!"C5/TLS: {error}")
        | .ok relations => pure relations

/-! ## `C6` — unsubscribe ends its own mailbox -/

/-- The `C6` body: park one `next` on the empty target, unsubscribe both
targets after the peer's acknowledgement, drain the queued prefix and both
ends, read the still-live control subscription, then have the peer send one
later message on the withdrawn subject and sid and require that the same queued
handle does not hand it over. -/
private def c6Body (peer : NatsTransportLeanInTest.ClientPeers.C6Peer)
    (config : Nats.Transport.LeanIn.Config) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let client ← startClient config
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
    let _ ← captureClient (Nats.Transport.LeanIn.Client.close client)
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
  let peer ← NatsTransportLeanInTest.ClientPeers.C6Peer.start
  match ← runClient "C6/TCP" (c6Body peer
      { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000 }) with
  | .error error => throw (IO.userError s!"C6/TCP: {error}")
  | .ok relations => pure relations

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
private def c14Body (peer : NatsTransportLeanInTest.ClientPeers.C14Peer)
    (config : Nats.Transport.LeanIn.Config) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let client ← startClient config
  let reportHandle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Client.nextEvent client))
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
  let peer ← NatsTransportLeanInTest.ClientPeers.C14Peer.start
  match ← runClient "C14/TCP" (c14Body peer
      { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000 }) with
  | .error error => throw (IO.userError s!"C14/TCP: {error}")
  | .ok relations => pure relations

/-! ## Shared request, flush, drain and close observations -/

/-- One bounded public request observation. -/
private abbrev RequestOutcome :=
  Except IO.Error (Except Nats.Transport.LeanIn.ClientError Nats.RequestResult)

/-- One bounded public command observation. -/
private abbrev UnitOutcome :=
  Except IO.Error (Except Nats.Transport.LeanIn.ClientError Unit)

/-- Start one public request and await its result under a bound. -/
private def requestWithin (clock : Runtime.Clock) (milliseconds : Nat)
    (client : Nats.Transport.LeanIn.Client) (subject : String) (payload : ByteArray)
    (timeoutMs : Nat) : Task.EAsync IO.Error (Option RequestOutcome) := do
  let handle ← Task.MonadAsync.spawn
    (captureClient
      (Nats.Transport.LeanIn.Client.request client subject payload timeoutMs))
  awaitHandle clock milliseconds handle

/-- Start one public flush and await its result under a bound. -/
private def flushWithin (clock : Runtime.Clock) (milliseconds : Nat)
    (client : Nats.Transport.LeanIn.Client) (timeoutMs : Nat) :
    Task.EAsync IO.Error (Option UnitOutcome) := do
  let handle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Client.flush client timeoutMs))
  awaitHandle clock milliseconds handle

/-- Start one public drain and await its result under a bound. -/
private def drainWithin (clock : Runtime.Clock) (milliseconds : Nat)
    (client : Nats.Transport.LeanIn.Client) (timeoutMs : Nat) :
    Task.EAsync IO.Error (Option UnitOutcome) := do
  let handle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Client.drain client timeoutMs))
  awaitHandle clock milliseconds handle

/-- Start one public close and await its result under a bound. -/
private def closeWithin (clock : Runtime.Clock) (milliseconds : Nat)
    (client : Nats.Transport.LeanIn.Client) :
    Task.EAsync IO.Error (Option UnitOutcome) := do
  let handle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Client.close client))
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

/-- Create one lifecycle peer, run one scenario against it on a fresh executor,
and report a refused start or a failed peer as a setup failure. -/
private def runS3 (tag : String)
    (body : NatsTransportLeanInTest.ClientPeers.S3Peer →
      Nats.Transport.LeanIn.Config → Task.EAsync IO.Error (List Relation)) :
    IO (List Relation) := do
  let peer ← NatsTransportLeanInTest.ClientPeers.S3Peer.start
  match ← runClient tag (body peer
      { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000 }) with
  | .error error => throw (IO.userError s!"{tag}: {error}")
  | .ok relations => pure relations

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
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let responder ← startClient { endpoint := endpoint, connectTimeoutMs := 5000 }
  let service ← subscribeClient responder "l2.s3.c7.service"
  let subRows ← liftIOAsync (pollTrace broker
    (fun rows => subscriptionBound rows service) 3000)
  unless subscriptionBound subRows service do
    throw (IO.userError "C7: the broker did not record the responder's subscription")
  let caller ← startClient { endpoint := endpoint, connectTimeoutMs := 5000 }
  let payloadA : ByteArray := "c7-a".toUTF8
  let payloadB : ByteArray := "c7-b".toUTF8
  let aHandle ← Task.MonadAsync.spawn
    (captureClient
      (Nats.Transport.LeanIn.Client.request caller "l2.s3.c7.service" payloadA 5000))
  let bHandle ← Task.MonadAsync.spawn
    (captureClient
      (Nats.Transport.LeanIn.Client.request caller "l2.s3.c7.service" payloadB 5000))
  let first? ← nextWithin clock 5000 service
  let second? ← nextWithin clock 5000 service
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
        publishClient responder inboxSecond (answerFor secondMsg)
        publishClient responder inboxFirst (answerFor firstMsg)
        let aRes? ← awaitHandle clock 5000 aHandle
        let bRes? ← awaitHandle clock 5000 bHandle
        closeClient responder
        closeClient caller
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
    match ← runClient "C7/TCP" (c7Body (.tcp "127.0.0.1" broker.port 65536) broker) with
    | .error error => throw (IO.userError s!"C7/TCP: {error}")
    | .ok relations => pure relations

/-- Run `C7` against one real direct-TLS broker. -/
private def scenarioC7Tls : IO (List Relation) := do
  IO.FS.withTempDir fun directory => do
    match ← generateCertificate directory with
    | none => throw (IO.userError "openssl could not create the C7 TLS test certificate")
    | some (cert, key) =>
      withBroker "tls" cert key fun broker => do
        match ← runClient "C7/TLS" (c7Body
            (.tls "127.0.0.1" broker.port { caFile := some cert } 65536) broker) with
        | .error error => throw (IO.userError s!"C7/TLS: {error}")
        | .ok relations => pure relations

/-! ## `C8` — a request deadline settles only its own call -/

/-- The `C8` body: start A at 300 ms and B at 3000 ms, observe A's typed timeout
within its bound while B is unreleased, then answer B on B's parsed inbox. -/
private def c8Body (peer : NatsTransportLeanInTest.ClientPeers.S3Peer)
    (config : Nats.Transport.LeanIn.Config) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let client ← startClient config
  let started ← liftIOAsync IO.monoMsNow
  let aEndedRef ← liftIOAsync (IO.mkRef 0)
  let aHandle ← Task.MonadAsync.spawn do
    let result ← captureClient
      (Nats.Transport.LeanIn.Client.request client "l2.s3.c8.service" "c8-a".toUTF8 300)
    let ended ← liftIOAsync IO.monoMsNow
    let _ ← liftIOAsync (aEndedRef.set ended)
    pure result
  let bHandle ← Task.MonadAsync.spawn
    (captureClient
      (Nats.Transport.LeanIn.Client.request client "l2.s3.c8.service" "c8-b".toUTF8 3000))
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
private def c9Body (broker : Broker) : Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let responder ← startClient
    { endpoint := .tcp "127.0.0.1" broker.port 65536, connectTimeoutMs := 5000 }
  let answered ← subscribeClient responder "l2.s3.c9.answered"
  let rows ← liftIOAsync (pollTrace broker
    (fun rows => subscriptionBound rows answered) 3000)
  unless subscriptionBound rows answered do
    throw (IO.userError "C9: the broker did not record the responder's subscription")
  let caller ← startClient
    { endpoint := .tcp "127.0.0.1" broker.port 65536, connectTimeoutMs := 5000 }
  let noHandle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Client.request caller
      "l2.s3.c9.none" "c9-none".toUTF8 2000))
  let ansHandle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Client.request caller
      "l2.s3.c9.answered" "c9-answered".toUTF8 2000))
  let request? ← nextWithin clock 5000 answered
  match nextMsg request? with
  | none => throw (IO.userError "C9: the responder did not receive the answered request")
  | some msg =>
    match messageReply msg with
    | none => throw (IO.userError "C9: the answered request carried no reply inbox")
    | some inbox => do
      publishClient responder inbox "answer-c9".toUTF8
      let noRes? ← awaitHandle clock 3000 noHandle
      let ansRes? ← awaitHandle clock 3000 ansHandle
      closeClient responder
      closeClient caller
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
    match ← runClient "C9" (c9Body broker) with
    | .error error => throw (IO.userError s!"C9: {error}")
    | .ok relations => pure relations

/-! ## `C10` — close settles the pending request -/

/-- The `C10` body: answer a control request, start a second request the peer
withholds, then close abruptly and read the pending call's close settlement. -/
private def c10Body (peer : NatsTransportLeanInTest.ClientPeers.S3Peer)
    (config : Nats.Transport.LeanIn.Config) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let client ← startClient config
  let controlHandle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Client.request client
      "l2.s3.c10.service" "c10-control".toUTF8 3000))
  let (controlInbox, _) ← awaitRequest clock peer "c10-control"
  peer.sendReply controlInbox "answer-c10-control".toUTF8
  let _ ← awaitS3Entry clock peer s!"MSG sent {controlInbox} answer-c10-control"
  let controlRes? ← awaitHandle clock 2000 controlHandle
  let pendingHandle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Client.request client
      "l2.s3.c10.service" "c10-pending".toUTF8 5000))
  let (_, pendingSid) ← awaitRequest clock peer "c10-pending"
  let closeHandle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Client.close client))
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
private def c11Body (peer : NatsTransportLeanInTest.ClientPeers.S3Peer)
    (config : Nats.Transport.LeanIn.Config) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let client ← startClient config
  let _ ← awaitS3Entry clock peer "startup PONG sent"
  let firstHandle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Client.flush client 5000))
  let _ ← awaitPing clock peer 1
  let firstEarly? ← awaitHandle clock 100 firstHandle
  peer.sendPong 1
  let _ ← awaitS3Entry clock peer "PONG sent 1"
  let firstResult? ← awaitHandle clock 1000 firstHandle
  let secondStarted ← liftIOAsync IO.monoMsNow
  let secondHandle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Client.flush client 300))
  let _ ← awaitPing clock peer 2
  let secondResult? ← awaitHandle clock 600 secondHandle
  let secondEnded ← liftIOAsync IO.monoMsNow
  let thirdHandle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Client.flush client 5000))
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
private def c12RequestGateBody (peer : NatsTransportLeanInTest.ClientPeers.S3Peer)
    (config : Nats.Transport.LeanIn.Config) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let client ← startClient config
  let requestHandle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Client.request client
      "l2.s3.c12.service" "c12-req".toUTF8 3000))
  let (inbox, _) ← awaitRequest clock peer "c12-req"
  let drainHandle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Client.drain client 300))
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
private def c12PongGateBody (peer : NatsTransportLeanInTest.ClientPeers.S3Peer)
    (config : Nats.Transport.LeanIn.Config) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let client ← startClient config
  let drainHandle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Client.drain client 300))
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
private def c12DeadlineBody (peer : NatsTransportLeanInTest.ClientPeers.S3Peer)
    (config : Nats.Transport.LeanIn.Config) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let client ← startClient config
  let requestHandle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Client.request client
      "l2.s3.c12.service" "c12-req".toUTF8 3000))
  let (inbox, _) ← awaitRequest clock peer "c12-req"
  let started ← liftIOAsync IO.monoMsNow
  let drainHandle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Client.drain client 300))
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
private def c12PhaseBody (peer : NatsTransportLeanInTest.ClientPeers.S3Peer)
    (config : Nats.Transport.LeanIn.Config) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let client ← startClient config
  let requestHandle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Client.request client
      "l2.s3.c12.service" "c12-req".toUTF8 3000))
  let (inbox, _) ← awaitRequest clock peer "c12-req"
  let drainHandle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Client.drain client 300))
  let _ ← awaitPing clock peer 1
  let closeHandle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Client.close client))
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
private def c13Body (peer : NatsTransportLeanInTest.ClientPeers.S3Peer)
    (config : Nats.Transport.LeanIn.Config) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let client ← startClient config
  let subscription ← subscribeClient client "l2.s3.c13.subject"
  let nextHandle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Subscription.next subscription))
  let _ ← awaitS3Entry clock peer "SUB l2.s3.c13.subject s1"
  let entriesBefore ← liftIOAsync peer.events
  let pingsBefore := s3PingCount entriesBefore
  let (closeRes?, closeHandle) ←
    withCloseTestMode "inject-extra-ping-before-close" do
      let handle ← Task.MonadAsync.spawn
        (captureClient (Nats.Transport.LeanIn.Client.close client))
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
    (Except Nats.Transport.LeanIn.ClientError
      (Option Nats.Transport.LeanIn.ClientError))

/-- Await the detailed terminal result under a bound. -/
private def detailedWithin (clock : Runtime.Clock) (milliseconds : Nat)
    (client : Nats.Transport.LeanIn.Client) :
    Task.EAsync IO.Error (Option DetailedOutcome) := do
  let handle ← Task.MonadAsync.spawn
    (captureClient (Nats.Transport.LeanIn.Client.waitClosedDetailed client))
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
    (test : Nats.Transport.LeanIn.ClientError → Bool) :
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
  runS3 "C11/acknowledged-flush" fun peer config => do
    let hooks ← liftIOAsync Runtime.Hooks.new
    let clock := Runtime.Clock.live hooks
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let client ← startClient config
    let _ ← awaitS3Entry clock peer "startup PONG sent"
    withC11Mode "batch-pong-terminal" do
      let firstHandle ← Task.MonadAsync.spawn
        (captureClient (Nats.Transport.LeanIn.Client.flush client 5000))
      let _ ← awaitPing clock peer 1
      let secondHandle ← Task.MonadAsync.spawn
        (captureClient (Nats.Transport.LeanIn.Client.flush client 5000))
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
  runS3 "C13/close-failure" fun peer config => do
    let hooks ← liftIOAsync Runtime.Hooks.new
    let clock := Runtime.Clock.live hooks
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let client ← startClient config
    let subscription ← subscribeClient client "l2.s3.c13.cleanup.subject"
    let nextHandle ← Task.MonadAsync.spawn
      (captureClient (Nats.Transport.LeanIn.Subscription.next subscription))
    let _ ← awaitS3Entry clock peer "SUB l2.s3.c13.cleanup.subject s1"
    let entriesBefore ← liftIOAsync peer.events
    let pingsBefore := s3PingCount entriesBefore
    let closeRes? ← withCloseTestMode "inject-after-release" do
      let handle ← Task.MonadAsync.spawn
        (captureClient (Nats.Transport.LeanIn.Client.close client))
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
  let refusedPort ← NatsTransportLeanInTest.ClientPeers.reserveClosedLoopbackPort
  let peer ← NatsTransportLeanInTest.ClientPeers.S3Peer.start
  let outcome ← runClient "C15/connect-refusal" do
    let hooks ← liftIOAsync Runtime.Hooks.new
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let refused ← attempt
      { endpoint := .tcp "127.0.0.1" refusedPort 65536, connectTimeoutMs := 5000 }
    let healthy ← attempt
      { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000 }
    pure (refused, healthy)
  match outcome with
  | .error error => throw (IO.userError s!"C15/connect-refusal: {error}")
  | .ok (refused, healthy) =>
    pure
      [ { name := "c15-connect-refusal",
          holds := match refused with
            | .error (.connect (.connect _)) => true
            | _ => false,
          detail := renderAttempt refused },
        { name := "c15-connect-control", holds := healthy.isOk,
          detail := renderAttempt healthy } ]

/-- `c15-read-reset`: a 1 MiB publish leaves a bounded prefix read and a positive
unread remainder in the peer, which then closes the accepted connection without
a shutdown; the terminal read is `.transport (.transport (.io _))`. -/
private def c15ReadReset : IO (List Relation) := do
  let peer ← NatsTransportLeanInTest.ClientPeers.ResetPeer.start
    "l2.s4.c15.read" (NatsTransportLeanInTest.ClientPeers.s4Info 33554432)
  let outcome ← runClient "C15/read-reset" do
    let hooks ← liftIOAsync Runtime.Hooks.new
    let clock := Runtime.Clock.live hooks
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let client ← startClient
      { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000 }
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
  match outcome with
  | .error error => throw (IO.userError s!"C15/read-reset: {error}")
  | .ok relations => pure relations

/-- `c15-write-reset`: a bounded 16 MiB publish is observed pending, the peer
leaves a positive unread remainder and closes without a shutdown, and the
public publish returns `.transport (.transport (.io _))`. -/
private def c15WriteReset : IO (List Relation) := do
  let peer ← NatsTransportLeanInTest.ClientPeers.ResetPeer.start
    "l2.s4.c15.write" (NatsTransportLeanInTest.ClientPeers.s4Info 33554432)
  let outcome ← runClient "C15/write-reset" do
    let hooks ← liftIOAsync Runtime.Hooks.new
    let clock := Runtime.Clock.live hooks
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let client ← startClient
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
  match outcome with
  | .error error => throw (IO.userError s!"C15/write-reset: {error}")
  | .ok relations => pure relations

/-- `c15-tls-truncation`: a direct-TLS peer closes the accepted front socket
without `close_notify` after the public start succeeded, and the terminal read
is `.transport (.transport (.io _))`. -/
private def c15TlsTruncation : IO (List Relation) := do
  IO.FS.withTempDir fun directory => do
    match ← generateCertificate directory with
    | none =>
      throw (IO.userError "openssl could not create the TLS truncation certificate")
    | some (cert, key) =>
      let peer ← NatsTransportLeanInTest.ClientPeers.TlsPeer.start cert key
        (NatsTransportLeanInTest.ClientPeers.s4Info 33554432)
      let outcome ← try
        runClient "C15/tls-truncation" do
          let hooks ← liftIOAsync Runtime.Hooks.new
          let clock := Runtime.Clock.live hooks
          let _ ← Task.MonadAsync.spawn (peer.serve hooks clock)
          let _ ← Task.MonadAsync.spawn (peer.watchTruncate)
          let client ← startClient
            { endpoint := .tls "127.0.0.1" peer.port { caFile := some cert } 65536,
              connectTimeoutMs := 5000 }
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
                detail := renderDetailed detailed? } ]
      finally
        peer.shutdown
      match outcome with
      | .error error => throw (IO.userError s!"C15/tls-truncation: {error}")
      | .ok relations => pure relations

/-! ## `C15` — a failed `Client.start` releases the channel it opened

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
private def startMustFail (config : Nats.Transport.LeanIn.Config) :
    Task.EAsync IO.Error (Except Nats.Transport.LeanIn.ClientError Unit) := do
  match ← captureClient (Nats.Transport.LeanIn.Client.start config) with
  | .error error => pure (.error error)
  | .ok client => do
    let _ ← captureClient (Nats.Transport.LeanIn.Client.close client)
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

/-- Wait for the peer's connection `index` to record its typed `ECONNRESET` read
error, or report the deadline without raising so a missing release stays an
assertion. -/
private def awaitResetReadError (clock : Runtime.Clock) (events : IO (List String))
    (index : Nat) : Task.EAsync IO.Error (Option (List String)) := do
  let deadline ← liftIOAsync (do return (← clock.now) + 5000000000)
  awaitPeerLog clock events
    (fun entries => (entriesAfterAccept index entries).any resetReadErrorEntry)
    deadline

/-- Require the healthy control's same-detector end before the failing start. -/
private def requireControlEof (tag : String) (clock : Runtime.Clock)
    (events : IO (List String)) : Task.EAsync IO.Error Unit := do
  match ← awaitEofCount clock events 1 with
  | some _ => pure ()
  | none => throw (IO.userError s!"{tag}: the healthy control's EOF was not observed")

/-- `c15-start-post-open-error`: the test-only post-open seam throws the fixed
protocol failure after the channel opened; the typed error survives and the
peer observes the failed start's release on its second connection as the typed
`ECONNRESET` read error, never as a second EOF. -/
private def c15StartPostOpenError : IO (List Relation) := do
  let peer ← NatsTransportLeanInTest.ClientPeers.ProtocolPeer.start
  let outcome ← runClient "C15/start-post-open" do
    let hooks ← liftIOAsync Runtime.Hooks.new
    let clock := Runtime.Clock.live hooks
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let config : Nats.Transport.LeanIn.Config :=
      { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000 }
    let control ← attempt config
    unless control.isOk do
      throw (IO.userError s!"C15/start-post-open: the control start was \
{renderAttempt control}")
    match ← awaitAcceptedCount clock peer.events 1 with
    | some _ => pure ()
    | none =>
      throw (IO.userError
        "C15/start-post-open: the peer did not accept the control start")
    requireControlEof "C15/start-post-open" clock peer.events
    let failed ← withStartTestMode "fail-after-channel-open" (startMustFail config)
    let errorHolds := match failed with
      | .error (.protocol reason) => reason == "test-injected post-open start failure"
      | _ => false
    match ← awaitAcceptedCount clock peer.events 2 with
    | some _ => pure ()
    | none =>
      throw (IO.userError
        "C15/start-post-open: the peer did not accept the failing start")
    let observed? ← awaitResetReadError clock peer.events 2
    let entries ← match observed? with
      | some entries => pure entries
      | none => liftIOAsync peer.events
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
          holds := resetSeen && !eofSeen,
          detail := s!"the failed start's connection-2 entries were \
{repr secondConnection}" } ]
  match outcome with
  | .error error => throw (IO.userError s!"C15/start-post-open: {error}")
  | .ok relations => pure relations

/-- `c15-start-tcp-greeting-error`: the peer accepts the failure connection and
half-closes its write side before `INFO`; the start reports the peer's end and
releases its channel. -/
private def c15StartTcpGreetingError : IO (List Relation) := do
  let peer ← NatsTransportLeanInTest.ClientPeers.StartErrorPeer.start .greetingEof
  let outcome ← runClient "C15/start-tcp-greeting" do
    let hooks ← liftIOAsync Runtime.Hooks.new
    let clock := Runtime.Clock.live hooks
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let config : Nats.Transport.LeanIn.Config :=
      { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000 }
    let control ← attempt config
    unless control.isOk do
      throw (IO.userError s!"C15/start-tcp-greeting: the control start was \
{renderAttempt control}")
    requireControlEof "C15/start-tcp-greeting" clock peer.events
    let failed ← startMustFail config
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
  match outcome with
  | .error error => throw (IO.userError s!"C15/start-tcp-greeting: {error}")
  | .ok relations => pure relations

/-- `c15-start-tcp-pong-error`: the peer sends `INFO`, parses `CONNECT` and the
startup `PING`, then half-closes without answering the `PING` while keeping its
read armed; the start reports the peer's end and releases its channel. -/
private def c15StartTcpPongError : IO (List Relation) := do
  let peer ← NatsTransportLeanInTest.ClientPeers.StartErrorPeer.start
    .withholdStartupPong
  let outcome ← runClient "C15/start-tcp-pong" do
    let hooks ← liftIOAsync Runtime.Hooks.new
    let clock := Runtime.Clock.live hooks
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let config : Nats.Transport.LeanIn.Config :=
      { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000 }
    let control ← attempt config
    unless control.isOk do
      throw (IO.userError s!"C15/start-tcp-pong: the control start was \
{renderAttempt control}")
    requireControlEof "C15/start-tcp-pong" clock peer.events
    let failed ← startMustFail config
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
  match outcome with
  | .error error => throw (IO.userError s!"C15/start-tcp-pong: {error}")
  | .ok relations => pure relations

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
      let peer ← NatsTransportLeanInTest.ClientPeers.TlsPeer.startForStartError
        cert key (NatsTransportLeanInTest.ClientPeers.s4Info 33554432)
      let outcome ← try
        runClient "C15/start-tls-pong" do
          let hooks ← liftIOAsync Runtime.Hooks.new
          let clock := Runtime.Clock.live hooks
          let _ ← Task.MonadAsync.spawn (peer.serve hooks clock)
          let config : Nats.Transport.LeanIn.Config :=
            { endpoint := .tls "127.0.0.1" peer.port { caFile := some cert } 65536,
              connectTimeoutMs := 5000 }
          let control ← attempt config
          unless control.isOk do
            throw (IO.userError s!"C15/start-tls-pong: the control start was \
{renderAttempt control}")
          requireControlEof "C15/start-tls-pong" clock peer.events
          let failed ← startMustFail config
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
                detail := s!"the peer's client-end count after the failed start was {eofSeen}" } ]
      finally
        peer.shutdown
      match outcome with
      | .error error => throw (IO.userError s!"C15/start-tls-pong: {error}")
      | .ok relations => pure relations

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
          let trustedPeer ← NatsTransportLeanInTest.ClientPeers.TlsPeer.start
            trustedCert trustedKey
            (NatsTransportLeanInTest.ClientPeers.s4Info 33554432)
          let trustedOutcome ← try
            runClient "C16/trusted-tls" do
              let hooks ← liftIOAsync Runtime.Hooks.new
              let clock := Runtime.Clock.live hooks
              let _ ← Task.MonadAsync.spawn (trustedPeer.serve hooks clock)
              let trusted ← attempt
                { endpoint :=
                    .tls "127.0.0.1" trustedPeer.port { caFile := some trustedCert } 65536,
                  connectTimeoutMs := 5000 }
              let deadline ← liftIOAsync (do return (← clock.now) + 5000000000)
              let entries? ← awaitPeerLog clock trustedPeer.events
                (fun entries => entries.contains "CONNECT parsed") deadline
              pure (trusted, entries?)
          finally
            trustedPeer.shutdown
          match trustedOutcome with
          | .error error => throw (IO.userError s!"C16/trusted-tls: {error}")
          | .ok (trusted, trustedEntries?) =>
            -- Pass 2: the ordinary TCP raw-detector positive control on the same
            -- loopback endpoint, after the trusted pass retired its listener.
            let tcpPeer ← NatsTransportLeanInTest.ClientPeers.RawConnectPeer.startAt
              trustedPeer.port
            let tcpOutcome ← runClient "C16/plaintext-control" do
              let hooks ← liftIOAsync Runtime.Hooks.new
              let clock := Runtime.Clock.live hooks
              let _ ← Task.MonadAsync.spawn (tcpPeer.serve hooks)
              let control ← attempt
                { endpoint := .tcp "127.0.0.1" tcpPeer.port 65536,
                  connectTimeoutMs := 5000 }
              let deadline ← liftIOAsync (do return (← clock.now) + 5000000000)
              let entries? ← awaitPeerLog clock tcpPeer.events
                (fun entries => entries.contains "raw CONNECT" &&
                  entries.contains "CONNECT parsed") deadline
              let seen ← liftIOAsync tcpPeer.rawConnectSeen
              pure (control, seen, entries?)
            match tcpOutcome with
            | .error error =>
              throw (IO.userError s!"C16/plaintext-control: {error}")
            | .ok (control, seen, entries?) =>
              -- Pass 3: a fresh listener binds the same host and port, presents
              -- certificate A, and the caller trusts unrelated B. The
              -- direct-TLS endpoint is therefore identical to pass 1's.
              let peer ← NatsTransportLeanInTest.ClientPeers.TlsPeer.startAt
                trustedPeer.port trustedCert trustedKey
                (NatsTransportLeanInTest.ClientPeers.s4Info 33554432)
              let untrustedOutcome ← try
                runClient "C16/untrusted-tls" do
                  let hooks ← liftIOAsync Runtime.Hooks.new
                  let clock := Runtime.Clock.live hooks
                  let _ ← Task.MonadAsync.spawn (peer.serve hooks clock)
                  let before ← liftIOAsync peer.events
                  let beforeAccepts ← liftIOAsync peer.acceptedCount
                  let untrustedHandle ← Task.MonadAsync.spawn
                    (captureClient (Nats.Transport.LeanIn.Client.start
                      { endpoint :=
                          .tls "127.0.0.1" peer.port { caFile := some unrelatedCert } 65536,
                        connectTimeoutMs := 5000 }))
                  let untrusted? ← awaitHandle clock 5000 untrustedHandle
                  let untrusted : Except Nats.Transport.LeanIn.ClientError Unit ←
                    match untrusted? with
                    | none =>
                      throw (IO.userError
                        "C16: the untrusted TLS start did not return within its bound")
                    | some (.error error) =>
                      throw (IO.userError s!"C16: the untrusted TLS start raised {error}")
                    | some (.ok (.error error)) => pure (.error error)
                    | some (.ok (.ok client)) => do
                      let _ ← captureClient (Nats.Transport.LeanIn.Client.close client)
                      pure (.ok ())
                  sleepMs clock 300
                  let after ← liftIOAsync peer.events
                  let afterAccepts ← liftIOAsync peer.acceptedCount
                  let rawSeen ← liftIOAsync peer.rawConnectSeen
                  pure (untrusted, after.drop before.length, beforeAccepts,
                        afterAccepts, rawSeen)
              finally
                peer.shutdown
              match untrustedOutcome with
              | .error error => throw (IO.userError s!"C16/untrusted-tls: {error}")
              | .ok (untrusted, grown, beforeAccepts, afterAccepts, rawSeen) =>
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

/-- `c17-malformed-protocol-terminal`: a malformed server frame ends the public
terminal wait with `.protocol reason` whose reason begins `malformed server
frame: `, and the peer observes client EOF after that result. -/
private def c17Malformed : IO (List Relation) := do
  let peer ← NatsTransportLeanInTest.ClientPeers.ProtocolPeer.start
  let outcome ← runClient "C17/malformed-protocol" do
    let hooks ← liftIOAsync Runtime.Hooks.new
    let clock := Runtime.Clock.live hooks
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let client ← startClient
      { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000 }
    let waiter ← Task.MonadAsync.spawn do
      liftIOAsync (peer.note "waiter parked")
      let result ← captureClient (Nats.Transport.LeanIn.Client.waitClosedDetailed client)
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
  match outcome with
  | .error error => throw (IO.userError s!"C17: {error}")
  | .ok relations => pure relations

/-- `c18-invalid-command-no-effect`: an invalid publish is refused with
`.command (.publishSubject "bad.>")`, and the peer parses exactly the earlier
control PUB and the barrier PING, never the refused PUB. -/
private def c18InvalidCommand : IO (List Relation) := do
  let peer ← NatsTransportLeanInTest.ClientPeers.S3Peer.start
  let outcome ← runClient "C18/invalid-command" do
    let hooks ← liftIOAsync Runtime.Hooks.new
    let clock := Runtime.Clock.live hooks
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let client ← startClient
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
      (captureClient (Nats.Transport.LeanIn.Client.flush client 5000))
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
  match outcome with
  | .error error => throw (IO.userError s!"C18: {error}")
  | .ok relations => pure relations

/-! ## The C19 terminal-waiter contracts

The terminal result is one latched value every caller reads: concurrent waiters
and later calls on the same client must all receive the same typed cause, and
the channel is released only after that value is published. The peer-close and
transport-cause cases also bind the result to the peer's observed order and to
the parked mailbox readers. -/

/-- `c19-peer-close`: a peer FIN returns `.some .peerClosed`; the peer's armed
read stays pending until the waiter returned and only then observes client EOF. -/
private def c19PeerClose : IO (List Relation) := do
  let peer ← NatsTransportLeanInTest.ClientPeers.HalfClosePeer.start
    (NatsTransportLeanInTest.ClientPeers.s4Info 33554432) none
  let outcome ← runClient "C19/peer-close" do
    let hooks ← liftIOAsync Runtime.Hooks.new
    let clock := Runtime.Clock.live hooks
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let client ← startClient
      { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000 }
    let waiter ← Task.MonadAsync.spawn do
      liftIOAsync (peer.note "waiter parked")
      let result ← captureClient (Nats.Transport.LeanIn.Client.waitClosedDetailed client)
      liftIOAsync (peer.note "waitClosed returned")
      pure result
    let parkedDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
    match ← awaitPeerLog clock peer.events
        (fun entries => entries.contains "waiter parked") parkedDeadline with
    | none => throw (IO.userError "C19/peer-close: the waiter did not park")
    | some _ => pure ()
    peer.finishNow
    let armedDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
    match ← awaitPeerLog clock peer.events
        (fun entries => entries.contains "recv armed") armedDeadline with
    | none =>
      throw (IO.userError "C19/peer-close: the peer did not arm its read after the FIN")
    | some _ => pure ()
    let detailed? ← awaitHandle clock 5000 waiter
    let eofDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
    let eof? ← awaitPeerLog clock peer.events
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
  match outcome with
  | .error error => throw (IO.userError s!"C19/peer-close: {error}")
  | .ok relations => pure relations

/-- `c19-terminal-wait-replay`: two concurrent waiters and a later call on the
same client all receive the same protocol cause. -/
private def c19TerminalWaitReplay : IO (List Relation) := do
  let peer ← NatsTransportLeanInTest.ClientPeers.ProtocolPeer.start
  let outcome ← runClient "C19/terminal-wait-replay" do
    let hooks ← liftIOAsync Runtime.Hooks.new
    let clock := Runtime.Clock.live hooks
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let client ← startClient
      { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000 }
    let firstHandle ← Task.MonadAsync.spawn do
      liftIOAsync (peer.note "waiter A launched")
      captureClient (Nats.Transport.LeanIn.Client.waitClosedDetailed client)
    let secondHandle ← Task.MonadAsync.spawn do
      liftIOAsync (peer.note "waiter B launched")
      captureClient (Nats.Transport.LeanIn.Client.waitClosedDetailed client)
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
  match outcome with
  | .error error => throw (IO.userError s!"C19/terminal-wait-replay: {error}")
  | .ok relations => pure relations

/-- `c19-transport-cause`: a caller publish fails on the reset connection, the
detailed result carries the same typed cause, and the parked reader ends. -/
private def c19TransportCause : IO (List Relation) := do
  let peer ← NatsTransportLeanInTest.ClientPeers.TransportCausePeer.start
    "l2.s4.c19.subject" "control-c19".toUTF8
    (NatsTransportLeanInTest.ClientPeers.s4Info 33554432)
  let outcome ← runClient "C19/transport-cause" do
    let hooks ← liftIOAsync Runtime.Hooks.new
    let clock := Runtime.Clock.live hooks
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let client ← startClient
      { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000 }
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
  match outcome with
  | .error error => throw (IO.userError s!"C19/transport-cause: {error}")
  | .ok relations => pure relations

/-- `c19-clean-close`: the public close succeeds, the detailed result is clean,
and the peer observes an orderly end. -/
private def c19CleanClose : IO (List Relation) := runS3 "C19/clean-close"
  fun peer config => do
    let hooks ← liftIOAsync Runtime.Hooks.new
    let clock := Runtime.Clock.live hooks
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let client ← startClient config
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
  fun peer config => do
    let hooks ← liftIOAsync Runtime.Hooks.new
    let clock := Runtime.Clock.live hooks
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let client ← startClient config
    let drainHandle ← Task.MonadAsync.spawn
      (captureClient (Nats.Transport.LeanIn.Client.drain client 5000))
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
  runS3 "C19/drain-close-error" fun peer config => do
    let hooks ← liftIOAsync Runtime.Hooks.new
    let clock := Runtime.Clock.live hooks
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let client ← startClient config
    let drainResult? ← withCloseTestMode "inject-after-release" do
      let handle ← Task.MonadAsync.spawn
        (captureClient (Nats.Transport.LeanIn.Client.drain client 5000))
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

/-- One drain-effect pass: park a public `Client.waitClosedDetailed` task, arm
the drain seam only after the start returned, and invoke public `Client.drain`
under a 5000 ms bound. The control pass leaves the close seam unset; the target
pass reports a typed channel-release failure after the real close. -/
private def c19DrainEffectPass (tag : String) (closeMode : Option String)
    (peer : NatsTransportLeanInTest.ClientPeers.S3Peer)
    (config : Nats.Transport.LeanIn.Config) :
    Task.EAsync IO.Error (List Relation) := do
  let hooks ← liftIOAsync Runtime.Hooks.new
  let clock := Runtime.Clock.live hooks
  let _ ← Task.MonadAsync.spawn (peer.serve hooks)
  let client ← startClient config
  liftIOAsync (setDrainTestMode "fail-flush-send")
  match closeMode with
  | some mode => liftIOAsync (setCloseTestMode mode)
  | none => pure ()
  let waiter ← Task.MonadAsync.spawn do
    liftIOAsync (noteS3 peer "wait-started")
    let result ← captureClient (Nats.Transport.LeanIn.Client.waitClosedDetailed client)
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
      (c19DrainEffectPass "C19/drain-effect-control" none)
  finally
    clearDrainTestMode
    clearCloseTestMode
  let target ← try
    runS3 "C19/drain-effect-target"
      (c19DrainEffectPass "C19/drain-effect-target" (some "inject-after-release"))
  finally
    clearDrainTestMode
    clearCloseTestMode
  pure (control ++ target)

/-- `c19-peer-close-cleanup-error-retrieved`: after a peer FIN the finalizer
holds the real channel release; a concurrent public close stays pending, then
returns the seam's typed failure, a later close replays it, the first terminal
result stays `.peerClosed`, and the peer observes the client EOF. -/
private def c19PeerCloseCleanupErrorRetrieved : IO (List Relation) := do
  let peer ← NatsTransportLeanInTest.ClientPeers.HalfClosePeer.start
    (NatsTransportLeanInTest.ClientPeers.s4Info 33554432) none
  let outcome ← try
    runClient "C19/peer-close-cleanup" do
      let hooks ← liftIOAsync Runtime.Hooks.new
      let clock := Runtime.Clock.live hooks
      let _ ← Task.MonadAsync.spawn (peer.serve hooks)
      let client ← startClient
        { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000 }
      liftIOAsync clearCloseGate
      liftIOAsync (setCloseTestMode "hold-before-release-then-inject")
      let waiter ← Task.MonadAsync.spawn do
        liftIOAsync (peer.note "waiter parked")
        let result ← captureClient (Nats.Transport.LeanIn.Client.waitClosedDetailed client)
        liftIOAsync (peer.note "waitClosed returned")
        pure result
      let parkedDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
      match ← awaitPeerLog clock peer.events
          (fun entries => entries.contains "waiter parked") parkedDeadline with
      | none =>
        throw (IO.userError "C19/peer-close-cleanup: the waiter did not park")
      | some _ => pure ()
      peer.finishNow
      let armedDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
      match ← awaitPeerLog clock peer.events
          (fun entries => entries.contains "recv armed") armedDeadline with
      | none =>
        throw (IO.userError
          "C19/peer-close-cleanup: the peer did not arm its read after the FIN")
      | some _ => pure ()
      let detailed? ← awaitHandle clock 5000 waiter
      awaitCloseGateEntered clock 5000
      liftIOAsync (peer.note "close gate entered")
      let closeHandle ← Task.MonadAsync.spawn
        (captureClient (Nats.Transport.LeanIn.Client.close client))
      sleepMs clock 100
      let held? ← awaitHandle clock 1 closeHandle
      liftIOAsync (setCloseGate "released")
      let eofDeadline ← liftIOAsync (do return (← clock.now) + 5000000000)
      let eof? ← awaitPeerLog clock peer.events
        (fun entries => entries.contains "client EOF observed") eofDeadline
      let closeRes? ← awaitHandle clock 5000 closeHandle
      let laterRes? ← closeWithin clock 5000 client
      let entries ← liftIOAsync peer.events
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
  finally
    setCloseGate "released"
    clearCloseTestMode
    clearCloseGate
  match outcome with
  | .error error => throw (IO.userError s!"C19/peer-close-cleanup: {error}")
  | .ok relations => pure relations

/-! ## The C20 post-terminal refusal contracts

Once the shared finalizer has ended the client, ordinary public commands such
as `Client.publish` are refused with the client layer's typed `Phase.closed`
shape before they can write. `Client.close` and an initiating clean drain are
the exception: they return their own typed cleanup outcome, and a later close
replays a stored cleanup failure instead of that phase refusal. The protocol
case starts from a core session that is already closed; the transport case
starts from a core session still open after a peer FIN and exercises the Client
layer's own guard. -/

/-- `c20-protocol-terminal-phase-refusal`: after a malformed-frame terminal and
peer EOF, a publish is refused with the protocol reason and nothing follows the
control PUB on the wire. -/
private def c20ProtocolTerminal : IO (List Relation) := do
  let peer ← NatsTransportLeanInTest.ClientPeers.ProtocolPeer.start
  let outcome ← runClient "C20/protocol-terminal" do
    let hooks ← liftIOAsync Runtime.Hooks.new
    let clock := Runtime.Clock.live hooks
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let client ← startClient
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
      let result ← captureClient (Nats.Transport.LeanIn.Client.waitClosedDetailed client)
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
  match outcome with
  | .error error => throw (IO.userError s!"C20/protocol: {error}")
  | .ok relations => pure relations

/-- The exact marker the C20 calibration connection sends after the peer FIN. -/
private def c20DetectorMarker : String := "c20-detector-positive-control"

/-- `c20-post-terminal-byte-detector-control`: a separate `HalfClosePeer`
control connection runs the same `collect` detector; after its FIN and
`recv armed` barrier a raw probe sends the exact marker, which the control log
records once before a true `.ok none` EOF. -/
private def c20PostTerminalByteDetectorControl : IO (List Relation) := do
  let peer ← NatsTransportLeanInTest.ClientPeers.HalfClosePeer.start
    (NatsTransportLeanInTest.ClientPeers.s4Info 33554432) none
  let outcome ← runClient "C20/detector-control" do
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
  match outcome with
  | .error error => throw (IO.userError s!"C20/detector-control: {error}")
  | .ok relations => pure relations

/-- `c20-transport-terminal-phase-refusal`: after a peer FIN terminal, the
Client layer's guard refuses a publish with the peer-close phase and no byte
follows the control PUB. -/
private def c20TransportTerminal : IO (List Relation) := do
  let peer ← NatsTransportLeanInTest.ClientPeers.HalfClosePeer.start
    (NatsTransportLeanInTest.ClientPeers.s4Info 33554432)
    (some "l2.s4.c20.transport.control")
  let outcome ← runClient "C20/transport-terminal" do
    let hooks ← liftIOAsync Runtime.Hooks.new
    let clock := Runtime.Clock.live hooks
    let _ ← Task.MonadAsync.spawn (peer.serve hooks)
    let client ← startClient
      { endpoint := .tcp "127.0.0.1" peer.port 65536, connectTimeoutMs := 5000 }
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
      let result ← captureClient (Nats.Transport.LeanIn.Client.waitClosedDetailed client)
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
  match outcome with
  | .error error => throw (IO.userError s!"C20/transport: {error}")
  | .ok relations => pure relations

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

/-- The `tcp` selector: the accepted route, the WebSocket refusals, the gated
handshake, the no-greeting deadline, the held transition's wire order, and the
real broker's per-subscription deliveries. -/
private def runTcp : IO UInt32 := do
  unless ← checkBrokerVersion do return 2
  let failedRef ← IO.mkRef false
  try
    step failedRef scenarioC1Tcp
    step failedRef scenarioC1Unsupported
    step failedRef scenarioC2Tcp
    step failedRef scenarioC3Tcp
    step failedRef scenarioC4
    step failedRef scenarioC5Tcp
    step failedRef scenarioC7Tcp
    finishAccumulated "tcp" failedRef
  catch error =>
    setupFailure s!"tcp: {error}"

/-- The `tls` selector: the accepted direct-TLS route, the gated handshake, the
no-greeting preface deadline, and the real broker's per-subscription deliveries
over direct TLS. -/
private def runTls : IO UInt32 := do
  unless ← checkBrokerVersion do return 2
  let failedRef ← IO.mkRef false
  try
    step failedRef scenarioC1Tls
    step failedRef scenarioC2Tls
    step failedRef scenarioC3Tls
    step failedRef scenarioC5Tls
    step failedRef scenarioC7Tls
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
malformed-frame terminal, and a refused command with no wire effect. -/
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
    finishAccumulated "errors" failedRef
  catch error =>
    setupFailure s!"errors: {error}"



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

/-- The driver's entry point: no argument runs every scheme and lifecycle
contract; a named selector runs that one scenario family. -/
def main (args : List String) : IO UInt32 :=
  match args with
  | [] => runAll [("tcp", runTcp), ("tls", runTls), ("lifecycle", runLifecycle),
                  ("errors", runErrors)] 0
  | ["tcp"] => runTcp
  | ["tls"] => runTls
  | ["lifecycle"] => runLifecycle
  | ["errors"] => runErrors
  | selector => do
    IO.eprintln s!"client-contract|setup|unknown selector {selector}"
    return 2
