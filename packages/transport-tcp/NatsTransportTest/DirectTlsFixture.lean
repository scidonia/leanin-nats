/-
  The direct-TLS fixtures the TCP contracts drive.

  The scenarios that need a real TLS-required NATS listener start a
  `nats-server` 2.15.3 for the duration of a run.  Its certificate is signed by
  a certificate authority generated for the run, so the client's `caFile` is a
  trust anchor this fixture controls; a second authority there signs nothing
  the listener presents, which is what the chain-refusal scenario uses.  The
  server's client port binds loopback on a port the OS chooses, and the run
  reads the `tls://127.0.0.1:<port>` URL from the server's ports file, the same
  way the plaintext broker fixture reads its URL.

  The server runs with `debug: true` and `trace: true` into a log file inside
  the run's temporary directory.  Its trace lines carry the connection id
  (`cid:<n>`), so the direct scenario can bind a TLS handshake, a parsed
  `CONNECT`, a `PUB` with its payload, and the flush `PING`/`PONG` to the very
  same connection instead of to whatever else the server did.  The parsers read
  fields (the `CONNECT` options object through `Nats.Info.parse`, the `PUB`
  subject and declared size, and the traced payload bytes) rather than matching
  the whole line.

  The scenarios that need a peer which never completes TLS start a plain
  loopback listener instead.  One records the client's `ClientHello` and then
  sends nothing; another sends one `INFO` with a plaintext suffix in a single
  write and records what follows.  Both also accept control connections that
  carry a literal `CONNECT` line or a literal TLS record header, so an absence
  assertion is made only after the same parser in the same run has recognized a
  positive control.

  The abrupt-termination scenario reaches the real listener through a loopback
  byte relay.  The relay never parses the TLS records: it copies the client's
  bytes to the real broker and, once the fixture asks it to, withholds the
  broker's bytes on the way back.  That is what holds a `flush` awaiting its
  `PONG` while the broker's trace shows the `PING`; killing the broker and
  releasing the withheld path then presents the client with a stream that ended
  without a TLS `close_notify`.  Certificate verification is still end to end,
  between the client and the real listener.

  Nothing here reaches a public certificate authority, a remote host, or a
  network outside loopback.  No certificate, key, server process, relay, or
  temporary file outlives the action it serves.
-/
import Nats.Info
import Std.Async
import Std.Async.Select
import Std.Async.TCP
import Std.Async.Timer
import Std.Sync.Channel

namespace Nats.Transport.TCP.Test.Contract

open Std
open Std.Async

/-! ## Shared helpers -/

/-- Sleep for a number of milliseconds without blocking the runtime's thread. -/
def sleepMillis (milliseconds : Nat) : IO Unit :=
  Async.block do
    let sleep ← Sleep.mk (Std.Time.Millisecond.Offset.ofNat milliseconds)
    Sleep.wait sleep

/-- Report one scenario under its own name, with the outcome it observed
instead when it did not hold.  A passing scenario carries no detail. -/
def report (name : String) (detail : Option String) : IO UInt32 := do
  match detail with
  | none => IO.println s!"PASS  {name}"; return 0
  | some text => do
    IO.println s!"FAIL  {name}"
    for line in text.splitOn "\n" do
      IO.println s!"      {line}"
    return 1

/-- Poll `ready` until it holds or `deadline` passes. -/
partial def pollUntil (deadline : Nat) (ready : IO Bool) : IO Bool := do
  if ← ready then
    return true
  if (← IO.monoMsNow) ≥ deadline then
    return false
  sleepMillis 5
  pollUntil deadline ready

/-- Wait for a promise for at most `milliseconds`; `true` when it resolved. -/
def awaitPromise (promise : IO.Promise Unit) (milliseconds : Nat) : IO Bool := do
  let deadline ← IO.monoMsNow
  pollUntil (deadline + milliseconds) (do return ← promise.isResolved)

/-- Wait at most `milliseconds` for a task; `none` when the wait ran out.

A task that outlives the wait is the caller's to clean up: closing the client
ends whatever it is waiting on. -/
def awaitWithin (task : Task α) (milliseconds : Nat) : IO (Option α) := do
  let deadline ← IO.monoMsNow
  if ← pollUntil (deadline + milliseconds) (do return ← IO.hasFinished task) then
    return some (← IO.wait task)
  else
    return none

/-! ## The real TLS listener -/

/-- A temporary certificate authority: its key and its self-signed certificate. -/
private structure Authority where
  key : System.FilePath
  certificate : System.FilePath

/-- A running TLS-required `nats-server` and the material that verifies it. -/
structure TlsBroker where
  /-- The loopback host the listener is reached at. -/
  host : String
  /-- The client port the server bound. -/
  port : UInt16
  /-- The authority that signs the listener's certificate. -/
  caFile : System.FilePath
  /-- An authority that does not vouch for this listener. -/
  otherCaFile : System.FilePath
  /-- The server's trace log. -/
  traceFile : System.FilePath
  /-- The trace log's current contents. -/
  trace : IO String
  /-- Terminate the server abruptly, without a TLS `close_notify`: send it
  `SIGKILL` and reap it.  Idempotent, and a later cleanup does nothing. -/
  abruptStop : IO Unit

/-- Whether a character is an ASCII digit. -/
private def isDigit (char : Char) : Bool :=
  decide ('0' ≤ char ∧ char ≤ '9')

/-- Run an external tool to completion, reporting its diagnostics when it fails. -/
private def runTool (command : String) (args : Array String) : IO Unit := do
  let output ← IO.Process.output { cmd := command, args := args }
  if output.exitCode != 0 then
    throw (IO.userError
      s!"{command} exited with status {output.exitCode}:\n{output.stderr}")

/-- Generate a self-signed certificate authority in `directory`.  The key is
left unencrypted because the fixture is temporary. -/
private def generateAuthority (directory : System.FilePath) (stem : String) : IO Authority := do
  let key := directory / s!"{stem}.key"
  let certificate := directory / s!"{stem}.pem"
  runTool "openssl" #[
    "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256", "-days", "2",
    "-keyout", toString key, "-out", toString certificate,
    "-subj", s!"/CN={stem}",
    "-addext", "basicConstraints=critical,CA:TRUE",
    "-addext", "keyUsage=critical,keyCertSign,cRLSign"]
  return { key, certificate }

/-- Sign the listener's certificate with `authority`, carrying `san` as its
only subject alternative name. -/
private def generateServerCertificate (directory : System.FilePath) (authority : Authority)
    (san : String) : IO (System.FilePath × System.FilePath) := do
  let key := directory / "server.key"
  let request := directory / "server.csr"
  let certificate := directory / "server.pem"
  let extensions := directory / "server.ext"
  IO.FS.writeFile extensions <|
    "basicConstraints=critical,CA:FALSE\n" ++
    "keyUsage=critical,digitalSignature,keyEncipherment\n" ++
    "extendedKeyUsage=serverAuth\n" ++
    s!"subjectAltName={san}\n"
  runTool "openssl" #[
    "req", "-new", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", toString key, "-out", toString request,
    "-subj", "/CN=direct TLS fixture server"]
  runTool "openssl" #[
    "x509", "-req", "-in", toString request,
    "-CA", toString authority.certificate, "-CAkey", toString authority.key,
    "-CAserial", toString (directory / "ca.srl"), "-CAcreateserial",
    "-days", "2", "-sha256", "-out", toString certificate,
    "-extfile", toString extensions]
  return (certificate, key)

/-- The server configuration: an OS-chosen client port on `bindHost`, debug
and trace logging into `logFile`, and the client listener requiring TLS. -/
private def configuration (bindHost : String) (certificate key : System.FilePath)
    (logFile : System.FilePath) : String :=
  s!"host: \"{bindHost}\"\n" ++
  "port: -1\n" ++
  "debug: true\n" ++
  "trace: true\n" ++
  s!"log_file: \"{logFile}\"\n" ++
  "tls {\n" ++
  s!"  cert_file: \"{certificate}\"\n" ++
  s!"  key_file: \"{key}\"\n" ++
  "}\n"

/-- The client port from a ports file's `tls://127.0.0.1:` URL.

A TLS client listener makes `nats-server` report `tls://` URLs, so the fixture
reads the listener it asked for rather than the plaintext form. -/
def tlsPort? (ports : String) : Option UInt16 :=
  let marker := "tls://127.0.0.1:"
  match ports.splitOn marker with
  | _ :: after :: _ =>
    let digits := after.toList.takeWhile isDigit
    match (String.ofList digits).toNat? with
    | some port => some port.toUInt16
    | none => none
  | _ => none

/-- Wait for the server's ports file, then read the TLS listener's port from it.

The server writes the file once it has bound its listeners, so its appearance
is the earliest moment the port is known.  A child that has already exited is
reported as a failed start, with the diagnostics it left behind, rather than
waited on for the whole deadline. -/
partial def waitForTlsPort {cfg : IO.Process.StdioConfig} (directory : System.FilePath)
    (child : IO.Process.Child cfg) (stderrText : IO String) (remaining : Nat) :
    IO UInt16 := do
  if remaining == 0 then
    throw (IO.userError
      "nats-server did not write a ports file within the deadline; \
       is it installed and able to listen on 127.0.0.1?")
  else
    let entries ← directory.readDir
    match entries.find? (fun entry => entry.fileName.endsWith ".ports") with
    | some entry =>
      let ports ← IO.FS.readFile (IO.FS.DirEntry.path entry)
      match tlsPort? ports with
      | some port => return port
      | none =>
        throw (IO.userError s!"nats-server wrote a ports file with no loopback TLS URL: {ports}")
    | none =>
      match ← child.tryWait with
      | some code =>
        let diagnostics ← stderrText
        throw (IO.userError
          s!"nats-server exited with status {code} before writing its ports file\n{diagnostics}")
      | none =>
        sleepMillis 20
        waitForTlsPort directory child stderrText (remaining - 1)

/-- Generate the fixture's certificate material, start a TLS-required
`nats-server` on loopback, and run `action` against it.

`san` is the certificate's only subject alternative name: the loopback address
for the peers that must verify, a different name for the scenario that must
not.  The server is stopped and the directory removed however the action ends. -/
def withTlsBrokerOn (bindHost : String) (san : String)
    (action : TlsBroker → IO α) : IO α :=
  IO.FS.withTempDir fun directory => do
    let authority ← generateAuthority directory "ca"
    let otherAuthority ← generateAuthority directory "other-ca"
    let (certificate, key) ← generateServerCertificate directory authority san
    let logFile := directory / "trace.log"
    let configPath := directory / "nats.conf"
    IO.FS.writeFile configPath (configuration bindHost certificate key logFile)
    let child ← IO.Process.spawn
      { cmd := "nats-server"
        args := #["-c", toString configPath, "--ports_file_dir", toString directory]
        stdout := .null
        stderr := .piped }
    let stderrTask ← IO.asTask child.stderr.readToEnd
    let stderrText : IO String := do
      match ← IO.wait stderrTask with
      | .ok text => return text
      | .error _ => return ""
    let stopped ← IO.mkRef false
    let stop : IO Unit := do
      if ← stopped.get then
        return ()
      stopped.set true
      match ← child.tryWait with
      | some _ => pure ()
      | none => do
        child.kill
        sleepMillis 100
        match ← child.tryWait with
        | some _ => pure ()
        | none => do
          let _ ← IO.Process.output
            { cmd := "kill", args := #["-9", toString child.pid] }
          let _ ← child.wait
          pure ()
    -- An end of the peer that leaves no time for a TLS `close_notify`: the
    -- broker is killed outright rather than asked to shut down, so the
    -- connection its client holds is cut mid-stream.  Marking it stopped keeps
    -- the ordinary cleanup below from signalling the reaped process again.
    let abruptStop : IO Unit := do
      if ← stopped.get then
        return ()
      stopped.set true
      match ← child.tryWait with
      | some _ => pure ()
      | none => do
        let _ ← IO.Process.output
          { cmd := "kill", args := #["-9", toString child.pid] }
        let _ ← child.wait
        pure ()
    let trace : IO String := do
      try
        return ← IO.FS.readFile logFile
      catch _ =>
        return ""
    try
      let port ← waitForTlsPort directory child stderrText 500
      action
        { host := "127.0.0.1", port, caFile := authority.certificate,
          otherCaFile := otherAuthority.certificate, traceFile := logFile, trace,
          abruptStop }
    finally
      stop

/-- The common fixture: the listener binds only `127.0.0.1`. -/
def withTlsBroker (san : String) (action : TlsBroker → IO α) : IO α :=
  withTlsBrokerOn "127.0.0.1" san action

/-! ## The server trace -/

/-- One trace line, with the connection id the server named it by and the
line's text after that id. -/
structure TraceRow where
  /-- The connection id the line names, or the server's own id when the line
  names none. -/
  cid : Nat
  /-- The line's text after the connection id. -/
  text : String

/-- Drop the quoted client tag a server line carries after the connection id
once the client has identified itself (`"v0.1.0:Lean" - `), leaving the
protocol text the parsers read. -/
private def dropClientTag (text : String) : String :=
  if text.startsWith "\"" then
    match text.splitOn "\" - " with
    | _ :: after :: _ => after
    | _ => text
  else
    text

/-- The trace lines, each bound to the connection id it names.

A line without a `cid:` belongs to no client connection and is not this
module's to interpret.  A line that carries the client's own tag after its
connection id is reduced to the protocol text the parsers read. -/
def traceRows (trace : String) : List TraceRow :=
  (trace.splitOn "\n").filterMap fun line =>
    match line.splitOn " - cid:" with
    | _ :: rest :: _ =>
      match rest.splitOn " - " with
      | cidText :: tail =>
        match cidText.toNat? with
        | some cid => some { cid, text := dropClientTag (String.intercalate " - " tail) }
        | none => none
      | [] => none
    | _ => none

/-- The `CONNECT` options object a trace line carries, when the line is a
client `CONNECT`. -/
def TraceRow.connectOptions? (row : TraceRow) : Option String := do
  let inner ← row.text.dropPrefix? "<<- [CONNECT "
  let inner ← inner.dropSuffix? "]"
  return inner.toString

/-- The `CONNECT` options a trace row carries, parsed with the same parser the
client uses for a greeting's fields. -/
def TraceRow.connect? (row : TraceRow) : Option (Except String Nats.Info.Info) :=
  row.connectOptions?.map fun options => Nats.Info.parse options.toUTF8

/-- The subject and declared body size of a traced `PUB`. -/
def TraceRow.pub? (row : TraceRow) : Option (String × Nat) := do
  let inner ← row.text.dropPrefix? "<<- [PUB "
  let inner ← inner.dropSuffix? "]"
  match inner.toString.splitOn " " with
  | [subject, size] =>
    match size.toNat? with
    | some bytes => some (subject, bytes)
    | none => none
  | _ => none

/-- The payload a traced `MSG_PAYLOAD` carries, for the printable payloads the
contracts use. -/
def TraceRow.payload? (row : TraceRow) : Option String := do
  let inner ← row.text.dropPrefix? "<<- MSG_PAYLOAD: ["
  let inner ← inner.dropSuffix? "]"
  let inner ← inner.dropPrefix? "\""
  let inner ← inner.dropSuffix? "\""
  return inner.toString

/-- Whether the row records the listener's TLS handshake completing. -/
def TraceRow.tlsComplete (row : TraceRow) : Bool :=
  row.text.startsWith "TLS handshake complete"

/-- Whether the row records a client connection being created. -/
def TraceRow.created (row : TraceRow) : Bool :=
  row.text.startsWith "Client connection created"

/-- Whether the row records an inbound `PING`. -/
def TraceRow.pingIn (row : TraceRow) : Bool :=
  row.text == "<<- [PING]"

/-- Whether the row records an outbound `PONG`. -/
def TraceRow.pongOut (row : TraceRow) : Bool :=
  row.text == "->> [PONG]"

/-- The connection ids the trace records as client connections, in order. -/
def createdIds (rows : List TraceRow) : List Nat :=
  (rows.filter (fun row => row.created)).map (fun row => row.cid)

/-- The rows bound to one connection id, in trace order. -/
def rowsOf (rows : List TraceRow) (cid : Nat) : List TraceRow :=
  rows.filter (fun row => row.cid == cid)

/-- The index of the first row satisfying `test`. -/
def firstIndexOf (rows : List TraceRow) (test : TraceRow → Bool) : Option Nat :=
  (rows.zipIdx.find? (fun (row, _) => test row)).map (fun (_, index) => index)

/-- Poll the broker's trace until `ready` holds, or return the last read when
the deadline passes. -/
partial def pollTrace (broker : TlsBroker) (ready : List TraceRow → Bool)
    (milliseconds : Nat) : IO (List TraceRow) := do
  let deadline := (← IO.monoMsNow) + milliseconds
  let rec loop : IO (List TraceRow) := do
    let rows := traceRows (← broker.trace)
    if ready rows then return rows
    if (← IO.monoMsNow) ≥ deadline then return rows
    sleepMillis 10
    loop
  loop

/-! ## The raw-socket parsers -/

/-- The address a loopback fixture binds: `127.0.0.1`, with the given port (the
OS choosing it when the port is `0`). -/
def loopback (port : UInt16) : Std.Net.SocketAddress :=
  .v4 { addr := Std.Net.IPv4Addr.ofParts 127 0 0 1, port }

/-- Bind a loopback listener on a port the OS chooses. -/
def bindLoopback : IO (Std.Async.TCP.Socket.Server × UInt16) := do
  let server ← Std.Async.TCP.Socket.Server.mk
  server.bind (loopback 0)
  server.listen 8
  let bound ← server.getSockName
  let port :=
    match bound with
    | .v4 address => address.port
    | .v6 address => address.port
  return (server, port)

/-- Whether `bytes` begins with a TLS handshake record header
(`0x16`, version `0x03 0x01`..`0x04`). -/
def looksLikeClientHello (bytes : ByteArray) : Bool :=
  bytes.size ≥ 3 &&
    bytes.get! 0 == (0x16 : UInt8) &&
    bytes.get! 1 == (0x03 : UInt8) &&
    (let version := bytes.get! 2; (1 : UInt8) ≤ version && version ≤ (4 : UInt8))

/-- The complete CRLF-terminated lines in `bytes`, excluding a final partial
line. -/
private def completeLines (bytes : ByteArray) : List String :=
  ((String.fromUTF8? bytes).getD "").splitOn "\r\n" |>.dropLast

/-- The options object of the first complete `CONNECT` line in `bytes`. -/
def findConnectOptions (bytes : ByteArray) : Option String :=
  (completeLines bytes).findSome? fun line =>
    match line.dropPrefix? "CONNECT " with
    | some options => some options.toString
    | none => none

/-- The first complete `CONNECT` line in `bytes`, parsed with the same parser
the client uses for a greeting's fields.  `none` means no complete `CONNECT`
line is present; a parse failure is kept as the parser's own error. -/
def findConnect (bytes : ByteArray) : Option (Except String Nats.Info.Info) :=
  findConnectOptions bytes |>.map fun options => Nats.Info.parse options.toUTF8

/-- Send `bytes` on one loopback connection to `port`, then close it.

This is how a fixture presents a control to a peer's parser: the bytes go over
a socket, and the peer reads and classifies them with the same functions it
applies to the target. -/
def sendControlBytes (port : UInt16) (bytes : ByteArray) : IO Unit := do
  let client ← Std.Async.TCP.Socket.Client.mk
  try
    Async.block (Std.Async.TCP.Socket.Client.connect client (loopback port))
    Async.block (Std.Async.TCP.Socket.Client.send client bytes)
  finally
    try Async.block (Std.Async.TCP.Socket.Client.shutdown client) catch _ => pure ()

/-! ## A peer that accepts TLS and then answers nothing -/

/-- The greeting the stalling peer sends: plaintext, with the default payload
limit and no TLS demand, so a client that reads it continues to the handshake
it is about to stall. -/
private def noTlsGreeting : String :=
  "INFO {\"max_payload\":1048576,\"tls_required\":false}\r\n"

/-- Read from `client` until it closes, appending every chunk to `sink`. -/
private partial def readInto (client : Std.Async.TCP.Socket.Client) (sink : IO.Ref ByteArray)
    (onChunk : ByteArray → IO Unit) : Async Unit := do
  repeat
    match ← client.recv? 65536 with
    | none => break
    | some bytes =>
      if !bytes.isEmpty then
        sink.modify (· ++ bytes)
        onChunk bytes

/-- The stalling peer's target dialogue: greet, read the client's bytes while
watching for a TLS handshake record, then hold the connection open without
sending a TLS record. -/
private def stallTarget (client : Std.Async.TCP.Socket.Client) (sink : IO.Ref ByteArray)
    (helloSeen : IO.Promise Unit) : Async Unit := do
  client.send noTlsGreeting.toUTF8
  let onChunk (_ : ByteArray) : IO Unit := do
    let all ← sink.get
    if !(← helloSeen.isResolved) && all.size ≥ 5 && looksLikeClientHello all then
      IO.Promise.resolve () helloSeen
  readInto client sink onChunk

/-- The stalling peer's control dialogue: read one control connection to its
end and record the parsed `CONNECT` it carried, when it carried one. -/
private def stallControl (client : Std.Async.TCP.Socket.Client)
    (controlConnect : IO.Ref (Option (Except String Nats.Info.Info))) : Async Unit := do
  let sink ← IO.mkRef ByteArray.empty
  readInto client sink (fun _ => pure ())
  match findConnect (← sink.get) with
  | some parsed => controlConnect.set (some parsed)
  | none => pure ()

/-- A loopback peer that accepts one TLS client, records its `ClientHello`,
and then sends no TLS record at all.  Later connections serve as detector
controls: each carries a literal `CONNECT` that the peer parses with the same
function it applied to the target. -/
structure StalledTlsPeer where
  /-- The loopback port the peer accepts on. -/
  port : UInt16
  /-- Every byte the target connection sent. -/
  targetBytes : IO.Ref ByteArray
  /-- Resolves once the target's TLS handshake record was read. -/
  helloSeen : IO.Promise Unit
  /-- Resolves once the target connection ended. -/
  targetEnded : IO.Promise Unit
  /-- The parsed `CONNECT` a control connection carried, when one did. -/
  controlConnect : IO.Ref (Option (Except String Nats.Info.Info))
  /-- Release the listener and any connection it holds, and wait for the
  accept task.  Idempotent. -/
  stop : IO Unit

/-- Bind a loopback listener, accept one TLS client and the controls after it,
and withhold every TLS record from the target. -/
def StalledTlsPeer.start : IO StalledTlsPeer := do
  let (server, port) ← bindLoopback
  let sink ← IO.mkRef ByteArray.empty
  let helloSeen ← IO.Promise.new
  let ended ← IO.Promise.new
  let controlConnect ← IO.mkRef (none : Option (Except String Nats.Info.Info))
  let stopping ←
    (Std.CloseableChannel.new (capacity := none) : IO (Std.CloseableChannel.Sync Unit))
  let active ← IO.mkRef (none : Option Std.Async.TCP.Socket.Client)
  let stopped ← IO.mkRef false
  let task ← IO.asTask do
    try
      Async.block do
        let mut first := true
        repeat
          let accepted : Selectable (Option Std.Async.TCP.Socket.Client) :=
            { selector := Std.Async.TCP.Socket.Server.acceptSelector server
              cont := fun client => pure (some client) }
          let released : Selectable (Option Std.Async.TCP.Socket.Client) :=
            { selector := Std.CloseableChannel.recvSelector stopping
              cont := fun _ => pure (none : Option Std.Async.TCP.Socket.Client) }
          match ← Selectable.one #[accepted, released] with
          | none => break
          | some client =>
            active.set (some client)
            if first then
              first := false
              stallTarget client sink helloSeen
              IO.Promise.resolve () ended
            else
              stallControl client controlConnect
            active.set none
    catch _ => pure ()
  let stop : IO Unit := do
    if ← stopped.get then
      return ()
    stopped.set true
    Std.CloseableChannel.Sync.close stopping
    match ← active.get with
    | some client => (try Async.block (Std.Async.TCP.Socket.Client.shutdown client) catch _ => pure ())
    | none => pure ()
    let _ ← awaitWithin task 2000
    pure ()
  return { port, targetBytes := sink, helloSeen, targetEnded := ended, controlConnect, stop }

/-! ## A peer that sends `INFO` and a plaintext suffix in one write -/

/-- The greeting the tail peer sends, followed by a plaintext protocol
suffix in the same write. -/
private def infoWithTail : String :=
  "INFO {\"max_payload\":1048576,\"tls_required\":false}\r\n" ++
  "PUB tls.tail 4\r\nEVIL\r\n"

/-- A loopback peer that sends `INFO` with a plaintext suffix in one write, then
records what the target sends.  Later connections serve as detector controls:
each carries a literal TLS record header or a literal `CONNECT`. -/
structure TlsTailPeer where
  /-- The loopback port the peer accepts on. -/
  port : UInt16
  /-- Every byte the target connection sent. -/
  targetBytes : IO.Ref ByteArray
  /-- Resolves once the target connection ended. -/
  targetEnded : IO.Promise Unit
  /-- Whether a control connection carried a TLS handshake record. -/
  controlHello : IO.Ref Bool
  /-- The parsed `CONNECT` a control connection carried, when one did. -/
  controlConnect : IO.Ref (Option (Except String Nats.Info.Info))
  /-- Release the listener and any connection it holds, and wait for the
  accept task.  Idempotent. -/
  stop : IO Unit

/-- The tail peer's control dialogue: read one control connection to its end
and classify it with the same record-header and `CONNECT` parsers the target's
absence is checked with. -/
private def tailControl (client : Std.Async.TCP.Socket.Client) (controlHello : IO.Ref Bool)
    (controlConnect : IO.Ref (Option (Except String Nats.Info.Info))) : Async Unit := do
  let sink ← IO.mkRef ByteArray.empty
  readInto client sink (fun _ => pure ())
  let bytes ← sink.get
  if looksLikeClientHello bytes then
    controlHello.set true
  match findConnect bytes with
  | some parsed => controlConnect.set (some parsed)
  | none => pure ()

/-- Bind a loopback listener and send the combined greeting in one write to the
first connection; serve detector controls after it. -/
def TlsTailPeer.start : IO TlsTailPeer := do
  let (server, port) ← bindLoopback
  let sink ← IO.mkRef ByteArray.empty
  let ended ← IO.Promise.new
  let controlHello ← IO.mkRef false
  let controlConnect ← IO.mkRef (none : Option (Except String Nats.Info.Info))
  let stopping ←
    (Std.CloseableChannel.new (capacity := none) : IO (Std.CloseableChannel.Sync Unit))
  let active ← IO.mkRef (none : Option Std.Async.TCP.Socket.Client)
  let stopped ← IO.mkRef false
  let task ← IO.asTask do
    try
      Async.block do
        let mut first := true
        repeat
          let accepted : Selectable (Option Std.Async.TCP.Socket.Client) :=
            { selector := Std.Async.TCP.Socket.Server.acceptSelector server
              cont := fun client => pure (some client) }
          let released : Selectable (Option Std.Async.TCP.Socket.Client) :=
            { selector := Std.CloseableChannel.recvSelector stopping
              cont := fun _ => pure (none : Option Std.Async.TCP.Socket.Client) }
          match ← Selectable.one #[accepted, released] with
          | none => break
          | some client =>
            active.set (some client)
            if first then
              first := false
              -- One write: the greeting and the suffix are handed to the socket
              -- together, so the pre-TLS reader sees the tail rather than a
              -- separate later byte stream.
              client.send infoWithTail.toUTF8
              readInto client sink (fun _ => pure ())
              IO.Promise.resolve () ended
            else
              tailControl client controlHello controlConnect
            active.set none
    catch _ => pure ()
  let stop : IO Unit := do
    if ← stopped.get then
      return ()
    stopped.set true
    Std.CloseableChannel.Sync.close stopping
    match ← active.get with
    | some client => (try Async.block (Std.Async.TCP.Socket.Client.shutdown client) catch _ => pure ())
    | none => pure ()
    let _ ← awaitWithin task 2000
    pure ()
  return { port, targetBytes := sink, targetEnded := ended, controlHello, controlConnect, stop }

/-! ## A loopback byte relay that can withhold the listener's side -/

/-- Copy bytes from `from` to `to`, dropping them when `dropping` holds.

The relay's upstream direction never drops: only the listener's bytes are
withheld.  When the source ends, `onEnd` runs once. -/
private def copyBytes (source destination : Std.Async.TCP.Socket.Client)
    (dropping : IO.Ref Bool) (dropAllowed : Bool) : Async Unit := do
  try
    repeat
      match ← source.recv? 65536 with
      | none => break
      | some bytes =>
        if bytes.isEmpty then
          pure ()
        else if dropAllowed && (← dropping.get) then
          pure ()
        else
          destination.send bytes
  catch _ => pure ()

/-- Shut a socket down, tolerating one that is already gone. -/
def shutdownQuietly (client : Std.Async.TCP.Socket.Client) : IO Unit := do
  try Async.block (Std.Async.TCP.Socket.Client.shutdown client) catch _ => pure ()

/-- A loopback byte relay between a client and a TLS listener.

The relay parses nothing: it copies bytes both ways, so the client's TLS
session is with the real listener and verifies that listener's certificate.
`hold` makes it withhold the listener's bytes, which is how a `flush` is kept
awaiting a `PONG`; `cut` releases the client's connection without a TLS
`close_notify`, so the client sees a truncated stream. -/
structure TlsRelay where
  /-- The loopback port the client connects to. -/
  port : UInt16
  /-- Withhold every byte the listener sends from now on. -/
  hold : IO Unit
  /-- End the client's connection without a TLS `close_notify`.  Idempotent. -/
  cut : IO Unit
  /-- Release everything the relay holds and wait for its tasks.  Idempotent. -/
  stop : IO Unit

/-- Start a relay in front of the TLS listener on `brokerPort`. -/
def TlsRelay.start (brokerPort : UInt16) : IO TlsRelay := do
  let (server, port) ← bindLoopback
  let holding ← IO.mkRef false
  let clientSlot ← IO.mkRef (none : Option Std.Async.TCP.Socket.Client)
  let brokerSlot ← IO.mkRef (none : Option Std.Async.TCP.Socket.Client)
  let stopping ←
    (Std.CloseableChannel.new (capacity := none) : IO (Std.CloseableChannel.Sync Unit))
  let stopped ← IO.mkRef false
  let task ← IO.asTask do
    try
      Async.block do
        let accepted : Selectable (Option Std.Async.TCP.Socket.Client) :=
          { selector := Std.Async.TCP.Socket.Server.acceptSelector server
            cont := fun client => pure (some client) }
        let released : Selectable (Option Std.Async.TCP.Socket.Client) :=
          { selector := Std.CloseableChannel.recvSelector stopping
            cont := fun _ => pure (none : Option Std.Async.TCP.Socket.Client) }
        match ← Selectable.one #[accepted, released] with
        | none => pure ()
        | some client =>
          clientSlot.set (some client)
          let broker ← Std.Async.TCP.Socket.Client.mk
          Async.block (Std.Async.TCP.Socket.Client.connect broker (loopback brokerPort))
          brokerSlot.set (some broker)
          -- The listener's direction is the one that can be withheld; the
          -- client's direction always reaches the listener.  Each direction
          -- ends when its source closes, and either end closes the other side
          -- so the client cannot be left with a half-open picture.
          let downstream ← IO.asTask do
            Async.block (copyBytes broker client holding true)
            shutdownQuietly client
          Async.block (copyBytes client broker holding false)
          shutdownQuietly broker
          let _ ← awaitWithin downstream 2000
    catch _ => pure ()
  let cut : IO Unit := do
    match ← clientSlot.get with
    | some client => shutdownQuietly client
    | none => pure ()
  let hold : IO Unit := do
    holding.set true
  let stop : IO Unit := do
    if ← stopped.get then
      return ()
    stopped.set true
    Std.CloseableChannel.Sync.close stopping
    match ← clientSlot.get with
    | some client => shutdownQuietly client
    | none => pure ()
    match ← brokerSlot.get with
    | some broker => shutdownQuietly broker
    | none => pure ()
    let _ ← awaitWithin task 3000
    pure ()
  return { port, hold, cut, stop }

end Nats.Transport.TCP.Test.Contract
