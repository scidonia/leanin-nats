/-
  WSS2 — A `wss://` client publishes and flushes over the verified listener.

  Actor: a NATS application using the public `Nats.Transport.WS.Channel.connect`
  and then the public `Nats.Transport.WS.start`.
  Boundary: the public connection APIs — `Channel.connect` for the preflight,
  then `start`, `Client.publish` and `Client.flush` for the subject connection.
  Given: a loopback `nats-server` 2.15.3 TLS WebSocket listener whose
  certificate is signed by a temporary authority generated for the run and
  carries only `subjectAltName=IP:127.0.0.1`, started with `-DV` so its protocol
  trace is captured, and `SSL_CERT_FILE` set explicitly to that authority.
  When: the application connects a bare `Channel` to the listener, reads the
  greeting as the core's `Nats.Info`, and closes it; then it starts a client
  with `Config.scheme := .wss` on the same listener, publishes one subject and
  payload, and flushes with a finite timeout.
  Then: the greeting the `Channel` read parses with `Nats.Info.parse` and
  reports `tlsRequired = true`; and the server's trace for the subject
  connection — selected by its own `wid:<n>` from the `PUB` line — carries a
  `CONNECT` options object whose `tls_required` is `true`, a `PUB` line naming
  the exact subject with the published byte count, the following `MSG_PAYLOAD`
  carrying the exact payload, and the flush's `<<- [PING]` answered by
  `->> [PONG]`.

  The check reaches no network outside loopback.  The server, its certificate
  material, and the temporary directory exist only for the run: the server is
  killed in a `finally` path and the client and `Channel` are each closed in
  their own.  The trace is read only after the server has been stopped, so a
  line the check looks for is never a line that had not been flushed yet.
-/
import NatsTransport.WS.Client
import NatsTransportWsTest.Checks
import NatsTransportWsTest.ContractPeer
import NatsTransportWsTest.ContractWssPeer
import NatsTransportWsTest.ContractWssReplay
import Std.Async.System

open Nats.Transport.WS
open Std
open Std.Async

/-- The property this check states, as the line a run reports. -/
private def checkName : String :=
  "client: a wss client publishes and flushes over a verified TLS WebSocket listener"

/-- The subject the application publishes on. -/
private def subject : String := "transport.contracts.wss2.direct"

/-- The payload the application publishes: printable text, so the server's
`MSG_PAYLOAD` trace quotes it without an escape that would hide a byte. -/
private def payloadText : String := "wss2-payload-7c41a9"

/-- The published payload's bytes. -/
private def payload : ByteArray := payloadText.toUTF8

/-- The timeouts every connection attempt here is bounded by. -/
private def options : Options :=
  { connectTimeoutMs := 5000, handshakeTimeoutMs := 5000 }

/-- The flush's finite timeout. -/
private def flushTimeoutMs : Nat := 2000

/-! ## The TLS WebSocket fixture

The fixture generates its own certificate authority and listener certificate,
starts the broker with protocol tracing on, and keeps the trace so the check can
read what the broker actually received.  It is a separate fixture from WSS1's:
this one must capture the broker's trace, so it owns the child's output pipes. -/

/-- A temporary certificate authority: its key and its self-signed certificate. -/
private structure Authority where
  key : System.FilePath
  certificate : System.FilePath

/-- A running TLS WebSocket `nats-server`, the material that verifies it, and
the protocol trace it wrote. -/
private structure TraceBroker where
  /-- The `wss://127.0.0.1:<port>` URL the server reported. -/
  url : String
  /-- The port the server bound. -/
  port : UInt16
  /-- The authority that signs the listener's certificate. -/
  caFile : System.FilePath
  /-- Stop the server and reap the child.  Idempotent. -/
  stop : IO Unit
  /-- Stop the server and return the trace it wrote. -/
  trace : IO String

/-- Sleep for a number of milliseconds without blocking the runtime's thread. -/
private def sleepMillis (milliseconds : Nat) : IO Unit :=
  Async.block do
    let sleep ← Sleep.mk (Std.Time.Millisecond.Offset.ofNat milliseconds)
    Sleep.wait sleep

/-- Run an external tool to completion, reporting its diagnostics when it fails. -/
private def runTool (command : String) (args : Array String) : IO Unit := do
  let output ← IO.Process.output { cmd := command, args := args }
  if output.exitCode != 0 then
    throw (IO.userError
      s!"{command} exited with status {output.exitCode}:\n{output.stderr}")

/-- Generate a self-signed certificate authority in `directory` with the given
name.  The key is left unencrypted because the fixture is temporary. -/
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

/-- Sign the listener's certificate with `authority`.

The only subject alternative name is `IP:127.0.0.1`, the address the ports
file's `wss://` URL names. -/
private def generateServerCertificate (directory : System.FilePath) (authority : Authority) :
    IO (System.FilePath × System.FilePath) := do
  let key := directory / "server.key"
  let request := directory / "server.csr"
  let certificate := directory / "server.pem"
  let extensions := directory / "server.ext"
  IO.FS.writeFile extensions <|
    "basicConstraints=critical,CA:FALSE\n" ++
    "keyUsage=critical,digitalSignature,keyEncipherment\n" ++
    "extendedKeyUsage=serverAuth\n" ++
    "subjectAltName=IP:127.0.0.1\n"
  runTool "openssl" #[
    "req", "-new", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", toString key, "-out", toString request,
    "-subj", "/CN=WSS2 fixture server"]
  runTool "openssl" #[
    "x509", "-req", "-in", toString request,
    "-CA", toString authority.certificate, "-CAkey", toString authority.key,
    "-CAserial", toString (directory / "ca.srl"), "-CAcreateserial",
    "-days", "2", "-sha256", "-out", toString certificate,
    "-extfile", toString extensions]
  return (certificate, key)

/-- The server configuration: both listeners on a port the server chooses, with
the WebSocket listener carrying TLS on loopback. -/
private def configuration (certificate key : System.FilePath) : String :=
  "port: -1\n" ++
  "websocket {\n" ++
  "  host: 127.0.0.1\n" ++
  "  port: -1\n" ++
  "  tls {\n" ++
  s!"    cert_file: \"{certificate}\"\n" ++
  s!"    key_file: \"{key}\"\n" ++
  "  }\n" ++
  "}\n"

/-- Wait for the server's ports file, then read the `wss://` URL from it.

The server writes the file once it has bound its listeners, so its appearance
is the earliest moment the endpoint is known.  A child that has already exited
is reported as a failed start rather than waited on for the whole deadline. -/
private partial def waitForWss {cfg : IO.Process.StdioConfig} (directory : System.FilePath)
    (child : IO.Process.Child cfg) (remaining : Nat) : IO (String × UInt16) := do
  if remaining == 0 then
    throw (IO.userError
      "nats-server did not write a ports file within the deadline; \
       is it installed and able to listen on 127.0.0.1?")
  else
    let entries ← directory.readDir
    match entries.find? (fun entry => entry.fileName.endsWith ".ports") with
    | some entry =>
      let ports ← IO.FS.readFile (IO.FS.DirEntry.path entry)
      match Nats.Transport.WS.Test.Contract.wssUrl? ports with
      | some url =>
        match Nats.Transport.WS.Test.Contract.hostPort? url with
        | some (host, port) =>
          if host == "127.0.0.1" then
            return (url, port)
          else
            throw (IO.userError
              s!"nats-server reported a WebSocket URL that is not the loopback listener: {url}")
        | none => throw (IO.userError s!"nats-server reported an unparseable WebSocket URL: {url}")
      | none =>
        throw (IO.userError s!"nats-server wrote a ports file with no WebSocket TLS URL: {ports}")
    | none =>
      match ← child.tryWait with
      | some code =>
        throw (IO.userError
          s!"nats-server exited with status {code} before writing its ports file")
      | none =>
        sleepMillis 20
        waitForWss directory child (remaining - 1)

/-- Generate the fixture's certificate material, start a TLS WebSocket
`nats-server` with protocol tracing on, and run `action` against it.  The
server is stopped and the directory removed however the action ends. -/
private def withTraceBroker (action : TraceBroker → IO α) : IO α :=
  IO.FS.withTempDir fun directory => do
    let authority ← generateAuthority directory "ca"
    let (certificate, key) ← generateServerCertificate directory authority
    let configPath := directory / "nats.conf"
    IO.FS.writeFile configPath (configuration certificate key)
    let child ← IO.Process.spawn
      { cmd := "nats-server"
        args := #["-c", toString configPath, "--ports_file_dir", toString directory, "-DV"]
        stdout := .piped
        stderr := .piped }
    -- Both pipes are drained while the server runs: the trace is larger than a
    -- pipe buffer, so a reader that waited for the child to exit would deadlock
    -- it, and the check must not depend on which stream the logger chose.
    let stdoutTask ← IO.asTask child.stdout.readToEnd
    let stderrTask ← IO.asTask child.stderr.readToEnd
    let stdoutText : IO String := do
      match ← IO.wait stdoutTask with
      | .ok text => return text
      | .error _ => return ""
    let stderrText : IO String := do
      match ← IO.wait stderrTask with
      | .ok text => return text
      | .error _ => return ""
    let collected ← IO.mkRef (none : Option String)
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
    let trace : IO String := do
      stop
      match ← collected.get with
      | some text => return text
      | none => do
        -- The trace is only read once the child has ended, so the pipes have
        -- closed and every line the broker wrote is in the two buffers.
        let err ← stderrText
        let out ← stdoutText
        let text := err ++ out
        collected.set (some text)
        return text
    try
      let (url, port) ← waitForWss directory child 500
      action { url, port, caFile := authority.certificate, stop, trace }
    finally
      stop

/-! ## The scenario's two connections -/

/-- Put `SSL_CERT_FILE` at the fixture authority and restore it afterwards. -/
private def withCaEnvironment (broker : TraceBroker) (action : IO α) : IO α := do
  let previous ← Std.Async.System.getEnvVar "SSL_CERT_FILE"
  Std.Async.System.setEnvVar "SSL_CERT_FILE" (toString broker.caFile)
  try
    action
  finally
    match previous with
    | some value => Std.Async.System.setEnvVar "SSL_CERT_FILE" value
    | none => Std.Async.System.unsetEnvVar "SSL_CERT_FILE"

/-- The preflight: connect a bare `Channel` over `wss://`, read the greeting,
and assert the field the trace check does not cover.  The server never traces
`INFO`, so the greeting is asserted from the frame the `Channel` read. -/
private def preflight (broker : TraceBroker) : IO Unit := do
  let some uri := Std.Http.URI.parse? broker.url
    | throw (IO.userError s!"{repr broker.url} is not a parseable wss:// URI")
  let channel ← match ← Channel.connect uri options { caFile := some broker.caFile } with
    | .ok channel => pure channel
    | .error error =>
      throw (IO.userError s!"the preflight wss connection was refused: {error}")
  try
    let frame ← match ← Channel.read? channel with
      | .error message =>
        throw (IO.userError s!"the greeting was not a binary frame: {message}")
      | .ok none =>
        throw (IO.userError "the listener closed before it sent its INFO greeting")
      | .ok (some frame) => pure frame
    let text ← match String.fromUTF8? frame with
      | some text => pure text
      | none => throw (IO.userError "the INFO greeting was not UTF-8 text")
    let json ← match text.dropPrefix? "INFO " with
      | some json => pure json.toString
      | none => throw (IO.userError s!"the first frame was not an INFO line: {repr text}")
    match Nats.Info.parse json.toUTF8 with
    | .error message =>
      throw (IO.userError s!"the INFO greeting did not parse: {message}")
    | .ok info =>
      if info.tlsRequired then
        pure ()
      else
        throw (IO.userError
          s!"the listener's INFO reported tls_required={info.tlsRequired}, not true")
  finally
    Channel.close channel

/-- The subject: start a client configured for `wss`, publish one subject and
payload, and flush with a finite timeout. -/
private def clientPhase (broker : TraceBroker) : IO Unit := do
  let client ← match ← start
      { host := "127.0.0.1"
        scheme := .wss
        port := broker.port
        caFile := some broker.caFile
        connectTimeoutMs := 5000 } with
    | .ok client => pure client
    | .error error => throw (IO.userError s!"the client did not start: {error}")
  try
    match ← client.publish subject payload with
    | .error error => throw (IO.userError s!"the publish failed: {error}")
    | .ok () => pure ()
    match ← client.flush flushTimeoutMs with
    | .error error => throw (IO.userError s!"the flush failed: {error}")
    | .ok () => pure ()
  finally
    let _ ← client.close

/-! ## Reading the server's trace

A trace line is `[<pid>] <date> <time> [TRC] <address> - wid:<n> - ... - <<- <body>`
or `... ->> <body>`.  The body is the command as the broker saw it; after the
connection's `CONNECT` the logger also prints the client's `"v1:<lang>"` name
segment, which the parser skips by looking for the direction marker itself. -/

/-- One observed trace line, with the connection it belongs to and its body. -/
private structure TraceLine where
  /-- The line's position in the trace, so "the following line" is well defined. -/
  index : Nat
  /-- The broker's connection number, when the line names one. -/
  wid : Option Nat
  /-- `<<-` for bytes received from the client, `->>` for bytes sent to it. -/
  direction : String
  /-- The command or payload text after the direction marker. -/
  body : String

/-- The `wid:<n>` a trace line names. -/
private def widOf (line : String) : Option Nat :=
  match line.splitOn "- wid:" with
  | _ :: after :: _ =>
    let digits := String.ofList
      (after.toList.takeWhile (fun char => '0' ≤ char && char ≤ '9'))
    digits.toNat?
  | _ => none

/-- Parse one trace line, or `none` when it is a log line that carries no
direction marker. -/
private def parseTraceLine (index : Nat) (line : String) : Option TraceLine :=
  let wid := widOf line
  match line.splitOn "<<- " with
  | _ :: body :: _ => some { index, wid, direction := "<<-", body }
  | _ =>
    match line.splitOn "->> " with
    | _ :: body :: _ => some { index, wid, direction := "->>", body }
    | _ => none

/-- Every direction-carrying trace line, in the order the broker wrote them. -/
private def parseTrace (trace : String) : List TraceLine := Id.run do
  let mut lines : List TraceLine := []
  let mut index := 0
  for line in trace.splitOn "\n" do
    match parseTraceLine index line with
    | some parsed => lines := parsed :: lines
    | none => pure ()
    index := index + 1
  return lines.reverse

/-- The subject and byte count a `[PUB ...]` trace body names. -/
private def publishedOf? (body : String) : Option (String × Nat) :=
  match body.dropPrefix? "[PUB " with
  | none => none
  | some rest =>
    match rest.toString.splitOn " " with
    | published :: sizeText :: _ =>
      let digits := String.ofList
        (sizeText.toList.takeWhile (fun char => '0' ≤ char && char ≤ '9'))
      match digits.toNat? with
      | some size => some (published, size)
      | none => none
    | _ => none

/-- The `PUB` lines that name the exact published subject, with the byte count
each reports. -/
private def publishes (lines : List TraceLine) : List (TraceLine × Nat) :=
  lines.filterMap fun line =>
    if line.direction != "<<-" then
      none
    else
      match publishedOf? line.body with
      | some (published, size) =>
        if published == subject then some (line, size) else none
      | none => none

/-- The `CONNECT` assertion for one connection: exactly one such line, whose
options object parses and declares `tls_required:true`. -/
private def connectFailure? (connectionLines : List TraceLine) (wid : Nat) : Option String :=
  match connectionLines.filter
      (fun line => line.direction == "<<-" && line.body.startsWith "[CONNECT ") with
  | [connectLine] =>
    match connectLine.body.dropPrefix? "[CONNECT " with
    | none => some "the CONNECT trace line has no options object"
    | some rest =>
      match rest.dropSuffix? "]" with
      | none => some "the CONNECT trace line's options object has no closing bracket"
      | some json =>
        match Nats.Info.parse json.toString.toUTF8 with
        | .error message =>
          some s!"the CONNECT options object did not parse: {message}"
        | .ok info =>
          if info.tlsRequired then
            none
          else
            some s!"the CONNECT options object reported tls_required={info.tlsRequired}, not true"
  | [] => some s!"the trace for wid:{wid} has no CONNECT line"
  | _ => some s!"the trace for wid:{wid} has more than one CONNECT line"

/-- The payload assertion: the line immediately after the `PUB` is the
`MSG_PAYLOAD` carrying the exact published bytes. -/
private def payloadFailure? (connectionLines : List TraceLine) (pubLine : TraceLine) : Option String :=
  match connectionLines.filter (fun line => line.index > pubLine.index) with
  | messageLine :: _ =>
    if messageLine.direction == "<<-" &&
        messageLine.body == s!"MSG_PAYLOAD: [\"{payloadText}\"]" then
      none
    else
      some
        s!"the line after the PUB is {messageLine.direction} {repr messageLine.body}, \
           not MSG_PAYLOAD: [\"{payloadText}\"]"
  | [] => some "the trace has no payload line after the PUB"

/-- The flush assertion: after the published payload, the flush's `<<- [PING]`
is answered by `->> [PONG]`. -/
private def flushFailure? (connectionLines : List TraceLine) (pubLine : TraceLine) : Option String :=
  match connectionLines.filter (fun line => line.index > pubLine.index) with
  | messageLine :: _ =>
    match (connectionLines.filter (fun line => line.index > pubLine.index)).filter
        (fun line => line.index > messageLine.index) with
    | pingLine :: _ =>
      if pingLine.direction == "<<-" && pingLine.body == "[PING]" then
        match (connectionLines.filter (fun line => line.index > messageLine.index)).filter
            (fun line => line.index > pingLine.index) with
        | pongLine :: _ =>
          if pongLine.direction == "->>" && pongLine.body == "[PONG]" then
            none
          else
            some
              s!"the flush's answer is {pongLine.direction} {repr pongLine.body}, \
                 not ->> [PONG]"
        | [] => some "the trace has no line after the flush's [PING]"
      else
        some s!"the flush's line is {pingLine.direction} {repr pingLine.body}, not <<- [PING]"
    | [] => some "the trace has no flush line after the published payload"
  | [] => some "the trace has no payload line after the PUB"

/-- The trace assertions: the subject connection is the one whose `PUB` line
names the exact subject, and its `CONNECT`, payload, and flush lines are then
read within that `wid`. -/
private def assertTrace (trace : String) : Option String :=
  let lines := parseTrace trace
  match publishes lines with
  | [] =>
    some s!"the server's trace has no PUB line naming the subject {repr subject}"
  | [(pubLine, size)] =>
    if size != payload.size then
      some
        s!"the PUB line reports {size} payload bytes, but the published payload is {payload.size} bytes"
    else
      match pubLine.wid with
      | none =>
        some "the PUB line carries no wid, so the subject connection cannot be selected"
      | some wid =>
        match connectFailure? (lines.filter (fun line => line.wid == some wid)) wid with
        | some failure => some failure
        | none =>
          match payloadFailure?
              (lines.filter (fun line => line.wid == some wid)) pubLine with
          | some failure => some failure
          | none =>
            flushFailure? (lines.filter (fun line => line.wid == some wid)) pubLine
  | _ =>
    some s!"the server's trace has more than one PUB line naming the subject {repr subject}"

/-- Run the scenario: preflight, subject connection, then the trace assertions.
The preflight and the client are reported separately so a run that fails says
which half of the outcome did not hold. -/
private def run : IO UInt32 := do
  withTraceBroker fun broker => do
    let preflightOutcome ← Nats.Transport.WS.Test.tryIO
      (withCaEnvironment broker (preflight broker))
    match preflightOutcome with
    | .error detail =>
      Nats.Transport.WS.Test.Contract.report checkName
        (some s!"the Channel preflight did not hold: {detail}")
    | .ok () =>
      let clientOutcome ← Nats.Transport.WS.Test.tryIO
        (withCaEnvironment broker (clientPhase broker))
      let trace ← broker.trace
      let traceDetail := assertTrace trace
      match clientOutcome, traceDetail with
      | .ok (), none =>
        Nats.Transport.WS.Test.Contract.report checkName none
      | _, _ =>
        let details : List String :=
          (match clientOutcome with
           | .ok () => []
           | .error detail => [s!"the client did not complete: {detail}"]) ++
          (match traceDetail with
           | none => []
           | some detail => [detail])
        Nats.Transport.WS.Test.Contract.report checkName
          (some (String.intercalate "\n" details ++ "\nobserved trace:\n" ++ trace))

/-- Run the named scenarios in order, keeping the worst exit status. -/
private partial def runAll : List (String × IO UInt32) → UInt32 → IO UInt32
  | [], worst => pure worst
  | (name, action) :: rest, worst => do
    let code ← action
    IO.println s!"wss-client-contract|{name}|exit={code}"
    let next : UInt32 :=
      if code == 2 || worst == 2 then 2
      else if code == 1 || worst == 1 then 1
      else 0
    runAll rest next

/-- The check's entry point: no argument runs WSS2 and WSS5; a named selector
runs that one scenario. -/
def main (args : List String) : IO UInt32 :=
  match args with
  | [] =>
    runAll
      [("wss2", (try
          run
        catch error =>
          Nats.Transport.WS.Test.Contract.report checkName
            (some s!"the check could not run: {error}")))
       , ("wss5", Nats.Transport.WS.Test.WssReplay.run5)]
      0
  | ["wss2"] =>
    try
      run
    catch error =>
      Nats.Transport.WS.Test.Contract.report checkName
        (some s!"the check could not run: {error}")
  | ["wss5"] => Nats.Transport.WS.Test.WssReplay.run5
  | selector => do
    IO.eprintln s!"wss-client-contract|setup|unknown selector {selector}"
    return 2
