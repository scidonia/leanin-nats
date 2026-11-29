/-
  WSS3 — A `wss://` client publishes through a TLS-terminated ingress.

  Actor: a NATS application selecting `.wss` with the public
  `Nats.Transport.WS.start`, using the public
  `Nats.Transport.WS.Channel.connect` for its preflight.
  Boundary: the public connection APIs — `Channel.connect` for the preflight,
  then `start` followed by one `Client.publish` for the subject connection.
  Given: a loopback `nats-server` 2.15.3 whose WebSocket listener is
  `no_tls: true`, started with `-DV` so its protocol trace is captured, and a
  local native TLS terminator built from `ContractWssTerminator.c` with a
  temporary certificate and key signed by a temporary authority generated for
  the run and carrying only `subjectAltName=IP:127.0.0.1`; `SSL_CERT_FILE`
  names that authority explicitly.  A fresh terminator handle serves the
  preflight `Channel`, and another fresh handle serves the subject client.
  When: the preflight connects `wss://127.0.0.1:<terminator port>/`, reads the
  first binary frame with `Channel.read?`, parses it with `Nats.Info.parse`,
  closes the `Channel`, and stops the handle; then the subject starts `.wss`
  against a second handle and publishes one subject and payload.
  Then: the greeting parses with `tlsRequired = false` — the flag the
  `no_tls: true` listener sends while the client's carrier is verified TLS —
  and the server's trace for the subject connection, selected by its own
  `wid:<n>` from the `PUB` line, carries a `PUB` line naming the exact
  subject with the published byte count, a `CONNECT` options object whose
  `tls_required` is `true`, and, immediately after the `PUB` on that same
  `wid`, the `MSG_PAYLOAD` line carrying the exact published bytes.

  The check reaches no network outside loopback.  The server, the certificate
  material, each terminator handle, and the temporary directory exist only for
  the run.  The trace is read only after the client has closed and the server
  has been stopped, so every line it looks for has been written and flushed.
-/
import NatsTransport.WS.Client
import NatsTransportWsTest.Checks
import NatsTransportWsTest.ContractPeer
import Std.Async.System

open Nats.Transport.WS
open Std
open Std.Async

/-- The property this check states, as the line a run reports. -/
private def checkName : String :=
  "wss client: a wss client publishes through a TLS-terminated ingress with tls_required declared"

/-- The subject the application publishes on. -/
private def subject : String := "transport.contracts.wss3.terminated"

/-- The payload the application publishes: printable text, so the server's
`MSG_PAYLOAD` trace quotes it without an escape that would hide a byte. -/
private def payloadText : String := "wss3-payload-2d8e51"

/-- The published payload's bytes. -/
private def payload : ByteArray := payloadText.toUTF8

/-- The timeouts every connection attempt here is bounded by. -/
private def options : LeanWs.ClientOptions :=
  { connectTimeoutMs := 5000, handshakeTimeoutMs := 5000 }

/-! ## The native TLS terminator

The terminator is a test-only C archive linked into this executable.  One
handle binds one loopback port and serves exactly one connection: it completes
TLS with its client and copies the decrypted bytes to the broker's plaintext
WebSocket port and back.  It parses neither WebSocket nor NATS, so the client
and the real broker still speak both protocols end to end. -/

/-- Start a terminator for `certificate` and `key`, forwarding decrypted bytes
to `backendPort` on loopback.  The handle's own bound port is read back with
`proxyPort`. -/
@[extern "lean_nats_ws_contract_tls_proxy_start"]
private opaque proxyStart (certFile : @& String) (keyFile : @& String)
    (backendPort : UInt16) : IO (Except String USize)

/-- The port a terminator handle is bound to. -/
@[extern "lean_nats_ws_contract_tls_proxy_port"]
private opaque proxyPort (handle : USize) : IO UInt16

/-- Stop a terminator handle: close its sockets and join its worker. -/
@[extern "lean_nats_ws_contract_tls_proxy_stop"]
private opaque proxyStop (handle : USize) : IO Unit

/-- The material the terminator presents and the client verifies. -/
private structure FixtureMaterial where
  /-- The terminator's certificate. -/
  certificate : System.FilePath
  /-- The terminator's private key. -/
  key : System.FilePath
  /-- The authority that signs the certificate, named by `SSL_CERT_FILE`. -/
  caFile : System.FilePath

/-- One running terminator and the way to stop it. -/
private structure Terminator where
  /-- The `127.0.0.1:<port>` the handle accepts its one client on. -/
  port : UInt16
  /-- Stop the handle.  Idempotent, so a `finally` after an explicit stop is
  harmless. -/
  stop : IO Unit

/-- Start one terminator handle, run `action` against its port, and stop the
handle however the action ends. -/
private def withTerminator (material : FixtureMaterial) (backendPort : UInt16)
    (action : Terminator → IO α) : IO α := do
  match ← proxyStart (toString material.certificate) (toString material.key)
      backendPort with
  | .error message =>
    throw (IO.userError s!"the TLS terminator did not start: {message}")
  | .ok handle => do
    let port ← proxyPort handle
    let stopped ← IO.mkRef false
    let stop : IO Unit := do
      if ← stopped.get then
        return ()
      stopped.set true
      proxyStop handle
    try
      action { port, stop }
    finally
      stop

/-! ## The certificate fixture

The terminator presents a certificate the client must verify.  The fixture
generates a temporary authority and a server certificate whose only subject
alternative name is `IP:127.0.0.1`, the address both the terminator and the
client use. -/

/-- A temporary certificate authority: its key and its self-signed certificate. -/
private structure Authority where
  key : System.FilePath
  certificate : System.FilePath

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

/-- Sign the terminator's certificate with `authority`.

The only subject alternative name is `IP:127.0.0.1`, the address the client
connects to. -/
private def generateServerCertificate (directory : System.FilePath) (authority : Authority) :
    IO (System.FilePath × System.FilePath) := do
  let key := directory / "terminator.key"
  let request := directory / "terminator.csr"
  let certificate := directory / "terminator.pem"
  let extensions := directory / "terminator.ext"
  IO.FS.writeFile extensions <|
    "basicConstraints=critical,CA:FALSE\n" ++
    "keyUsage=critical,digitalSignature,keyEncipherment\n" ++
    "extendedKeyUsage=serverAuth\n" ++
    "subjectAltName=IP:127.0.0.1\n"
  runTool "openssl" #[
    "req", "-new", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", toString key, "-out", toString request,
    "-subj", "/CN=WSS3 fixture terminator"]
  runTool "openssl" #[
    "x509", "-req", "-in", toString request,
    "-CA", toString authority.certificate, "-CAkey", toString authority.key,
    "-CAserial", toString (directory / "ca.srl"), "-CAcreateserial",
    "-days", "2", "-sha256", "-out", toString certificate,
    "-extfile", toString extensions]
  return (certificate, key)

/-! ## The plaintext broker fixture

The broker's WebSocket listener carries no TLS: a TLS-terminating ingress is
what the client verifies, and the broker must still accept the raw NATS
WebSocket stream behind it.  Its protocol trace is captured so the check can
read the parsed `CONNECT` and `PUB` it actually received. -/

/-- A running plaintext WebSocket `nats-server`, the material that verifies the
terminator, and the protocol trace it wrote. -/
private structure TraceBroker where
  /-- The broker's plaintext WebSocket port, where the terminator forwards to. -/
  wsPort : UInt16
  /-- The terminator's certificate, key, and the authority the client trusts. -/
  material : FixtureMaterial
  /-- Stop the server and reap the child.  Idempotent. -/
  stop : IO Unit
  /-- Stop the server and return the trace it wrote. -/
  trace : IO String

/-- Sleep for a number of milliseconds without blocking the runtime's thread. -/
private def sleepMillis (milliseconds : Nat) : IO Unit :=
  Async.block do
    let sleep ← Sleep.mk (Std.Time.Millisecond.Offset.ofNat milliseconds)
    Sleep.wait sleep

/-- The server configuration: both listeners on a port the server chooses, and
a plaintext WebSocket listener on loopback. -/
private def configuration : String :=
  "port: -1\n" ++
  "websocket {\n" ++
  "  host: 127.0.0.1\n" ++
  "  port: -1\n" ++
  "  no_tls: true\n" ++
  "}\n"

/-- Wait for the server's ports file, then read the plaintext WebSocket port
from it.

The server writes the file once it has bound its listeners, so its appearance
is the earliest moment the endpoint is known.  A child that has already exited
is reported as a failed start rather than waited on for the whole deadline. -/
private partial def waitForWebSocket {cfg : IO.Process.StdioConfig}
    (directory : System.FilePath) (child : IO.Process.Child cfg)
    (remaining : Nat) : IO UInt16 := do
  if remaining == 0 then
    throw (IO.userError
      "nats-server did not write a ports file within the deadline; \
       is it installed and able to listen on 127.0.0.1?")
  else
    let entries ← directory.readDir
    match entries.find? (fun entry => entry.fileName.endsWith ".ports") with
    | some entry =>
      let ports ← IO.FS.readFile (IO.FS.DirEntry.path entry)
      match Nats.Transport.WS.Test.websocketUrl? ports with
      | some url =>
        match Nats.Transport.WS.Test.Endpoint.ofUrl? url with
        | some endpoint =>
          if endpoint.host == "127.0.0.1" then
            return endpoint.port
          else
            throw (IO.userError
              s!"nats-server reported a WebSocket URL that is not the loopback listener: {url}")
        | none => throw (IO.userError s!"nats-server reported an unparseable WebSocket URL: {url}")
      | none =>
        throw (IO.userError s!"nats-server wrote a ports file with no plaintext WebSocket URL: {ports}")
    | none =>
      match ← child.tryWait with
      | some code =>
        throw (IO.userError
          s!"nats-server exited with status {code} before writing its ports file")
      | none =>
        sleepMillis 20
        waitForWebSocket directory child (remaining - 1)

/-- Generate the certificate material, start a plaintext WebSocket
`nats-server` with protocol tracing on, and run `action` against it.  The
server is stopped and the directory removed however the action ends. -/
private def withTraceBroker (action : TraceBroker → IO α) : IO α :=
  IO.FS.withTempDir fun directory => do
    let authority ← generateAuthority directory "ca"
    let (certificate, key) ← generateServerCertificate directory authority
    let material : FixtureMaterial := { certificate, key, caFile := authority.certificate }
    let configPath := directory / "nats.conf"
    IO.FS.writeFile configPath configuration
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
      let wsPort ← waitForWebSocket directory child 500
      action { wsPort, material, stop, trace }
    finally
      stop

/-! ## The scenario's two connections -/

/-- Put `SSL_CERT_FILE` at the fixture authority and restore it afterwards. -/
private def withCaEnvironment (material : FixtureMaterial) (action : IO α) : IO α := do
  let previous ← Std.Async.System.getEnvVar "SSL_CERT_FILE"
  Std.Async.System.setEnvVar "SSL_CERT_FILE" (toString material.caFile)
  try
    action
  finally
    match previous with
    | some value => Std.Async.System.setEnvVar "SSL_CERT_FILE" value
    | none => Std.Async.System.unsetEnvVar "SSL_CERT_FILE"

/-- The preflight: connect a bare `Channel` over `wss://` to a fresh terminator
handle, read the greeting, and assert the field the trace check does not cover.
The server never traces `INFO`, so the greeting is asserted from the frame the
`Channel` read. -/
private def preflight (broker : TraceBroker) : IO Unit := do
  withTerminator broker.material broker.wsPort fun terminator => do
    let target := s!"wss://127.0.0.1:{terminator.port}/"
    let some uri := Std.Http.URI.parse? target
      | throw (IO.userError s!"{repr target} is not a parseable wss:// URI")
    let channel ← match ← Channel.connect uri options with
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
          throw (IO.userError
            s!"the listener's INFO reported tls_required={info.tlsRequired}, not false")
        else
          pure ()
    finally
      Channel.close channel

/-- The subject: start a client configured for `wss` against a fresh terminator
handle, and publish one subject and payload.  No flush is asserted: the
close's own ordering carries the publish before the client ends. -/
private def clientPhase (broker : TraceBroker) : IO Unit := do
  withTerminator broker.material broker.wsPort fun terminator => do
    let client ← match ← start
        { host := "127.0.0.1"
          scheme := .wss
          port := terminator.port
          connectTimeoutMs := 5000 } with
      | .ok client => pure client
      | .error error => throw (IO.userError s!"the client did not start: {error}")
    try
      match ← client.publish subject payload with
      | .error error => throw (IO.userError s!"the publish failed: {error}")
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

/-- The payload assertion: on the subject connection, the line immediately
after the `PUB` is the `MSG_PAYLOAD` carrying the exact published bytes. -/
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

/-- The trace assertions: the subject connection is the one whose `PUB` line
names the exact subject, and its `CONNECT` and payload lines are then read
within that `wid`. -/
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
        | none => payloadFailure? (lines.filter (fun line => line.wid == some wid)) pubLine
  | _ =>
    some s!"the server's trace has more than one PUB line naming the subject {repr subject}"

/-- Run the scenario: preflight, subject connection, then the trace assertions.
The preflight and the client are reported separately so a run that fails says
which half of the outcome did not hold. -/
private def run : IO UInt32 := do
  withTraceBroker fun broker => do
    let preflightOutcome ← Nats.Transport.WS.Test.tryIO
      (withCaEnvironment broker.material (preflight broker))
    match preflightOutcome with
    | .error detail =>
      Nats.Transport.WS.Test.Contract.report checkName
        (some s!"the Channel preflight did not hold: {detail}")
    | .ok () =>
      let clientOutcome ← Nats.Transport.WS.Test.tryIO
        (withCaEnvironment broker.material (clientPhase broker))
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

/-- The check's entry point. -/
def main : IO UInt32 :=
  try
    run
  catch error =>
    Nats.Transport.WS.Test.Contract.report checkName
      (some s!"the check could not run: {error}")
