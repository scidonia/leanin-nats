/-
  The TLS WebSocket fixture for the WSS contract checks.

  The `wss://` Channel check needs a listener whose certificate is verifiable
  through a trust anchor the check controls, without depending on any public
  certificate authority or a network outside the machine.  This module
  generates that material for the duration of a run: two certificate
  authorities and one server certificate, all written with the shell's
  `openssl` into a temporary directory, and a `nats-server` 2.15.3 whose
  WebSocket listener speaks TLS with the server certificate.  The directory,
  the keys, and the server process exist only while the action runs.

  The server certificate's only subject alternative name is `IP:127.0.0.1`,
  so a connection that reaches the listener through a different name or
  address is one the certificate does not match.  One authority signs the
  server certificate; the other signs nothing the listener presents, so it is
  a trust anchor that does not vouch for this peer.

  The listener binds loopback on a port the OS chooses, and the run reads the
  `wss://` URL from the server's ports file, the same way the plaintext
  broker fixture reads its `ws://` URL.  Nothing outside loopback is reached
  and no temporary file outlives the action.
-/
import Std.Async
import Std.Async.Timer

namespace Nats.Transport.WS.Test.Contract

open Std
open Std.Async

/-- A temporary certificate authority: its key and its self-signed certificate. -/
private structure Authority where
  key : System.FilePath
  certificate : System.FilePath

/-- A running TLS WebSocket `nats-server` and the material that verifies it. -/
structure WssBroker where
  /-- The `wss://127.0.0.1:<port>` URL the server reported. -/
  url : String
  /-- The port the server bound. -/
  port : UInt16
  /-- The authority that signs the listener's certificate. -/
  caFile : System.FilePath
  /-- An authority that does not vouch for this listener. -/
  otherCaFile : System.FilePath
  /-- A path naming no certificate-authority file. -/
  missingCaFile : System.FilePath
  /-- A path naming no certificate-authority directory. -/
  missingCertDir : System.FilePath
  /-- Terminate the server abruptly, without a TLS `close_notify`: send it
  `SIGKILL` and reap it.  Idempotent, and a later cleanup does nothing. -/
  abruptStop : IO Unit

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

The only subject alternative name is `IP:127.0.0.1`.  The fixture's checks
connect through that address when the certificate must match, and through a
different address when it must not. -/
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
    "-subj", "/CN=WSS1 fixture server"]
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

/-- The first `wss://` URL in a ports file's `websocket` array.

A TLS WebSocket listener makes `nats-server` report `wss://` URLs, so a run
reads the listener this fixture asked for rather than the plain `nats://`
listener, which speaks neither the upgrade nor TLS. -/
def wssUrl? (ports : String) : Option String :=
  match ports.splitOn "\"websocket\"" with
  | _ :: after :: _ =>
    match after.splitOn "\"" with
    | _ :: url :: _ => if url.startsWith "wss://" then some url else none
    | _ => none
  | _ => none

/-- The host and port a `wss://host:port` URL names. -/
def hostPort? (url : String) : Option (String × UInt16) :=
  match url.dropPrefix? "wss://" with
  | none => none
  | some rest =>
    let authority := match rest.toString.splitOn "/" with
      | first :: _ => first
      | [] => rest.toString
    match authority.splitOn ":" with
    | host :: portText :: _ =>
      match portText.toNat? with
      | some port => some (host, port.toUInt16)
      | none => none
    | _ => none

/-- Wait for the server's ports file, then read the `wss://` URL from it.

The server writes the file once it has bound its listeners, so its appearance
is the earliest moment the endpoint is known.  A child that has already exited
is reported as a failed start, with the diagnostics it left behind, rather than
waited on for the whole deadline. -/
partial def waitForWss {cfg : IO.Process.StdioConfig} (directory : System.FilePath)
    (child : IO.Process.Child cfg) (stderrText : IO String) (remaining : Nat) :
    IO (String × UInt16) := do
  if remaining == 0 then
    throw (IO.userError
      "nats-server did not write a ports file within the deadline; \
       is it installed and able to listen on 127.0.0.1?")
  else
    let entries ← directory.readDir
    match entries.find? (fun entry => entry.fileName.endsWith ".ports") with
    | some entry =>
      let ports ← IO.FS.readFile (IO.FS.DirEntry.path entry)
      match wssUrl? ports with
      | some url =>
        match hostPort? url with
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
        let diagnostics ← stderrText
        throw (IO.userError
          s!"nats-server exited with status {code} before writing its ports file\n{diagnostics}")
      | none =>
        sleepMillis 20
        waitForWss directory child stderrText (remaining - 1)

/-- Generate the fixture's certificate material, start a TLS WebSocket
`nats-server` on loopback, and run `action` against it.  The server is stopped
and the directory removed however the action ends. -/
def withWssBroker (action : WssBroker → IO α) : IO α :=
  IO.FS.withTempDir fun directory => do
    let authority ← generateAuthority directory "ca"
    let otherAuthority ← generateAuthority directory "other-ca"
    let (certificate, key) ← generateServerCertificate directory authority
    let configPath := directory / "nats.conf"
    IO.FS.writeFile configPath (configuration certificate key)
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
    try
      let (url, port) ← waitForWss directory child stderrText 500
      action
        { url, port
          caFile := authority.certificate
          otherCaFile := otherAuthority.certificate
          missingCaFile := directory / "no-such-ca.pem"
          missingCertDir := directory / "no-such-ca-dir"
          abruptStop }
    finally
      stop

end Nats.Transport.WS.Test.Contract
