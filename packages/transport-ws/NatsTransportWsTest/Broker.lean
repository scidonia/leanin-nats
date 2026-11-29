/-
  The WebSocket transport's check environment.

  The checks drive a real `nats-server`, so this module starts one for the
  duration of a check run: a child process, a temporary configuration, and the
  server's own ports file as the way to learn the WebSocket endpoint.  The
  configuration asks for a free port on both the plain NATS listener and the
  WebSocket listener, and the run reads the WebSocket URL from the ports file's
  `websocket` array — never the plain `nats://` listener, which does not speak
  WebSocket.

  `--ports_file_dir` names a directory the server writes
  `nats-server_<pid>.ports` into; the file's JSON carries the bound URLs.  A
  server that fails to start never writes it, so the wait also watches the
  child, and the run's failure says which of the two happened.
-/
import Std.Async.Timer
import Std.Sync.Mutex

namespace Nats.Transport.WS.Test

open Std
open Std.Async

/-- Where the WebSocket listener accepts connections. -/
structure Endpoint where
  /-- The address the server bound. -/
  host : String
  /-- The port the server bound. -/
  port : UInt16

/-- A broker child process, its WebSocket endpoint, and the way to stop it. -/
structure Broker where
  /-- The WebSocket URL the server reported. -/
  url : String
  /-- The endpoint the URL names. -/
  endpoint : Endpoint
  /-- Stop the server and reap the child. -/
  stop : IO Unit

/-- The WebSocket URL from a ports file's JSON.

The file lists each listener as an array of URLs.  The `websocket` array's first
entry is the WebSocket listener this check asked for; the `nats` array is a
different listener that would answer neither an HTTP upgrade nor a WebSocket
frame, so reading the wrong one would make the check pass or fail for reasons
that have nothing to do with this transport. -/
def websocketUrl? (ports : String) : Option String :=
  match ports.splitOn "\"websocket\"" with
  | _ :: after :: _ =>
    match after.splitOn "ws://" with
    | _ :: rest :: _ =>
      let address := rest.toList.takeWhile (fun char => char != '"' && char != ']')
      some s!"ws://{String.ofList address}"
    | _ => none
  | _ => none

/-- The endpoint a `ws://host:port` URL names. -/
def Endpoint.ofUrl? (url : String) : Option Endpoint :=
  let rest : String :=
    match url.dropPrefix? "ws://" with
    | some after => after.toString
    | none => url
  match rest.splitOn ":" with
  | host :: portText :: _ =>
    match portText.toNat? with
    | some port => some { host, port := port.toUInt16 }
    | none => none
  | _ => none

/-- Sleep for a number of milliseconds without blocking the runtime's thread. -/
private def sleepMillis (milliseconds : Nat) : IO Unit :=
  Async.block do
    let sleep ← Sleep.mk (Std.Time.Millisecond.Offset.ofNat milliseconds)
    Sleep.wait sleep

/-- The temporary server configuration: both listeners on a port the server
chooses, with the WebSocket listener plaintext on loopback.

`no_tls: true` is a development setting, and it is what this fixture keeps: its
checks exercise the plaintext `ws://` carrier, whose `CONNECT` declares
`tls_required:false`, so the listener must be plaintext for them to stay the
same checks.  A TLS WebSocket listener would require `wss://`; the transport
speaks that too, but its verified-peer path is covered by its own contract
checks rather than by this broker.  The listener is bound to loopback so nothing
outside the machine can reach it. -/
private def configuration : String :=
  "port: -1\n" ++
  "websocket {\n" ++
  "  host: 127.0.0.1\n" ++
  "  port: -1\n" ++
  "  no_tls: true\n" ++
  "}\n"

/-- Wait for the server's ports file, then read the WebSocket URL from it.

The server writes the file once it has bound its listeners, so its appearance is
the earliest moment the endpoint is known.  A child that has already exited is
reported as a failed start rather than waited on for the whole deadline. -/
partial def waitForWebSocket {cfg : IO.Process.StdioConfig} (directory : System.FilePath)
    (child : IO.Process.Child cfg) (remaining : Nat) : IO (String × Endpoint) := do
  if remaining == 0 then
    throw (IO.userError
      "nats-server did not write a ports file within the deadline; \
       is it installed and able to listen on 127.0.0.1?")
  else
    let entries ← directory.readDir
    match entries.find? (fun entry => entry.fileName.endsWith ".ports") with
    | some entry =>
      let ports ← IO.FS.readFile (IO.FS.DirEntry.path entry)
      match websocketUrl? ports with
      | some url =>
        match Endpoint.ofUrl? url with
        | some endpoint => return (url, endpoint)
        | none => throw (IO.userError s!"nats-server reported an unparseable WebSocket URL: {url}")
      | none =>
        throw (IO.userError s!"nats-server wrote a ports file with no WebSocket URL: {ports}")
    | none =>
      match ← child.tryWait with
      | some code =>
        throw (IO.userError s!"nats-server exited with status {code} before writing its ports file")
      | none =>
        sleepMillis 20
        waitForWebSocket directory child (remaining - 1)

/-- Run `action` against a freshly started broker, and stop the broker
afterwards however the action ends. -/
def withBroker (action : Broker → IO α) : IO α :=
  IO.FS.withTempDir fun directory => do
    let configPath := directory / "nats.conf"
    IO.FS.writeFile configPath configuration
    let child ← IO.Process.spawn
      { cmd := "nats-server"
        args := #["-c", toString configPath, "--ports_file_dir", toString directory]
        stdout := .null
        stderr := .null }
    let stopped ← IO.mkRef false
    let stop : IO Unit := do
      if ← stopped.get then
        return ()
      stopped.set true
      match ← child.tryWait with
      | some _ => pure ()
      | none => do
        child.kill
        let _ ← child.wait
        pure ()
    try
      let (url, endpoint) ← waitForWebSocket directory child 500
      action { url, endpoint, stop }
    finally
      stop

end Nats.Transport.WS.Test
