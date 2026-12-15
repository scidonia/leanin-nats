/-
  A fake NATS peer: one local socket, one literal `INFO`, one `CONNECT` read
  back.

  It is not `nats-server` and makes no external call.  It exists so the LeanIn
  client's real start path — socket, greeting, handshake, `CONNECT` write — can
  be observed with deterministic bytes.  The `CONNECT` is parsed as a JSON
  object, and only the authentication fields are decoded, so an assertion binds
  the values the client sent rather than text that merely mentions them.

  The server binds port 0, so the kernel chooses a free loopback port, and the
  peer reports it to the scenario.  The captured line is delivered through a
  promise; a peer that fails before reading one resolves the same promise with
  its error, so the scenario never waits forever.
-/
import Std.Async.TCP
import Nats.Info

namespace NatsAuthNKeyTest

open Std
open Std.Async

/-- A local fake peer for one connection: the port it bound, and the `CONNECT`
line it read. -/
structure FakeBroker where
  /-- The loopback port the kernel assigned. -/
  port : UInt16
  /-- The `CONNECT` line, once the peer has read it. -/
  connect : IO.Promise (Except String String)
  /-- The peer's task, retained so the running peer is not dropped. -/
  task : Task (Except IO.Error Unit)

namespace FakeBroker

/-- Read from the accepted socket until a `CONNECT` line ends in CRLF.

The client writes the whole command in one send, but a read boundary is not a
frame boundary, so the accumulation waits for the terminator rather than
assuming one read. -/
partial def readConnectLine (client : Async.TCP.Socket.Client) (accumulated : ByteArray)
    (remaining : Nat) : IO String := do
  if remaining == 0 then
    throw (IO.userError "the fake peer did not receive a CONNECT line")
  let some chunk ← Async.block (Async.TCP.Socket.Client.recv? client 4096)
    | throw (IO.userError "the fake peer's connection closed before CONNECT")
  let accumulated := accumulated ++ chunk
  match String.fromUTF8? accumulated with
  | some text =>
    match text.splitOn "\r\n" with
    | line :: _ :: _ => return line
    | _ => readConnectLine client accumulated (remaining - 1)
  | none => readConnectLine client accumulated (remaining - 1)

/-- Decode a `CONNECT` line's authentication fields as a JSON object.

All six supported authentication fields — `auth_token`, `user`, `pass`, `jwt`,
`sig` and `nkey` — are returned, in the order the object carries them; a missing
field is absent rather than an empty value, so an expected list distinguishes
"sent the JWT alone" from "sent an empty sig". -/
def authFieldsOfConnect (line : String) : Except String (List (String × String)) := do
  if !line.startsWith "CONNECT " then
    throw s!"the fake peer expected a CONNECT line, got {repr line}"
  let options := (line.drop 8).toString
  let members ← Nats.Info.members options.toUTF8
  let decoded ← members.mapM fun member =>
    match member with
    | (key, raw) =>
      if key == "auth_token" || key == "user" || key == "pass" ||
          key == "jwt" || key == "sig" || key == "nkey" then
        return some (key, ← Nats.Info.decodeString raw)
      else
        return none
  return decoded.filterMap id

/-- Start a peer on a kernel-chosen loopback port, send `INFO <info>\r\n` to
the first connection, and read its `CONNECT` line.

The peer shuts the connection down after reading; a scenario has already been
handed the line through the promise by then. -/
def start (info : String) : IO FakeBroker := do
  let server ← Async.TCP.Socket.Server.mk
  let some address := Std.Net.IPv4Addr.ofString "127.0.0.1"
    | throw (IO.userError "127.0.0.1 is not a literal IPv4 address")
  Async.TCP.Socket.Server.bind server (.v4 { addr := address, port := 0 })
  Async.TCP.Socket.Server.listen server 1
  let port :=
    match ← Async.TCP.Socket.Server.getSockName server with
    | .v4 address => address.port
    | .v6 address => address.port
  let connect ← IO.Promise.new
  let task ← IO.asTask do
    try
      let client ← Async.block (Async.TCP.Socket.Server.accept server)
      Async.block (Async.TCP.Socket.Client.send client s!"INFO {info}\r\n".toUTF8)
      let line ← readConnectLine client ByteArray.empty 64
      IO.Promise.resolve (.ok line) connect
      Async.block (Async.TCP.Socket.Client.shutdown client)
    catch error =>
      IO.Promise.resolve (.error s!"the fake peer failed: {error}") connect
  return { port, connect, task }

end FakeBroker

end NatsAuthNKeyTest
