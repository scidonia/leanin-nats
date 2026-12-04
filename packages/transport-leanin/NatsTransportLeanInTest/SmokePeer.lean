module

public import LeanIn.Runtime.Net

public section
/-!
# The loopback peer of the `transport-leanin` smoke

The executable's subject is `LeanIn.Net.Tcp`; this module is its test-controlled
peer. It binds an ephemeral `127.0.0.1` listener with LeanIn's own `Runtime.Net`
layer, accepts one connection, and reads until the client closes the write side,
keeping every byte in arrival order.

`Conn.recv`'s `none` is end of stream, which is what a clean close looks like from
the receiving end. The peer reports which ending it saw rather than letting a read
failure pass as a close, so the smoke asserts against both outcomes and neither is
assumed.
-/

namespace NatsTransportLeanInTest.SmokePeer

open LeanIn

/-- How the accepted connection ended. -/
inductive Ending where
  /-- The client closed the write side; the read returned end of stream. -/
  | eof
  /-- The read failed, so the stream did not end cleanly. -/
  | failed (error : IO.Error)

/-- Every byte one accepted connection delivered, and how its stream ended. -/
structure Observation where
  /-- The bytes received, in arrival order. -/
  bytes : ByteArray
  /-- How the stream ended. -/
  ending : Ending

/-- Read `c` to the end of stream, accumulating the bytes in arrival order. -/
private partial def drain (c : Runtime.Conn) (hooks : Runtime.Hooks) (acc : ByteArray) :
    Task.EAsync IO.Error Observation := do
  try
    match ← Runtime.Conn.recv c hooks 4096 with
    | some chunk => drain c hooks (acc ++ chunk)
    | none => return { bytes := acc, ending := .eof }
  catch e =>
    return { bytes := acc, ending := .failed e }

/-- Accept one connection and read it until the client closes its write side. -/
def observe (l : Runtime.Listener) (hooks : Runtime.Hooks) : Task.EAsync IO.Error Observation := do
  let c ← Runtime.Listener.accept l hooks
  drain c hooks ByteArray.empty

end NatsTransportLeanInTest.SmokePeer

end
