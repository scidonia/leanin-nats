module

import LeanIn.Net.Tcp
import LeanIn.Runtime.Net
import NatsTransportLeanInTest.SmokePeer

/-!
# The `transport-leanin` loopback TCP smoke

Runs one exchange from a LeanIn executor and scheduler: bind a loopback listener,
let the test peer in `SmokePeer` accept it, connect through `LeanIn.Net.Tcp`,
write the literal bytes below in two submissions, close the client, and require
the peer's received bytes to be exactly that literal and its stream to have ended
with a clean end of stream.

No broker and no external network are involved, and no `Std.Async` operation is
called: the client, the peer, the executor and the loop driver are LeanIn's.
-/

namespace NatsTransportLeanInTest

open LeanIn

/-- The bytes the peer must receive, and the contract this smoke asserts. The
two submissions are slices of this literal, so a changed expectation cannot be
satisfied by a matching change at the send site. -/
private def expected : ByteArray :=
  "transport-leanin tcp smoke\r\n".toUTF8 ++ ByteArray.mk #[0x00, 0x7F, 0xFF]

/-- Two submissions, split inside the literal. -/
private def chunks : Array ByteArray :=
  let split := 9
  #[expected.extract 0 split, expected.extract split expected.size]

/-- Render bytes for a failure line: the count and the exact octets. -/
private def render (bytes : ByteArray) : String :=
  s!"{bytes.size} bytes {repr bytes.toList}"

/-- The exchange, on the executor's own threads. -/
private def exchange (l : Runtime.Listener) (addr : Std.Net.SocketAddress)
    (hooks : Runtime.Hooks) : Task.EAsync IO.Error Unit := do
  let peer ← Task.MonadAsync.spawn (SmokePeer.observe l hooks)
  let client ← Net.Tcp.connect addr
  Net.Tcp.sendAll client chunks
  Net.Tcp.close client
  let observation ← Task.MonadAwait.await peer
  match observation.ending with
  | .eof => pure ()
  | .failed err =>
      throw (IO.userError s!"the loopback peer's read failed instead of ending: {err}")
  unless observation.bytes == expected do
    throw (IO.userError
      s!"the loopback peer received {render observation.bytes}, expected {render expected}")
  Task.EAsync.ofAsync (Task.Async.ofIO
    (IO.println s!"transport-leanin-smoke|sent={expected.size}|received={observation.bytes.size}|eof=clean|close=clean"))

end NatsTransportLeanInTest

open NatsTransportLeanInTest
open LeanIn

/-- The executable's entry point; the exchange itself is `NatsTransportLeanInTest.exchange`. -/
public def main (_args : List String) : IO UInt32 := do
  let hooks ← Runtime.Hooks.new
  let listener ← Runtime.Listener.bind (Runtime.loopback 0)
  let addr ← Runtime.Listener.sockName listener
  let executor ← Sched.Executor.new LeanIn.Task.Item 256 1
  let outcome ← Runtime.run executor (exchange listener addr hooks)
  -- A bound listener owns a loop thread that outlives the computation, so stop it
  -- before the process waits for Lean's dedicated tasks.
  Runtime.Io.stop
  match outcome with
  | .ok () => return 0
  | .error err =>
      IO.eprintln s!"transport-leanin-smoke|error={err}"
      return 1
