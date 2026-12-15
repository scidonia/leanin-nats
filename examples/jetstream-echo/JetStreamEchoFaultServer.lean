/-
  A test-only echo worker whose first echo publication is refused.

  It is the production worker (`JetStreamEchoWorker.lean`) with one substituted
  publisher: the first echo it is asked to publish returns a local
  `ClientError` without sending anything, and every later echo delegates to the
  client's own `publish`.  Everything else — the stream and consumer it
  ensures, the work payload it decodes, the `-NAK` it sends for a failed echo
  and the `+ACK` it sends after a successful one — is the path
  `jetstream-echo-server` runs, so the redelivery observed against a broker
  belongs to that path rather than to a second implementation of it.

  The refusal is made here, by this module's entry point.  The ordinary server
  has no fault switch, and this executable is not a default target: the gate
  builds `jetstream-echo-fault-server` by name before it runs the failed-echo
  scenario.

  Run a JetStream broker first (`nats-server -js`), then
  `jetstream-echo-fault-server [port]` (default 4222).  Stop it with Ctrl-C.
-/
import JetStreamEchoWorker

open TransportBridge

namespace JetStreamEcho.Fault

/-- The refusal the first echo publish reports.

It is a typed local error, raised before any `PUB` is written, carrying its own
reason so the worker's failed-publish branch has something specific to log. -/
def refusedEcho : ClientError :=
  .command (.connection "the test-only fault publisher refused the echo before its PUB")

/-- The one-shot publisher: refuse the first echo, and publish every later
echo through `client`. -/
def firstRefused (client : Client) (refused : IO.Ref Bool) : EchoPublish :=
  fun subject payload => do
    let already ← refused.modifyGet fun done => (done, true)
    if already then
      client.publish subject payload
    else
      return .error refusedEcho

end JetStreamEcho.Fault

/-- The entry point: `jetstream-echo-fault-server [port]`. -/
def run (args : List String) : IO UInt32 := do
  let refused ← IO.mkRef false
  JetStreamEcho.runWith (fun client => JetStreamEcho.Fault.firstRefused client refused) args

def main (args : List String) : IO UInt32 := TransportBridge.runMain (run args)
