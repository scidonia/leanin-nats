/-
  A test-only push worker whose first result publication is refused.

  It is the production push worker (`JetStreamServicePush.lean`) with one
  substituted publisher: the first result it is asked to publish returns a
  local `ClientError` without sending anything, and every later result
  delegates to the client's own `clientResult` over the real connection.
  Everything else — the stream and `push-worker` consumer it ensures, the
  work payload it decodes, the `-NAK` the push runtime publishes when the
  binding reports a refused result, and the `+ACK` it sends after a
  successful retry — is the path `jetstream-service-push-server` runs, so
  the redelivery observed against a broker belongs to that path rather than
  to a second implementation of it.

  The refusal is made here, by this module's entry point.  The ordinary push
  server has no fault switch, and this executable is not a default target: the
  gate builds `jetstream-service-push-fault-server` by name before it runs the
  refused-publication retry scenario.

  Run a JetStream broker first (`nats-server -js`), then
  `jetstream-service-push-fault-server [port]` (default 4222).  Stop it with
  Ctrl-C.
-/
import JetStreamServicePush

open TransportBridge

namespace JetStreamService.PushFault

/-- The refusal the first result publication reports.

It is a typed local error, raised before any `PUB` is written, carrying its own
reason so the worker's refused-publication branch has something specific to
log. -/
def refusedResult : ClientError :=
  .command (.connection "the test-only fault publisher refused the result before its PUB")

/-- The one-shot publisher: refuse the first result, and publish every later
result through the client's own `clientResult`. -/
def firstRefused (client : Client) (refused : IO.Ref Bool) : ResultPublish :=
  fun subject payload => do
    let already ← refused.modifyGet fun done => (done, true)
    if already then
      clientResult client subject payload
    else
      return .error refusedResult

end JetStreamService.PushFault

/-- The entry point: `jetstream-service-push-fault-server [port]`. -/
def run (args : List String) : IO UInt32 := do
  let refused ← IO.mkRef false
  JetStreamService.runWith
    (fun client => JetStreamService.PushFault.firstRefused client refused) args

def main (args : List String) : IO UInt32 := TransportBridge.runMain (run args)
