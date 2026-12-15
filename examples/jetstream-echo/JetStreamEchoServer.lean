/-
  The JetStream echo worker executable: `jetstream-echo-server [port]`.

  The worker — the stream and consumer it ensures, the work payload it decodes,
  and the order in which it echoes a delivery and settles it — is
  `JetStreamEchoWorker.lean`.  This file is its production entry point; the
  test-only `JetStreamEchoFaultServer.lean` is the same worker with a
  substituted echo publisher.
-/
import JetStreamEchoWorker

/-- The entry point: `jetstream-echo-server [port]`. -/
def main (args : List String) : IO UInt32 := TransportBridge.runMain (JetStreamEcho.run args)
