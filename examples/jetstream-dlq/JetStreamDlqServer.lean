/-
  The dead-letter service executable: `jetstream-dlq-server [port]`.

  The worker — the stream and push consumer it ensures, the work payload it
  decodes, the result it publishes on the payload's inbox, the policy that
  dedupes, retries and dead-letters, and the settlement order — is
  `JetStreamDlqWorker.lean`.  This file is the entry point.
-/
import JetStreamDlqWorker

/-- The entry point: `jetstream-dlq-server [port]`. -/
def main (args : List String) : IO UInt32 := TransportBridge.runMain (JetStreamDlq.run args)
