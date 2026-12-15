/-
  Entry point for the queue example.

  The worker — the stream and consumer it ensures, the settings it maps onto
  the push runtime, and the queue-aware LeanIn operations it drives — is
  `JetStreamQueueWorker.lean`.  This file is the entry point.
-/
import JetStreamQueueWorker

/-- Entry point for the queue example. -/
def main (args : List String) : IO UInt32 := TransportBridge.runMain (JetStreamQueue.run args)
