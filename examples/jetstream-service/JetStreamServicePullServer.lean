/-
  The pull service executable: `jetstream-service-pull-server [port]`.

  The worker — the stream and pull consumer it ensures, the work payload it
  decodes, the result it publishes on the payload's inbox, and the settlement
  order — is `JetStreamServicePull.lean`.  This file is the entry point.
-/
import JetStreamServicePull

/-- The entry point: `jetstream-service-pull-server [port]`. -/
def main (args : List String) : IO UInt32 := TransportBridge.runMain (JetStreamService.run args)
