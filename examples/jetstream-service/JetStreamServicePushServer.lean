/-
  The push service executable: `jetstream-service-push-server [port]`.

  The worker — the stream and push consumer it ensures, the work payload it
  decodes, the result it publishes on the payload's inbox, and the settlement
  order — is `JetStreamServicePush.lean`.  This file is the entry point.
-/
import JetStreamServicePush

/-- The entry point: `jetstream-service-push-server [port]`. -/
def main (args : List String) : IO UInt32 := TransportBridge.runMain (JetStreamService.run args)
