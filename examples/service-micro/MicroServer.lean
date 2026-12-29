/-
  The service-micro example's server: it connects, builds the micro service
  from the example definition, and serves it until the connection ends.

  Run a broker first (`nats-server`), then `micro-server [port]` (default
  4222).  The discovery subjects are answered on the same connection as the
  configured endpoint; a separate client connection discovers the service.
  Discovery stays on a plain subscription while configured endpoint subjects
  join the definition's queue group.
-/
import TransportBridge
import MicroService

open TransportBridge

/-- The port the first argument names, or 4222. -/
def portOf (args : List String) : UInt16 :=
  ((args.head?.bind String.toNat?).getD 4222).toUInt16

def run (args : List String) : IO UInt32 := do
  let port := portOf args
  match ← Nats.Service.Micro.build Nats.Service.Micro.Clock.production
      MicroExample.definition with
  | .error error =>
    IO.eprintln s!"could not build the micro service: {error.message}"
    return 1
  | .ok micro =>
    match ← start { host := "127.0.0.1", port } with
    | .error error =>
      IO.eprintln s!"could not connect to nats://127.0.0.1:{port}: {error.message}"
      return 1
    | .ok client =>
      let endpointSubjects :=
        MicroExample.definition.endpoints.map fun endpoint => endpoint.handler.subject
      let discoverySubjects :=
        micro.subjects.filter fun subject => !endpointSubjects.contains subject
      match ← TransportBridge.Service.startConfigured client micro.service
          discoverySubjects endpointSubjects micro.queueGroup with
      | .error error =>
        IO.eprintln s!"could not serve the micro service: {error.message}"
        return 1
      | .ok _responder =>
        IO.println s!"micro service serving on nats://127.0.0.1:{port}; Ctrl-C to stop"
        (← IO.getStdout).flush
        match ← client.waitClosed with
        | none =>
          IO.println "connection ended"
          return 0
        | some cause =>
          IO.eprintln s!"the connection ended with a fault: {cause}"
          return 1

/-- The entry point: `micro-server [port]`. -/
def main (args : List String) : IO UInt32 := TransportBridge.runMain (run args)
