/-
  The service-micro example's definition: one echo endpoint and the service
  metadata the discovery subjects report.

  The definition is a library so the server entry point and the discovering
  client's contract can build the same service.  It is the same shape any
  caller configures: a contract, a handler for an exact subject, and the
  definition that names the service and lists its endpoints.
-/
import Nats.Service.Micro

namespace MicroExample

open Nats.Service

/-- The echo contract: it takes every payload, and its response must be
byte-identical to the request. -/
def echoContract : Contract where
  accepts := fun _ => true
  relates := fun request _ response => request = response

/-- The endpoint's handler: it answers its exact subject with the request's own
payload and the equality proof the echo contract asks for. -/
def echoHandler : Handler where
  subject := "svc.echo"
  contract := echoContract
  respond := fun payload _ _ => pure ⟨{ headers := none, bytes := payload }, rfl⟩

/-- The service definition: the kind, version, description and metadata the
three discovery verbs report, and the one endpoint they describe.  The instance
identity is generated when the server builds the service. -/
def definition : Micro.Definition where
  name := "micro-example"
  version := "1.0.0"
  description := "One echo endpoint answering the micro discovery subjects."
  metadata := [("region", "local")]
  endpoints :=
    [{ name := "echo", metadata := [("kind", "echo")], handler := echoHandler }]

end MicroExample
